"""End-to-end Python unit & live PostgreSQL 18 integration tests for trademaster."""

import datetime as dt
import os
import unittest
import uuid

import trademaster as tm


class TestMemoryEngine(unittest.TestCase):
    def test_full_economy_lifecycle_and_typed_exceptions(self) -> None:
        self.assertEqual(tm.__version__, "1.0.0")
        eng = tm.MemoryEngine(start_time="2026-12-20T12:00:00Z")
        realm = "py-realm"

        # Currency grant + insufficient funds typed exception
        eng.grant_currency("gm", "seed", realm, "alice", "gold", 500, "py_g1", bucket="free")
        eng.grant_currency("gm", "seed", realm, "bob", "gold", 1_000, "py_g2", bucket="paid")
        self.assertEqual(eng.spendable_balance(realm, "alice", "gold"), 500)

        with self.assertRaises(tm.InsufficientFundsError):
            eng.transfer_currency(realm, "alice", "bob", "gold", 999, "py_overdraft")

        # Idempotency conflict check
        with self.assertRaises(tm.IdempotencyConflictError):
            eng.grant_currency("gm", "seed", realm, "alice", "gold", 999, "py_g1")

        # Mint + split + metadata + P2P trade + Prepare/Commit
        sword = eng.mint_item(
            "gm",
            "drop",
            realm,
            "iron_ore",
            "alice",
            "backpack",
            25,
            "py_m1",
            metadata={"grade": "high"},
        )
        split = eng.split_item(realm, "alice", sword["instance_id"], 5, "py_sp1")
        self.assertEqual(split["parent"]["quantity"], 20)
        self.assertEqual(split["child"]["quantity"], 5)

        trade = eng.open_trade(realm, "alice", "bob", 300, "py_tr_open")
        trade = eng.add_trade_item(realm, "alice", trade["trade_id"], split["child"]["instance_id"], "py_tr_add")
        trade = eng.set_trade_currency(realm, "bob", trade["trade_id"], "gold", 200, "py_tr_cur")

        # Stale revision rejection raises StaleTradeRevisionError
        with self.assertRaises(tm.StaleTradeRevisionError):
            eng.confirm_trade(realm, "alice", trade["trade_id"], trade["revision"] - 1, "py_stale_c")

        trade = eng.confirm_trade(realm, "alice", trade["trade_id"], trade["revision"], "py_ca")
        trade = eng.confirm_trade(realm, "bob", trade["trade_id"], trade["revision"], "py_cb")

        # Cross-FFI lock-free Prepare -> Python validate -> Commit
        prep = eng.prepare_trade_commit(realm, trade["trade_id"], trade["revision"])
        committed = eng.commit_prepared_trade("alice", prep, "py_commit")
        self.assertEqual(committed["status"], "committed")
        self.assertEqual(eng.spendable_balance(realm, "alice", "gold"), 700)
        self.assertEqual(eng.spendable_balance(realm, "bob", "gold"), 800)

        # Atomic Crafting with catalyst & fee + Prepare/Commit TOCTOU check
        hammer = eng.mint_item(
            "gm", "starter", realm, "smith_hammer", "alice", "backpack", 1, "py_hammer", binding_policy="account_bound"
        )
        craft_req: tm.CraftRequest = {
            "realm_id": realm,
            "account_id": "alice",
            "recipe_id": "smelt_bar",
            "inputs": [
                {
                    "template_id": "iron_ore",
                    "instance_ids": [sword["instance_id"]],
                    "total_quantity": 10,
                }
            ],
            "catalysts": [
                {
                    "instance_id": hammer["instance_id"],
                    "required_template_id": "smith_hammer",
                }
            ],
            "currency_fees": [
                {
                    "currency_id": "gold",
                    "amount": 50,
                    "priority": "soonest_expiring_first",
                }
            ],
            "outputs": [
                {
                    "template_id": "iron_bar",
                    "container_id": "backpack",
                    "quantity": 2,
                    "binding_policy": "unbound",
                    "metadata": {"quality": 95},
                }
            ],
            "rng_seed": "seed_12345",
        }
        craft_tok = eng.prepare_craft(craft_req)
        craft_res = eng.commit_prepared_craft(craft_tok, "py_craft_1")
        self.assertEqual(len(craft_res["minted_outputs"]), 1)
        bar = craft_res["minted_outputs"][0]

        # Auction House + BidTooLow + Soft-close + Buyout + CQRS search + debug_listing
        listing = eng.create_auction(
            {
                "realm_id": realm,
                "seller_account_id": "alice",
                "instance_id": bar["instance_id"],
                "valuation_bucket": "masterwork",
                "currency_id": "gold",
                "starting_bid": 100,
                "min_increment": 20,
                "buyout_price": 300,
                "listing_deposit": 10,
                "deposit_spend_priority": "soonest_expiring_first",
                "tax_bps": 500,
                "extend_on_late_bid_secs": 300,
                "expires_at": "2026-12-20T12:10:00Z",
            },
            "py_ah_post",
        )
        rows = eng.search_auctions({"realm_id": realm, "template_id": "iron_bar", "limit": 20})
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["listing_id"], listing["listing_id"])

        with self.assertRaises(tm.BidTooLowError):
            eng.place_bid(realm, listing["listing_id"], "bob", "backpack", 50, "py_low_bid")

        # Advance inside soft-close window (8 mins elapsed -> 2 mins left < 5 min window)
        eng.advance_time_secs(480)
        bid_res = eng.place_bid(realm, listing["listing_id"], "bob", "backpack", 120, "py_bid_1")
        self.assertTrue(bid_res["soft_close_extended"])

        # Carol buys out via Prepare/Commit
        eng.grant_currency("gm", "seed", realm, "carol", "gold", 500, "py_g3")
        ah_tok = eng.prepare_auction_buyout(realm, listing["listing_id"], "carol", "backpack")
        settled = eng.commit_prepared_auction_buyout(ah_tok, "py_ah_buy")
        self.assertEqual(settled["listing"]["status"], "sold")
        self.assertEqual(settled["tax_burned"], 15)  # 5% of 300

        dl = eng.debug_listing(realm, listing["listing_id"])
        self.assertGreaterEqual(len(dl["items"]), 3)

        # IAP Chargeback + AlreadyClawedBackError
        eng.grant_currency_with_provider("billing", "iap", realm, "steam_99", "carol", "gems", 500, "py_iap_1")
        cb = eng.execute_chargeback_clawback("billing", "dispute", realm, "steam_99", "py_cb_1", auto_quarantine=True)
        self.assertEqual(cb["clawed_back_amount"], 500)
        self.assertTrue(cb["account_quarantined"])
        with self.assertRaises(tm.AlreadyClawedBackError):
            eng.execute_chargeback_clawback("billing", "dup", realm, "steam_99", "py_cb_2")

        # Global invariants MUST hold cleanly
        inv = eng.verify_invariants()
        self.assertEqual(inv["violations"], [])


class TestPgEconomyAndRisk(unittest.TestCase):
    def test_live_postgres_end_to_end(self) -> None:
        url = os.environ.get("DATABASE_URL", "").strip()
        if not url:
            if os.environ.get("CI"):
                self.fail("DATABASE_URL must be set in CI")
            self.skipTest("DATABASE_URL not set")

        schema = f"tm_py_{uuid.uuid4().hex[:10]}"
        econ = tm.PgEconomy.connect(url, schema=schema)
        self.assertEqual(econ.schema(), schema)
        econ.migrate()

        realm = "py-pg-realm"
        econ.grant_currency("gm", "seed", realm, "seller", "gold", 500, "pg_g1")
        econ.grant_currency("gm", "seed", realm, "buyer", "gold", 2_000, "pg_g2")

        item = econ.mint_item("gm", "drop", realm, "dragon_egg", "seller", "backpack", 1, "pg_m1")
        expires_at = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)).isoformat()
        listing = econ.create_auction(
            {
                "realm_id": realm,
                "seller_account_id": "seller",
                "instance_id": item["instance_id"],
                "valuation_bucket": "default",
                "currency_id": "gold",
                "starting_bid": 100,
                "min_increment": 10,
                "buyout_price": 400,
                "listing_deposit": 10,
                "deposit_spend_priority": "soonest_expiring_first",
                "tax_bps": 500,
                "extend_on_late_bid_secs": 120,
                "expires_at": expires_at,
            },
            "pg_ah_post",
        )

        # CQRS search + Prepare/Commit buyout
        hits = econ.search_auctions({"realm_id": realm, "template_id": "dragon_egg", "limit": 10})
        self.assertEqual(len(hits), 1)
        tok = econ.prepare_auction_buyout(realm, listing["listing_id"], "buyer", "backpack")
        res = econ.commit_prepared_auction_buyout(tok, "pg_ah_buy")
        self.assertEqual(res["listing"]["status"], "sold")

        # Circuit breaker raises CircuitBreakerActiveError
        econ.set_auctions_paused("gm", "maintenance", realm, True)
        with self.assertRaises(tm.CircuitBreakerActiveError):
            econ.create_auction(
                {
                    "realm_id": realm,
                    "seller_account_id": "buyer",
                    "instance_id": item["instance_id"],
                    "currency_id": "gold",
                    "starting_bid": 100,
                    "min_increment": 10,
                    "listing_deposit": 0,
                    "deposit_spend_priority": "soonest_expiring_first",
                    "tax_bps": 0,
                    "extend_on_late_bid_secs": 0,
                    "expires_at": expires_at,
                },
                "pg_ah_paused",
            )
        econ.set_auctions_paused("gm", "resume", realm, False)

        # RiskEngine + baselines + outbox poll + archival + checkpoints + invariants
        risk = tm.RiskEngine(econ)
        updated = risk.refresh_baselines()
        self.assertGreaterEqual(updated, 1)
        flags = risk.poll_outbox("py_consumer", 200)
        self.assertIsInstance(flags, list)

        econ.reset_market_baseline("gm", "patch", realm, ["dragon_egg"], discovery_hours=24)
        base = risk.get_baseline(realm, "dragon_egg", "gold")
        self.assertIsNotNone(base)
        self.assertEqual(base["confidence_level"], "unpriced")

        # GDPR anonymization + checkpoints + partition archival + invariants
        anon = econ.anonymize_subject("dpo", "art17", realm, "seller")
        self.assertIsNone(anon["external_account_id"])
        dp = econ.debug_player(realm, anon["subject_id"])
        self.assertGreaterEqual(len(dp["items"]), 1)

        cps = econ.write_balance_checkpoints()
        self.assertEqual(len(cps), 1)
        self.assertEqual(cps[0]["net_account_sum"], 0)

        detached = econ.detach_expired_partitions(90)
        self.assertIsInstance(detached, list)

        inv = econ.verify_invariants()
        self.assertEqual(inv["violations"], [])


if __name__ == "__main__":
    unittest.main()
