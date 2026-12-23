"""One end-to-end scenario per operation, through the restricted views."""

import datetime as dt
import inspect
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path

import trademaster as tm

from support import database_url, fresh_pg, holding, wait_delivered

REALM = "r"
START = "2026-12-20T12:00:00Z"


def key() -> str:
    return uuid.uuid4().hex


def later(seconds: int, base=None) -> str:
    return ((base or dt.datetime.now(dt.timezone.utc)) + dt.timedelta(seconds=seconds)).isoformat()


def instant(raw: str) -> dt.datetime:
    return dt.datetime.fromisoformat(raw[:19] + "+00:00")


class Scenarios:
    """Runs against both engines; subclasses build them."""

    def build(self, **options):
        raise NotImplementedError

    def now(self, eng) -> dt.datetime:
        raise NotImplementedError

    def mint(self, eng, owner="seller", template="ore", **options):
        return eng.admin().mint_item(
            "gm", "x", REALM, template, owner, "backpack", 1, key(), **options
        )

    def grant(self, eng, account, amount=10_000):
        eng.admin().grant_currency("gm", "x", REALM, account, "gold", amount, key())

    def listing(self, eng, buyout=1_000, seller="seller"):
        item = self.mint(eng, seller)
        return eng.player().create_auction(
            {
                "realm_id": REALM,
                "seller_account_id": seller,
                "instance_id": item["instance_id"],
                "currency_id": "gold",
                "starting_bid": buyout // 2,
                "min_increment": 1,
                "buyout_price": buyout,
                "listing_deposit": 0,
                "deposit_spend_priority": "soonest_expiring_first",
                "tax_bps": 0,
                "extend_on_late_bid_secs": 0,
                "expires_at": later(3_600, self.now(eng)),
            },
            key(),
        )

    def buy(self, eng, listing):
        return eng.player().buyout_auction(
            REALM, listing["listing_id"], "buyer", "backpack", key()
        )

    def test_bind_item(self) -> None:
        eng = self.build()
        item = self.mint(eng, binding_policy="bind_on_equip", character_id="hero")
        bind = key()
        bound = eng.player().bind_item(REALM, "seller", item["instance_id"], "hero", bind)
        self.assertEqual(bound["binding_policy"], "character_bound")
        self.assertEqual(
            eng.player().bind_item(REALM, "seller", item["instance_id"], "hero", bind), bound
        )

    def test_review_window_and_payout_hold_extension(self) -> None:
        eng = self.build(auction_payout_review_window_secs=3_600)
        self.grant(eng, "buyer")
        listing = self.listing(eng)
        sale = self.buy(eng, listing)
        self.assertTrue(sale["payout_held"])
        self.assertEqual(sale["payout_hold_reasons"], ["review_window"])

        admin = eng.admin()
        args = ("gm", "review", REALM, listing["listing_id"])
        longer = admin.extend_auction_payout_hold(*args, later(86_400, self.now(eng)))
        kept = admin.extend_auction_payout_hold(*args, later(7_200, self.now(eng)))
        self.assertEqual(kept["payout_hold_until"], longer["payout_hold_until"])

    def test_payout_screening_is_configurable(self) -> None:
        eng = self.build(payout_screening={"min_cheaper_listings": 1, "min_price_ratio_bps": 20_000})
        self.grant(eng, "buyer")
        self.listing(eng, buyout=10, seller="other")
        sale = self.buy(eng, self.listing(eng, buyout=1_000))
        self.assertEqual(sale["payout_hold_reasons"], ["order_book_skip"])

    def test_search_cursor(self) -> None:
        eng = self.build()
        for price in (100, 200, 300):
            self.listing(eng, buyout=price)
        seen = []
        after = None
        while True:
            rows = eng.player().search_auctions({"realm_id": REALM, "limit": 2, "after": after})
            if not rows:
                break
            seen += [r["listing_id"] for r in rows]
            after = {k: rows[-1][k] for k in ("current_price", "expires_at", "listing_id")}
        self.assertEqual(len(set(seen)), 3)
        self.assertEqual(len(seen), 3)

    def test_trade_and_auction_lifetimes_are_capped(self) -> None:
        eng = self.build(max_trade_ttl_secs=10, max_auction_duration_secs=60)
        with self.assertRaises(tm.InvalidInputError):
            eng.player().open_trade(REALM, "a", "b", 11, key())
        eng.player().open_trade(REALM, "a", "b", 10, key())
        with self.assertRaises(tm.InvalidInputError):
            self.listing(eng)

    def test_bad_settings_are_refused(self) -> None:
        for options in (
            {"max_trade_ttl_secs": 0},
            {"max_auction_duration_secs": -1},
            {"auction_payout_review_window_secs": -1},
            {"payout_screening": {"hold_sec": 5}},
            {"payout_screening": {"min_price_ratio_bps": 1}},
            {"payout_screening": 5},
        ):
            with self.subTest(options=options):
                with self.assertRaises(tm.InvalidInputError):
                    self.build(**options)

    def test_a_tampered_token_is_refused(self) -> None:
        eng = self.build()
        item = self.mint(eng)
        token = eng.player().prepare_transfer_item(
            REALM, "seller", item["instance_id"], "buyer", "backpack"
        )
        self.assertTrue(token["signature"])
        for change in ({"to_account": "mallory"}, {"signature": "00" * 32}, {"signature": ""}):
            with self.subTest(change=change):
                with self.assertRaises(tm.InvalidInputError) as ctx:
                    eng.player().commit_prepared_transfer({**token, **change}, key())
                self.assertEqual(ctx.exception.field, "token")
        self.assertEqual(
            eng.player().commit_prepared_transfer(token, key())["account_id"], "buyer"
        )

    def test_a_misspelled_request_key_is_refused(self) -> None:
        eng = self.build()
        item = self.mint(eng)
        request = {
            "realm_id": REALM,
            "seller_account_id": "seller",
            "instance_id": item["instance_id"],
            "currency_id": "gold",
            "starting_bid": 1,
            "min_increment": 1,
            "buyout_prise": 5,
            "listing_deposit": 0,
            "deposit_spend_priority": "soonest_expiring_first",
            "tax_bps": 0,
            "extend_on_late_bid_secs": 0,
            "expires_at": later(600, self.now(eng)),
        }
        with self.assertRaisesRegex(tm.InvalidInputError, "buyout_prise"):
            eng.player().create_auction(request, key())
        with self.assertRaisesRegex(tm.InvalidInputError, "limt"):
            eng.player().search_auctions({"realm_id": REALM, "limt": 1})


class TestMemoryOperations(Scenarios, unittest.TestCase):
    def build(self, **options):
        return tm.MemoryEngine(start_time=START, **options)

    def now(self, eng) -> dt.datetime:
        return instant(eng.now_iso())

    def test_prune_idempotency_keys(self) -> None:
        eng = self.build(idempotency_ttl_secs=1)
        self.grant(eng, "a")
        eng.advance_time_secs(5)
        self.assertEqual(eng.sweeper().prune_idempotency_keys(), 1)

    def test_a_panic_disables_the_engine(self) -> None:
        eng = self.build()
        self.grant(eng, "a")
        with self.assertRaisesRegex(tm.InternalEconomyError, "panic"):
            eng._panic_probe()
        for call in (
            lambda: eng.spendable_balance(REALM, "a", "gold"),
            lambda: self.grant(eng, "a"),
            eng.verify_invariants,
        ):
            with self.assertRaisesRegex(tm.InternalEconomyError, "disabled"):
                call()


class TestPgOperations(Scenarios, unittest.TestCase):
    def build(self, **options):
        return fresh_pg(**options)

    def now(self, eng) -> dt.datetime:
        return dt.datetime.now(dt.timezone.utc)

    def test_a_held_row_lock_is_busy(self) -> None:
        eng = self.build(lock_timeout_ms=200, max_transient_retries=0)
        self.grant(eng, "a")
        with holding(f"SELECT * FROM {eng.schema()}.currency_accounts FOR UPDATE"):
            with self.assertRaises(tm.BusyError) as ctx:
                eng.player().transfer_currency(REALM, "a", "b", "gold", 1, key())
        self.assertEqual(ctx.exception.code, "Busy")
        self.assertTrue(ctx.exception.retryable)
        self.assertTrue(ctx.exception.message)

    def test_sweep_all_reports_failures(self) -> None:
        eng = self.build(lock_timeout_ms=200, max_transient_retries=0)
        item = self.mint(eng, "a")
        trade = eng.player().open_trade(REALM, "a", "b", 2, key())
        eng.player().add_trade_item(REALM, "a", trade["trade_id"], item["instance_id"], key())
        time.sleep(2.5)
        # The sweeper skips locked trades, but has to wait for the escrowed item.
        with holding(f"SELECT * FROM {eng.schema()}.item_instances FOR UPDATE"):
            blocked = eng.sweeper().sweep_all(10)
        self.assertFalse(blocked["ok"], blocked)
        (failure,) = blocked["trades"]["failures"]
        self.assertEqual(failure["entity_id"], trade["trade_id"])
        self.assertEqual(failure["error"]["code"], "busy")

        clean = eng.sweeper().sweep_all()
        self.assertTrue(clean["ok"], clean)
        self.assertEqual(clean["maintenance"]["step_errors"], [])

    def test_partition_detach_export_and_drop(self) -> None:
        eng = self.build()
        sweeper = eng.sweeper()
        with holding(f"LOCK TABLE {eng.schema()}.ledger_entries IN ACCESS SHARE MODE"):
            report = sweeper.detach_partitions(0)
        self.assertTrue(report["failures"])
        self.assertEqual(report["failures"][0]["step"], "detach")

        report = sweeper.detach_partitions(0)
        self.assertEqual(report["failures"], [])
        self.assertTrue(report["detached"])
        tables = sweeper.list_detached_partitions()
        self.assertTrue(set(report["detached"]) <= set(tables))
        with tempfile.TemporaryDirectory() as out:
            artifact = sweeper.export_detached_partition(tables[0], out)
            self.assertTrue(Path(artifact["file_path"]).exists())
            self.assertTrue(sweeper.drop_detached_partition(tables[0]))
            archive = sweeper.archive_expired_partitions(0, Path(out), drop_after_export=True)
            self.assertEqual(archive["failures"], [])
            self.assertEqual(sorted(archive["dropped"]), sorted(tables[1:]))
        self.assertEqual(sweeper.list_detached_partitions(), [])

    def test_rebase_ledger_totals_dry_run(self) -> None:
        eng = self.build()
        self.grant(eng, "a")
        report = eng.admin().rebase_ledger_totals("gm", "audit", REALM)
        self.assertEqual((report["executed"], report["accounts_adjusted"]), (False, 0))

    def test_outbox(self) -> None:
        eng = self.build()
        outbox = eng.outbox()
        outbox.register("worker")
        self.grant(eng, "a")
        wait_delivered(eng)
        deliveries = outbox.poll("worker")
        self.assertEqual(deliveries[0]["event"]["realm_id"], REALM)
        self.assertEqual(outbox.poll("worker", 1), deliveries[:1])
        self.assertTrue(outbox.ack("worker", deliveries[-1]["cursor"]))
        self.assertFalse(outbox.ack("worker", deliveries[-1]["cursor"]))
        self.assertEqual(outbox.poll("worker"), [])
        with self.assertRaises(tm.InvalidInputError):
            outbox.ack("worker", {"tx_xid": 1})
        self.assertTrue(outbox.unregister("worker"))
        self.assertFalse(outbox.unregister("worker"))

    def test_remaining_connect_options(self) -> None:
        self.build(
            maintenance_statement_timeout_ms=60_000,
            rejected_attempt_retention_secs=60,
            outbox_retention_secs=60,
            closed_escrow_retention_secs=0,
            min_connections=1,
            acquire_timeout_ms=5_000,
            idle_connection_timeout_ms=60_000,
            max_connection_lifetime_ms=600_000,
            idle_in_transaction_timeout_ms=10_000,
            player_operation_timeout_ms=20_000,
        )
        for name, value in (
            ("maintenance_statement_timeout_ms", 0),
            ("rejected_attempt_retention_secs", 0),
            ("outbox_retention_secs", -5),
            ("closed_escrow_retention_secs", -5),
            ("min_connections", 17),
            ("acquire_timeout_ms", 0),
            ("idle_connection_timeout_ms", 0),
            ("max_connection_lifetime_ms", 0),
            ("idle_in_transaction_timeout_ms", 0),
            ("player_operation_timeout_ms", 0),
        ):
            with self.subTest(option=name):
                with self.assertRaises(tm.InvalidInputError):
                    tm.PgEconomy.connect(database_url(), **{name: value})

    def test_keyboard_interrupt_from_a_resolver_passes_through(self) -> None:
        eng = self.build()
        risk = tm.RiskEngine(eng)
        self.grant(eng, "a", 60_000)
        eng.player().transfer_currency(REALM, "a", "b", "gold", 60_000, key())

        def interrupt(realm_id, subjects):
            raise KeyboardInterrupt

        wait_delivered(eng)
        with self.assertRaises(KeyboardInterrupt):
            risk.poll_outbox("c", 200, interrupt)
        flags = risk.poll_outbox("c")
        self.assertEqual(len(flags), 1)

    def test_a_resolver_failing_later_does_not_cost_the_flags_before(self) -> None:
        eng = self.build()
        risk = tm.RiskEngine(eng)
        for sender, receiver in (("a", "b"), ("c", "d")):
            self.grant(eng, sender, 60_000)
            eng.player().transfer_currency(REALM, sender, receiver, "gold", 60_000, key())
        wait_delivered(eng)
        calls = []

        def second_fails(realm_id, subjects):
            calls.append(subjects)
            if len(calls) == 2:
                raise KeyError("lookup failed")

        self.assertEqual(len(risk.poll_outbox("c", 200, second_fails)), 1)
        del calls[1:]
        with self.assertRaises(tm.InvalidInputError):
            risk.poll_outbox("c", 200, second_fails)
        self.assertEqual(len(risk.poll_outbox("c")), 1)

    def test_dead_letters_are_listed_counted_and_retried(self) -> None:
        eng = self.build()
        risk = tm.RiskEngine(eng)
        self.assertEqual(risk.list_dead_letters(), [])
        self.assertEqual(risk.count_dead_letters("c"), 0)
        for bad in ("not-a-uuid", str(uuid.uuid4())):
            with self.assertRaises((tm.InvalidInputError, tm.NotFoundError)):
                risk.retry_dead_letter(bad)


class TestArgumentErrors(unittest.TestCase):
    def test_wrong_types_and_surrogates(self) -> None:
        eng = tm.MemoryEngine()
        # PyO3 names the parameter only on Python 3.11+.
        named = sys.version_info >= (3, 11)
        cases = [
            (TypeError, "realm_id", lambda: eng.spendable_balance(1, "a", "gold")),
            (TypeError, "paused", lambda: eng.set_trading_paused("gm", "x", REALM, "yes")),
            (ValueError, None, lambda: eng.spendable_balance("\ud800", "a", "gold")),
            (TypeError, None, lambda: eng.spendable_balance(REALM)),
            (TypeError, None, lambda: eng.sweep_expired_trades(size=1)),
            (TypeError, "start_time", lambda: tm.MemoryEngine(start_time=5)),
            (ValueError, "start_time", lambda: tm.MemoryEngine(start_time="\ud800")),
            (TypeError, "deterministic_ids", lambda: tm.MemoryEngine(deterministic_ids=1)),
            (TypeError, "economy", lambda: tm.RiskEngine(eng)),
        ]
        for builtin, field, call in cases:
            with self.subTest(field=field, builtin=builtin.__name__):
                with self.assertRaises(tm.InvalidInputError) as ctx:
                    call()
                self.assertIsInstance(ctx.exception, builtin)
                self.assertEqual(ctx.exception.code, "InvalidInput")
                if field and (named or field not in ("realm_id", "paused")):
                    self.assertEqual(ctx.exception.field, field)

    def test_every_method_rejects_garbage_with_an_economy_error(self) -> None:
        econ = fresh_pg()
        for target in (tm.MemoryEngine(), econ, econ.outbox(), tm.RiskEngine(econ)):
            for name in (n for n in dir(target) if not n.startswith("_")):
                method = getattr(target, name)
                required = [
                    p
                    for p in inspect.signature(method).parameters.values()
                    if p.default is p.empty
                ]
                if not required:
                    continue
                with self.subTest(cls=type(target).__name__, method=name):
                    with self.assertRaises(tm.InvalidInputError):
                        method(*[object()] * len(required))


if __name__ == "__main__":
    unittest.main()
