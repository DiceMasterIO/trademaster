"""Failure handling at the Python boundary."""

import datetime as dt
import math
import unittest
import uuid

import trademaster as tm

from support import database_url, fresh_pg, run_isolated, wait_delivered

REALM = "r"

SETUP = """
import trademaster as tm

def expect_invalid(field, call):
    try:
        call()
    except tm.InvalidInputError as err:
        assert err.code == "InvalidInput", err.code
        assert err.field == field, (err.field, str(err))
    except BaseException as err:
        raise AssertionError(f"{field}: wrong exception {type(err).__name__}: {err}")
    else:
        raise AssertionError(f"{field}: accepted")
"""


def engine() -> tm.MemoryEngine:
    return tm.MemoryEngine(start_time="2026-12-20T12:00:00Z")


def mint(eng, metadata=None, key=None):
    return eng.mint_item(
        "gm", "drop", REALM, "ore", "alice", "backpack", 1, key or uuid.uuid4().hex, metadata=metadata
    )


def nested(depth: int):
    """A value made of `depth` nested containers."""
    value: object = []
    for _ in range(depth - 1):
        value = [value]
    return value


class TestDurations(unittest.TestCase):
    def test_out_of_range_memory_durations_are_invalid_input(self) -> None:
        run_isolated(
            self,
            SETUP
            + """
for bad in (10**16, 9_000_000_000_000_000, -10**16, 2**70):
    eng = tm.MemoryEngine(start_time="2026-12-20T12:00:00Z")
    expect_invalid("ttl_secs", lambda: eng.open_trade("r", "a", "b", bad, "k"))
    expect_invalid("seconds", lambda: eng.advance_time_secs(bad))
    expect_invalid("prepared_token_ttl_secs", lambda: tm.MemoryEngine(prepared_token_ttl_secs=bad))
eng = tm.MemoryEngine(start_time="9999-01-01T00:00:00Z")
expect_invalid("seconds", lambda: eng.advance_time_secs(3_000_000_000))
assert eng.now_iso().startswith("9999-01-01")
""",
        )

    def test_out_of_range_pg_durations_are_invalid_input(self) -> None:
        database_url()
        run_isolated(
            self,
            SETUP
            + """
from support import fresh_pg
econ = fresh_pg()
for bad in (10**16, 9_000_000_000_000_000, 2**70):
    expect_invalid("ttl_secs", lambda: econ.open_trade("r", "a", "b", bad, "k"))
    expect_invalid("discovery_hours", lambda: econ.reset_market_baseline("gm", "x", "r", ["ore"], bad))
    expect_invalid("retention_days", lambda: econ.detach_expired_partitions(bad))
""",
        )


class TestPanicBackstop(unittest.TestCase):
    def test_a_panic_surfaces_as_an_economy_error(self) -> None:
        run_isolated(
            self,
            """
            import trademaster as tm
            try:
                tm._trademaster._panic_probe()
            except tm.InternalEconomyError as err:
                assert err.code == "Internal", err.code
                assert "panic" in err.message, err.message
            else:
                raise AssertionError("no error")
            """,
        )


class TestMetadataConversion(unittest.TestCase):
    def test_cyclic_and_very_deep_metadata_is_invalid_input(self) -> None:
        run_isolated(
            self,
            SETUP
            + """
cyclic = {}
cyclic["self"] = cyclic
loop = []
loop.append(loop)
deep = []
for _ in range(200_000):
    deep = [deep]
bomb = 0
for _ in range(60):
    bomb = [bomb, bomb]
for value in (cyclic, {"l": loop}, {"d": deep}, {"b": bomb}):
    eng = tm.MemoryEngine()
    expect_invalid(
        "metadata",
        lambda: eng.mint_item("gm", "x", "r", "ore", "a", "backpack", 1, "k", metadata=value),
    )
filter = {"realm_id": "r", "metadata_contains": cyclic}
expect_invalid("AuctionSearchFilter", lambda: tm.MemoryEngine().search_auctions(filter))
""",
        )

    def test_nesting_is_limited_to_64_levels(self) -> None:
        eng = engine()
        item = mint(eng, {"k": nested(63)})
        self.assertEqual(item["metadata"], {"k": nested(63)})
        with self.assertRaises(tm.InvalidInputError):
            mint(eng, {"k": nested(64)})

    def test_values_are_never_silently_altered(self) -> None:
        eng = engine()
        kept = {
            "t": True,
            "f": False,
            "one": 1,
            "zero": 0.0,
            "big": 2**64 - 1,
            "low": -(2**63),
            "float": 0.1,
            "none": None,
            "nul_free": "é",
        }
        stored = mint(eng, kept)["metadata"]
        self.assertEqual(stored, kept)
        for key, value in kept.items():
            self.assertIs(type(stored[key]), type(value), key)

        class Colliding(str):
            def __hash__(self) -> int:
                return id(self)

        rejected = [
            math.nan,
            math.inf,
            -math.inf,
            2**64,
            -(2**63) - 1,
            b"bytes",
            bytearray(b"x"),
            (1, 2),
            {1},
            object(),
            {1: "x"},
            {b"k": "x"},
            {None: "x"},
            "\ud800",
            {"\ud800": 1},
            {Colliding("a"): 1, Colliding("a"): 2},
        ]
        for value in rejected:
            with self.subTest(value=repr(value)):
                with self.assertRaises(tm.InvalidInputError):
                    mint(eng, {"v": value})

    def test_integer_arguments_reject_lossy_values(self) -> None:
        eng = engine()
        for bad in (True, 1.0, 1.5, math.nan, "5", None, 2**63):
            with self.subTest(amount=repr(bad)):
                with self.assertRaises(tm.InvalidInputError) as ctx:
                    eng.grant_currency("gm", "x", REALM, "alice", "gold", bad, "k")
                self.assertEqual(ctx.exception.field, "amount")
        self.assertEqual(eng.spendable_balance(REALM, "alice", "gold"), 0)
        with self.assertRaises(tm.InvalidInputError):
            eng.sweep_expired_trades(-1)
        with self.assertRaises(tm.InvalidInputError):
            eng.debug_player(REALM, "alice", limit=-1)


class TestStructuredErrors(unittest.TestCase):
    def test_domain_errors_carry_code_details_and_fields(self) -> None:
        eng = engine()
        eng.grant_currency("gm", "x", REALM, "alice", "gold", 5, "g")
        with self.assertRaises(tm.InsufficientFundsError) as ctx:
            eng.transfer_currency(REALM, "alice", "bob", "gold", 9, "t")
        err = ctx.exception
        self.assertIsInstance(err, tm.EconomyError)
        self.assertEqual(err.code, "InsufficientFunds")
        self.assertEqual(
            (err.account_id, err.currency_id, err.required, err.available), ("alice", "gold", 9, 5)
        )
        self.assertEqual(
            err.details,
            {"account_id": "alice", "currency_id": "gold", "required": 9, "available": 5},
        )
        self.assertTrue(str(err).startswith("[InsufficientFunds] "))

    def test_binding_side_rejections_carry_the_same_shape(self) -> None:
        eng = engine()
        for call in (
            lambda: eng.spendable_balance("", "a", "gold"),
            lambda: eng.grant_currency("gm", "x", REALM, "a", "gold", 1, "k", bucket="nope"),
            lambda: eng.search_auctions({"realm_id": REALM, "limit": "many"}),
            lambda: tm.MemoryEngine(start_time="yesterday"),
        ):
            with self.assertRaises(tm.InvalidInputError) as ctx:
                call()
            err = ctx.exception
            self.assertEqual(err.code, "InvalidInput")
            self.assertEqual(err.details, {"field": err.field, "reason": err.reason})

    def test_pg_errors_carry_fields(self) -> None:
        econ = fresh_pg()
        with self.assertRaises(tm.InsufficientFundsError) as ctx:
            econ.transfer_currency(REALM, "alice", "bob", "gold", 9, "t")
        self.assertEqual(ctx.exception.required, 9)
        self.assertEqual(ctx.exception.details["currency_id"], "gold")

    def test_every_domain_code_has_an_exception_class(self) -> None:
        import re

        from support import CRATE

        source = (CRATE.parent / "trademaster-domain" / "src" / "error.rs").read_text()
        codes = re.findall(r'Self::\w+ \{ \.\. \} => "(\w+)"', source)
        self.assertGreater(len(codes), 20)
        classes = {cls.code: cls for cls in tm.EconomyError.__subclasses__()}
        self.assertEqual(set(codes) - set(classes), set())


class TestPublicNames(unittest.TestCase):
    def test_star_import_shadows_no_builtin(self) -> None:
        import builtins

        self.assertEqual(set(tm.__all__) & set(dir(builtins)), set())
        namespace: dict = {}
        exec("from trademaster import *", namespace)
        self.assertNotIn("OverflowError", namespace)
        self.assertIs(namespace["EconomyOverflowError"], tm.OverflowError)
        self.assertIsNot(tm.OverflowError, builtins.OverflowError)
        self.assertEqual(tm.EconomyOverflowError.code, "Overflow")


class TestSearchLimit(unittest.TestCase):
    def test_limit_is_optional(self) -> None:
        eng = engine()
        self.assertEqual(eng.search_auctions({"realm_id": REALM}), [])
        self.assertEqual(eng.search_auctions({"realm_id": REALM, "limit": None}), [])
        self.assertEqual(fresh_pg().search_auctions({"realm_id": REALM}), [])


class TestConnectOptions(unittest.TestCase):
    def test_caps_and_ttls_are_configurable(self) -> None:
        econ = fresh_pg(
            lock_timeout_ms=2_000,
            statement_timeout_ms=20_000,
            max_transient_retries=3,
            retry_base_backoff_ms=10,
            max_open_trades_per_character=1,
            max_active_listings_per_account=1,
            idempotency_ttl_secs=3_600,
            prepared_token_ttl_secs=600,
            default_trade_receive_container="mailbox",
            server_node_id="node-a",
        )
        econ.open_trade(REALM, "alice", "bob", 60, "o1")
        with self.assertRaises(tm.CapExceededError) as ctx:
            econ.open_trade(REALM, "alice", "carol", 60, "o2")
        self.assertEqual(ctx.exception.limit, 1)

        econ.grant_currency("gm", "x", REALM, "alice", "gold", 5, "g")
        item = econ.mint_item("gm", "x", REALM, "ore", "alice", "backpack", 1, "m")
        token = econ.prepare_transfer_item(REALM, "alice", item["instance_id"], "bob", "backpack")
        expires = dt.datetime.fromisoformat(token["expires_at"][:19] + "+00:00")
        self.assertGreater(expires, dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=500))

    def test_options_are_validated_strictly(self) -> None:
        url = database_url()
        cases = [
            ("max_connections", 0),
            ("lock_timeout_ms", 0),
            ("statement_timeout_ms", 2**31),
            ("max_transient_retries", -1),
            ("retry_base_backoff_ms", True),
            ("max_open_trades_per_character", 0),
            ("max_active_listings_per_account", 1.5),
            ("idempotency_ttl_secs", 0),
            ("prepared_token_ttl_secs", 10**16),
            ("default_trade_receive_container", ""),
            ("server_node_id", ""),
        ]
        for name, value in cases:
            with self.subTest(option=name):
                with self.assertRaises(tm.InvalidInputError) as ctx:
                    tm.PgEconomy.connect(url, **{name: value})
                if name not in ("default_trade_receive_container",):
                    self.assertEqual(ctx.exception.field, name)
        with self.assertRaises(TypeError):
            tm.PgEconomy.connect(url, lock_timeout=5)


class TestRiskContext(unittest.TestCase):
    def setUp(self) -> None:
        self.econ = fresh_pg()
        self.risk = tm.RiskEngine(self.econ)

    def transfer(self, sender: str, receiver: str) -> None:
        self.econ.grant_currency("gm", "x", REALM, sender, "gold", 60_000, f"g-{sender}")
        self.econ.transfer_currency(REALM, sender, receiver, "gold", 60_000, f"t-{sender}")

    def scores(self, flags):
        return {tuple(sorted(f["involved_accounts"])): f["score"] for f in flags}

    def test_callable_and_mapping_resolve_tags_per_pair(self) -> None:
        self.transfer("alice", "bob")
        self.transfer("carol", "dave")
        wait_delivered(self.econ)
        seen = []

        def resolver(realm_id, subjects):
            seen.append((realm_id, tuple(sorted(subjects))))
            return {"min_account_age_days": 1} if len(seen) == 1 else None

        flags = self.scores(self.risk.poll_outbox("by-callable", 200, resolver))
        self.assertEqual({realm for realm, _ in seen}, {REALM})
        first, second = seen[0][1], seen[-1][1]
        self.assertNotEqual(first, second)
        self.assertEqual((flags[first], flags[second]), (60, 35))

        mapping = {(second[1], second[0]): {"min_account_age_days": 1}}
        flags = self.scores(self.risk.poll_outbox("by-mapping", 200, mapping))
        self.assertEqual((flags[first], flags[second]), (35, 60))

    def test_ambiguous_or_misspelled_tags_are_rejected(self) -> None:
        for bad in (
            {"same_guild": True},
            {("a", "b"): {"same_gild": True}},
            {("a",): {}},
            {("a", "b"): {}, ("b", "a"): {}},
            5,
        ):
            with self.subTest(bad=repr(bad)):
                with self.assertRaises(tm.InvalidInputError) as ctx:
                    self.risk.poll_outbox("c", 200, bad)
                self.assertEqual(ctx.exception.field, "context_tags")

    def test_a_failing_resolver_stops_the_poll(self) -> None:
        self.transfer("alice", "bob")
        wait_delivered(self.econ)

        def boom(realm_id, subjects):
            raise KeyError("lookup failed")

        with self.assertRaises(tm.InvalidInputError) as ctx:
            self.risk.poll_outbox("c", 200, boom)
        self.assertIsInstance(ctx.exception.__cause__, KeyError)
        with self.assertRaises(tm.InvalidInputError):
            self.risk.poll_outbox("c", 200, lambda r, s: {"same_gild": True})
        with self.assertRaises(tm.InvalidInputError):
            self.risk.poll_outbox("c", 200, lambda r, s: self.econ.migrate())
        self.assertEqual(len(self.risk.poll_outbox("c", 200)), 1)


if __name__ == "__main__":
    unittest.main()
