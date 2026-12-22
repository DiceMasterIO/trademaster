"""Regressions found by the API review."""

import unittest

import trademaster as tm

from support import database_url, fresh_pg, run_isolated

REALM = "r"
RULE = ("gm", "patch", REALM, "sword")


class TestTemplateRules(unittest.TestCase):
    def test_set_requires_every_field(self) -> None:
        for eng in (tm.MemoryEngine(), fresh_pg()):
            with self.subTest(engine=type(eng).__name__):
                with self.assertRaises(tm.ArgumentTypeError):
                    eng.set_template_rule(*RULE)
                with self.assertRaises(tm.ArgumentTypeError):
                    eng.set_template_rule(*RULE, 5, "account_bound", True)
                eng.set_template_rule(*RULE, 5, "account_bound", False, True)

    def test_patch_changes_only_the_given_fields(self) -> None:
        for eng in (tm.MemoryEngine(), fresh_pg()):
            with self.subTest(engine=type(eng).__name__):
                self.check_patch(eng)

    def check_patch(self, econ) -> None:
        with self.assertRaises(tm.InvalidInputError):
            econ.admin().patch_template_rule(*RULE, frozen=True)
        econ.set_template_rule(*RULE, 5, "account_bound", True, False)
        rule = econ.admin().patch_template_rule(*RULE, frozen=True)
        self.assertEqual(
            (rule["max_stack_size"], rule["binding_policy"], rule["retired"], rule["frozen"]),
            (5, "account_bound", True, True),
        )
        for bad in ({}, {"max_stack_size": 0}, {"max_stack_size": True}):
            with self.subTest(bad=bad):
                with self.assertRaises(tm.InvalidInputError):
                    econ.patch_template_rule(*RULE, **bad)


class TestFork(unittest.TestCase):
    def test_a_forked_child_fails_fast_and_can_reconnect(self) -> None:
        database_url()
        run_isolated(
            self,
            """
            import gc, os, signal, sys, warnings
            import trademaster as tm
            from support import database_url, fresh_pg

            warnings.simplefilter("ignore", DeprecationWarning)
            econ = fresh_pg()
            outbox, risk, player = econ.outbox(), tm.RiskEngine(econ), econ.player()
            orphan = tm.RiskEngine(fresh_pg())
            econ.grant_currency("gm", "x", "r", "a", "gold", 5, "g")

            def refused(call):
                try:
                    call()
                except tm.InvalidInputError as err:
                    assert "fork" in str(err), err
                else:
                    raise AssertionError("accepted in a forked child")

            pid = os.fork()
            if pid == 0:
                signal.alarm(20)
                refused(lambda: econ.spendable_balance("r", "a", "gold"))
                refused(lambda: player.spendable_balance("r", "a", "gold"))
                refused(econ.migrate)
                refused(lambda: outbox.poll("c"))
                refused(risk.refresh_baselines)
                refused(orphan.refresh_baselines)
                refused(lambda: tm.RiskEngine(econ))
                own = tm.PgEconomy.connect(database_url(), schema=econ.schema())
                assert own.spendable_balance("r", "a", "gold") == 5
                del econ, outbox, risk, player, orphan, own
                gc.collect()
                sys.exit(0)
            _, status = os.waitpid(pid, 0)
            assert status == 0, f"child status {status} (14: hung until the alarm)"
            assert econ.spendable_balance("r", "a", "gold") == 5
            """,
        )


class TestInterrupt(unittest.TestCase):
    def test_ctrl_c_interrupts_a_blocked_call(self) -> None:
        database_url()
        run_isolated(
            self,
            """
            import os, signal, threading, time
            import trademaster as tm
            from support import fresh_pg, holding

            # A shell's background jobs start with Ctrl-C ignored.
            signal.signal(signal.SIGINT, signal.default_int_handler)
            econ = fresh_pg(lock_timeout_ms=8_000, max_transient_retries=0)
            econ.grant_currency("gm", "x", "r", "a", "gold", 5, "g")
            transfer = ("r", "a", "b", "gold", 2, "t")
            with holding(f"SELECT * FROM {econ.schema()}.currency_accounts FOR UPDATE"):
                threading.Timer(0.5, os.kill, (os.getpid(), signal.SIGINT)).start()
                started = time.monotonic()
                try:
                    econ.transfer_currency(*transfer)
                except KeyboardInterrupt as err:
                    assert "idempotency key" in str(err), str(err)
                else:
                    raise AssertionError("not interrupted")
                assert time.monotonic() - started < 4, "handled only after the call ended"
            # Whether the first attempt finished or not, the retry applies it exactly once.
            econ.transfer_currency(*transfer)
            assert econ.spendable_balance("r", "b", "gold") == 2
            assert econ.verify_invariants()["violations"] == []
            """,
        )


class TestDefaultsAndConstructors(unittest.TestCase):
    def test_impossible_memory_limits_are_refused(self) -> None:
        for name in ("max_open_trades_per_account", "max_active_listings_per_account"):
            with self.subTest(option=name):
                with self.assertRaises(tm.InvalidInputError):
                    tm.MemoryEngine(**{name: 0})

    def test_memory_and_postgres_share_the_open_trade_cap(self) -> None:
        for eng in (tm.MemoryEngine(), fresh_pg()):
            with self.subTest(engine=type(eng).__name__):
                eng.open_trade(REALM, "a", "b", 60, "one")
                with self.assertRaises(tm.CapExceededError) as ctx:
                    eng.open_trade(REALM, "a", "c", 60, "two")
                self.assertEqual(ctx.exception.limit, 1)

    def test_constructor_mistakes_are_economy_errors(self) -> None:
        for call in (
            lambda: tm.MemoryEngine(nope=1),
            lambda: tm.MemoryEngine(None, 1, 1, 1, 1),
            lambda: tm.RiskEngine(),
            lambda: tm.RiskEngine(nope=1),
        ):
            with self.assertRaises(tm.ArgumentTypeError):
                call()


if __name__ == "__main__":
    unittest.main()
