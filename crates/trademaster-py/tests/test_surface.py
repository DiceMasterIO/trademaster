"""The restricted views, the type stubs and the conventions that keep new methods safe."""

import ast
import inspect
import re
import unittest

import trademaster as tm

from support import CRATE

STUB = ast.parse((CRATE / "python" / "trademaster" / "__init__.pyi").read_text())
VIEWS = ("player", "admin", "sweeper", "debug")
ENGINE_ONLY = {"connect", "schema", "migrate", "advance_time_secs", "now_iso", "state_fingerprint", "outbox", *VIEWS}


def public(obj) -> set:
    return {n for n in dir(obj) if not n.startswith("_")}


def stub_classes() -> dict:
    return {n.name: n for n in STUB.body if isinstance(n, ast.ClassDef)}


def stub_methods(name: str) -> dict:
    """Methods of a stub class, including those inherited from other stub classes."""
    node = stub_classes()[name]
    out: dict = {}
    for base in node.bases:
        if isinstance(base, ast.Name) and base.id in stub_classes():
            out.update(stub_methods(base.id))
    out.update({f.name: f for f in node.body if isinstance(f, ast.FunctionDef)})
    return out


def stub_parameters(func: ast.FunctionDef) -> list:
    args = func.args
    positional = args.posonlyargs + args.args
    defaults = [None] * (len(positional) - len(args.defaults)) + list(args.defaults)
    params = [(a.arg, "positional", d) for a, d in zip(positional, defaults)]
    params += [(a.arg, "keyword", d) for a, d in zip(args.kwonlyargs, args.kw_defaults)]
    return [
        (name, kind, inspect.Parameter.empty if d is None else ast.literal_eval(d))
        for name, kind, d in params
        if name != "self"
    ]


def runtime_parameters(func) -> list:
    return [
        (p.name, "keyword" if p.kind is p.KEYWORD_ONLY else "positional", p.default)
        for p in inspect.signature(func).parameters.values()
        if p.name != "self"
    ]


def engines() -> dict:
    return {"MemoryEngine": tm.MemoryEngine, "PgEconomy": tm.PgEconomy, "RiskEngine": tm.RiskEngine, "OutboxView": tm.OutboxView}


class TestStubs(unittest.TestCase):
    def test_class_names_match(self) -> None:
        typed_dicts: set = {"TypedDict"}
        for name, node in stub_classes().items():
            if any(getattr(b, "id", "") in typed_dicts for b in node.bases):
                typed_dicts.add(name)
        runtime = {n for n in tm.__all__ if isinstance(getattr(tm, n), type)}
        self.assertEqual(set(stub_classes()) - typed_dicts - {"OverflowError"}, runtime - {"EconomyError"})

    def test_method_names_and_signatures_match(self) -> None:
        for name, cls in engines().items():
            stubs = stub_methods(name)
            self.assertEqual(public(cls), {n for n in stubs if n != "__init__"}, name)
            for method, node in stubs.items():
                target = cls if method == "__init__" else getattr(cls, method)
                with self.subTest(cls=name, method=method):
                    self.assertEqual(runtime_parameters(target), stub_parameters(node))

    def test_view_stubs_match_the_views(self) -> None:
        for engine, instance in (("MemoryEngine", tm.MemoryEngine()), ("PgEconomy", None)):
            for view in VIEWS:
                stub = ast.unparse(stub_methods(engine)[view].returns).strip("'\"")
                runtime = getattr(tm, stub)
                if instance is not None:
                    self.assertIs(type(getattr(instance, view)()), runtime)
                stubs = stub_methods(stub)
                self.assertEqual(set(runtime._methods), set(stubs), f"{engine}.{view}()")
                for method, node in stubs.items():
                    self.assertEqual(
                        stub_parameters(node),
                        runtime_parameters(getattr(engines()[engine], method)),
                        f"{stub}.{method}",
                    )


class TestViews(unittest.TestCase):
    def test_every_engine_method_belongs_to_exactly_one_view(self) -> None:
        owners: dict = {}
        for view in VIEWS:
            classes = [getattr(tm, f"{prefix}{view.title()}View", None) for prefix in ("", "Memory", "Pg")]
            for method in set().union(*(c._methods for c in classes if c)):
                owners.setdefault(method, []).append(view)
        everything = public(tm.MemoryEngine) | public(tm.PgEconomy)
        self.assertEqual({m for m in everything - ENGINE_ONLY if len(owners.get(m, [])) != 1}, set())
        self.assertEqual(set(owners) - everything, set())

    def test_a_view_exposes_only_its_methods(self) -> None:
        eng = tm.MemoryEngine()
        eng.admin().grant_currency("gm", "x", "r", "alice", "gold", 5, "g")
        player = eng.player()
        self.assertEqual(player.spendable_balance("r", "alice", "gold"), 5)
        self.assertNotIn("grant_currency", dir(player))
        with self.assertRaises(AttributeError):
            player.grant_currency
        with self.assertRaises(AttributeError):
            player.extra = 1
        self.assertEqual(public(player), set(tm.PlayerView._methods))
        self.assertFalse(hasattr(eng.admin(), "reset_market_baseline"))
        self.assertEqual(eng.sweeper().sweep_expired_locks(), 0)


def rust_methods():
    """Yields `(file, name, signature, body)` for every method exposed by `#[pymethods]`."""
    for file in ("memory_py.rs", "pg_py.rs"):
        source = (CRATE / "src" / file).read_text()
        for block in re.findall(r"^#\[pymethods\]\n(.*?)^\}", source, re.S | re.M):
            for match in re.finditer(r"^    (?:pub )?fn (\w+)(.*?)\{\n(.*?)^    \}", block, re.S | re.M):
                yield (file, *match.groups())


class TestConventions(unittest.TestCase):
    def test_every_method_runs_under_the_panic_guard(self) -> None:
        methods = list(rust_methods())
        self.assertGreater(len(methods), 120)
        for file, name, _, body in methods:
            self.assertRegex(body.lstrip(), r"^guard(_engine)?\(", f"{file}: {name}")

    def test_every_integer_argument_is_strict(self) -> None:
        for file, name, signature, _ in rust_methods():
            for param in re.split(r",\s*\n", signature):
                if re.search(r":\s*(Option<)?(i32|i64|u32|u64|usize)\b", param):
                    self.assertIn("from_py_with", param, f"{file}: {name}: {param.strip()}")


if __name__ == "__main__":
    unittest.main()
