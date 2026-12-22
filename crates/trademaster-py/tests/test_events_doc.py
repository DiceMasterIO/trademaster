"""The relay in docs/events.md forwards every event, also when the broker fails."""
import json
import pathlib
import re
import unittest

from support import database_url, fresh_pg

DOC = pathlib.Path(__file__).resolve().parents[3] / "docs" / "events.md"


class TestRelay(unittest.TestCase):
    def test_nothing_is_lost_when_the_broker_fails(self) -> None:
        database_url()
        code = re.search(r"```python\n(.*?)```", DOC.read_text(), re.S)
        namespace = {"__name__": "relay_doc"}
        exec(code[1], namespace)
        econ = fresh_pg()
        for n in range(20):
            econ.grant_currency("gm", "x", "r", f"p{n}", "gold", 1, f"k{n}")
        sent, calls = [], 0

        def publish(batch) -> None:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise ConnectionError("broker is down")
            sent.extend(batch)
            if calls == 2:
                raise ConnectionError("stored, but the confirmation was lost")

        namespace["relay"](econ, publish, stop=lambda: calls > 40 or len({i for _, i, _ in sent}) >= 20 and calls >= 3, idle_seconds=0.05)
        ids = {event_id for _, event_id, _ in sent}
        self.assertEqual(len(ids), 20)
        self.assertEqual(json.loads(sent[0][2])["event_type"], "CurrencyGranted")


if __name__ == "__main__":
    unittest.main()
