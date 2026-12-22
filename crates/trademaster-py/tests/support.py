"""Shared helpers for the Python binding tests."""

import base64
import contextlib
import hashlib
import hmac
import os
import socket
import struct
import subprocess
import sys
import textwrap
import time
import unittest
import urllib.parse
import uuid
from pathlib import Path

CRATE = Path(__file__).resolve().parent.parent


def database_url() -> str:
    """Returns DATABASE_URL, failing in CI and skipping elsewhere when it is missing."""
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        if os.environ.get("CI"):
            raise AssertionError("DATABASE_URL must be set in CI")
        raise unittest.SkipTest("DATABASE_URL not set")
    return url


def fresh_pg(**options):
    """Connects to a new migrated schema."""
    import trademaster as tm

    econ = tm.PgEconomy.connect(database_url(), schema=f"tm_py_{uuid.uuid4().hex[:10]}", **options)
    econ.migrate()
    return econ


def run_isolated(case: unittest.TestCase, code: str) -> None:
    """Runs `code` in its own interpreter, so that a crash fails only this test."""
    proc = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)],
        capture_output=True,
        text=True,
        timeout=120,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)},
    )
    case.assertEqual(proc.returncode, 0, f"exit {proc.returncode}\n{proc.stdout}\n{proc.stderr[-3000:]}")


class PgSession:
    """A second connection that can hold a lock while the engine runs.

    Speaks just enough of the PostgreSQL protocol (cleartext, MD5 or SCRAM login and simple
    queries), so the tests need no database driver.
    """

    def __init__(self, url: str) -> None:
        parts = urllib.parse.urlsplit(url)
        self.user = urllib.parse.unquote(parts.username or "")
        self.password = urllib.parse.unquote(parts.password or "")
        self.sock = socket.create_connection((parts.hostname, parts.port or 5432), timeout=30)
        self.reader = self.sock.makefile("rb")
        params = f"user\0{self.user}\0database\0{parts.path[1:]}\0\0".encode()
        self.sock.sendall(struct.pack("!II", len(params) + 8, 196608) + params)
        self._until_ready()

    def _send(self, kind: bytes, body: bytes) -> None:
        self.sock.sendall(kind + struct.pack("!I", len(body) + 4) + body)

    def _read(self):
        kind, size = struct.unpack("!cI", self.reader.read(5))
        return kind, self.reader.read(size - 4)

    def _until_ready(self) -> None:
        error = None
        while True:
            kind, body = self._read()
            if kind == b"R":
                self._authenticate(struct.unpack("!I", body[:4])[0], body[4:])
            elif kind == b"E":
                error = body.replace(b"\0", b" ").decode(errors="replace")
                if not hasattr(self, "ready"):
                    raise RuntimeError(error)
            elif kind == b"Z":
                self.ready = True
                if error:
                    raise RuntimeError(error)
                return

    def _authenticate(self, method: int, data: bytes) -> None:
        if method == 3:
            self._send(b"p", self.password.encode() + b"\0")
        elif method == 5:
            inner = hashlib.md5((self.password + self.user).encode()).hexdigest()
            self._send(b"p", b"md5" + hashlib.md5(inner.encode() + data).hexdigest().encode() + b"\0")
        elif method == 10:
            self.first = f"n=,r={base64.b64encode(os.urandom(18)).decode()}"
            message = f"n,,{self.first}".encode()
            self._send(b"p", b"SCRAM-SHA-256\0" + struct.pack("!I", len(message)) + message)
        elif method == 11:
            challenge = dict(item.split("=", 1) for item in data.decode().split(","))
            salted = hashlib.pbkdf2_hmac(
                "sha256", self.password.encode(), base64.b64decode(challenge["s"]), int(challenge["i"])
            )
            key = hmac.digest(salted, b"Client Key", "sha256")
            final = f"c=biws,r={challenge['r']}"
            signed = f"{self.first},{data.decode()},{final}".encode()
            signature = hmac.digest(hashlib.sha256(key).digest(), signed, "sha256")
            proof = base64.b64encode(bytes(a ^ b for a, b in zip(key, signature))).decode()
            self._send(b"p", f"{final},p={proof}".encode())

    def execute(self, sql: str) -> None:
        self._send(b"Q", sql.encode() + b"\0")
        self._until_ready()

    def close(self) -> None:
        self._send(b"X", b"")
        self.reader.close()
        self.sock.close()


@contextlib.contextmanager
def holding(sql: str):
    """Runs `sql` in a transaction on another connection and keeps it open for the block."""
    session = PgSession(database_url())
    try:
        session.execute("BEGIN")
        session.execute(sql)
        yield
    finally:
        session.close()


def wait_delivered(econ) -> None:
    """Waits until everything committed so far can be polled from the outbox.

    Delivery waits for older writing transactions on the whole server, so a test that polls
    right after writing would otherwise depend on what else is running.
    """
    marker = f"marker-{uuid.uuid4().hex}"
    econ.grant_currency("gm", "marker", marker, "m", "gold", 1, marker)
    outbox = econ.outbox()
    after = None
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        events = outbox.poll(marker, 1000)
        if any(d["event"]["realm_id"] == marker for d in events):
            outbox.unregister(marker)
            return
        if len(events) == 1000:
            outbox.ack(marker, events[-1]["cursor"])
        time.sleep(0.05)
    raise AssertionError("the outbox did not deliver within 60s")
