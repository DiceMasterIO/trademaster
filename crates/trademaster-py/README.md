# trademaster

Python bindings for [TradeMaster](https://github.com/DiceMasterIO/trademaster), a
server-authoritative game economy, inventory and trading engine. Python 3.9 or newer.

## Quick start

```python
import trademaster as tm

engine = tm.MemoryEngine()  # in memory, with a virtual clock: for tests and simulations
engine.admin().grant_currency("gm-1", "welcome", "eu", "alice", "gold", 500, "grant-1")
engine.player().transfer_currency("eu", "alice", "bob", "gold", 120, "transfer-1")
assert engine.player().spendable_balance("eu", "bob", "gold") == 120
```

Production uses PostgreSQL:

```python
economy = tm.PgEconomy.connect("postgres://user:password@host/db", schema="ledger")
economy.migrate()
```

`PgEconomy.connect` takes pool, timeout, cap, lifetime, retention and payout screening
settings as keyword arguments; `MemoryEngine` takes those that apply to it. Durations are
given in seconds (`*_secs`) or milliseconds (`*_ms`). Amounts are integers in minor units.

Connect after forking: a `PgEconomy`, and anything made from it, raises in a forked child
(pre-fork servers, `multiprocessing` with the `fork` method). Connect in each worker.

Signals are handled while a call waits for the database. After Ctrl-C the outcome is
**unknown**: the operation carries on in the background and may still commit, as long as the
process lives. Retry with the same idempotency key.

Every write takes an idempotency key. Repeating a call with the same key returns the first
result; the same key with other arguments raises `IdempotencyConflictError`.

## Roles

The flat methods are all on the engine. To hand out less, pass on a view:
`player()`, `admin()`, `sweeper()`, `debug()`, and on `PgEconomy` also `outbox()`.
Views guard against mistakes, not against hostile code in the same process.

## Template rules

`set_template_rule` replaces a rule, so it takes all four fields. To change only some, use
`patch_template_rule` with keyword arguments; the others keep their stored values.

## Errors

Every failure is a `TrademasterError` (alias `EconomyError`) with `code`, `details`,
`retryable` and one attribute per detail:

```python
try:
    engine.player().transfer_currency("eu", "bob", "alice", "gold", 999, "transfer-2")
except tm.InsufficientFundsError as error:
    print(error.code, error.required, error.available)
```

* Only `BusyError` (lock, statement or pool timeout, or a lost connection) is retryable: repeat the
  identical call with the same idempotency key.
* Wrong argument types and invalid Unicode raise `ArgumentTypeError` / `ArgumentValueError`,
  subclasses of `InvalidInputError` that are also `TypeError` / `ValueError`.
* Unknown keys in requests are refused. Pass prepared tokens back unchanged: they are signed. Each can be committed
  once; retry a commit with the same idempotency key.
* A `MemoryEngine` that hit an internal panic refuses every later call.

## Sweepers

Call `economy.sweeper().sweep_all()` periodically. It runs every step even when one fails and
reports the failures in its result, so check `summary["ok"]`. The `sweep_expired_*` methods
return only a count and do not show the rows that failed. Error codes inside reports are
snake_case (`"busy"`).

## Outbox

```python
outbox = economy.outbox()
for delivery in outbox.poll("billing", 100):
    handle(delivery["event"])  # must be idempotent: deduplicate on outbox_id
    outbox.ack("billing", delivery["cursor"])
```

`register` a consumer to keep events until it has acknowledged them; `unregister` it when it
is retired.

## Risk

`RiskEngine(economy).poll_outbox(consumer_id, batch_size, context_tags)` scores new events.
`context_tags` is resolved per pair of subjects: a callable
`(realm_id, subject_ids) -> dict | None`, or a mapping `{(subject_a, subject_b): dict}`. A
resolver that raises stops the poll. It must not call back into the engine.

Licensed under Apache-2.0 (see `LICENSE`).
