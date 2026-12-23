# Load, scaling and crash tests

`crates/trademaster-loadtest` simulates players on several game-server processes
("pods") against one PostgreSQL, breaks things while they play, and then checks
every coin and item against what the players were told.

**Status of the numbers:** no clean measurement exists yet. The results below come
from a machine that was running other heavy work. They show that nothing is lost,
and how parts compare roughly. They are not a capacity figure. Run
[the full measurement](#the-full-measurement) on a quiet machine.

## Run it

About two minutes, against any PostgreSQL 15 or newer. CI runs this:

```sh
export DATABASE_URL=postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster
cargo test -p trademaster-loadtest -- --nocapture --test-threads=1
```

The part that restarts the database only runs when `TM_LOADTEST_DB_CONTAINER` names
its Docker container. Never point that at a database somebody else uses.

A run of your own (`run --help` lists every option):

```sh
cargo run --release -p trademaster-loadtest -- run --players 3000 --pods 4 --jobs --secs 60 \
  --chaos kill-pod=20 --chaos cut=15
```

### The full measurement

Needs Docker with 5 GB of memory, the `postgres:18` image, and an idle machine. It
refuses to start while the 5-minute load average is above 20.

```sh
crates/trademaster-loadtest/full-run.sh          # everything, about 80 minutes
crates/trademaster-loadtest/full-run.sh pods     # 1, 2, 4 and 8 pods, players without pauses
crates/trademaster-loadtest/full-run.sh players  # 3,000 players, three times each setting
crates/trademaster-loadtest/full-run.sh rates    # 800 to 2,400 actions per second, open loop
crates/trademaster-loadtest/full-run.sh hot      # one listing, one account
crates/trademaster-loadtest/full-run.sh soak     # 35 minutes with faults
```

It starts its own durable database, removes it afterwards, and leaves reports in
`target/loadtest-results`. `soak.csv` has the memory of every pod, table sizes, dead
rows, and the risk backlog every 10 seconds.

## Method

- **Players** pause between actions, 5 to 10 seconds by default. Of 100 actions, 58
  read (balance, item, search, listing), 11 pay, 4 give an item away, 3 are complete
  trades of six or seven calls, 10 bid (half of them on five hot listings), 3 buy out,
  6 post an auction, 3 craft and 2 cancel. An action without what it needs, such as a
  sword, becomes a search.
- **Latency** counts from the moment the player wants something to the final answer,
  with every retry and wait for a connection. With `--rate` actions start on a fixed
  schedule and latency counts from the planned start, so a stall is not hidden.
- **Retries** use the same idempotency key, as a client must. When a pod dies, its
  successor repeats the calls that had no answer yet, with their old keys.
- **Journal:** each pod writes every call down before making it and every answer
  before acting on it. SIGKILL loses no line.
- **Audit:** confirmed keys and completed keys in the database must be the same set,
  and no key may have events of two transactions. After every trade, auction and hold
  has run out, each player's gold and each item's owner must equal what follows from
  the confirmed calls alone. `verify_invariants` must find nothing, and all escrow
  must be empty.
- **Any answer** other than success, an ordinary refusal such as `BidTooLow`, or
  `Busy` fails the run.
- With `--jobs`, every pod also runs sweeps, maintenance, risk polling and baselines.

| Fault | What happens |
| --- | --- |
| `kill-pod` | SIGKILL of a random pod, then a successor |
| `rolling` | Every pod is replaced in turn; each new one migrates at start |
| `cut` | All database connections close in the middle of their work |
| `silence` | All connections stop passing data and nobody is told, as in a power loss |
| `terminate` | `pg_terminate_backend` on every connection |
| `restart-db`, `kill-db` | `docker restart`; `docker kill` (SIGKILL) and start, with `fsync` on |

## Results so far

AMD Ryzen 9 9950X3D (32 threads), pods and database in one Docker Desktop VM with
7.7 GB. PostgreSQL 18.7, `shared_buffers=1GB`, `max_wal_size=4GB`, `fsync=on`,
`synchronous_commit=on`, 16 connections per pod. Other programs kept the host at a
load average of 60 to 350 and wrote to the same disk; a flush of 8 kB took about 5 ms.

**Correctness.** Every audited run with the current code balanced exactly. That
includes runs with 200 to 300 players and all faults above, among them restarts and SIGKILL of
the database.

**3,000 players, 5 to 10 s pause, 4 pods, jobs on every pod, 60 s.** All calls,
about 455 per second:

| Run | p50 | p95 | p99 |
| --- | --- | --- | --- |
| Before the changes below | 15 ms | 102 ms | 184 ms |
| Unnamed statements, 1st | 19 ms | 103 ms | 181 ms |
| Unnamed statements, 2nd | 19 ms | 125 ms | 339 ms |
| Unnamed statements, 3rd | 40 ms | 1,041 ms | 2,890 ms |
| Prepared statements | 17 ms | 156 ms | 791 ms |

The goal of 250 ms at p99 was met in two of five runs. In the slow ones most active
connections were waiting for the log to reach the disk. Whether the goal holds on
a quiet machine is open. The 1st run shared its database with a test suite.

**More pods, 1,000 players without pauses, prepared statements, one 30 s run each:**

| Pods | Connections | Calls per second |
| --- | --- | --- |
| 1 | 16 | 978 |
| 2 | 32 | 2,025 |
| 4 | 64 | 3,177 |
| 8 | 128 | 2,778 |

Not separable from the other load: whether 8 pods were slower because of the
connections or because the host was busier (load average 130 instead of 107).

**One hot account.** 400 players without pauses paying one account got 48 payments
per second. Each payment holds the account's lock until its commit is on disk, so
the disk's flush time is the limit, and more pods do not help. The same holds for
bids on one listing. Payments between random players reached 1,634 per second.

## What was found and fixed

| Finding | Evidence | Change |
| --- | --- | --- |
| Lost connections were reported as `Internal` | regression tests | `Busy`; dead pooled connections are replaced without an error |
| A server that went silent was awaited forever | regression test | `player_operation_timeout_ms`, and a limit on returning connections to the pool |
| A vanished pod could keep its row locks until TCP gave up | regression test | `idle_in_transaction_timeout_ms` |
| Connections were mostly idle in a transaction, waiting for the next statement | `pg_stat_activity` | a payment takes 24 round trips instead of 46, or 14 instead of 27 with prepared statements (counted on the wire) |
| `INSERT .. ON CONFLICT DO NOTHING` on an existing wallet waited for whoever was changing it | 1.7 ms mean in `pg_stat_statements` | existing wallets are not touched |
| Several risk workers slowed each other down | backlog after 35 s: 3,306 events with 4 pods, 75 with 1 | workers step aside; 55 with 4 pods |

## Sizing

- **Connections:** pods x `max_connections` + workers + a reserve must stay below the
  server's `max_connections`; otherwise put a pooler between. A pod whose pool is
  used up queues for `acquire_timeout_ms` and then answers `Busy`.
- **Direct connections:** set `pgbouncer_transaction_pooling` to `false`. It nearly
  halves the round trips.
- **Network and disk** decide more than CPU: an operation needs a dozen or more round
  trips and one flush. Keep the pods in the database's zone, and measure the flush
  with `pg_test_fsync`. The report prints the average flush time.
- **Adding pods** adds players until the database's disk or locks are the limit.
- **Hot accounts:** do not let everyone pay one account, such as a shop. Spread it
  over several accounts, or burn the money with a craft fee, whose sinks are striped.

## Limits of these tests

- Pods and database share one machine, one kernel and one disk. No real network
  between them, no replica, and no failover was tested.
- The soak of 30 minutes or more has not been run, so nothing is known about memory
  growth or bloat over time.
- The highest sustainable rate has not been determined.
- Runs are short and start with an almost empty database.
- PgBouncer itself was not in the path; only its mode (`unnamed statements`) was used.
- Requests carry no metadata to speak of, and there is one currency.
