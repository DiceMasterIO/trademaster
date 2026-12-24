# Load, scaling and crash tests

`crates/trademaster-loadtest` simulates players on several game-server processes
("pods") against one PostgreSQL, breaks things while they play, and then checks
every coin and item against what the players were told.

**In short**, on one PC that ran the players, the pods, and the database together: 20,000
players online with 99 % of calls answered within 231 ms, and nothing lost or doubled in
35 minutes of 3,000 players while pods, connections, and the database kept being killed.
These are measurements of [one machine](#results), not a promise for another one.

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
crates/trademaster-loadtest/full-run.sh          # everything, about 100 minutes
crates/trademaster-loadtest/full-run.sh pods     # 1, 2, 4 and 8 pods, players without pauses
crates/trademaster-loadtest/full-run.sh players  # 3,000 players, three times each setting
crates/trademaster-loadtest/full-run.sh crowd    # 6,000 to 40,000 players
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

## Results

Measured on 23 and 24 December 2026. AMD Ryzen 9 9950X3D (16 cores, 32 threads); players,
pods, and database in one Docker Desktop VM on it. PostgreSQL 18.7 with 4 GB, `shared_buffers=1GB`,
`max_wal_size=4GB`, `fsync=on`, `synchronous_commit=on`, 16 connections per pod. The PC was
nearly idle otherwise, with a desktop and a game open. A flush of the log took 4 to 6 ms.

**Correctness.** Every run below balanced exactly, to the coin and the item.

**More players**, 5 to 10 s between actions, 8 pods, jobs on every pod, prepared statements,
one run of 60 s each after 45 s of warm-up:

| Players | Calls per second | p50 | p95 | p99 |
| --- | --- | --- | --- | --- |
| 6,000 | 908 | 0.9 ms | 13 ms | 34 ms |
| 10,000 | 1,527 | 1.0 ms | 15 ms | 74 ms |
| 15,000 | 2,277 | 1.1 ms | 23 ms | 116 ms |
| 20,000 | 3,045 | 1.6 ms | 49 ms | 231 ms |
| 40,000 | 5,780 | 73 ms | 1,178 ms | 1,661 ms |

The goal is 250 ms at p99, so 20,000 is what this machine serves well. At 40,000 nothing was
lost, but the risk consumer fell 282,000 events behind, so it could not go on like that.

**3,000 players**, 4 pods, jobs on every pod, 60 s. The part ran twice, with three and then
two repetitions; these are all runs:

| Setting | Runs | Calls per second | p99 |
| --- | --- | --- | --- |
| 5 to 10 s pause, unnamed statements | 5 | 454 to 458 | 21 to 35 ms |
| 5 to 10 s pause, prepared statements | 5 | 455 to 460 | 18 to 157 ms |
| 1 to 3 s pause, prepared statements | 5 | 1,464 to 1,686 | 38, 119, 165, 257 and 6,711 ms |

In the slowest run nearly all active connections waited for the log to reach the disk, for
seconds. The next run was normal again. We take it for a stall of the PC's disk but have not
proven it.

**More pods**, 1,000 players without any pause, one 30 s run each. Every step adds, but
pods, players, and database compete for the same cores and the same disk:

| Pods | Connections | Calls per second | p99 |
| --- | --- | --- | --- |
| 1 | 16 | 3,809 | 815 ms |
| 2 | 32 | 6,243 | 678 ms |
| 4 | 64 | 7,814 | 495 ms |
| 8 | 128 | 9,801 | 472 ms |

**Steady rates**, 3,000 players, 4 pods, actions on a fixed schedule: from 920 to 2,700 calls
per second p99 stayed between 29 and 213 ms. The highest rate tried had 116 ms.

**One hot account.** 300 players without pauses paying one account got 218 payments per
second. Each payment holds the account's lock until its commit is on disk, so more pods do
not help. Payments between random players reached 4,389 per second.

**Endurance.** 35 minutes, 3,000 players, 4 pods: 21 pods killed, all connections closed 13
times, terminated 9 times, and silenced 6 times, 5 rolling updates, and the database
restarted 3 times and killed twice. 452,649 confirmed changes among
930,000 calls, no difference in the audit.
The longest time without any answer was 14 s. p50 was 1.2 ms and p99, with the outages in
it, 4.7 s. Pods stayed at 30 MB of memory, though none of them lived for the whole run.

## What was found and fixed

| Finding | Evidence | Change |
| --- | --- | --- |
| Lost connections were reported as `Internal` | regression tests | `Busy`; dead pooled connections are replaced without an error |
| A server that went silent was awaited forever | regression test | `player_operation_timeout_ms`, and a limit on returning connections to the pool |
| A vanished pod could keep its row locks until TCP gave up | regression test | `idle_in_transaction_timeout_ms` |
| Connections were mostly idle in a transaction, waiting for the next statement | `pg_stat_activity` | a payment takes 24 round trips instead of 46, or 14 instead of 27 with prepared statements (counted on the wire) |
| `INSERT .. ON CONFLICT DO NOTHING` on an existing wallet waited for whoever was changing it | 1.7 ms mean in `pg_stat_statements` | existing wallets are not touched |
| Several risk workers slowed each other down | backlog after 35 s: 3,306 events with 4 pods, 75 with 1 | workers step aside; 55 with 4 pods |
| Pruning empty escrow accounts read all of the last seven days each time | 0.17 s after a minute, 1.8 s after 35 minutes | an index on their creation; recent ones are passed over |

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
- The endurance run was made before the change to pruning in the table above; the other
  tables, except the steady rates, the hot account, and nine of the 15 runs with 3,000
  players, after it.
- 35 minutes say little about memory growth or bloat over weeks.
- Runs are short and start with an almost empty database.
- PgBouncer itself was not in the path; only its mode (`unnamed statements`) was used.
- Requests carry no metadata to speak of, and there is one currency.
