# Running TradeMaster on Kubernetes

TradeMaster is a library inside your game server, so the game-server pods are
yours. This repository provides what runs next to them, in
[`deploy/kubernetes`](../deploy/kubernetes): a migration Job, the worker, and
PgBouncer. PostgreSQL itself is not included.

The manifests are examples. They have not been applied to a cluster, and CI only
renders them and builds the image.

## The worker

`trademaster-cli worker` replaces cron jobs for `sweep`, `poll-risk` and
`refresh-baselines`. It never migrates.

| Job | Default interval | Flag |
| --- | --- | --- |
| Expired trades, auctions, locks; due payouts (four jobs) | 10s | `--sweep-interval` |
| Partitions, erasures, pruning | 5m | `--maintenance-interval` |
| Risk consumer | 2s | `--risk-interval` |
| Price baselines | 1h | `--baseline-interval` |

Each job has its own loop. Intervals vary by 20% so replicas drift apart, a job
that filled its batch (`--batch-size`, `--risk-batch-size`) runs again at once,
and a failing job backs off up to `--max-backoff` (30s). Run `worker --help` for
every flag.

- **Stop:** on SIGTERM or SIGINT, running jobs get `--shutdown-timeout` (20s) to
  finish. After that they are abandoned, their open transactions roll back, and
  the exit code is still 0.
- **Database outages:** the worker stays up, keeps trying, and resumes by itself.
  It also starts while the database is unreachable.
- **Schema:** jobs run only while the schema is exactly the version of the
  binary. A worker started before the migration waits for it.
- **`--health-addr`:** `/livez` fails when a job has run or been overdue for
  `--stuck-after` (1h). `/readyz` fails when the database is unreachable or the
  schema differs. `/metrics` is in Prometheus text format. The endpoint has no
  authentication; do not expose it outside the cluster.
- **Risk:** pass `--risk-config <file>` to every worker, or `--no-risk`. With
  `--no-risk`, unregister any risk consumer that ran before, or its backlog is
  never pruned.

Jobs take row locks and advisory locks and commit each step on its own, so any
number of workers may run. The tests run two at once over the same backlog, and
kill one in the middle of a transaction.

## What scales and what does not

| Part | Scaling |
| --- | --- |
| Game-server pods | Add pods. The engine keeps no state in a pod that another needs |
| Workers | Add replicas. Two are for availability |
| PgBouncer | Add replicas, within the connection budget below |
| PostgreSQL primary | One. Give it a bigger machine; adding pods adds no write capacity |

Writes to the same account, item or listing are serialized by row locks, however
many pods you run. The library does not send reads to replicas. Measure your own
workload before relying on any throughput.

## Connection sizing

With PgBouncer in transaction mode, `P` game-server pods at the largest scale
including rollout surge, a pool of `C` per pod (`PgConfig.max_connections`,
default 32), `W` workers of 10 connections, `B` PgBouncer replicas including
surge and `D` server connections each (`default_pool_size`):

- clients: `P x C + W x 10 <= max_client_conn`. A Service does not balance
  connections evenly, so keep this true for one replica.
- server: `B x D + reserve <= max_connections`, where the reserve covers the
  migration Job, operators, monitoring and `superuser_reserved_connections`.

Example: 35 pods with pools of 20 and 3 workers need 730 client connections,
below 1000. Two PgBouncer replicas plus one surging, at 20 each, use 60 server
connections; with a reserve of 15 that fits `max_connections = 100`.

Without PgBouncer: `P x C + W x 10 + reserve <= max_connections`.

A transaction waiting for a server connection waits in PgBouncer, but the pod gives up with
`Busy` after `acquire_timeout_ms`, well before `query_wait_timeout` (120s). So does a pod
whose own pool is exhausted.

## Installing and rolling out

1. Build [`deploy/Dockerfile`](../deploy/Dockerfile) from the repository root,
   push the image, and name it in `kustomization.yaml`. Nothing publishes it.
2. Set the PostgreSQL host in `pgbouncer.ini` and its address range in
   `network-policy.yaml`.
3. Create the namespace and the Secret (see `secret.example.yaml`).
4. Migrate and wait, then apply the rest:

```sh
kubectl -n trademaster delete job trademaster-migrate --ignore-not-found
kubectl kustomize deploy/kubernetes \
  | kubectl apply -f - -l app.kubernetes.io/component=migration
kubectl -n trademaster wait --for=condition=complete job/trademaster-migrate --timeout=30m
kubectl apply -k deploy/kubernetes
```

5. Roll out your game servers last. Label their pods
   `trademaster.io/database-client: "true"` and point them at
   `trademaster-pgbouncer.trademaster.svc:5432`.

**Upgrading from 1.0.0:** old and new processes must not overlap. Scale the old
game servers and risk workers to zero first and follow
[Upgrading from 1.0.0](../README.md#upgrading-from-100). The migrated database
refuses writes from 1.0.0.

**Later releases:** nothing tests two releases against one schema. Unless the
release notes say they may overlap, stop the old game servers before migrating.
After a migration, an old worker stops running jobs, and an old process that
calls `migrate()` fails.

## Failover and what clients must do

Keep one DNS name pointing at the current primary. The pools open new
connections by themselves; a failover through PgBouncer has not been tested
here. While the database restarts or fails over, calls fail:

- `Busy` (`is_retryable()`): no connection, a lock or statement timeout.
- `Internal` with a message starting `database error:`: the connection was
  refused or lost. The outcome of a commit in flight is unknown.

Retry both, with backoff, **with the same idempotency key**: an operation that
did commit returns its stored result instead of running again. A new key can
spend twice. Keys are kept for `idempotency_ttl` (24h).

A failover to an asynchronous replica can lose transactions that were already
acknowledged. Use synchronous replication if that is unacceptable, and leave
`synchronous_commit` and `fsync` on.

## Backups

Use continuous WAL archiving with regular base backups, so you can recover to a
point in time, and rehearse the restore. A restore to an earlier point forgets
later operations: reconcile purchases with your payment provider. Then follow
[After restoring a backup](../README.md#after-restoring-a-backup). Backups
contain the token signing key; protect them like the database.

## Alerts

Every replica reports the same database figures; aggregate with `max`, and job
counters per replica.

| Alert when | Meaning |
| --- | --- |
| no worker is scraped, or `trademaster_database_up == 0` for 2m | Nothing expires or is paid out |
| `trademaster_schema_current == 0` for 10m | Worker and schema versions differ |
| `time() - max by (job) (trademaster_worker_job_last_success_timestamp_seconds)` exceeds several intervals | A job is not succeeding (0 before the first success) |
| `increase(trademaster_worker_job_failures_total[10m])` keeps growing | See the worker's log |
| `max(trademaster_sweep_failures) > 0` for 15m | Rows stuck; see `sweep-failures` |
| `max(trademaster_risk_dead_letters) > 0` | Events not evaluated; see `risk-dead-letters` |
| `max by (consumer) (trademaster_outbox_oldest_pending_age_seconds) > 300` | A consumer is behind, and pruning waits for it |
| `max(trademaster_oldest_write_transaction_age_seconds) > 60` | A forgotten transaction delays all events |

The last figure covers other roles' sessions only if the worker's role has
`pg_read_all_stats`. Also run `verify-invariants` daily, and watch PostgreSQL's
disk, connections, replication lag and backup age, and PgBouncer's waiting
clients.
