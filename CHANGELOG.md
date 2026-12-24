# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

Contains breaking changes, so it is meant to be released as 2.0.0.

### Breaking

Upgrading needs every old process stopped first; see "Upgrading from 1.0.0" in the README.

Database and behaviour:
- Ids that begin or end with whitespace are refused. They were trimmed, which made one owner of two different ids. Ids that 1.0.0 stored that way, which it did for requests given as JSON, are read without the whitespace, as before. The upgrade stops before it changes anything if money or items are held under such an account, and reports what is held under such a realm, character, currency, or purchase id.
- The schema moves from version 2 to 7. Older binaries must not run against it, and writes are blocked while it migrates. Stop risk workers too: an old one would restart from the beginning of the outbox.
- Currency account keys escape `%`, `:` and a character named `_`. Read old ledger keys through `currency_account_key_aliases`.
- `rollback_tx` refuses, in every executing mode, transactions it cannot reverse completely: bids, trade deposits, listings, splits, burns, crafts recorded before schema 4, transactions with archived records, and others. Before, it negated their ledger rows or reported success without effect. `Strict` also refuses a debit below zero on accounts that already allow debt.
- Pausing auctions also stops settlement and payout release, and resuming extends live listings by the length of the pause. Pausing trading also stops transfers between accounts.
- Trades live at most 24 hours (`max_trade_ttl`), auctions at most 30 days (`max_auction_duration`), and the soft-close window is at most 24 hours. Trades within one account are refused.
- A sale far above what others ask has its payout held for 24 hours (`payout_screening`). Only offers the buyer could have taken instead count: listings with a buyout price no bid has reached, once per seller, without those of the buyer and the seller. Changing the hold of a payout that was already paid out is an error.
- A buyout below the standing bid is refused. Currency that expires before the deadline cannot fund deposits or trade offers, and bids need currency that outlives the deadline, after any soft-close extension, by at least an hour.
- Refused as `InvalidInput`: NUL characters, metadata nested deeper than 64, an empty custom lock tag, account ids starting with `erased:`, the same catalyst listed twice, and unknown fields in auction and craft requests.
- `trace_item` returns the whole split, merge and craft lineage instead of the events of one stack.

Rust:
- `EconomyError` has a new `Busy` variant (contention was `Internal` before) and `EventType` has `ItemBound` and `LedgerTotalsRebased`; exhaustive matches need updating.
- Public structs gained fields, including `PgConfig`, `MemoryConfig`, `RiskConfig`, prepared tokens (`signature`), `AuctionSearchFilter`, `AuctionSettlementResult`, `CursorPage`, `InvariantReport` and `RollbackReport`; struct literals need updating.
- Prepared tokens are signed and work once. Tokens from 1.0.0, tokens changed after they were issued, and a second commit under another idempotency key are refused.
- The minimum Rust version is 1.89 (was 1.85).
- `trademaster_risk::evaluate_graph_signals` takes a currency and `GraphSignals` instead of sender, receiver and a list of edges. `detect_wash_cycle` takes a `RiskConfig` and `TransferEdge`s and returns `WashCycle`.

Risk engine:
- `RiskFlag::action_taken` states what happened instead of what was intended: `payout_hold` is now `payout_held`, `payout_already_settled` or `sale_not_found`, and `account_quarantine` is now `account_quarantined`, `account_already_quarantined`, `account_erased` or `account_unknown`. `none` and `webhook_alert` remain. A flag can list several, separated by commas.
- `pollOutbox` (Node.js) takes a list of `{ subjects: [a, b], tags }` and `poll_outbox` (Python) a callable or a mapping of subject pairs. One tags object for the whole batch is refused.
- Unknown keys in `RiskConfig` and context tags are refused, an unusable `RiskConfig` fails the poll, and an empty `consumer_id` is `InvalidInput`.
- Thresholds apply to each currency on its own. Amounts in different currencies are never added up, and the `gold` fallback is gone, so existing traffic can be flagged differently.
- `WASH_CYCLE` needs hops in time order, one currency, a minimum value, and at least 70% of the value kept around the loop. Two-party loops are found too.

Node.js:
- Errors are `TradeMasterError` with `code` and `details`.
- Integers are accepted as safe `number` or `bigint`; fractions and unsafe numbers are refused. Results beyond the safe range are `bigint`.
- `setTemplateRule` requires all four rule fields; use `patchTemplateRule` to change some of them. Ill-formed strings (lone surrogates) are refused.

Python:
- The overflow exception is `EconomyOverflowError`; `from trademaster import *` no longer replaces the builtin `OverflowError`.
- Bad durations and cyclic or too deep metadata raise `InvalidInputError`.

CLI:
- `set-template-rule` changes only the options given. It no longer resets the others to `999`, `unbound`, not retired and not frozen. A template without a rule needs all four, and turning a flag off takes `--frozen false`.
- `archive-partitions --drop-after-export` requires `--operator` and `--reason`.
- A database URL with an unencoded `/`, `?` or `#` in its user name or password is refused.
- `sweep` and `archive-partitions` exit nonzero when a row, step or partition failed.
- `poll-risk` prints `{"flags", "evaluated", "interrupted_by"}` instead of a list of flags.

### Added

- `trademaster-cli worker`, a long-running process for sweeps, maintenance, risk polling and baseline refreshes, with health and Prometheus endpoints.
- A container image definition, example Kubernetes manifests and [docs/kubernetes.md](docs/kubernetes.md).
- `PgEconomy::schema_version` and `operational_stats`; `RiskPoll::read`.
- `MemoryAdminOps::patch_template_rule`, `MemoryConfig::validate()`, and Node.js `patchTemplateRule`.
- Schema v3 (`0003_foundation`): escaped currency account keys with an alias table for historic ledger rows, commit-ordered outbox consumption, retention indexes, and `engine_secrets`. Wallets whose old key was ambiguous are listed in `currency_account_key_aliases` (`possibly_shared`).
- `economy.outbox()` consumer API with `register`, `poll`, `ack`, and `unregister`. The database records which server issued the cursors (`outbox_origin`), so a dump restored into another server redelivers events instead of skipping new ones.
- Hooks can run again when a transaction is repeated; this is now documented, and a missing partition is created before the hook runs.
- A lost database connection, a restarting server and a server that stops answering are `Busy` too (were `Internal`, or waited forever). Repeating the call with its idempotency key finds out whether it had taken effect and never applies it twice. Dead pooled connections are replaced without an error, and a short absence of the server is bridged.
- `PgConfig` has `min_connections`, `acquire_timeout_ms` (10 seconds; was 30), `idle_connection_timeout_ms`, `max_connection_lifetime_ms`, `idle_in_transaction_timeout_ms` (15 seconds) and `player_operation_timeout_ms` (20 seconds). The last two also limit commit hooks. Python and Node.js have them as connect options.
- `trademaster-loadtest` and `docs/load-testing.md`.
- `trademaster-demo`, `demo/run.sh` and `docs/demo.md`.
- `EconomyError::Busy` and `EconomyError::is_retryable()` for lock and statement timeouts, exhausted transient retries, and connection pool exhaustion (previously `Internal`). Python: `BusyError`.
- Retention pruning of `rejected_attempts`, `outbox_events`, and empty escrow accounts of closed trades and listings.
- `PgConfig`: `maintenance_statement_timeout_ms`, `max_trade_ttl`, `max_auction_duration`, `auction_payout_review_window`, `payout_screening`, and retention durations.
- Schema v5 (`0005_market`): used prepared tokens, trade engagement, start of an auction pause, search paging indexes, ordered auction escrow legs, and `sweep_failures`.
- `player().bind_item()` binds bind-on-equip items when the host equips them.
- `admin().extend_auction_payout_hold()` only ever lengthens a hold, for automated risk rules.
- `sweeper().sweep_all()` runs every sweep and maintenance step and reports completed rows and failures per step.
- `AuctionSettlementResult::payout_hold_reasons` says why a payout is held.
- `AuctionSearchFilter::after` pages through search results beyond 200 rows.
- Schema v4 (`0004_rollback`): `rolled_back_txs`, `auction_sales_history.rolled_back_at`, and `tx_id` indexes on the ledger and event log. Past rollbacks are backfilled; transactions rolled back twice and grants both rolled back and charged back by older releases are reported as warnings.
- PostgreSQL rollbacks reverse mints and crafts. `ItemCrafted` events carry `consumed_items` and `currency_fees`, `CurrencyGranted` events carry `postings`, item moves carry `before_binding_policy` and `before_version`, and `RollbackExecuted` events carry `removed_items`, `restored_items`, and `rolled_back_listings`.
- Schema v6 (`0006_admin_archival`): `ledger_archived_totals`, `archived_partitions`, `ledger_rebases`. Partitions that are detached but not dropped are totalled during the upgrade.
- `verify_invariants` reconciles every account with its ledger entries (`AccountLedgerMismatch`) and reports `violation_counts` and `possibly_shared_accounts`.
- `AdminOps::rebase_ledger_totals` and `trademaster-cli rebase-ledger-totals` for ledger history dropped before schema v6.
- `SweeperOps::detach_partitions`, `failures` in `PartitionArchiveReport`, and `content_sha256` in archive manifests.
- `CursorPage::truncated`.
- `RollbackReport::warnings` names expired buckets that a rollback returns money to.
- `verify_invariants` checks that everything in escrow has a wallet bucket to go back to (`EscrowLegMismatch`).
- `SubjectIdentity::erasure_pending` and `MaintenanceReport::erasures_completed`. An interrupted erasure is remembered in `pending_erasures` and finished by maintenance.
- The upgraded schema refuses writes and restarts of release 1.0.0 with a clear error. Direct SQL inserts into `idempotency_keys`, `economy_event_log` or `schema_migrations` need `SET LOCAL trademaster.generation = '2'`.
- Schema v7 (`0007_risk_consumer`): `risk_transfer_edges`, `risk_dead_letters`, `market_resets`. Risk consumers keep their position and move to `outbox_consumers` as `risk:<consumer_id>`; stop risk workers before upgrading.
- `RiskConfig::currency_overrides`, `wash_cycle_min_value`, `wash_cycle_max_hops`, `wash_cycle_min_value_retained`, and `RiskConfig::validate()`. Unknown keys are refused.
- `RiskEngine::list_dead_letters()`, `count_dead_letters()` and `retry_dead_letter()` for events the risk engine could not process, also in Python, Node.js and the CLI (`risk-dead-letters`, `retry-risk-dead-letter`). Resolved ones are deleted after `RiskConfig::dead_letter_retention_days` (30).
- `RiskEngine::poll_outbox_fallible()` for context resolvers that can fail.
- `RiskFlag::event_count` and `last_event_at`, the `RiskFlagEscalated` event, and `risk_flag_events`: related events are collected on one flag for 24 hours and announced again when it becomes more severe or its largest or total amount grows fivefold. Dismissed and confirmed flags are deleted after `RiskConfig::resolved_flag_retention_days` (730).
- `RiskConfig::negligible_consideration_ratio` (0.1): a token in return no longer hides a gift or an unfair swap. Amounts in different currencies are compared by their share of each currency's threshold.
- Node.js: named ESM imports, `PgEconomy.connect` options object, and `player()`, `admin()`, `sweeper()` and `debug()` views. Python: the same views and `.code` and `.details` on every error.
- CLI: `--risk-config` (or `TRADEMASTER_RISK_CONFIG`) for `poll-risk`, `retry-risk-dead-letter` and `refresh-baselines`.
- A risk poll cut short by a busy database returns what it completed, so a short result does not mean nothing is waiting. An event that keeps hitting `statement_timeout` is evaluated without the transfer rules and recorded as a dead letter.
- CLI: `extend-payout-hold`, `set-payout-hold`, `outbox-consumers`, `unregister-outbox-consumer` and `sweep-failures`.
- `AdminOps::patch_template_rule`, `extend_auction_payout_hold_as_operator`, `OutboxOps::consumers` and `SweeperOps::failures`.
- PostgreSQL 15 is supported alongside 18.

### Changed
- Operations need far fewer round trips to the database. A currency transfer takes 24 instead of 46 with unnamed statements and 14 instead of 27 with prepared ones.
- Risk workers that share a consumer id step aside instead of queueing for the same event, so more of them no longer slow each other down. Evaluations that raise nothing, and the log of rejected attempts, commit without waiting for the disk (`synchronous_commit = off` for that transaction). After a crash of PostgreSQL such events are evaluated again, and the last moments of `rejected_attempts` can be missing.
- Risk flags and their timeline events carry the time they were raised, not that of the event.
- A critical auction sale quarantines only the buyer automatically, no longer the seller, whose payout is held instead.
- `PAIR_STRUCTURING` no longer counts auction purchases, so structuring disguised as such is caught only by the price rules (`AH_ORDERBOOK_SKIP`, `AH_FAST_OUTLIER`), and only members of a wash cycle that passed the money on without getting anything for it are quarantined automatically. A mule paying out through an auction is flagged but not frozen.
- `MULE_FAN_OUT` counts only money given without matching return, no longer auction purchases. `P2P_PURE_CURRENCY` looks at the difference when both sides give the same currency.
- Automatic quarantine freezes only accounts that acted, not those that merely received money.
- A Python context resolver that raises no longer discards the flags of the events before it.
- Erasure replaces the external id with `erased:<subject id>` in every live table, cached response, and rejected attempt. Account ids with that prefix are refused; the upgrade stops if one exists.
- Rejected attempts keep their details after an erasure; only the erased id in them is replaced.
- `detach_expired_partitions` commits each partition separately and fails only when none could be detached. `trademaster-cli archive-partitions` exits nonzero when a partition failed.
- `verify_invariants` lists at most 100 violations per kind and no longer uses balance checkpoints.
- Strict rollbacks refuse, and compensating ones taint, an item that changed owner in a later transaction even if it came back. Previously it was taken from its owner again. Later changes that were themselves rolled back do not count, so a chain is unwound newest first.
- A transaction is rolled back at most once even by concurrent calls, and a rolled-back provider grant counts as clawed back.
- `migrate()` runs only missing migrations, locks no user table when the schema is current, and refuses a schema newer than the binary.
- `maintain_singleton()` commits partitions and pruning batches separately and reports failures in `step_errors` instead of rolling everything back. `trademaster-cli sweep` exits nonzero when a step failed.
- Trades and auctions are judged and timestamped by the time their row lock was granted, not by the time the transaction began.
- A row a sweeper cannot complete is skipped, logged, and retried after a growing delay (30 seconds to 6 hours) instead of blocking every row behind it. The `sweep_*` methods return the number completed; `trademaster-cli sweep` lists failures, exits nonzero, and all commands log to stderr.
- `commit_prepared_auction_buyout` shares idempotency with `buyout_auction`: a retry with a newly prepared token replays the first result.
- A trade invitation counts toward the counterparty's open-trade cap only once they offer or confirm.

### Fixed
- Risk: transactions that commit late are evaluated, workers sharing a consumer id raise each flag once, and an unreadable event or a detached partition no longer stops a consumer. Flags, mitigations, and the position commit together.
- Risk: an automatic hold no longer shortens an operator's hold, and an automatic quarantine keeps the operator's reason.
- Risk: a consumer upgraded from 1.0.0 does not judge the events it had handled again, also not after the database moves to another server.
- Market resets cover every currency and bucket, prices from before a reset do not come back, items without sales for 7 days lose their price, and rolled-back sales count neither for prices nor for risk rules.
- `verify_invariants` did not notice money moved between accounts without a ledger entry, and misreported escrow of realms or currencies containing `:` or `%`.
- Erased ids survived in items, trades, auctions, quarantine, and cached responses, and the next sweep registered them again. Erasing a short id wiped other players' rejected attempts.
- Archiving large partitions hit the statement timeout; an archived week was recreated empty and overwrote its archive.
- `migrate()` analyzes the tables each migration changed, and outbox polling no longer depends on those statistics to avoid reading the whole outbox.
- Named prepared statements leaked on server connections and collided behind PgBouncer; reads failed under transaction pooling.
- Creating weekly partitions no longer blocks on, or behind, long-running reads. A write that finds no partition creates it and succeeds.
- `TRUNCATE` is rejected on the ledger and event log and on each of their partitions.
- Expiring currency neither becomes permanent nor runs down while the engine keeps it back. A held payout is credited with the time it had left at the sale, and so is the buyer when a sale is reversed while its payout is held. A sale settled after its money expired pays out the time left at the deadline. Resuming auctions extends the currency in bids and deposits, also of listings that had ended but were not settled yet. Being outbid does not extend it.
- A chargeback or rollback of expiring currency first looks for the money in the player's other expiring buckets instead of creating a debt next to it, and refunds of expiring currency repay such a debt. `ChargebackResult::postings` lists the accounts it was taken from.
- A buyout below the standing bid is refused.
- `spendable_balance` subtracts debt, also debt in expired buckets.
- Lowering a trade offer refunds the bucket spent last.
- NUL characters and over-deep metadata are `InvalidInput`; an empty custom lock tag is refused instead of making the item unusable.
- The CLI printed the `DATABASE_URL` password in `--help` and could repeat it, or URL query values such as `?PASSWORD=`, in errors and warnings.
- Statement and lock timeouts outside `1..=2147483647` ms, non-positive TTLs and caps, and a negative market discovery window are refused.
- `trademaster-cli reset-baseline` panicked on an out-of-range `--discovery-hours`.

## [1.0.0] - 2026-12-20

### Added — Multi-Language Production Release (`v1.0`)
- **`crates/trademaster-py`**: Production `PyO3` (`abi3-py39`) + `Maturin` Python native extension exposing `MemoryEngine`, GIL-releasing `PgEconomy`, `RiskEngine`, complete PEP 484 / PEP 561 `.pyi` type stubs, and a 1-to-1 typed Python exception hierarchy covering all 25 `EconomyError` variants.
- **`crates/trademaster-js`**: Production `NAPI-RS` v3 native addon for Node.js & Bun exposing synchronous `MemoryEngine`, native `Promise`-returning `PgEconomy` and `RiskEngine`, full `index.d.ts` TypeScript definitions, and cross-platform `optionalDependencies` packaging.
- **Zero-Vacuum Partition Archival**: SQL `detach_expired_partitions(TIMESTAMPTZ)` function + `SweeperOps::detach_expired_partitions` + `trademaster-cli archive-partitions` for S3/Parquet archival with zero table bloat.
- **Forward Schema-Upgrade Testing**: `run_migrations_up_to` and live PostgreSQL 18 `v1 -> v2` forward upgrade verification preserving live player balances, items, and immutable logs.
- **Runnable Examples & Hotspot Benchmarks**:
  - `crates/trademaster-pg/examples/01_p2p_trade_and_sidecar_hook.rs`
  - `crates/trademaster-pg/examples/02_crafting_and_auction_house.rs`
  - `crates/trademaster-risk/examples/03_liveops_risk_and_rollbacks.rs`
  - Criterion domain benchmarks (`crates/trademaster-domain/benches/domain_bench.rs`) and 100-concurrent-buyer PostgreSQL hotspot benchmark (`crates/trademaster-pg/benches/hotspot.rs`).
- **Release & CI Pipelines**: Multi-language CI (Rust lint/MSRV, domain chaos fuzzer, live PostgreSQL 18 concurrency + upgrade + Risk + CLI + examples, Python clean-venv tests, Node.js addon tests, `rustsec/audit-check`) and tag-triggered `release.yml` publishing to `crates.io`, `PyPI`, and `npm`.

### Added — Phase 2 Economy, LiveOps & Anti-RMT Engine (`v0.5`)
- **Atomic Crafting**: Multi-stack ordered consumption, non-consumed tool/catalyst verification, striped currency fee sinks, deterministic RNG seeds, native Rust in-transaction validation hooks (`craft_with_hook`), and cross-FFI TOCTOU-safe Prepare/Commit (`prepare_craft` / `commit_prepared_craft`).
- **Escrow-Backed Auction House**: Listing creation with refundable anti-spam deposits & per-account active listing caps, competing bids with atomic outbid refunds, anti-sniping soft-close extensions, instant buyouts + Prepare/Commit, striped marketplace tax sinks, delayed payout holds, `FOR UPDATE SKIP LOCKED` expiration & payout sweepers, lock-free CQRS read projection (`auction_search_projection`), and forensic `debug_listing`.
- **LiveOps Rollbacks & IAP Chargebacks**: Audited 3-mode rollbacks (`DryRun`, `Strict`, `Compensating` with downstream taint tagging), external `provider_tx_id` IAP grant tracking, idempotent chargeback clawbacks with optional negative debt & auto-quarantine, and patch-day `reset_market_baseline`.
- **`crates/trademaster-risk`**: Async outbox consumer off the hot path with advisory-locked 10% trimmed-median rolling market baselines, confidence thresholds, context modifiers, all 7 starter RMT/laundering rules (`AH_ORDERBOOK_SKIP`, `AH_FAST_OUTLIER`, `P2P_PURE_CURRENCY`, `P2P_VALUE_ASYMMETRY`, `PAIR_STRUCTURING`, `MULE_FAN_OUT`, `WASH_CYCLE`), automated Delayed Payout Holds & optional auto-quarantine, and GM triage APIs.
- **Expanded CLI & Observability**: Added `debug-listing`, `rollback`, `chargeback`, `reset-baseline`, `refresh-baselines`, `poll-risk`, `risk-flags`, `resolve-risk-flag`, and `archive-partitions` subcommands alongside structured `tracing` spans (`op`, `realm_id`, `correlation_id`, `idempotency_key`, `actor_account_id`, `tx_id`, `retries`, `duration_ms`).

## [0.1.0] - 2026-12-19

### Added — Core Ledger, Debug Logging & P2P Escrow (`v0.1`)
- `trademaster-domain`: Pure Sans-I/O economy domain engine with injected `Clock`, UUIDv7 IDs, typed `EconomyError` taxonomy, currency buckets & spend-priority splitting, live-patch grandfathering, revision-locked P2P trade escrow, TOCTOU-safe prepare/commit tokens, lifecycle event/outbox models, global invariant verification, in-memory reference engine, and deterministic chaos fuzzer.
- `trademaster-pg`: PostgreSQL execution backend with configurable schema namespacing (`ledger.*`), PgBouncer transaction-pooling support, weekly-partitioned immutable ledger & event log tables, entity activity bounds for partition pruning, zero-race request-hashed idempotency, global acyclic lock ordering, transient retry wrapper (`40001`/`40P01`), `FOR UPDATE SKIP LOCKED` sweepers, `pg_try_advisory_lock` maintenance, GDPR `subject_identities`, strict `PlayerOps`/`AdminOps` separation, forensic debug queries, balance checkpoints, and live Postgres concurrency & anti-dupe test suite.
- `trademaster-cli`: Admin CLI binary for migrations, invariant audits, checkpoints, forensic timelines, circuit breakers, account quarantine, GDPR anonymization, and sweeper/maintenance commands.
