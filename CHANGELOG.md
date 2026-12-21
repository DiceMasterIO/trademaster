# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
