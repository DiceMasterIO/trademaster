# Contributing to Trademaster

## Development Requirements

- Rust toolchain (`rust-version = "1.85"`, Edition 2024)
- Docker / Docker Compose (for live PostgreSQL 18 integration, concurrency, and schema-upgrade tests)
- Python 3.9+ (for `trademaster-py` verification)
- Node.js 18+ (for `trademaster-js` verification)

## Engineering Principles

1. **Sans-I/O Core:** Keep `trademaster-domain` free of async runtimes, SQL drivers, and implicit `SystemTime::now()` calls. All time comes from the injected `Clock` trait.
2. **Strict Safety:** `#![forbid(unsafe_code)]` is enforced across all core Rust crates (`trademaster-domain`, `trademaster-pg`, `trademaster-risk`, `trademaster-cli`). FFI macro expansion is isolated strictly inside `trademaster-py` and `trademaster-js`.
3. **Conservation of Mass:** Every currency mutation must form a balanced double-entry posting summing to zero; every item mutation must preserve positive stack quantities and consistent trade/auction/custom locks.
4. **Separate Prod & Test Refactors:** When refactoring production code, keep behavioral/concurrency test assertions unchanged to prove zero functional drift.

## Pre-PR Checklist

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p trademaster-domain
DATABASE_URL="postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster" \
  CI=1 cargo test --workspace
```
