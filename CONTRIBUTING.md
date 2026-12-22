# Contributing to Trademaster

## Development Requirements

- Rust toolchain (`rust-version = "1.89"`, Edition 2024)
- Docker / Docker Compose (for live PostgreSQL integration, concurrency, and schema-upgrade tests)
- Python 3.9+ (for `trademaster-py` verification)
- Node.js 18+ (for `trademaster-js` verification)

## Supported Platforms

- **PostgreSQL 15 to 18.** CI runs the database suites on 15 and 18. The schema needs PostgreSQL 13 or later (`xid8` / `pg_snapshot`), but 13 and 14 are past upstream end of life and are not supported. Start another version locally with `POSTGRES_VERSION=15 docker compose up -d`.
- **PgBouncer** in transaction mode is tested in CI. To run that test locally, install PgBouncer, run `.github/scripts/start-pgbouncer.sh` against the Compose database, and set `PGBOUNCER_URL` to port 6543.
- **Linux native packages** (Node.js addon and Python wheels) need glibc 2.28 or later. musl is not supported.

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
cargo deny check advisories licenses bans sources
python3 .github/scripts/check_msrv.py
python3 .github/scripts/check_versions.py
.github/scripts/check_cargo_packages.sh
DATABASE_URL="postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster" \
  CI=1 cargo test --workspace -- --test-threads=8
```

## Releasing

1. Set the same version in `Cargo.toml` (`workspace.package` and the internal `workspace.dependencies`), `crates/trademaster-js/package.json` (including `optionalDependencies`) and `crates/trademaster-py/pyproject.toml`.
2. In `CHANGELOG.md`, move everything under `Unreleased` into a new `## [<version>] - <date>` section directly below it, leaving `Unreleased` empty.
3. Merge to `main`, then push a `v<version>` tag on that commit.

The release workflow runs the full CI, refuses a tag that does not match the versions and the newest changelog heading, leaves changes under `Unreleased`, or is not on `main`, and publishes to crates.io, PyPI and npm. If it fails part way, re-run the failed jobs: published versions are skipped.

Every npm publish is rehearsed with `--dry-run` before anything is written to any registry. All npm packages get the same explicit dist-tag:

| Version | npm dist-tag |
| --- | --- |
| Prerelease (`2.1.0-rc.1`) | `next` |
| Stable, not older than the published `latest` | `latest` |
| Stable backport older than `latest` | `v<major>-latest` |

`v<major>-latest` follows the most recently published backport of that major, so publish backports in version order.

The `LICENSE` file in each crate directory is a copy of the root one; `check_cargo_packages.sh` fails if they differ.
