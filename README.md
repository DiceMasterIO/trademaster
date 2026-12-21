<p align="center">
  <img src="assets/logo.svg" alt="TradeMaster" width="340">
</p>

<p align="center">
  <strong>Every coin accounted for.</strong><br>
  Server-authoritative game economies in Rust, Python, and Node.<br>
  Double-entry ledgers, escrow, crafting, auctions, and anti-RMT, on PostgreSQL.
</p>

<p align="center">
  <a href="https://github.com/DiceMasterIO/trademaster/actions/workflows/ci.yml"><img
    src="https://img.shields.io/github/actions/workflow/status/DiceMasterIO/trademaster/ci.yml?style=flat-square&amp;label=CI"
    alt="CI status"></a>
  <a href="#install"><img
    src="https://img.shields.io/badge/Rust-1.85%2B-C8963E?style=flat-square"
    alt="Built with Rust 1.85 or newer"></a>
  <a href="#python-and-nodejs"><img
    src="https://img.shields.io/badge/bindings-Python%20%C2%B7%20Node.js-444C56?style=flat-square"
    alt="Native Python and Node.js bindings"></a>
  <a href="LICENSE"><img
    src="https://img.shields.io/badge/license-Apache--2.0-1F2328?style=flat-square"
    alt="Apache-2.0 licensed"></a>
</p>

<p align="center">
  Keep ownership, balances, locks, and history in one server-authoritative
  ledger, and leave stats, equipment slots, and UI in your own tables. Run
  P2P trades, multi-stack crafting, and escrow auctions in PostgreSQL with
  canonical row locking, then replay any trade, listing, item, or player
  timeline after the fact. Use it from Rust, Python, Node.js, or the admin CLI.
</p>

<p align="center">
  <a href="#install">Install</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#what-you-get">What you get</a> ·
  <a href="#rules-worth-knowing">Rules</a> ·
  <a href="#anti-rmt-and-risk-engine">Anti-RMT</a> ·
  <a href="#python-and-nodejs">Python and Node</a> ·
  <a href="#admin-cli">CLI</a> ·
  <a href="#development">Development</a>
</p>

---

## Install

Build from a checkout with Rust 1.85+ (Edition 2024) and PostgreSQL 18.
Tagged `v*` releases publish the Rust crates to crates.io, `abi3-py39`
wheels to PyPI, and prebuilt NAPI-RS binaries to npm via
[`.github/workflows/release.yml`](.github/workflows/release.yml); until you cut a
tag, install from source.

To install the admin CLI:

```sh
git clone https://github.com/DiceMasterIO/trademaster.git
cd trademaster
cargo install --path crates/trademaster-cli --locked
```

In a Rust project, point at the crates you need from a local checkout or git
dependency:

```toml
[dependencies]
trademaster-domain = { git = "https://github.com/DiceMasterIO/trademaster" }
trademaster-pg = { git = "https://github.com/DiceMasterIO/trademaster" }
trademaster-risk = { git = "https://github.com/DiceMasterIO/trademaster" }
```

`trademaster-domain` has no async runtime and no SQL driver. Use it on its own
for deterministic tests, simulations, or another storage backend; add
`trademaster-pg` for PostgreSQL execution and `trademaster-risk` for the
asynchronous anti-RMT consumer.

For local Python and Node.js builds from the checkout:

```sh
# Python (3.9+, builds into the active virtualenv)
pip install maturin
maturin develop --manifest-path crates/trademaster-py/Cargo.toml

# Node.js (18+, builds the native NAPI-RS addon in place)
cargo build -p trademaster-js --release
cp target/release/libtrademaster_js.so crates/trademaster-js/trademaster.node
```

On macOS the compiled library is `libtrademaster_js.dylib`; on Windows it is
`trademaster_js.dll`.

## Quick start

The repository ships a PostgreSQL 18 compose file bound to `127.0.0.1:5439`:

```sh
docker compose up -d
export DATABASE_URL="postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster"

trademaster-cli migrate
trademaster-cli verify-invariants
```

Three runnable examples walk through the main flows against that database. Each
creates a temporary schema and drops it before exiting:

```sh
cargo run -p trademaster-pg --example 01_p2p_trade_and_sidecar_hook
cargo run -p trademaster-pg --example 02_crafting_and_auction_house
cargo run -p trademaster-risk --example 03_liveops_risk_and_rollbacks
```

In Rust, player-facing handlers and GM/admin actions sit on separate handles so
a gameplay route cannot reach a privileged mutation by mistake:

```rust,no_run
use chrono::Duration;
use serde_json::json;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, ContainerId, CurrencyBucket, CurrencyId,
    IdempotencyKey, OperatorId, RealmId, SpendPriority, TemplateId,
};
use trademaster_pg::{PgConfig, PgEconomy};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("DATABASE_URL")?;
    let econ = PgEconomy::connect(&url, PgConfig::with_schema("ledger")).await?;
    econ.migrate().await?;

    let realm = RealmId::new("eu-west-1")?;
    let alice = AccountId::new("alice")?;
    let bob = AccountId::new("bob")?;
    let gold = CurrencyId::new("gold")?;
    let bag = ContainerId::new("backpack")?;
    let gm = AdminContext::new(OperatorId::new("gm_seed")?, "initial_grant")?;

    econ.admin()
        .grant_currency(
            &gm, &realm, &bob, None, &gold, CurrencyBucket::Paid, None, 1_000,
            &IdempotencyKey::new("grant_bob_1")?,
        )
        .await?;

    let sword = econ
        .admin()
        .mint_item(
            &gm, &realm, &TemplateId::new("iron_sword")?, &alice, None, &bag,
            1, BindingPolicy::Unbound, json!({ "tier": 3 }),
            &IdempotencyKey::new("mint_sword_1")?,
        )
        .await?;

    let trade = econ
        .player()
        .open_trade(&realm, &alice, None, &bob, None, Duration::minutes(5), &IdempotencyKey::new("tr_open")?)
        .await?;
    econ.player()
        .add_trade_item(&realm, &alice, trade.trade_id, sword.instance_id, &IdempotencyKey::new("tr_item")?)
        .await?;
    let trade = econ
        .player()
        .set_trade_currency(
            &realm, &bob, trade.trade_id, &gold, 400, SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("tr_gold")?,
        )
        .await?;

    econ.player().confirm_trade(&realm, &alice, trade.trade_id, trade.revision, &IdempotencyKey::new("tr_ca")?).await?;
    econ.player().confirm_trade(&realm, &bob, trade.trade_id, trade.revision, &IdempotencyKey::new("tr_cb")?).await?;
    econ.player().commit_trade(&realm, &alice, trade.trade_id, trade.revision, &IdempotencyKey::new("tr_go")?).await?;

    let report = econ.admin().verify_invariants().await?;
    assert!(report.violations.is_empty());
    Ok(())
}
```

If your game tracks its own tables (trade receipts, quest state, durability),
`commit_trade_with_hook` and `craft_with_hook` hand you the open SQL
transaction right after TradeMaster has locked and verified the items, so your
sidecar write commits or rolls back with the trade.

---

## What you get

TradeMaster stays at the transaction, escrow, and audit layer. It knows about
realms, accounts, characters, containers, stacks, locks, and currency buckets;
combat stats, gear slots, and UI belong in your own tables or inside an item's
opaque JSONB `metadata`.

| Area | What it covers |
| --- | --- |
| Currencies and ledger | Checked `i64` minor-unit balances across `paid`, `free`, and `promo_expiring` buckets; configurable spend-priority splitting (`soonest_expiring_first`, `free_before_paid`, `paid_before_free`); striped system sinks to avoid hot-row contention |
| Items and locks | Realm-scoped UUIDv7 instances, binding policies, stack split/merge with `parent_instance_id` lineage, versioned JSONB metadata patches (with automatic stack splitting on partial updates), reference-bound expiring custom locks, and grandfathering-safe template rules |
| P2P trade escrow | Two-party trades carrying a monotonic `revision` counter that resets both confirmations on any offer change, per-player open trade caps, and `FOR UPDATE SKIP LOCKED` expiration sweeps |
| Atomic crafting | Multi-stack ordered input consumption, non-consumed catalyst/tool verification, striped currency fees, pre-committed RNG seeds (so retries never re-roll), Rust in-transaction hooks, and cross-FFI Prepare/Commit |
| Auction house | Escrow bidding with instant outbid refunds, anti-sniping soft close, refundable listing deposits, instant buyouts, striped marketplace tax sinks, delayed payout holds, and a separate CQRS `auction_search_projection` table for browsing |
| Forensic timelines | Append-only `economy_event_log` and `event_entity_refs` partitioned weekly, `entity_activity_bounds` for partition pruning, and out-of-transaction `rejected_attempts`, queried through `debug_trade`, `debug_listing`, `trace_item`, and `debug_player` |
| LiveOps and compliance | Audited 3-mode rollbacks (`dry-run`, `strict`, `compensating` with downstream item tainting), IAP chargeback clawbacks by `provider_tx_id`, realm circuit breakers, account quarantine, and GDPR identity scrubbing in `subject_identities` |

### How the pieces fit

```text
Game servers (Rust · Python · Node.js)       Admin / GM (trademaster-cli)
                  │                                       │
                  ▼                                       ▼
          trademaster-domain (pure rules, Clock trait, checked i64 math)
                                      │
                                      ▼
          trademaster-pg (canonical lock order, retries, weekly partitions)
                                      │
                                      ▼
          outbox_events ──▶ trademaster-risk (trimmed baselines, 7 RMT rules)
```

**Player and admin entry points stay separate.** `econ.player()` enforces
ownership, locks, binding rules, active caps, and circuit breakers.
`econ.admin()` exposes `mint`, `burn`, `force_unlock`, `rollback`, `chargeback`,
`freeze`, `quarantine`, and `anonymize`, and requires an `AdminContext`
(operator ID and reason) on every call, written straight into the audit log.

**Extension without forking the core.** Unique items (`max_stack = 1`) pair
cleanly with studio sidecar tables keyed by `instance_id`; when ownership moves
in a trade or auction, sidecar rows follow the ID automatically. When a stack
splits, both the return value and the `ItemSplit` event carry
`parent_instance_id` so sidecar rows on stackables can be cloned or migrated on
purpose.

## Rules worth knowing

**Multi-row locks always run in one order.** Every transaction that touches more
than one row locks in the same acyclic sequence: `idempotency_keys`,
`trade_sessions`, `auction_listings`, `item_instances`, `currency_accounts`,
then striped system sinks, sorted ascending by primary key. Serialization
failures (`40001`) and deadlocks (`40P01`) are retried automatically with
bounded jittered backoff, and transactions set `SET LOCAL lock_timeout` and
`SET LOCAL statement_timeout` so stalled callers fail fast.

**History is append-only in PostgreSQL, not just by convention.**
`ledger_entries` and `economy_event_log` carry `BEFORE UPDATE OR DELETE`
triggers that reject every mutation. Because immutable rows store only an opaque
`subject_id` UUID, GDPR erasure blanks `external_account_id` in
`subject_identities` without touching the ledger. Retention works by detaching
and dropping whole weekly partitions rather than running `DELETE`.

**Every mutating call takes an idempotency key and hashes its payload.**
Replaying a key with identical arguments returns the stored response. Reusing
the same key with different arguments fails with `IdempotencyConflict` instead
of silently applying or returning the wrong result.

**Business SQL never calls literal `NOW()`.** Every query binds an explicit
timestamp from the `Clock` trait: PostgreSQL's own `SELECT NOW()` at transaction
start in production, or a `VirtualClock` for deterministic time-travel in tests
and the chaos fuzzer.

**PgBouncer transaction pooling works out of the box.** All engine tables live
under a configurable schema (default `ledger`), client prepared-statement
caching is turned off (`statement_cache_capacity(0)`), and nothing depends on
session-level `SET` state.

**Invariant audits run under `REPEATABLE READ`.** Both `verify_invariants` and
periodic balance checkpoints read a single snapshot so concurrent writes to
striped sinks do not produce false-positive imbalances.

**Failed attempts still leave a trace.** When a trade commit fails on a stale
revision or an account is frozen, the rolled-back transaction takes its own
inserts with it; TradeMaster writes the failure outside the rolled-back
transaction into `rejected_attempts` and interleaves it into `debug_trade`,
`debug_listing`, `trace_item`, and `debug_player`.

## Anti-RMT and risk engine

`trademaster-risk` consumes `outbox_events` asynchronously off the hot path. A
slow baseline calculation or graph walk never sits in front of a player's trade
or buyout.

Rather than hardcoding item values, the engine recomputes rolling 10%
trimmed-median baselines per `(realm, template, valuation_bucket, currency)`
from auction sales under a PostgreSQL advisory lock. Callers can attach an
optional `valuation_bucket` (for example `"iron_sword:mythic"`) or
`appraised_value` hint for rolled gear, and pass `context_tags` (`same_guild`,
`friend_days`, `min_account_age_days`) to dampen or amplify scores. On patch
day, `reset_market_baseline` opens a discovery window so stale baselines do not
flood alerts while prices settle.

| Rule | Signal |
| --- | --- |
| `AH_ORDERBOOK_SKIP` | Buyer pays far above at least 3 cheaper active listings in the same `(template_id, valuation_bucket)` |
| `AH_FAST_OUTLIER` | High-confidence overpriced listing bought shortly after posting |
| `P2P_PURE_CURRENCY` | One-sided currency transfer with no items returned above threshold |
| `P2P_VALUE_ASYMMETRY` | Net fair-market-value gap across a P2P trade (fires only when every item has high-confidence pricing) |
| `PAIR_STRUCTURING` | Rolling 24h directional flow `(A -> B)` across P2P and auctions split across 3+ transactions |
| `MULE_FAN_OUT` | One-sided distribution to 8+ unique counterparties in 24h with near-zero inbound value |
| `WASH_CYCLE` | Closed currency/item transfer cycle (`A -> B -> C -> A`) inside a 24h window |

Scores from 25–49 open a `risk_flags` row for GM review; 50–74 emit an outbox
alert and place suspicious auction proceeds on a delayed payout hold; 75+ add
optional automatic account quarantine.

## Python and Node.js

Both bindings ship `MemoryEngine` (synchronous, no Postgres required),
`PgEconomy`, and `RiskEngine`, with full type stubs (`__init__.pyi` and
`index.d.ts`) and typed error mapping across all 25 `EconomyError` variants.

Passing Python or JS closures into an open Rust SQL transaction invites GIL
deadlocks and runtime mismatches, so cross-FFI custom validation uses a
two-step **Prepare / Commit** flow instead. `prepare_*` reads preconditions
without holding database locks and returns a versioned token; your code runs
whatever checks it needs; `commit_prepared_*` opens a fresh transaction and
re-verifies every version, lock, balance, and revision before committing.

```python
import os
import trademaster as tm

econ = tm.PgEconomy.connect(os.environ["DATABASE_URL"], schema="ledger")
econ.migrate()

tok = econ.prepare_auction_buyout("eu-west-1", listing_id, "buyer", "backpack")
# Run any game-side checks here with zero DB locks held.
settled = econ.commit_prepared_auction_buyout(tok, "buyout_key_1")
```

```ts
import { PgEconomy } from 'trademaster';

const econ = await PgEconomy.connect(process.env.DATABASE_URL!, 'ledger');
await econ.migrate();

const tok = await econ.prepareAuctionBuyout('eu-west-1', listingId, 'buyer', 'backpack');
// Run any game-side checks here with zero DB locks held.
const settled = await econ.commitPreparedAuctionBuyout(tok, 'buyout_key_1');
```

## Admin CLI

`trademaster-cli` reads `DATABASE_URL` and `TRADEMASTER_SCHEMA` (default
`ledger`), or accepts `--database-url` and `--schema` on every command.

**Setup, health, and maintenance**

| Command | What it does |
| --- | --- |
| `migrate` | Apply embedded migrations under an advisory lock and pre-create weekly partitions |
| `verify-invariants` | Run conservation-of-mass, escrow, and lock checks under `REPEATABLE READ`; exits non-zero on violations |
| `checkpoint` | Write periodic `REPEATABLE READ` balance checkpoints per `(realm, currency)` |
| `sweep [--batch-size N]` | Expire open trades, listings, custom locks, and payout holds via `FOR UPDATE SKIP LOCKED`, plus singleton maintenance |
| `archive-partitions` | Detach expired weekly partitions, optionally stream verified `.ndjson.gz` archives + SHA-256 manifests, and drop detached tables |

**Forensic queries**

| Command | What it returns |
| --- | --- |
| `debug-trade <realm> <trade_id>` | Chronological replay of offers, revision bumps, confirmations, commit/expiry, and rejected attempts |
| `debug-listing <realm> <listing_id>` | Full auction lifecycle: posting, bids, outbid refunds, soft-close extensions, payout holds, rejections |
| `trace-item <realm> <instance_id>` | Lineage across mint, splits, merges, crafts, metadata edits, locks, trades, and auctions |
| `debug-player <realm> <account_id>` | Unified timeline for an account (or opaque `subject_id` UUID), bounded with `--from` / `--to` |

All four forensic commands support `--cursor` keyset pagination and `--limit`.

**LiveOps and risk triage**

| Command | What it does |
| --- | --- |
| `pause-trading` / `pause-auctions` | Toggle realm-wide trading or auction circuit breakers |
| `quarantine <realm> <account> <bool>` | Block or restore outbound transfers and trades for an account |
| `set-template-rule <realm> <template>` | Update max stack, binding policy, retirement, or emergency freeze |
| `rollback <realm> <tx_id> --mode ...` | Run `dry-run`, `strict`, or `compensating` reversal for a committed transaction |
| `chargeback <realm> <provider_tx_id>` | Claw back an external IAP grant (optionally with `--auto-quarantine`) |
| `anonymize <realm> <account>` | Scrub external PII in `subject_identities` without altering immutable ledger rows |
| `reset-baseline` / `refresh-baselines` | Open a patch-day discovery window or recompute 10% trimmed-median baselines |
| `poll-risk` / `risk-flags` / `resolve-risk-flag` | Advance the outbox risk consumer, list open flags, and record GM triage decisions |

Every privileged command requires `--operator` and `--reason`.

To archive weekly partitions older than 90 days without `DELETE` or vacuum
bloat:

```sh
trademaster-cli archive-partitions \
  --retention-days 90 \
  --output-dir ./archives \
  --drop-after-export
```

`--drop-after-export` requires `--output-dir` and drops a detached table only
after its `.ndjson.gz` file is flushed and passes SHA-256 verification.

## Development

The workspace keeps pure domain rules, PostgreSQL execution, async risk
evaluation, the CLI, and the two language bindings in separate crates:

| Crate | Responsibility |
| --- | --- |
| [`trademaster-domain`](crates/trademaster-domain) | Pure Sans-I/O state machines, `Clock` trait, checked integer math, error taxonomy, in-memory reference engine, and `proptest` chaos fuzzer |
| [`trademaster-pg`](crates/trademaster-pg) | PostgreSQL + SQLx backend, migrations, canonical locking, transient retries, sweepers, forensic queries, and partition archival |
| [`trademaster-risk`](crates/trademaster-risk) | Outbox consumer, rolling trimmed-median baselines, 7 anti-RMT rules, payout holds, and GM flag triage |
| [`trademaster-cli`](crates/trademaster-cli) | Admin, forensic debugging, LiveOps, and archival binary |
| [`trademaster-py`](crates/trademaster-py) | `PyO3` (`abi3-py39`) + `Maturin` Python extension and `.pyi` stubs |
| [`trademaster-js`](crates/trademaster-js) | `NAPI-RS` v3 Node.js / Bun native addon, `index.d.ts`, and 5-target npm staging |

Run the local checks:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p trademaster-domain

# Live PostgreSQL 18 integration, concurrency, upgrade, risk, and CLI suites
docker compose up -d
DATABASE_URL="postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster" \
  CI=1 cargo test --workspace
```

Benchmarks live in `crates/trademaster-domain/benches/domain_bench.rs`
(Criterion micro-benchmarks) and `crates/trademaster-pg/benches/hotspot.rs`
(100 concurrent buyers contending on one auction listing):

```sh
cargo bench -p trademaster-domain
DATABASE_URL="postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster" \
  cargo bench -p trademaster-pg --bench hotspot
```

---

<details>
<summary>Rough edges</summary>

Registry packages (`crates.io`, `PyPI`, `npm`) publish from
[`.github/workflows/release.yml`](.github/workflows/release.yml) when a `v*`
tag is pushed. Until a release is tagged, build from source.

CI and the live concurrency, schema-upgrade, Python, and Node suites run
against PostgreSQL 18 on Linux. Older PostgreSQL versions and live-database
runs on macOS or Windows are not exercised in CI.

The engine stops at ledgers, items, P2P trades, crafting, auctions, rollbacks,
and risk flagging. Escrow mail inboxes, commodity bid/ask order books, NPC
vendors, and a web GM dashboard are outside this repository.

Python and Node callers cannot pass closures inside an open Rust database
transaction. Custom validation runs through `prepare_*` / `commit_prepared_*`,
which rejects cleanly with a concurrency error if the underlying row moved
during the validation window.

`archive-partitions` streams detached weekly partitions to local `.ndjson.gz`
(or `.ndjson`) files with SHA-256 manifests. Shipping those files to object
storage or converting them to Parquet is left to whatever job runner invokes
the CLI.

</details>

---

## License

[Apache-2.0](LICENSE). Free to use, fork, and build on, commercially or
otherwise.

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md)
for local checks, and [SECURITY.md](SECURITY.md) for reporting economy exploits
privately.
