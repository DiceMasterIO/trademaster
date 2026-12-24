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
    src="https://img.shields.io/badge/Rust-1.89%2B-C8963E?style=flat-square"
    alt="Built with Rust 1.89 or newer"></a>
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
  <a href="#operations">Operations</a> ·
  <a href="#security">Security</a> ·
  <a href="#development">Development</a>
</p>

---

## Install

You need Rust 1.89+ (Edition 2024) and PostgreSQL 15 to 18. Tagged `v*`
releases are built to publish crates, wheels and npm packages through
[`.github/workflows/release.yml`](.github/workflows/release.yml). The
instructions here build from a checkout.

To install the admin CLI:

```sh
git clone https://github.com/DiceMasterIO/trademaster.git
cd trademaster
cargo install --path crates/trademaster-cli --locked
```

In a Rust project, depend on the crates you need:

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

For Python (3.9+) and Node.js (18+), build from the checkout:

```sh
# Python, into a new virtualenv
python3 -m venv .venv && . .venv/bin/activate
pip install maturin
maturin develop --manifest-path crates/trademaster-py/Cargo.toml

# Node.js: build the addon in place, then install the package into your project
cargo build -p trademaster-js --release
cp target/release/libtrademaster_js.so crates/trademaster-js/trademaster.node
npm install --omit=optional /path/to/trademaster/crates/trademaster-js
```

On macOS the compiled library is `libtrademaster_js.dylib`; on Windows it is
`trademaster_js.dll`. Run `npm install` in your project directory.

## Quick start

The repository ships a PostgreSQL 18 compose file bound to `127.0.0.1:5439`:

```sh
docker compose up -d
export DATABASE_URL="postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster"

trademaster-cli migrate
trademaster-cli verify-invariants
```

The compose file starts PostgreSQL 18; set `POSTGRES_VERSION=15` for another
version. Three runnable examples walk through the main flows against that database. Each
creates a temporary schema and drops it before exiting:

```sh
cargo run -p trademaster-pg --example 01_p2p_trade_and_sidecar_hook
cargo run -p trademaster-pg --example 02_crafting_and_auction_house
cargo run -p trademaster-risk --example 03_liveops_risk_and_rollbacks
```

### Rust

Player-facing handlers and GM/admin actions sit on separate handles so a
gameplay route cannot reach a privileged mutation by mistake. The program also
needs `tokio`, `chrono` and `serde_json`:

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
sidecar write commits or rolls back with the trade. A hook can run again when
PostgreSQL reports a deadlock or serialization failure and the transaction is
repeated, so do everything through that connection: effects outside the
transaction, such as network calls, may happen twice or for a trade that never
commits.

### Python

```python
import os
from datetime import datetime, timedelta, timezone

import trademaster as tm

econ = tm.PgEconomy.connect(os.environ["DATABASE_URL"], schema="ledger")
econ.migrate()

realm = "eu-west-1"
econ.grant_currency("gm_seed", "initial_grant", realm, "bob", "gold", 1_000,
                    "py_grant_bob", bucket="paid")
sword = econ.mint_item("gm_seed", "initial_grant", realm, "iron_sword", "alice",
                       "backpack", 1, "py_mint_sword", metadata={"tier": 3})

# Alice and Bob trade the sword for 400 gold.
trade = econ.open_trade(realm, "alice", "bob", 300, "py_open")
econ.add_trade_item(realm, "alice", trade["trade_id"], sword["instance_id"], "py_item")
trade = econ.set_trade_currency(realm, "bob", trade["trade_id"], "gold", 400, "py_gold")
for player, key in (("alice", "py_confirm_a"), ("bob", "py_confirm_b")):
    econ.confirm_trade(realm, player, trade["trade_id"], trade["revision"], key)
econ.commit_trade(realm, "alice", trade["trade_id"], trade["revision"], "py_commit")

# Bob lists it and Alice buys it out in two steps (prepare, then commit).
listing = econ.create_auction(
    {
        "realm_id": realm,
        "seller_account_id": "bob",
        "instance_id": sword["instance_id"],
        "currency_id": "gold",
        "starting_bid": 100,
        "min_increment": 10,
        "buyout_price": 250,
        "listing_deposit": 10,
        "deposit_spend_priority": "soonest_expiring_first",
        "tax_bps": 500,
        "extend_on_late_bid_secs": 300,
        "expires_at": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
    },
    "py_list",
)
token = econ.prepare_auction_buyout(realm, listing["listing_id"], "alice", "backpack")
# Run game-side checks here; no database locks are held.
econ.commit_prepared_auction_buyout(token, "py_buyout")

assert econ.verify_invariants()["violations"] == []
print("gold:", econ.spendable_balance(realm, "alice", "gold"),
      econ.spendable_balance(realm, "bob", "gold"))
```

### Node.js (ESM)

```js
import { PgEconomy } from 'trademaster';

const econ = await PgEconomy.connect(process.env.DATABASE_URL, { schema: 'ledger' });
await econ.migrate();

const realm = 'eu-west-2';
await econ.grantCurrency('gm_seed', 'initial_grant', realm, 'bob', 'gold', 1_000,
  'js_grant_bob', 'paid');
const sword = await econ.mintItem('gm_seed', 'initial_grant', realm, 'iron_sword', 'alice',
  'backpack', 1, 'js_mint_sword', 'unbound', { tier: 3 });

// Alice and Bob trade the sword for 400 gold.
let trade = await econ.openTrade(realm, 'alice', 'bob', 300, 'js_open');
await econ.addTradeItem(realm, 'alice', trade.trade_id, sword.instance_id, 'js_item');
trade = await econ.setTradeCurrency(realm, 'bob', trade.trade_id, 'gold', 400, 'js_gold');
await econ.confirmTrade(realm, 'alice', trade.trade_id, trade.revision, 'js_confirm_a');
await econ.confirmTrade(realm, 'bob', trade.trade_id, trade.revision, 'js_confirm_b');
await econ.commitTrade(realm, 'alice', trade.trade_id, trade.revision, 'js_commit');

// Bob lists it and Alice buys it out in two steps (prepare, then commit).
const listing = await econ.createAuction({
  realm_id: realm,
  seller_account_id: 'bob',
  instance_id: sword.instance_id,
  currency_id: 'gold',
  starting_bid: 100,
  min_increment: 10,
  buyout_price: 250,
  listing_deposit: 10,
  deposit_spend_priority: 'soonest_expiring_first',
  tax_bps: 500,
  extend_on_late_bid_secs: 300,
  expires_at: new Date(Date.now() + 3_600_000).toISOString(),
}, 'js_list');
const token = await econ.prepareAuctionBuyout(realm, listing.listing_id, 'alice', 'backpack');
// Run game-side checks here; no database locks are held.
await econ.commitPreparedAuctionBuyout(token, 'js_buyout');

const report = await econ.verifyInvariants();
if (report.violations.length !== 0) throw new Error('invariant violation');
console.log('gold:', await econ.spendableBalance(realm, 'alice', 'gold'),
  await econ.spendableBalance(realm, 'bob', 'gold'));
```

Run each once per database. A second run stops at the listing with
`IdempotencyConflict`, because a new deadline under the same key is a different
request.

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
| LiveOps and compliance | Audited rollbacks of whole transactions (`dry-run`, `strict`, `compensating`), IAP chargeback clawbacks by `provider_tx_id`, realm circuit breakers, account quarantine, and erasure of a player's external id |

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
template rules, `quarantine`, and `anonymize`. Calls that change data take an
`AdminContext` (operator ID and reason), written into the audit log.

**Extension without forking the core.** Unique items (`max_stack = 1`) pair
cleanly with studio sidecar tables keyed by `instance_id`; when ownership moves
in a trade or auction, sidecar rows follow the ID automatically. When a stack
splits, both the return value and the `ItemSplit` event carry
`parent_instance_id` so sidecar rows on stackables can be cloned or migrated on
purpose.

## Rules worth knowing

**Multi-row locks always run in one order:** `idempotency_keys`,
`trade_sessions`, `auction_listings`, `item_instances`, `currency_accounts`,
then striped system sinks, sorted ascending by primary key. Player identities are
locked after the rows that name them. Serialization
failures (`40001`), deadlocks (`40P01`), and a full lock table (`53200`) are
retried with bounded jittered backoff, and transactions set `lock_timeout` and
`statement_timeout`.

**History is append-only in PostgreSQL.** `ledger_entries` and
`economy_event_log` reject `UPDATE`, `DELETE` and `TRUNCATE`, on the parents and
on every partition. Retention detaches and drops whole weekly partitions.

**Erasure replaces the player's id in live data.** `anonymize_subject` swaps the
external account id for `erased:<subject id>` in identities, items, trades,
auctions, purchases, quarantine, cached responses, and rejected attempts.
Immutable ledger and event rows hold only the opaque subject id. Open trades and
listings still settle. Ids with that prefix are refused as input, and
registering the old id again starts a new, empty account. Stop the player's
traffic first, because a later request registers the id again. Text your game
supplies (item metadata, character ids, idempotency keys, operator reasons) is
not searched. Live rows change in one short transaction; cached responses and
rejected attempts follow in small batches that hold up nobody. If that part is
interrupted, the result says `erasure_pending: true`, the id remains in
`pending_erasures`, and maintenance finishes the job.

**Player mutations and grants, mints, burns, rollbacks and chargebacks take an
idempotency key and hash their payload.** Replaying a key with identical
arguments returns the stored response. Reusing it with different arguments fails
with `IdempotencyConflict`. Admin calls that set a state (pause, quarantine,
template rules, payout holds, force unlock, erasure) take no key.

**Time comes from one place.** PostgreSQL's clock in production, or an injected
`Clock` for tests. Trade and auction operations are judged by the time their row
lock was granted.

**Contention and lost connections are a distinct error.** Lock and statement
timeouts, exhausted retries, an exhausted connection pool, and a database that
restarts, drops the connection, or stops answering return `Busy`
(`EconomyError::is_retryable()`). Repeat the call with the same idempotency key.
When the connection broke at the wrong moment the operation may already have
taken effect; the key makes sure it does so once.

**Consume events with `economy.outbox()`.** `poll(consumer, limit)`
returns events in commit order and `ack(consumer, cursor)` moves the consumer
forward. Reading `outbox_events` by timestamp instead loses events of
transactions that commit late. Delivery is at least once, so deduplicate on
`outbox_id`. It waits for the oldest writing transaction on the whole server,
including other databases; see
[Long transactions delay all events](#long-transactions-delay-all-events).
To forward events to Kafka, RabbitMQ or another broker, see
[docs/events.md](docs/events.md).

**Invariant audits run under `REPEATABLE READ`.** `verify_invariants` compares
every account's balance with its complete ledger history, archived partitions
included, and lists up to 100 violations of each kind (`violation_counts` has
the full numbers). It reads the whole retained ledger, so its run time grows
with it. Balance checkpoints record totals per realm and currency as evidence;
they do not shorten an audit.

**`trace_item` follows a stack through splits, merges, and crafts,** back to what
it was made from and forward to what became of it. The page is marked
`truncated` when the lineage exceeds 1,000 stacks.

**Expiring currency stays expiring, and only the engine can stop its clock.**
Its lifetime stands still in two cases:

- While a payout is held, from the sale until the payout is released or the sale
  is reversed.
- While auctions are paused with the money in a bid or deposit. That includes
  listings that had already ended but were not settled when the pause began; their
  deadline does not move.

If a sale is settled so late that the winning bid has expired, the seller gets the
time the money had left at the deadline, but at least an hour. In all other cases
the clock keeps running: in open bids, deposits and trade offers, and while a late
sweep keeps back a deposit. Bids need currency that outlives the auction by at
least an hour, and being outbid returns it without extra time. Players therefore
cannot renew it by trading it back and forth. A held payout does carry it past its
original date, so choose dates and hold times with that in mind.

**Promotional debt is settled with promotional currency.** A chargeback or
rollback that finds too little in an expiring bucket takes the rest from the
player's other expiring buckets of that currency, soonest expiry first. It uses
those that can still be spent, and those that took over money of the short bucket,
such as when its clock stood still. Only what is missing then becomes debt. Paid and free balances are not
debited, though like any debt it reduces what the player can spend. Expiring
currency the engine refunds repays such a debt first. The report and the postings
name the buckets used.

**Failed attempts still leave a trace.** TradeMaster records rejected operations
such as a stale trade revision or a frozen account in `rejected_attempts`,
outside the rolled-back transaction, and interleaves them into the forensic
timelines.

## What rollback can and cannot reverse

A rollback reverses a whole transaction once, or changes nothing. `dry-run`
writes nothing and lists the reasons that would block it.

| Can reverse | Cannot reverse (`RollbackBlocked`) |
| --- | --- |
| Committed P2P trades | Open, cancelled or expired trades and offers |
| Sold auctions (buyout or settlement) | Posting, bids, cancellations, unsold listings, payout releases |
| Item transfers and container moves, currency transfers | Splits, merges, burns, metadata changes, locks, binding |
| Currency grants, including provider (IAP) grants | Chargebacks, earlier rollbacks |
| Mints, while the minted stack is as it was created | Circuit breakers, quarantine, template rules, erasure |
| Crafts: inputs restored, outputs removed, fee refunded | Crafts recorded before schema 4 |

Transactions whose partitions were archived are refused too, and so are those
moving items whose later events were archived.

- Money goes back to the bucket it came from. If that bucket has expired since,
  `warnings` in the report says so; this never blocks. When the payout of the
  reversed sale is still held, the buyer's expiring currency gets back the time it
  was held.
- `strict` also refuses when an item changed owner in a later transaction, is
  locked or changed, or when a debit would take a player below zero, counting the
  player's other expiring buckets for expiring currency. An item that
  changed owner counts even if it came back, because someone may have paid for it
  in between. A later change that was itself rolled back, returning the item, does
  not count: unwind a chain of transactions newest first.
- `compensating` creates debt instead, and marks items it cannot give back as
  tainted. Read `tainted_items` in the report: those items were not returned.
- Rolling back a provider grant counts as clawing it back. A later chargeback
  fails with `AlreadyClawedBack`, and so does a rollback after a chargeback.
- Reversed transactions are listed in `rolled_back_txs`, and reversed sales have
  `auction_sales_history.rolled_back_at` set. Filter on both in your analytics.

## Anti-RMT and risk engine

`trademaster-risk` consumes `outbox_events` asynchronously, off the hot path. It
flags and, for some flags, mitigates after the fact: it does not block the trade
or purchase that raised the flag.

**Prices.** `refresh_baselines` recomputes trimmed-median unit prices per
`(realm, template, valuation_bucket, currency)` from the last 24 hours and 7 days
of auction sales. Rules use only high-confidence prices: at least 15 sales and 8
buyers in 24 hours, or 10 sales and 5 buyers in 7 days. An `appraised_value` on a
sale or in item metadata replaces the baseline. `reset_market_baseline` opens a
discovery window for a template in every bucket and currency, and sales from
before the reset never price it again. Rolled-back sales do not count.

**Rules.** Value thresholds are in minor units and apply to each currency on its
own; amounts in different currencies are never added up.

| Rule | Fires when (defaults) | Score |
| --- | --- | --- |
| `AH_ORDERBOOK_SKIP` | The buyer paid at least 5x (or 20x) the lowest buyout price while at least 3 other sellers asked less | 50 (85) |
| `AH_FAST_OUTLIER` | A listing sold within 600 s for at least 10x the high-confidence price | 40 |
| `P2P_PURE_CURRENCY` | A transfer or trade gives at least 50,000 more than comes back in the same currency, and gets no items and at most a token otherwise | 35 |
| `P2P_VALUE_ASYMMETRY` | A trade in which every item has a price leaves a gap of at least 50,000 | 35 |
| `PAIR_STRUCTURING` | At least 3 payments from A to B in 24 hours, net of what came back at least 50,000. Auction purchases do not count | 45 |
| `MULE_FAN_OUT` | Money given to at least 8 accounts in 24 hours, with at most 15% as much given to the sender. Auction purchases and fair trades do not count | 65 |
| `WASH_CYCLE` | Money returns to its origin (see below) | 55 |

A wash cycle is a loop of 2 to `wash_cycle_max_hops` (5, at most 6) payments in
time order within 24 hours, in one currency, visiting no account twice, each at
least `wash_cycle_min_value` (10,000), with the smallest at least
`wash_cycle_min_value_retained` (0.7) of the largest.

Splitting a payment into auction purchases escapes `PAIR_STRUCTURING`, because
regular customers look the same. Such sales are caught only by the two price
rules, `AH_ORDERBOOK_SKIP` and `AH_FAST_OUTLIER`, when they are overpriced.

A return is a token when it weighs less than `negligible_consideration_ratio`
(0.1) of the payment. An amount's weight is the amount divided by the threshold
of its currency, so the thresholds double as exchange rates. **Give currencies of
different worth their own thresholds**, or a fair exchange of 60,000 silver for
100 gold looks like a gift.

**Configuration.** `RiskConfig` sets the thresholds. `currency_overrides`
replaces the pure-currency, asymmetry, structuring and wash-cycle minimums for
individual currencies; set them for currencies whose minor units differ much in
worth. Unknown keys and unusable values are refused.

The CLI takes the same fields as a JSON file, `--risk-config <file>` or
`TRADEMASTER_RISK_CONFIG`, on `poll-risk`, `retry-risk-dead-letter` and
`refresh-baselines` (where it is only checked: no threshold changes prices).
Fields you leave out keep their default, and without a file the first two say on
stderr that they use the defaults. Give every consumer and retry the same file.

```json
{
  "auto_quarantine_on_critical": false,
  "currency_overrides": {
    "silver": { "p2p_pure_currency_threshold": 5000000, "p2p_value_asymmetry_threshold": 5000000 }
  }
}
```

**Context.** Your code can tag each evaluated pair: `same_guild` with
`friend_days` of 30 or more subtracts 25, `min_account_age_days` of 3 or less adds
25. Rust takes a resolver (`poll_outbox_with_context`), Python a callable or a
mapping of subject pairs, Node.js a list of `{ subjects: [a, b], tags }`.

Each account's totals are added up over its newest 2,000 payments per direction,
and the wash-cycle search is bounded too, so very busy accounts can be judged on
part of their day.

**Mitigation.** A score of 25 or more raises a flag: 25 to 34 `low`, 35 to 49
`medium`, 50 to 74 `high`, 75 or more `critical`. Every flag is stored in
`risk_flags` for review and published as a `RiskFlagCreated` event. Each auction
sale has its own flag. Further findings about the same matter are added to one
flag (`event_count`, evidence, highest score) for 24 hours from its first event,
or until it is dismissed or confirmed. The same matter means: gifts and unfair
trades from one player to another, the chain of payments between two players, one
sender's fan-out, or one loop's members, each per currency. The flag is published
again, as `RiskFlagEscalated`, and returned by the poll when its severity rises, or
when `largest_amount` or `total_amount` in its evidence has grown fivefold since
the last announcement, so that a small bait cannot hide a large transfer. Only a
rise in severity mitigates again. `risk_flag_events` keeps what each event
contributed.

- `high` or `critical` on an auction sale extends the seller's payout hold to
  `delayed_payout_hold_hours` (24) from now. It never shortens a hold. It can
  only act while the payout is still held, which needs `payout_screening` or
  `auction_payout_review_window`; otherwise the seller has been paid already and
  the flag says so.
- `critical` with `auto_quarantine_on_critical` (off by default) also
  quarantines the accounts that acted: the buyer of an auction sale, the giver
  of a gift or unfair trade, the sender of a transfer chain, and the members of a
  wash cycle that passed the money on without getting anything for it. Accounts
  that only received, sold or bought something are named on the flag for you to
  judge: others can give a player money and sell them something to lead a cycle
  through them. The price is that a mule paying out through an auction purchase or
  a trade for an item is flagged but not frozen automatically. Also named is the
  seller of a flagged sale, whose payout is held instead; if `action_taken` says
  `payout_already_settled`, the seller has the money and freezing the account is
  your decision. An existing quarantine keeps its reason.

`action_taken` reports what happened, comma-separated: `none`, `webhook_alert`
(nothing was done beyond the event), `payout_held`, `payout_already_settled`,
`sale_not_found`, `account_quarantined`, `account_already_quarantined`,
`account_erased` or `account_unknown`.

**Delivery.** Each event is evaluated in one transaction together with its
flags, their mitigation, and the consumer's position, so any number of workers
may share a `consumer_id` (at most 123 bytes). An event that cannot be processed
is recorded in `risk_dead_letters` and skipped. One that hits
`statement_timeout` three times is evaluated without `PAIR_STRUCTURING`,
`MULE_FAN_OUT` and `WASH_CYCLE` and recorded there too; if that still fails it is
set aside unevaluated. Watch for dead letters (`count_dead_letters`,
`outbox-consumers`, a warning from `poll-risk`), and retry them with
`retry_dead_letter` or `retry-risk-dead-letter` once the cause is fixed; no flag
is raised twice. Transfers are related to each other for two days, so a late
retry can miss the three rules above.

A poll can end early when the database is busy. Events already evaluated stay
done and the rest are read again, so a short or empty result does not prove that
nothing is waiting. `poll_outbox_fallible` reports this as `interrupted_by`, and
so does `poll-risk`, which prints `{"flags", "evaluated", "interrupted_by"}` and
warns on stderr; poll again. When a Python resolver raises, the poll returns the
flags of the events before and the next call raises.

Polling also deletes dead letters `dead_letter_retention_days` (30) after they
were resolved and flags `resolved_flag_retention_days` (730) after they were
dismissed or confirmed. Unresolved ones are kept. Consumer ids appear in the outbox as
`risk:<consumer_id>`; `economy.outbox().unregister(..)` retires one that is no
longer polled, which would otherwise hold back outbox pruning.

## Python and Node.js

Both bindings ship `MemoryEngine` (synchronous, no Postgres required),
`PgEconomy`, and `RiskEngine`, with type stubs (`__init__.pyi` and
`index.d.ts`). Errors carry the domain error code: Python raises subclasses of
`EconomyError`, Node throws `TradeMasterError`.

Passing Python or JS closures into an open Rust SQL transaction invites GIL
deadlocks and runtime mismatches, so cross-FFI custom validation uses a
two-step **Prepare / Commit** flow instead. `prepare_*` reads preconditions
without holding database locks and returns a signed, versioned token; your code
runs whatever checks it needs; `commit_prepared_*` opens a fresh transaction and
re-verifies every version, lock, balance, and revision before committing. Both
quick starts above do this for an auction buyout.

`player()`, `admin()`, `sweeper()` and `debug()` return views carrying only that
surface's methods.

## Admin CLI

`trademaster-cli` reads `DATABASE_URL` and `TRADEMASTER_SCHEMA` (default
`ledger`), or accepts `--database-url` and `--schema`. Prefer the environment
variable: arguments are visible to other users of the machine. Results go to
stdout (JSON for every query and report), logs and errors to stderr. The exit
code is nonzero when anything failed.

**Setup, health, and maintenance**

| Command | What it does |
| --- | --- |
| `migrate` | Apply missing migrations and pre-create weekly partitions |
| `worker` | Run sweeps, maintenance, risk polling and baseline refreshes until stopped ([Kubernetes guide](docs/kubernetes.md)) |
| `verify-invariants` | Conservation, escrow, and lock checks under `REPEATABLE READ`; exits nonzero on violations |
| `checkpoint` | Record balance checkpoints per `(realm, currency)` |
| `sweep [--batch-size N]` | Expire trades, listings and custom locks, release due payouts, run maintenance |
| `sweep-failures [--limit N]` | Rows that sweeps keep failing to complete, with attempts and next retry |
| `outbox-consumers` | Registered outbox consumers, how far behind each is, and unresolved dead letters of risk consumers |
| `unregister-outbox-consumer <id>` | Remove a consumer that will not return, so events can be pruned |
| `archive-partitions` | Detach expired weekly partitions, optionally export and drop them |
| `rebase-ledger-totals <realm>` | Accept balances whose ledger history was dropped before schema 6 (`--execute` to apply) |

**Forensic queries**

| Command | What it returns |
| --- | --- |
| `debug-trade <realm> <trade_id>` | Offers, revision bumps, confirmations, commit or expiry, rejected attempts |
| `debug-listing <realm> <listing_id>` | Posting, bids, refunds, soft-close extensions, payout holds, rejections |
| `trace-item <realm> <instance_id>` | Lineage across mint, splits, merges, crafts, edits, locks, trades, auctions |
| `debug-player <realm> <account_id>` | Timeline for an account (or `subject_id` UUID), bounded with `--from` / `--to` |

All four support `--cursor` keyset pagination and `--limit` (default 100).

**LiveOps and risk triage**

| Command | What it does |
| --- | --- |
| `pause-trading` / `pause-auctions <realm> <bool>` | Realm-wide circuit breakers |
| `quarantine <realm> <account> <bool>` | Block or restore outbound transfers and trades |
| `set-template-rule <realm> <template>` | Change `--max-stack`, `--binding`, `--retired`, `--frozen`. Only the given ones change; a new rule needs all four |
| `extend-payout-hold <realm> <listing_id> --until <time>` | Hold a seller payout until at least this time |
| `set-payout-hold <realm> <listing_id> --until <time>` | Set the release time exactly, also earlier (a past time releases at the next sweep) |
| `rollback <realm> <tx_id> [--mode M]` | `dry-run` (default), `strict`, or `compensating` |
| `chargeback <realm> <provider_tx_id>` | Claw back an external IAP grant (`--auto-quarantine` optional) |
| `anonymize <realm> <account>` | Erase a player's external id |
| `reset-baseline` / `refresh-baselines` | Open a discovery window, or recompute price baselines |
| `poll-risk` / `risk-flags` / `resolve-risk-flag` | Run the risk consumer (`--risk-config`), list flags, record triage |
| `risk-dead-letters` / `retry-risk-dead-letter <id>` | List events the risk engine could not evaluate, evaluate one again |

Commands that change balances, items, rules, holds, breakers, identities,
consumers or flags require `--operator` and `--reason`; `rollback` asks for them
for dry runs too. `sweep`, `checkpoint`, `migrate`, `refresh-baselines`,
`poll-risk` and detaching partitions do not. Binding an item on equip is a game
server call (`bind_item`), not an admin command.

```sh
trademaster-cli set-template-rule eu-west-1 iron_sword \
  --max-stack 1 --binding unbound --retired false --frozen false \
  --operator ops --reason "initial rule"
trademaster-cli set-template-rule eu-west-1 iron_sword --frozen \
  --operator ops --reason "dupe investigation"
trademaster-cli set-template-rule eu-west-1 iron_sword --frozen false \
  --operator ops --reason "cleared"
trademaster-cli outbox-consumers
trademaster-cli sweep-failures
```

To archive weekly partitions older than 90 days:

```sh
trademaster-cli archive-partitions \
  --retention-days 90 \
  --output-dir ./archives \
  --drop-after-export \
  --operator ops --reason "quarterly archive"
```

`--drop-after-export` drops a detached table only after its `.ndjson.gz` file is
flushed and its SHA-256 verified. The operator and reason are printed with the
result and logged; they are not stored in the database, so keep that output.
Detaching adds each account's ledger sum to `ledger_archived_totals`, so audits
keep working. Archival can be interrupted and run again, never overwrites a
file, and lists what failed in `failures`. An archived week is never created
again.

## Operations

### PgBouncer

`pgbouncer_transaction_pooling` is on by default: statements are sent unnamed,
every read and write runs inside a transaction, and nothing depends on session
state, so PgBouncer in transaction mode works. The CLI always runs in this mode.
On a direct connection, set it to `false` to cache query plans. Keep the schema
in `PgConfig` (or `--schema`), not in `search_path`. Size `max_connections` of
each process so that all processes together fit the pool.
[docs/load-testing.md](docs/load-testing.md) has measurements and how to size it.

### Schedule

`trademaster-cli worker` runs the first three jobs below by itself; see
[Running on Kubernetes](docs/kubernetes.md), which also covers connection sizing,
rollouts, failover and alerts.

| Job | Command or call | Suggested interval |
| --- | --- | --- |
| Expiry, payouts, maintenance | `sweep` / `sweeper().sweep_all(batch)` | every 10 to 60 seconds |
| Risk consumer | `poll-risk` / `poll_outbox_fallible` | every few seconds, again at once after `interrupted_by`; `outbox-consumers` shows the backlog |
| Price baselines | `refresh-baselines` | hourly |
| Balance checkpoint | `checkpoint` | daily |
| Full audit | `verify-invariants` | daily, off peak |
| Archival | `archive-partitions` | weekly |

A sweep completes at most `--batch-size` rows (default 100) of each kind, so
raise it or run more often when a backlog builds up. Several nodes may sweep at
once. Rows that fail are retried after 30 seconds, doubling up to 6 hours, and
never block others. Alert on a nonzero exit and on `sweep-failures`. Maintenance
creates partitions ahead of time and prunes old rows; a write that finds no
partition creates it and logs a warning, which means maintenance is not running.
An outbox consumer that stops acknowledging keeps every later event from being
pruned: watch `outbox-consumers`.

### Long transactions delay all events

Outbox and risk events are delivered only once every transaction that started
writing before them has ended, **anywhere on the PostgreSQL server, in any
database**, not just in TradeMaster's schema. One forgotten `BEGIN; UPDATE ...`,
a long migration, or an unfinished prepared transaction stops webhooks, payout
holds and risk flags until it ends. Nothing is lost, and players notice nothing.
Read-only transactions do not matter. Alert when this returns a row:

```sql
SELECT kind, id, database, owner, now() - since AS open_for, query
FROM (
    SELECT 'session' AS kind, pid::text AS id, datname AS database, usename AS owner,
           xact_start AS since, left(query, 80) AS query
    FROM pg_stat_activity WHERE backend_xid IS NOT NULL
    UNION ALL
    SELECT 'prepared transaction', gid, database, owner, prepared, NULL
    FROM pg_prepared_xacts
) writers
WHERE since < now() - INTERVAL '1 minute'
ORDER BY since;
```

The monitoring role needs `pg_read_all_stats` to see other users' sessions.
`SELECT pg_terminate_backend(<pid>)` ends a session, and
`ROLLBACK PREPARED '<gid>'` a prepared transaction. TradeMaster ends its own
idle transactions; setting `idle_in_transaction_session_timeout` on the server
does the same for other programs. `outbox-consumers` shows the resulting backlog.

### Upgrading from 1.0.0

1. Read the breaking changes in [CHANGELOG.md](CHANGELOG.md). Back up the database.
2. **Stop every process running the old version, risk workers included.** Old
   processes do not know the new schema. Once the first step has committed, the
   database refuses their writes and restarts with `this process runs an older
   release`, so one you overlooked fails instead of doing damage. An old risk
   worker would restart from the beginning of the outbox.
3. Run `trademaster-cli migrate` (or `migrate()` on the new release). Writes are
   blocked while it runs: the first step locks the ledger, event log, escrow and
   outbox until it commits, and the later steps scan the event log and lock
   market tables. Time it on a copy of production first. If a lock is not granted
   within `lock_timeout_ms` that step rolls back and returns `Busy`; run it again.
   The last step moves risk consumers to the outbox, keeping their positions; it
   reads the recent outbox, which takes most of its time.
4. Read the log. Act on each of these:
   - `wallets had ambiguous keys and may mix two owners' funds`: inspect
     `currency_account_key_aliases WHERE possibly_shared`.
   - `transactions were rolled back more than once by an older release`: compare
     the `RollbackExecuted` events that share a `target_tx_id`.
   - `provider grants were both rolled back and charged back`: the player was
     debited twice; join `iap_currency_grants` with `rolled_back_txs` on `tx_id`.
   - `account ids in live tables have no identity`: see step 5.
   - `account ids starting with "erased:" are reserved` (error): rename those
     accounts, then migrate again.
   - `money or items are held under account ids that begin or end with whitespace`
     (error, before anything was changed): this release refuses such ids. On the
     old release, let open trades and auctions of these accounts end. Then rename
     each account to an id nobody else has, within its realm, in all four places:
     `subject_identities.external_account_id`, `item_instances.account_id`,
     `quarantined_accounts.account_id`, and `iap_currency_grants.account_id`. The
     wallet follows. Leaving out the third would unfreeze a frozen player. Then
     migrate again.
   - `held under a realm, character, currency, or purchase id that begins or ends
     with whitespace`: only software that skipped the checks of 1.0.0 could store
     these. They stay in the books, but no call can reach them. Grant the owners
     the same again under a clean id if they are to have it.
5. **Run erasure again** (`anonymize`) for every player erased before the
   upgrade, and before any worker, sweep, or server starts: a sweep would
   register the old id again. Earlier releases left their ids in items, trades,
   and listings.
6. Run `verify-invariants`. Accounts in ledger partitions that were detached and
   dropped before the upgrade fail as `account_ledger_mismatch`; see below.
7. Start the new processes.

Upgrading to schema 4 indexes the ledger and event log by `tx_id`, one weekly
partition at a time. Writes to the current week wait while it is indexed, for at
most `lock_timeout_ms`; if that is too short the partition is skipped and
`migrate()` or maintenance tries again. To avoid the wait, first run
`CREATE INDEX CONCURRENTLY <partition>_tx_id_idx ON <schema>.<partition> (tx_id)`
for the current partition of both tables.

`migrate()` is otherwise safe on every start: it applies only missing
migrations, locks no user table when there is nothing to do, and refuses a
database migrated by a newer release.

### Re-basing dropped partitions

Partitions dropped before schema 6 left no totals behind. Compare the audit's
differences with your archive files if you have them, review the plan, then
apply it:

```sh
trademaster-cli rebase-ledger-totals eu-west-1 --operator ops --reason "dropped history"
trademaster-cli rebase-ledger-totals eu-west-1 --operator ops --reason "dropped history" --execute
```

This accepts today's balances of accounts older than the known history and
records every adjustment in `ledger_rebases`. It refuses when the differences of
a currency do not add up to zero.

### After restoring a backup

Run `sweep` once (it creates missing partitions and runs maintenance), then
`verify-invariants`, before admitting players. Restoring into a new PostgreSQL
server redelivers outbox events from the oldest retained one, so consumers must
deduplicate. The engine notices the new server by its system identifier, or by
catalog details where `pg_control_system()` is not permitted; an upgrade with
`pg_upgrade` counts as a new server too. Restored data contains the token signing key in `engine_secrets`;
treat backups as secrets.

## Security

- **Server side only.** The library trusts the account ids it is given. Your
  server authenticates the player and passes that player's id; never expose the
  engine, the database, or the CLI to game clients.
- **Player and admin views** (`player()`, `admin()`) limit what a piece of code
  can call. They are not a security boundary against code in the same process.
  `player()` checks that the acting account owns what it changes; `admin()` does
  not.
- **Prepared tokens** are signed with HMAC-SHA256 using a random key that
  migration stores in `engine_secrets`, expire after 30 seconds, and can be
  committed once; repeating that commit needs its idempotency key. A signature
  proves the token is unchanged, not who sent it. Anyone who can read
  `engine_secrets` can forge tokens.
- **Database role.** Give application processes a role limited to the schema.
  Whoever owns the schema can bypass the append-only triggers.
- **Secrets.** The CLI masks database passwords and every URL query value. Percent-encode `/`,
  `?`, `#` and `@` in them.

## Limits and defaults

| Setting | Default | Limit |
| --- | --- | --- |
| Open trades per character | 1 | at least 1 |
| Active listings per account | 20 | at least 1 |
| Trade lifetime (`max_trade_ttl`) | 24 hours | configurable |
| Auction duration (`max_auction_duration`) | 30 days | configurable |
| Soft-close extension | per listing | 24 hours |
| Payout screening | held 24 hours when at least 3 other sellers ask less and the price is 5x the lowest | `payout_screening` |
| Payout review window | off | `auction_payout_review_window` |
| Prepared token lifetime | 30 seconds | `prepared_token_ttl` |
| Idempotency responses | 24 hours | `idempotency_ttl` |
| Rejected attempts | 30 days | `rejected_attempt_retention` |
| Outbox events | 14 days, never past a registered consumer | `outbox_retention` |
| Empty escrow accounts | 7 days | `closed_escrow_retention` |
| Lock / statement / maintenance timeout | 5 s / 15 s / 30 min | configurable |
| Transient retries | 6, 15 ms base backoff | configurable |
| Pool size | 32 (Rust), 16 (Python) | `max_connections`, `min_connections` |
| Wait for a pooled connection | 10 s | `acquire_timeout_ms` |
| Player operation, retries and hooks included | 20 s | `player_operation_timeout_ms` |
| Pause between two statements of a transaction | 15 s | `idle_in_transaction_timeout_ms` |
| Unused / total life of a pooled connection | 10 min / 30 min | `idle_connection_timeout_ms`, `max_connection_lifetime_ms` |
| Auction search page | 50 | 200 |
| Outbox poll | caller's `limit` | 1,000 |
| Metadata nesting | | 64 levels |
| Listed violations per kind | | 100 |
| Lineage trace | | 1,000 stacks |

The table gives the Rust `PgConfig` names. The Python and Node connect options
cover all of them except the injectable clock.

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
| [`trademaster-loadtest`](crates/trademaster-loadtest) | Load and crash test with several processes, see [docs/load-testing.md](docs/load-testing.md); not published |
| [`trademaster-demo`](crates/trademaster-demo) | Interactive demo and film with simulated players, attacks and crashes (`demo/run.sh`), see [docs/demo.md](docs/demo.md); not published |
| [`trademaster-js`](crates/trademaster-js) | `NAPI-RS` v3 Node.js / Bun native addon, `index.d.ts`, and 5-target npm staging |

Run the local checks:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p trademaster-domain

# Live PostgreSQL 18 integration, concurrency, upgrade, risk, and CLI suites
docker compose up -d
DATABASE_URL="postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster" \
  CI=1 cargo test --workspace -- --test-threads=8
```

The test-thread limit keeps parallel schema drops within PostgreSQL's default
`max_locks_per_transaction`.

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
The tag needs a matching, finished `CHANGELOG.md` section. On npm,
prereleases are published under `next` and backports of an older major under
`v<major>-latest`, so `latest` never moves backwards. The steps are in
[CONTRIBUTING.md](CONTRIBUTING.md#releasing).

CI runs the database suites on PostgreSQL 15 and 18 on Linux. Live-database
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
