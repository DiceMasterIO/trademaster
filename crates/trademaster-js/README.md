<p align="center">
  <img src="https://raw.githubusercontent.com/DiceMasterIO/trademaster/main/assets/logo.svg" alt="TradeMaster" width="340">
</p>

Native `NAPI-RS` v3 bindings for **TradeMaster** — a headless, server-authoritative game economy, inventory, crafting, auction house, and anti-RMT trading engine backed by Rust and PostgreSQL.

## Quick Start

Both `import` and `require` work.

```ts
import { PgEconomy, TradeMasterError } from 'trademaster';

const econ = await PgEconomy.connect(process.env.DATABASE_URL!, {
  schema: 'ledger',
  lockTimeoutMs: 5000,
});
await econ.migrate();

try {
  await econ.player().transferCurrency('realm', 'alice', 'bob', 'gold', 500n, 'order-1');
} catch (error) {
  if (error instanceof TradeMasterError && error.code === 'InsufficientFunds') {
    console.log(error.details.available);
  } else {
    throw error;
  }
}
```

## Numbers

Arguments accept a safe integer `number` or a 64-bit `bigint`. Fractions, `NaN`, infinities and
unsafe integers are refused with `InvalidInput`. Integers in results are a `number` while safe and
a `bigint` beyond `Number.MAX_SAFE_INTEGER`, so `JSON.stringify` on a result needs a `bigint`
replacer. Object arguments such as item metadata must be plain objects and arrays: dates, maps and
class instances are refused.

A `MemoryEngine` that hits an internal panic refuses further calls, since its state may be
half-written.

## Errors

Every failure is a `TradeMasterError` with `code`, `details` and `retryable`. `Busy` (a lock or
statement timeout, exhausted retries, or a lost database connection) is the only retryable one;
repeat the call with the same idempotency key. Request objects and option objects refuse unknown keys.

Strings with lone surrogates are refused, because they would otherwise be stored as `U+FFFD`
and could merge two accounts or idempotency keys.

`setTemplateRule` replaces a whole rule; `patchTemplateRule` changes only the fields you pass.

## Restricted views

`player()`, `admin()`, `sweeper()`, `debug()` and, on `PgEconomy`, `outbox()` return objects
carrying only that surface's methods. Hand a view to code that should not reach the rest of the
engine.

## Configuration

`PgEconomy.connect(url, options)` and `new MemoryEngine(startTime, options)` take the options
typed as `ConnectOptions` and `MemoryOptions`: caps, timeouts, TTLs, retention periods and payout
holds.

```ts
await PgEconomy.connect(url, {
  maxAuctionDurationSecs: 7 * 86_400,
  auctionPayoutReviewWindowSecs: 0,
  payoutScreening: { minCheaperListings: 3, minPriceRatioBps: 50_000, holdSecs: 86_400 },
});
```

A held sale reports `payout_hold_reasons`. `extendAuctionPayoutHold` lengthens a hold and never
shortens one.

## Background work

```ts
const summary = await econ.sweeper().sweepAll(100);
if (!summary.ok) console.error(summary.trades.failures, summary.auctions.failures);
```

`sweepAll` does not reject when rows fail, so check `ok`. The older `sweepExpired*` and
`sweepDueAuctionPayouts` methods return only a count and hide failing rows.
`detachPartitions` and `archiveExpiredPartitions` likewise report `failures` in their result.
`dropDetachedPartition` and `dropAfterExport` destroy data.

## Outbox

```ts
const outbox = econ.outbox();
for (const { event, cursor } of await outbox.poll('bridge', 100)) {
  await handle(event);
  await outbox.ack('bridge', cursor);
}
```

Delivery is in commit order and at least once: deduplicate on `event.outbox_id`. A registered
consumer holds back pruning until it acknowledges, so `unregister` the ones you retire.

## Search paging

Pass the last row's `current_price`, `expires_at` and `listing_id` as `after`.

## Prepared tokens

Tokens from `prepare*` methods are signed and can be committed once. Pass them back unchanged, and
retry a commit with the same idempotency key.

## Risk context

`RiskEngine.pollOutbox` takes context tags per pair of subject ids:

```ts
await risk.pollOutbox('consumer', 200, [{ subjects: [subjectA, subjectB], tags: { same_guild: true } }]);
```

Pairs not listed get no dampening.
