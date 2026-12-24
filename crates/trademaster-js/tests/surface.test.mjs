import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';
import { databaseUrl, packedInstall } from './helpers.mjs';
import { holdLock } from './pg-lock.mjs';

const install = packedInstall();
const { MemoryEngine, PgEconomy, TradeMasterError } = await import(
  pathToFileURL(install.require.resolve('trademaster').replace(/index\.js$/, 'index.mjs'))
);

const fails = (code, details = {}) => (error) => {
  assert.ok(error instanceof TradeMasterError, `not a TradeMasterError: ${error}`);
  assert.equal(error.code, code, error.message);
  assert.equal(error.retryable, code === 'Busy');
  for (const [key, value] of Object.entries(details)) assert.equal(error.details[key], value, key);
  return true;
};

const START = '2026-12-20T12:00:00Z';

const auctionRequest = (realm, instanceId, expiresAt, extra = {}) => ({
  realm_id: realm,
  seller_account_id: 'alice',
  instance_id: instanceId,
  currency_id: 'gold',
  starting_bid: 10,
  min_increment: 1,
  buyout_price: 50,
  listing_deposit: 0,
  deposit_spend_priority: 'soonest_expiring_first',
  tax_bps: 0,
  extend_on_late_bid_secs: 0,
  expires_at: expiresAt,
  ...extra,
});

const cursorOf = ({ current_price, expires_at, listing_id }) => ({ current_price, expires_at, listing_id });

/** A memory engine that holds every payout, with two funded players. */
function memory(options = {}) {
  const eng = new MemoryEngine(START, { auctionPayoutReviewWindowSecs: 3600, ...options });
  eng.admin().grantCurrency('gm', 'seed', 'r', 'alice', 'gold', 500, 'a');
  eng.admin().grantCurrency('gm', 'seed', 'r', 'bob', 'gold', 500, 'b');
  const mint = (key, policy = 'unbound') =>
    eng.admin().mintItem('gm', 'seed', 'r', 'ore', 'alice', 'backpack', 1, key, policy);
  const post = (key, extra) =>
    eng.player().createAuction(auctionRequest('r', mint(`m-${key}`).instance_id, '2026-12-20T13:00:00Z', extra), key);
  return { eng, mint, post };
}

test('memory: bindItem, search cursor, held payout extension and idempotency pruning', () => {
  const { eng, mint, post } = memory();
  const item = mint('boe', 'bind_on_equip');
  const bound = eng.player().bindItem('r', 'alice', item.instance_id, 'hero', 'bind');
  assert.equal(bound.binding_policy, 'character_bound');
  assert.equal(bound.character_id, 'hero');
  assert.throws(() => eng.player().bindItem('r', 'bob', item.instance_id, 'x', 'bind2'), fails('UnauthorizedOwner'));

  post('p1');
  post('p2');
  const [first] = eng.player().searchAuctions({ realm_id: 'r', limit: 1 });
  const [second] = eng.player().searchAuctions({ realm_id: 'r', limit: 1, after: cursorOf(first) });
  assert.notEqual(second.listing_id, first.listing_id);
  assert.equal(eng.player().searchAuctions({ realm_id: 'r', after: cursorOf(second) }).length, 0);

  const sale = eng.player().buyoutAuction('r', first.listing_id, 'bob', 'backpack', 'buy');
  assert.equal(sale.payout_held, true);
  assert.deepEqual(sale.payout_hold_reasons, ['review_window']);
  const later = '2026-12-22T00:00:00Z';
  const extend = (until) => eng.admin().extendAuctionPayoutHold('gm', 'x', 'r', first.listing_id, until);
  assert.equal(Date.parse(extend(later).payout_hold_until), Date.parse(later));
  assert.equal(Date.parse(extend('2026-12-20T12:30:00Z').payout_hold_until), Date.parse(later));

  assert.equal(eng.sweeper().pruneIdempotencyKeys(), 0);
  eng.advanceTimeSecs(25 * 3600);
  assert.ok(eng.sweeper().pruneIdempotencyKeys() > 0);
});

test('memory: options are applied and strict', () => {
  const { eng, post } = memory({ maxActiveListingsPerAccount: 1, maxTradeTtlSecs: 60, defaultTradeReceiveContainer: 'bank' });
  post('p1');
  assert.throws(() => post('p2'), fails('CapExceeded', { limit: 1 }));
  assert.throws(() => eng.player().openTrade('r', 'alice', 'bob', 61, 'long'), fails('InvalidInput'));
  // A side without a receive container gets the configured one.
  const trade = eng.player().openTrade('r', 'alice', 'bob', 60, 'one-sided', null, null, 'mail');
  assert.equal(trade.initiator.receive_container, 'mail');
  assert.equal(trade.counterparty.receive_container, 'bank');
  for (const options of [
    { maxTradeTTLSecs: 1 },
    { maxTradeTtlSecs: 0 },
    { payoutScreening: { holdSecs: 0 } },
    { payoutScreening: { hold_secs: 5 } },
    { auctionPayoutReviewWindowSecs: -1 },
  ]) {
    assert.throws(() => new MemoryEngine(START, options), fails('InvalidInput'), JSON.stringify(options));
  }
  assert.ok(new MemoryEngine(START, 5, 5, 30));
  assert.ok(new MemoryEngine(START, { maxTradeTtlSecs: undefined }));
});

test('tampered tokens and misspelled request keys are refused', () => {
  const { eng, mint, post } = memory();
  const listing = post('p');
  const item = mint('t');
  const buyout = eng.player().prepareAuctionBuyout('r', listing.listing_id, 'bob', 'backpack');
  const move = eng.player().prepareTransferItem('r', 'alice', item.instance_id, 'bob', 'backpack');
  assert.match(buyout.signature, /^[0-9a-f]{64}$/);
  const before = eng.stateFingerprint();
  for (const call of [
    () => eng.player().commitPreparedAuctionBuyout({ ...buyout, expected_buyout_price: 1 }, 'k1'),
    () => eng.player().commitPreparedTransfer({ ...move, to_account: 'mallory' }, 'k2'),
    () => eng.player().commitPreparedTransfer({ ...move, signature: '00'.repeat(32) }, 'k3'),
  ]) {
    assert.throws(call, fails('InvalidInput', { field: 'token' }));
  }
  const request = auctionRequest('r', item.instance_id, '2026-12-20T13:00:00Z', { buyout_prise: 1 });
  assert.throws(() => eng.player().createAuction(request, 'typo'), fails('InvalidInput', { field: 'request' }));
  assert.throws(() => eng.player().searchAuctions({ realm_id: 'r', limt: 1 }), fails('InvalidInput', { field: 'filter' }));
  assert.equal(eng.stateFingerprint(), before);
  assert.equal(eng.player().commitPreparedTransfer(move, 'ok').account_id, 'bob');
});

/** A migrated engine in its own schema with short lock waits. */
async function postgres(url, options = {}) {
  const schema = `tm_js_${crypto.randomBytes(5).toString('hex')}`;
  const econ = await PgEconomy.connect(url, {
    schema,
    maxConnections: 4,
    lockTimeoutMs: 300,
    maxTransientRetries: 0,
    ...options,
  });
  await econ.migrate();
  await econ.admin().grantCurrency('gm', 'seed', schema, 'alice', 'gold', 500, 'a');
  await econ.admin().grantCurrency('gm', 'seed', schema, 'bob', 'gold', 500, 'b');
  const mint = (key, policy = 'unbound') =>
    econ.admin().mintItem('gm', 'seed', schema, 'ore', 'alice', 'backpack', 1, key, policy);
  const post = async (key) => {
    const { instance_id: id } = await mint(`m-${key}`);
    const expires = new Date(Date.now() + 3_600_000).toISOString();
    return econ.player().createAuction(auctionRequest(schema, id, expires), key);
  };
  return { econ, schema, mint, post };
}

test('postgres: bindItem, search cursor, held payout extension and token tampering', async (t) => {
  const url = databaseUrl(t);
  if (!url) return;
  const { econ, schema, mint, post } = await postgres(url, {
    auctionPayoutReviewWindowSecs: 3600,
    maintenanceStatementTimeoutMs: 60_000,
    maxTradeTtlSecs: 600,
    maxAuctionDurationSecs: 86_400,
    payoutScreening: { enabled: true, minCheaperListings: 3, minPriceRatioBps: 50_000, holdSecs: 60 },
    rejectedAttemptRetentionSecs: 86_400,
    outboxRetentionSecs: 86_400,
    closedEscrowRetentionSecs: 0,
  });

  const item = await mint('boe', 'bind_on_equip');
  const bound = await econ.player().bindItem(schema, 'alice', item.instance_id, 'hero', 'bind');
  assert.equal(bound.binding_policy, 'character_bound');

  await post('p1');
  await post('p2');
  const [first] = await econ.player().searchAuctions({ realm_id: schema, limit: 1 });
  const rest = await econ.player().searchAuctions({ realm_id: schema, after: cursorOf(first) });
  assert.equal(rest.length, 1);
  assert.notEqual(rest[0].listing_id, first.listing_id);

  const token = await econ.player().prepareAuctionBuyout(schema, first.listing_id, 'bob', 'backpack');
  await assert.rejects(
    econ.player().commitPreparedAuctionBuyout({ ...token, expected_buyout_price: 1 }, 'bad'),
    fails('InvalidInput', { field: 'token' }),
  );
  const sale = await econ.player().commitPreparedAuctionBuyout(token, 'buy');
  assert.deepEqual(sale.payout_hold_reasons, ['review_window']);
  const later = new Date(Date.now() + 172_800_000).toISOString();
  const held = await econ.admin().extendAuctionPayoutHold('gm', 'x', schema, first.listing_id, later);
  assert.equal(Date.parse(held.payout_hold_until), Date.parse(later));
  await assert.rejects(
    econ.player().openTrade(schema, 'alice', 'bob', 601, 'long'),
    fails('InvalidInput'),
  );
  await assert.rejects(PgEconomy.connect(url, { payoutScreening: { minPriceRatioBps: 1 } }), fails('InvalidInput'));
});

test('postgres: lock timeouts surface as retryable Busy, in calls and in sweepAll', async (t) => {
  const url = databaseUrl(t);
  if (!url) return;
  const { econ, schema } = await postgres(url);
  const trade = await econ.player().openTrade(schema, 'alice', 'bob', 1, 'open');
  await econ.player().setTradeCurrency(schema, 'alice', trade.trade_id, 'gold', 10, 'offer');
  await sleep(1_500);

  const release = await holdLock(url, `LOCK TABLE "${schema}".currency_accounts IN ACCESS EXCLUSIVE MODE`);
  try {
    await assert.rejects(
      econ.admin().grantCurrency('gm', 'x', schema, 'alice', 'gold', 1, 'busy'),
      fails('Busy'),
    );
    const blocked = await econ.sweeper().sweepAll(10);
    assert.equal(blocked.ok, false);
    assert.equal(blocked.trades.completed, 0);
    const [failure] = blocked.trades.failures;
    assert.equal(failure.entity_id, trade.trade_id);
    assert.equal(failure.error.code, 'Busy');
    assert.equal(failure.error.retryable, true);
    assert.ok(failure.error.message.startsWith('[Busy]'));
    assert.equal(typeof failure.error.details.message, 'string');
    assert.equal(failure.attempts, 1);
  } finally {
    await release();
  }

  const fresh = await postgres(url);
  const summary = await fresh.econ.sweeper().sweepAll();
  assert.equal(summary.ok, true);
  assert.equal(summary.maintenance_error, null);
  assert.deepEqual(summary.maintenance.step_errors, []);
  assert.deepEqual((await fresh.econ.sweeper().maintainSingleton()).step_errors, []);
});

test('postgres: the outbox view delivers in order and acknowledges', async (t) => {
  const url = databaseUrl(t);
  if (!url) return;
  const { econ } = await postgres(url);
  const outbox = econ.outbox();
  await outbox.register('bridge');

  // Delivery waits for writers that are still open anywhere on the server.
  let batch = [];
  for (let attempt = 0; batch.length < 2 && attempt < 300; attempt += 1) {
    batch = await outbox.poll('bridge', 10);
    if (batch.length < 2) await sleep(100);
  }
  assert.deepEqual(batch.map((d) => d.event.event_type), ['CurrencyGranted', 'CurrencyGranted']);
  assert.ok(BigInt(batch[0].cursor.tx_xid) < BigInt(batch[1].cursor.tx_xid));

  assert.equal(await outbox.ack('bridge', batch[0].cursor), true);
  assert.equal(await outbox.ack('bridge', batch[0].cursor), false);
  const [next] = await outbox.poll('bridge', 1);
  assert.equal(next.event.outbox_id, batch[1].event.outbox_id);

  await assert.rejects(
    outbox.ack('bridge', { ...next.cursor, tx_xid: 2n ** 63n }),
    fails('InvalidInput', { field: 'cursor' }),
  );
  await assert.rejects(outbox.poll('bridge', -1), fails('InvalidInput', { field: 'limit' }));
  assert.equal(await outbox.unregister('bridge'), true);
  assert.equal(await outbox.unregister('bridge'), false);
  await assert.rejects(outbox.ack('bridge', next.cursor), fails('NotFound'));
});

test('postgres: partitions detach, export, drop and archive; ledger totals re-base', async (t) => {
  const url = databaseUrl(t);
  if (!url) return;
  const { econ, schema } = await postgres(url);
  const sweeper = econ.sweeper();
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'tm-archive-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));

  const report = await sweeper.detachPartitions(7);
  assert.deepEqual(report.failures, []);
  assert.ok(report.detached.length >= 2);
  const detached = await sweeper.listDetachedPartitions();
  assert.deepEqual([...detached].sort(), [...report.detached].sort());

  const [name] = detached;
  const artifact = await sweeper.exportDetachedPartition(name, dir, false);
  assert.equal(artifact.format, 'ndjson');
  assert.ok(fs.existsSync(artifact.file_path));
  assert.equal(await sweeper.dropDetachedPartition(name), true);
  await assert.rejects(sweeper.dropDetachedPartition('currency_accounts'), fails('InvalidInput'));

  await assert.rejects(
    sweeper.archiveExpiredPartitions({ outputDir: dir, retention_days: 7 }),
    fails('InvalidInput', { field: 'options' }),
  );
  await assert.rejects(
    sweeper.archiveExpiredPartitions({ outputDir: dir, retentionDays: -1 }),
    fails('InvalidInput', { field: 'retentionDays' }),
  );
  const archived = await sweeper.archiveExpiredPartitions({ outputDir: dir, retentionDays: 7, dropAfterExport: true });
  assert.deepEqual(archived.failures, []);
  assert.equal(archived.dropped.length, detached.length - 1);
  assert.deepEqual(await sweeper.listDetachedPartitions(), []);

  const dryRun = await econ.admin().rebaseLedgerTotals('dba', 'check', schema, false);
  assert.equal(dryRun.executed, false);
  assert.equal(dryRun.accounts_adjusted, 0);
  // Nothing needs adjusting, so even `execute: true` changes nothing.
  assert.equal((await econ.admin().rebaseLedgerTotals('dba', 'repair', schema, true)).executed, false);
  assert.deepEqual((await econ.admin().verifyInvariants()).violations, []);
});
