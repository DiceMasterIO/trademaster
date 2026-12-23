import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { createRequire } from 'node:module';
import { databaseUrl, delivered, packedInstall, PKG_ROOT } from './helpers.mjs';

const install = packedInstall();
const tm = install.require('trademaster');
const { MemoryEngine, PgEconomy, RiskEngine, TradeMasterError } = tm;

const fails = (code, details = {}) => (error) => {
  assert.ok(error instanceof TradeMasterError, `not a TradeMasterError: ${error}`);
  assert.equal(error.code, code, error.message);
  assert.ok(error.message.startsWith(`[${code}]`), error.message);
  for (const [key, value] of Object.entries(details)) assert.equal(error.details[key], value, key);
  return true;
};

const START = '2026-12-20T12:00:00Z';
const HUGE = 2n ** 60n + 1n;

function engine() {
  const eng = new MemoryEngine(START);
  eng.grantCurrency('gm', 'seed', 'r', 'alice', 'gold', 500, 'g1');
  return eng;
}

const mint = (eng, key, metadata) =>
  eng.mintItem('gm', 'seed', 'r', 'ore', 'alice', 'backpack', 1, key, 'unbound', metadata);

function listing(eng, extra = {}) {
  return eng.createAuction(
    {
      realm_id: 'r',
      seller_account_id: 'alice',
      instance_id: mint(eng, `m${crypto.randomUUID()}`).instance_id,
      currency_id: 'gold',
      starting_bid: 10,
      min_increment: 1,
      listing_deposit: 0,
      deposit_spend_priority: 'soonest_expiring_first',
      tax_bps: 0,
      extend_on_late_bid_secs: 0,
      expires_at: '2026-12-20T13:00:00Z',
      ...extra,
    },
    `post${crypto.randomUUID()}`,
  );
}

test('named imports and require() both load the installed package', () => {
  const script = `
    import { version, MemoryEngine, PgEconomy, RiskEngine, TradeMasterError } from 'trademaster';
    import whole from 'trademaster';
    import { createRequire } from 'node:module';
    const cjs = createRequire(import.meta.url)('trademaster');
    for (const [k, v] of Object.entries({ version, MemoryEngine, PgEconomy, RiskEngine, TradeMasterError })) {
      if (typeof v !== 'function' || cjs[k] !== v || whole[k] !== v) throw new Error(k);
    }
    console.log(version());
  `;
  fs.writeFileSync(path.join(install.dir, 'esm.mjs'), script);
  const out = execFileSync(process.execPath, ['esm.mjs'], { cwd: install.dir, encoding: 'utf8' });
  assert.equal(out.trim(), '1.0.0');
});

test('errors carry the domain code and structured details', () => {
  const eng = engine();
  assert.throws(
    () => eng.transferCurrency('r', 'alice', 'bob', 'gold', 999, 'k'),
    fails('InsufficientFunds', { account_id: 'alice', required: 999, available: 500 }),
  );
  assert.throws(
    () => eng.transferCurrency('r', 'alice', 'bob', 'gold', HUGE, 'k2'),
    fails('InsufficientFunds', { required: HUGE }),
  );
  assert.throws(() => eng.getItem('r', 'not-a-uuid'), fails('InvalidInput'));
  assert.throws(() => eng.getItem(5, 'x'), fails('InvalidInput'));
  assert.throws(() => eng.craft({ realm_id: 'r' }, 'k3'), fails('InvalidInput', { field: 'request' }));
});

test('fractions, NaN, infinities and unsafe integers are refused, never truncated', () => {
  const eng = engine();
  for (const amount of [10.99, NaN, Infinity, -Infinity, 2 ** 53, 2n ** 63n, '10', null]) {
    assert.throws(
      () => eng.grantCurrency('gm', 'x', 'r', 'alice', 'gold', amount, `bad-${String(amount)}`),
      fails('InvalidInput'),
      String(amount),
    );
  }
  assert.throws(
    () => eng.grantCurrency('gm', 'x', 'r', 'alice', 'gold', 10.99, 'frac'),
    fails('InvalidInput', { field: 'amount' }),
  );
  assert.equal(eng.spendableBalance('r', 'alice', 'gold'), 500);

  const trade = eng.openTrade('r', 'alice', 'bob', 300, 't1');
  eng.setTradeCurrency('r', 'alice', trade.trade_id, 'gold', 100, 't2');
  const before = eng.stateFingerprint();
  assert.throws(
    () => eng.setTradeCurrency('r', 'alice', trade.trade_id, 'gold', NaN, 't3'),
    fails('InvalidInput', { field: 'amount' }),
  );
  assert.equal(eng.stateFingerprint(), before);
  assert.throws(() => eng.sweepExpiredTrades(-1), fails('InvalidInput', { field: 'batchSize' }));
  assert.throws(() => eng.splitItem('r', 'alice', crypto.randomUUID(), 1.5, 's'), fails('InvalidInput'));
});

test('balances and amounts beyond 2^53 stay exact', () => {
  const eng = engine();
  eng.grantCurrency('gm', 'x', 'r', 'carol', 'gold', HUGE, 'big');
  assert.equal(eng.spendableBalance('r', 'carol', 'gold'), HUGE);
  eng.grantCurrency('gm', 'x', 'r', 'dave', 'gold', 7n, 'small');
  assert.equal(eng.spendableBalance('r', 'dave', 'gold'), 7);
});

test('metadata numbers are stored exactly or refused', () => {
  const eng = engine();
  const metadata = { big: HUGE, small: 3, ratio: 0.5, list: [-HUGE, null, 'x'] };
  assert.deepEqual(mint(eng, 'ok', metadata).metadata, metadata);
  const bad = [
    { n: 2 ** 60 },
    { n: NaN },
    { n: 2n ** 64n },
    { at: new Date() },
    { m: new Map() },
    { a: new Array(2 ** 32 - 1) },
    { a: [, 1] },
    JSON.parse('{"__proto__": 1}'),
  ];
  const cyclic = {};
  cyclic.self = cyclic;
  bad.push(cyclic);
  for (const [i, value] of bad.entries()) {
    assert.throws(() => mint(eng, `bad${i}`, value), fails('InvalidInput'), `case ${i}`);
  }
});

test('no input aborts the process: durations are checked and panics are caught', () => {
  const huge = 9_000_000_000_000_000;
  assert.throws(() => new MemoryEngine(START, null, null, huge), fails('InvalidInput'));
  const eng = engine();
  assert.throws(() => eng.advanceTimeSecs(huge), fails('InvalidInput', { field: 'seconds' }));
  assert.throws(() => eng.openTrade('r', 'alice', 'bob', huge, 'o'), fails('InvalidInput', { field: 'ttlSecs' }));
  assert.equal(eng.nowIso(), '2026-12-20T12:00:00+00:00');

  // The domain may reject this outright or panic on it; either way Node survives.
  assert.throws(
    () => {
      const lot = listing(eng, { extend_on_late_bid_secs: 1_000_000_000_000_000 });
      eng.grantCurrency('gm', 'x', 'r', 'bob', 'gold', 100, 'bob');
      eng.placeBid('r', lot.listing_id, 'bob', 'backpack', 20, 'bid');
    },
    (error) => error instanceof TradeMasterError && ['Internal', 'InvalidInput'].includes(error.code),
  );
  // A panic may leave state half-written, so that engine is retired; a refusal is not.
  let after = null;
  try {
    eng.nowIso();
  } catch (error) {
    after = error;
  }
  if (after) assert.ok(fails('Internal')(after));
  assert.equal(engine().spendableBalance('r', 'alice', 'gold'), 500);
});

test('searchAuctions works without a limit', () => {
  const eng = engine();
  listing(eng);
  assert.equal(eng.searchAuctions({ realm_id: 'r' }).length, 1);
  assert.equal(eng.searchAuctions({ realm_id: 'r', limit: null }).length, 1);
});

const methodsOf = (prototype) => Object.getOwnPropertyNames(prototype).filter((n) => n !== 'constructor');
const VIEW_NAMES = ['player', 'admin', 'sweeper', 'debug', 'outbox'];
const ROOT_ONLY = ['schema', 'migrate', 'advanceTimeSecs', 'nowIso', 'stateFingerprint'];

async function assertRejectsBadArgument(target, name) {
  await assert.rejects(async () => target[name](Symbol('bad')), fails('InvalidInput'), name);
}

test('every method of every class and view reports TradeMasterError', async (t) => {
  const native = install.require(install.platform);
  const memory = new MemoryEngine(START);
  const engines = [['MemoryEngine', memory]];
  const url = databaseUrl(t);
  if (url) {
    const pg = await PgEconomy.connect(url);
    engines.push(['PgEconomy', pg], ['RiskEngine', new RiskEngine(pg)]);
  }
  for (const [className, instance] of engines) {
    const Public = tm[className];
    const names = methodsOf(Public.prototype);
    for (const name of methodsOf(native[className].prototype)) assert.ok(names.includes(name), name);
    for (const name of names) {
      await assertRejectsBadArgument(instance, name);
      await assert.rejects(async () => Public.prototype[name].call({}), fails('InvalidInput'), name);
    }
    if (className === 'RiskEngine') continue;

    const exposed = new Set();
    for (const view of VIEW_NAMES.filter((v) => names.includes(v))) {
      const surface = instance[view]();
      assert.deepEqual(Object.getOwnPropertyNames(surface), []);
      for (const name of methodsOf(Object.getPrototypeOf(surface))) {
        // The outbox view shortens `outboxPoll` to `poll`.
        const flatName = view === 'outbox' ? `outbox${name[0].toUpperCase()}${name.slice(1)}` : name;
        assert.ok(!exposed.has(flatName), `${flatName} is on two views`);
        exposed.add(flatName);
        await assertRejectsBadArgument(surface, name);
      }
    }
    const flat = names.filter((n) => !VIEW_NAMES.includes(n) && !ROOT_ONLY.includes(n));
    assert.deepEqual([...exposed].sort(), flat.sort(), `${className}: every method needs a view`);
  }
  await assert.rejects(PgEconomy.connect(Symbol('bad')), fails('InvalidInput'));
});

test('views do only their own job', () => {
  const eng = engine();
  const player = eng.player();
  assert.equal(player.spendableBalance('r', 'alice', 'gold'), 500);
  assert.equal(player.grantCurrency, undefined);
  assert.equal(player.admin, undefined);
  assert.ok(Object.isFrozen(player));
  assert.deepEqual(Object.keys(player), []);
  assert.equal(typeof eng.admin().grantCurrency, 'function');
  assert.equal(eng.sweeper().sweepExpiredLocks(), 0);
});

test('type declarations name exactly the runtime methods', () => {
  const dts = fs.readFileSync(path.join(PKG_ROOT, 'index.d.ts'), 'utf8');
  for (const Class of [MemoryEngine, PgEconomy, RiskEngine]) {
    const body = dts.split(`export class ${Class.name} {`)[1].split('\n}\n')[0];
    const declared = [...body.matchAll(/^  (?:static )?(\w+)\(/gm)].map((m) => m[1]).filter((n) => n !== 'constructor');
    const actual = [...methodsOf(Class.prototype), ...(Class === PgEconomy ? ['connect'] : [])];
    assert.deepEqual([...new Set(declared)].sort(), actual.sort(), Class.name);
  }
  const eng = engine();
  for (const [view, alias] of [['player', 'PlayerMethod'], ['admin', 'AdminMethod'], ['sweeper', 'MemorySweeperMethod'], ['debug', 'DebugMethod']]) {
    const union = dts.split(`export type ${alias} =`)[1].split(';')[0];
    const declared = [...union.matchAll(/'(\w+)'/g)].map((m) => m[1]);
    // `MemorySweeperMethod` extends the shared union.
    if (alias === 'MemorySweeperMethod') {
      const base = dts.split('export type SweeperMethod =')[1].split(';')[0];
      declared.push(...[...base.matchAll(/'(\w+)'/g)].map((m) => m[1]));
    }
    assert.deepEqual(declared.sort(), methodsOf(Object.getPrototypeOf(eng[view]())).sort(), alias);
  }
});

const TYPE_SAMPLE = `
import { MemoryEngine, PgEconomy, RiskEngine, TradeMasterError, Amount } from 'trademaster';

export async function sample(url: string): Promise<Amount> {
  const econ = await PgEconomy.connect(url, { schema: 'ledger', lockTimeoutMs: 1000 });
  await PgEconomy.connect(url, 'ledger', 4);
  await new RiskEngine(econ).pollOutbox('c', 10, [{ subjects: ['a', 'b'], tags: { same_guild: true } }]);
  const eng = new MemoryEngine();
  eng.grantCurrency('gm', 'x', 'r', 'a', 'gold', 1n, 'k');
  eng.searchAuctions({ realm_id: 'r' });
  // @ts-expect-error admin methods are not on the player view
  econ.player().grantCurrency;
  // @ts-expect-error unknown connect option
  await PgEconomy.connect(url, { lockTimeout: 1 });
  if (new TradeMasterError().code === 'Busy') return 0;
  return econ.player().spendableBalance('r', 'a', 'gold');
}
`;

test('a TypeScript consumer type-checks against the installed package', (t) => {
  // No download: uses TSC or a `typescript` already resolvable from this package.
  let tsc = process.env.TSC;
  try {
    tsc ||= createRequire(path.join(PKG_ROOT, 'package.json')).resolve('typescript/bin/tsc');
  } catch {
    assert.ok(!process.env.CI, 'TSC must be set in CI so the type check never silently skips');
    return t.skip('typescript not available; set TSC=/path/to/tsc');
  }
  const sample = TYPE_SAMPLE.replace('new TradeMasterError().code', '({} as TradeMasterError).code');
  fs.writeFileSync(path.join(install.dir, 'sample.mts'), sample);
  fs.writeFileSync(path.join(install.dir, 'sample.cts'), sample);
  execFileSync(
    process.execPath,
    [tsc, '--noEmit', '--strict', '--module', 'nodenext', '--target', 'es2022', 'sample.mts', 'sample.cts'],
    { cwd: install.dir, stdio: 'pipe' },
  );
});

test('binding source: numbers go through Num and synchronous methods catch panics', () => {
  const source = fs.readFileSync(path.join(PKG_ROOT, 'src/lib.rs'), 'utf8');
  const exported = [...source.matchAll(/#\[napi(\([^)]*\))?\]\n(?:\s*#\[[^\n]*\n)*\s*pub (async )?fn (\w+)\(([\s\S]*?)\)(?: ->|\s*\{)/g)];
  assert.ok(exported.length > 100);
  for (const [, attrs = '', isAsync, name, params] of exported) {
    assert.doesNotMatch(params, /:\s*(Option<)?(Vec<)?(u|i|f)(8|16|32|64|size)\b/, `${name} takes a raw number`);
    if (!isAsync && name !== 'version') assert.match(attrs, /catch_unwind/, `${name} can unwind into Node`);
  }
});

test('PgEconomy: options, async errors, large amounts and per-pair risk context', async (t) => {
  const url = databaseUrl(t);
  if (!url) return;
  const schema = `tm_js_${crypto.randomBytes(5).toString('hex')}`;

  for (const options of [
    { schema, lockTimeout: 1 },
    { schema, maxConnections: 1.5 },
    { schema, maxConnections: 0 },
    { schema, idempotencyTtlSecs: 9_000_000_000_000_000 },
    { schema, preparedTokenTtlSecs: 0 },
    { schema, minConnections: 33 },
    { schema, acquireTimeoutMs: 0 },
    { schema, playerOperationTimeoutMs: 0 },
  ]) {
    await assert.rejects(PgEconomy.connect(url, options), fails('InvalidInput'), JSON.stringify(options));
  }

  const econ = await PgEconomy.connect(url, {
    schema,
    maxConnections: 4,
    pgbouncerTransactionPooling: false,
    lockTimeoutMs: 2000,
    statementTimeoutMs: 10000,
    maxTransientRetries: 3,
    retryBaseBackoffMs: 5,
    maxOpenTradesPerCharacter: 50,
    maxActiveListingsPerAccount: 1,
    idempotencyTtlSecs: 3600,
    preparedTokenTtlSecs: 60,
    defaultTradeReceiveContainer: 'bank',
    serverNodeId: undefined,
    minConnections: 1,
    acquireTimeoutMs: 5000,
    idleConnectionTimeoutMs: 60000,
    maxConnectionLifetimeMs: 600000,
    idleInTransactionTimeoutMs: 10000,
    playerOperationTimeoutMs: 20000,
  });
  assert.equal(econ.schema(), schema);
  await econ.migrate();

  await econ.grantCurrency('gm', 'x', schema, 'rich', 'gold', HUGE, 'huge');
  assert.equal(await econ.spendableBalance(schema, 'rich', 'gold'), HUGE);

  const post = async (key) => {
    const item = await econ.mintItem('gm', 'x', schema, 'ore', 'rich', 'backpack', 1, `m-${key}`);
    return econ.createAuction(
      {
        realm_id: schema,
        seller_account_id: 'rich',
        instance_id: item.instance_id,
        currency_id: 'gold',
        starting_bid: 10,
        min_increment: 1,
        listing_deposit: 0,
        deposit_spend_priority: 'soonest_expiring_first',
        tax_bps: 0,
        extend_on_late_bid_secs: 0,
        expires_at: new Date(Date.now() + 3_600_000).toISOString(),
      },
      `p-${key}`,
    );
  };
  await post('a');
  await assert.rejects(post('b'), fails('CapExceeded', { limit: 1 }));
  assert.equal((await econ.searchAuctions({ realm_id: schema })).length, 1);

  // Conversion failures of async methods reject; they never throw synchronously.
  const pending = econ.grantCurrency('gm', 'x', schema, 'rich', 'gold', 10.5, 'frac');
  await assert.rejects(pending, fails('InvalidInput', { field: 'amount' }));
  await assert.rejects(econ.openTrade(schema, 'a', 'b', 9_000_000_000_000_000, 'ttl'), fails('InvalidInput'));
  await assert.rejects(econ.detachExpiredPartitions(-1), fails('InvalidInput', { field: 'retentionDays' }));
  await assert.rejects(
    econ.resetMarketBaseline('gm', 'x', schema, ['ore'], 9_000_000_000_000),
    fails('InvalidInput', { field: 'discoveryHours' }),
  );

  assert.throws(() => new RiskEngine(econ, { fast_outlier_ratios: 1 }), fails('InvalidInput'));
  assert.throws(() => new RiskEngine(econ, { delayed_payout_hold_hours: 9_000_000_000_000 }), fails('InvalidInput'));
  assert.throws(() => new RiskEngine({}), fails('InvalidInput'));
  const risk = new RiskEngine(econ, { p2p_pure_currency_threshold: 100 });
  await assert.rejects(risk.pollOutbox('c', 10, { same_guild: true }), fails('InvalidInput'));
  await assert.rejects(
    risk.pollOutbox('c', 10, [{ subjects: ['a', 'b'], tags: { sameGuild: true } }]),
    fails('InvalidInput'),
  );

  const gift = async (from, to) => {
    await econ.grantCurrency('gm', 'x', schema, from, 'gold', 100_000, `g-${from}`);
    let trade = await econ.openTrade(schema, from, to, 300, `o-${from}`);
    trade = await econ.setTradeCurrency(schema, from, trade.trade_id, 'gold', 90_000, `c-${from}`);
    trade = await econ.confirmTrade(schema, from, trade.trade_id, trade.revision, `ca-${from}`);
    trade = await econ.confirmTrade(schema, to, trade.trade_id, trade.revision, `cb-${from}`);
    await econ.commitTrade(schema, from, trade.trade_id, trade.revision, `x-${from}`);
  };
  await gift('friend1', 'friend2');
  await gift('mule', 'buyer');

  const tradeFlags = (flags) => flags.filter((f) => f.realm_id === schema && f.subject_type === 'p2p_trade');
  await delivered(econ, 'TradeCommitted', 2);
  const plain = tradeFlags(await risk.pollOutbox(`${schema}-plain`, 500));
  assert.equal(plain.length, 2);
  const [friends, strangers] = plain;
  const tagged = tradeFlags(
    await risk.pollOutbox(`${schema}-tagged`, 500, [
      { subjects: [...friends.involved_accounts].reverse(), tags: { same_guild: true, friend_days: 400 } },
    ]),
  );
  assert.deepEqual(await risk.listDeadLetters(true, 10), []);
  assert.equal(await risk.countDeadLetters(`${schema}-plain`), 0);
  await assert.rejects(risk.retryDeadLetter('nonsense'), fails('InvalidInput', { field: 'deadLetterId' }));
  await assert.rejects(risk.retryDeadLetter('0190a000-0000-7000-8000-000000000001'), fails('NotFound'));
  const score = (flags, of) => flags.find((f) => f.subject_id === of.subject_id)?.score ?? 0;
  assert.ok(score(tagged, friends) < friends.score, 'the listed pair is dampened');
  assert.equal(score(tagged, strangers), strangers.score, 'other pairs are not');
});
