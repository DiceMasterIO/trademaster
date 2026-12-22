import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import test from 'node:test';
import { databaseUrl, packedInstall } from './helpers.mjs';

const install = packedInstall();
const { MemoryEngine, PgEconomy, RiskEngine, TradeMasterError } = install.require('trademaster');

const fails = (code, details = {}) => (error) => {
  assert.ok(error instanceof TradeMasterError, `not a TradeMasterError: ${error}`);
  assert.equal(error.code, code, error.message);
  for (const [key, value] of Object.entries(details)) assert.equal(error.details[key], value, key);
  return true;
};

const START = '2026-12-20T12:00:00Z';
const LONE = ['a\uD800', 'a\uDFFF', '\uDC00\uD800'];

const funded = () => {
  const eng = new MemoryEngine(START);
  eng.grantCurrency('gm', 'seed', 'r', 'alice', 'gold', 500, 'g1');
  return eng;
};

test('ill-formed strings are refused instead of merging ids', () => {
  const eng = funded();
  const before = eng.stateFingerprint();
  const mint = (metadata, key = 'm') =>
    eng.mintItem('gm', 'x', 'r', 'ore', 'alice', 'backpack', 1, key, 'unbound', metadata);
  for (const bad of LONE) {
    for (const call of [
      () => eng.grantCurrency('gm', 'x', 'r', bad, 'gold', 5, 'k'),
      () => eng.grantCurrency('gm', 'x', 'r', 'alice', 'gold', 5, bad),
      () => eng.spendableBalance('r', bad, 'gold'),
      () => eng.admin().grantCurrency('gm', bad, 'r', 'alice', 'gold', 5, 'k'),
      () => eng.player().searchAuctions({ realm_id: bad }),
      () => mint({ x: bad }),
      () => mint({ nested: [{ [bad]: 1 }] }),
      () => new MemoryEngine(bad),
      () => new MemoryEngine(START, { defaultTradeReceiveContainer: bad }),
    ]) {
      assert.throws(call, fails('InvalidInput'), String(call));
    }
  }
  assert.equal(eng.stateFingerprint(), before);
  const paired = 'a\u{1F600}';
  eng.grantCurrency('gm', 'x', 'r', paired, 'gold', 5, paired);
  assert.equal(eng.spendableBalance('r', paired, 'gold'), 5);
});

test('ill-formed connect arguments are refused without echoing the URL', async () => {
  const url = 'postgres://user:sekret@127.0.0.1:1/db';
  for (const call of [
    () => PgEconomy.connect(`${url}\uD800`),
    () => PgEconomy.connect(url, 'a\uD800'),
    () => PgEconomy.connect(url, { serverNodeId: 'a\uD800' }),
  ]) {
    await assert.rejects(call(), (error) => {
      fails('InvalidInput')(error);
      assert.ok(!error.message.includes('sekret'));
      return true;
    });
  }
});

test("an error thrown by a caller's getter neither poisons the engine nor breaks decoding", async () => {
  const eng = funded();
  const throwing = (error) => ({
    get x() {
      throw error;
    },
  });
  const thrown = [
    Object.assign(new Error('zz'), { code: 'GenericFailure' }),
    new Error('tm-error:zzz'),
    null,
  ];
  for (const error of thrown) {
    for (const call of [
      () => eng.mintItem('gm', 'x', 'r', 'ore', 'alice', 'backpack', 1, 'm', 'unbound', throwing(error)),
      () => new MemoryEngine(START, throwing(error)),
      () => eng.player(throwing(error)),
    ]) {
      assert.throws(call, (e) => fails('InvalidInput')(e) && e.cause === error);
    }
    await assert.rejects(PgEconomy.connect('postgres://h/db', throwing(error)), fails('InvalidInput'));
    assert.equal(eng.spendableBalance('r', 'alice', 'gold'), 500);
  }
});

test('setTemplateRule needs every field; patchTemplateRule changes only the given ones', () => {
  const eng = funded();
  const admin = eng.admin();
  assert.throws(() => admin.patchTemplateRule('gm', 'x', 'r', 'sword', null, null, null, true), fails('InvalidInput'));
  admin.setTemplateRule('gm', 'x', 'r', 'sword', 1, 'character_bound', true, false);
  for (const partial of [[], [5], [5, 'unbound'], [5, 'unbound', false], [undefined, null, null, true]]) {
    assert.throws(() => admin.setTemplateRule('gm', 'x', 'r', 'sword', ...partial), fails('InvalidInput'));
  }
  const rule = admin.patchTemplateRule('gm', 'x', 'r', 'sword', undefined, undefined, undefined, true);
  assert.deepEqual(
    [rule.max_stack_size, rule.binding_policy, rule.retired, rule.frozen],
    [1, 'character_bound', true, true],
  );
  assert.throws(() => admin.patchTemplateRule('gm', 'x', 'r', 'sword'), fails('InvalidInput', { field: 'patch' }));
});

test('limits that make no sense are refused', async () => {
  for (const args of [
    [{ maxOpenTradesPerCharacter: -5 }],
    [{ maxActiveListingsPerAccount: 0 }],
    [{ preparedTokenTtlSecs: -5 }],
    [{ idempotencyTtlSecs: -1 }],
    [-5],
    [5, 5, -1],
  ]) {
    assert.throws(() => new MemoryEngine(START, ...args), fails('InvalidInput'), JSON.stringify(args));
  }
  for (const options of [
    { statementTimeoutMs: 0 },
    { statementTimeoutMs: 2 ** 40 },
    { lockTimeoutMs: 0 },
    { lockTimeoutMs: 2 ** 40 },
    { idempotencyTtlSecs: -1 },
  ]) {
    await assert.rejects(
      PgEconomy.connect('postgres://h/db', options),
      fails('InvalidInput'),
      JSON.stringify(options),
    );
  }
});

test('patchTemplateRule, discovery window and large context tag lists on PostgreSQL', async (t) => {
  const url = databaseUrl(t);
  if (!url) return;
  const schema = `tm_js_${crypto.randomBytes(5).toString('hex')}`;
  const econ = await PgEconomy.connect(url, { schema, maxConnections: 4 });
  await econ.migrate();
  const admin = econ.admin();
  await admin.setTemplateRule('gm', 'x', schema, 'sword', 1, 'character_bound', true, false);
  await assert.rejects(admin.setTemplateRule('gm', 'x', schema, 'sword'), fails('InvalidInput'));
  const rule = await admin.patchTemplateRule('gm', 'x', schema, 'sword', null, null, null, true);
  assert.equal(rule.binding_policy, 'character_bound');
  assert.equal(rule.frozen, true);
  await assert.rejects(admin.resetMarketBaseline('gm', 'x', schema, ['ore'], -24), fails('InvalidInput'));

  const tags = Array.from({ length: 80_000 }, (_, i) => ({
    subjects: [`a${i}`, `b${i}`],
    tags: { same_guild: true },
  }));
  const started = performance.now();
  await new RiskEngine(econ).pollOutbox(`${schema}-many`, 10, tags);
  assert.ok(performance.now() - started < 4_000, 'context tag parsing must be linear');
});
