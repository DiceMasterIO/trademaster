import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import test from 'node:test';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const tm = require('../index.js');

test('MemoryEngine full lifecycle: P2P trade, crafting, auction soft-close, chargeback & invariants', () => {
  assert.equal(tm.version(), '1.0.0');

  const eng = new tm.MemoryEngine('2026-12-20T12:00:00Z');
  const realm = 'js-realm';

  eng.grantCurrency('gm', 'seed', realm, 'alice', 'gold', 500, 'js_g1', 'free');
  eng.grantCurrency('gm', 'seed', realm, 'bob', 'gold', 1000, 'js_g2', 'paid');
  assert.equal(eng.spendableBalance(realm, 'alice', 'gold'), 500);

  assert.throws(
    () => eng.transferCurrency(realm, 'alice', 'bob', 'gold', 999, 'js_overdraft'),
    /\[InsufficientFunds\]/,
  );

  const ore = eng.mintItem('gm', 'drop', realm, 'iron_ore', 'alice', 'backpack', 25, 'js_m1', 'unbound', { grade: 'high' });
  const split = eng.splitItem(realm, 'alice', ore.instance_id, 5, 'js_sp1');
  assert.equal(split.parent.quantity, 20);
  assert.equal(split.child.quantity, 5);

  let trade = eng.openTrade(realm, 'alice', 'bob', 300, 'js_tr_open');
  trade = eng.addTradeItem(realm, 'alice', trade.trade_id, split.child.instance_id, 'js_tr_add');
  trade = eng.setTradeCurrency(realm, 'bob', trade.trade_id, 'gold', 200, 'js_tr_cur');

  assert.throws(
    () => eng.confirmTrade(realm, 'alice', trade.trade_id, trade.revision - 1, 'js_stale_c'),
    /\[StaleTradeRevision\]/,
  );

  trade = eng.confirmTrade(realm, 'alice', trade.trade_id, trade.revision, 'js_ca');
  trade = eng.confirmTrade(realm, 'bob', trade.trade_id, trade.revision, 'js_cb');
  const prepTrade = eng.prepareTradeCommit(realm, trade.trade_id, trade.revision);
  const committed = eng.commitPreparedTrade('alice', prepTrade, 'js_commit');
  assert.equal(committed.status, 'committed');
  assert.equal(eng.spendableBalance(realm, 'alice', 'gold'), 700);
  assert.equal(eng.spendableBalance(realm, 'bob', 'gold'), 800);

  // Atomic crafting with catalyst + Prepare/Commit
  const hammer = eng.mintItem('gm', 'starter', realm, 'smith_hammer', 'alice', 'backpack', 1, 'js_ham', 'account_bound');
  const craftTok = eng.prepareCraft({
    realm_id: realm,
    account_id: 'alice',
    recipe_id: 'smelt_bar',
    inputs: [{ template_id: 'iron_ore', instance_ids: [ore.instance_id], total_quantity: 10 }],
    catalysts: [{ instance_id: hammer.instance_id, required_template_id: 'smith_hammer' }],
    currency_fees: [{ currency_id: 'gold', amount: 50, priority: 'soonest_expiring_first' }],
    outputs: [
      {
        template_id: 'iron_bar',
        container_id: 'backpack',
        quantity: 2,
        binding_policy: 'unbound',
        metadata: { quality: 99 },
      },
    ],
    rng_seed: 'js_seed_42',
  });
  const craftRes = eng.commitPreparedCraft(craftTok, 'js_craft_1');
  assert.equal(craftRes.minted_outputs.length, 1);
  const bar = craftRes.minted_outputs[0];

  // Auction house + BidTooLow + Soft-close + Prepare/Commit Buyout + CQRS search
  const listing = eng.createAuction(
    {
      realm_id: realm,
      seller_account_id: 'alice',
      instance_id: bar.instance_id,
      valuation_bucket: 'masterwork',
      currency_id: 'gold',
      starting_bid: 100,
      min_increment: 20,
      buyout_price: 300,
      listing_deposit: 10,
      deposit_spend_priority: 'soonest_expiring_first',
      tax_bps: 500,
      extend_on_late_bid_secs: 300,
      expires_at: '2026-12-20T12:10:00Z',
    },
    'js_ah_post',
  );
  const rows = eng.searchAuctions({ realm_id: realm, template_id: 'iron_bar', limit: 20 });
  assert.equal(rows.length, 1);

  assert.throws(
    () => eng.placeBid(realm, listing.listing_id, 'bob', 'backpack', 50, 'js_low_bid'),
    /\[BidTooLow\]/,
  );

  eng.advanceTimeSecs(480);
  const bid = eng.placeBid(realm, listing.listing_id, 'bob', 'backpack', 120, 'js_bid_1');
  assert.equal(bid.soft_close_extended, true);

  eng.grantCurrency('gm', 'seed', realm, 'carol', 'gold', 500, 'js_g3');
  const ahTok = eng.prepareAuctionBuyout(realm, listing.listing_id, 'carol', 'backpack');
  const settled = eng.commitPreparedAuctionBuyout(ahTok, 'js_ah_buy');
  assert.equal(settled.listing.status, 'sold');
  assert.equal(settled.tax_burned, 15);

  const dl = eng.debugListing(realm, listing.listing_id);
  assert.ok(dl.items.length >= 3);

  // Chargeback clawback + AlreadyClawedBack
  eng.grantCurrencyWithProvider('billing', 'iap', realm, 'apple_tx_1', 'carol', 'gems', 400, 'js_iap_1');
  const cb = eng.executeChargebackClawback('billing', 'dispute', realm, 'apple_tx_1', 'js_cb_1', true);
  assert.equal(cb.clawed_back_amount, 400);
  assert.equal(cb.account_quarantined, true);
  assert.throws(
    () => eng.executeChargebackClawback('billing', 'dup', realm, 'apple_tx_1', 'js_cb_2'),
    /\[AlreadyClawedBack\]/,
  );

  // Prepare/Commit item transfer + forceUnlockItem + setTemplateRule parity
  const locked = eng.lockItem(realm, 'alice', ore.instance_id, 'mail', 'mail_1', 'js_lk_1');
  assert.equal(locked.lock.kind, 'mail');
  const unlocked = eng.forceUnlockItem('gm', 'stuck_mail', realm, ore.instance_id);
  assert.equal(unlocked.lock, null);
  const trTok = eng.prepareTransferItem(realm, 'alice', ore.instance_id, 'bob', 'bank');
  const moved = eng.commitPreparedTransfer(trTok, 'js_prep_mv');
  assert.equal(moved.account_id, 'bob');
  assert.equal(moved.container_id, 'bank');
  eng.setTemplateRule('gm', 'freeze_test', realm, 'iron_ore', 50, 'unbound', false, true);
  assert.throws(
    () => eng.transferItem(realm, 'bob', ore.instance_id, 'alice', 'backpack', 'js_frz_mv'),
    /\[CircuitBreakerActive\]/,
  );
  eng.setTemplateRule('gm', 'unfreeze_test', realm, 'iron_ore', 50, 'unbound', false, false);

  const inv = eng.verifyInvariants();
  assert.deepEqual(inv.violations, []);
});

test('PgEconomy + RiskEngine live PostgreSQL 18 async Promises end-to-end', async (t) => {
  const url = (process.env.DATABASE_URL || '').trim();
  if (!url) {
    if (process.env.CI) {
      assert.fail('DATABASE_URL must be set in CI');
    }
    t.skip('DATABASE_URL not set');
    return;
  }

  const schema = `tm_js_${crypto.randomBytes(5).toString('hex')}`;
  const econ = await tm.PgEconomy.connect(url, schema);
  assert.equal(econ.schema(), schema);
  await econ.migrate();

  const realm = 'js-pg-realm';
  await econ.grantCurrency('gm', 'seed', realm, 'seller', 'gold', 500, 'jspg_g1');
  await econ.grantCurrency('gm', 'seed', realm, 'buyer', 'gold', 2000, 'jspg_g2');

  const item = await econ.mintItem('gm', 'drop', realm, 'phoenix_feather', 'seller', 'backpack', 1, 'jspg_m1');
  const expiresAt = new Date(Date.now() + 3600_000).toISOString();
  const listing = await econ.createAuction(
    {
      realm_id: realm,
      seller_account_id: 'seller',
      instance_id: item.instance_id,
      valuation_bucket: 'default',
      currency_id: 'gold',
      starting_bid: 100,
      min_increment: 10,
      buyout_price: 400,
      listing_deposit: 10,
      deposit_spend_priority: 'soonest_expiring_first',
      tax_bps: 500,
      extend_on_late_bid_secs: 120,
      expires_at: expiresAt,
    },
    'jspg_ah_post',
  );

  const hits = await econ.searchAuctions({ realm_id: realm, template_id: 'phoenix_feather', limit: 10 });
  assert.equal(hits.length, 1);

  const tok = await econ.prepareAuctionBuyout(realm, listing.listing_id, 'buyer', 'backpack');
  const settled = await econ.commitPreparedAuctionBuyout(tok, 'jspg_ah_buy');
  assert.equal(settled.listing.status, 'sold');

  // Circuit breaker error code propagation over async Promise rejection
  await econ.setAuctionsPaused('gm', 'hotfix', realm, true);
  await assert.rejects(
    econ.createAuction(
      {
        realm_id: realm,
        seller_account_id: 'buyer',
        instance_id: item.instance_id,
        currency_id: 'gold',
        starting_bid: 100,
        min_increment: 10,
        listing_deposit: 0,
        deposit_spend_priority: 'soonest_expiring_first',
        tax_bps: 0,
        extend_on_late_bid_secs: 0,
        expires_at: expiresAt,
      },
      'jspg_ah_paused',
    ),
    /\[CircuitBreakerActive\]/,
  );
  await econ.setAuctionsPaused('gm', 'resume', realm, false);

  // Prepare/Commit transfer + forceUnlockItem + setTemplateRule + contextTags on RiskEngine
  const lkPg = await econ.lockItem(realm, 'buyer', item.instance_id, 'mail', 'pg_mail_1', 'jspg_lk');
  assert.equal(lkPg.lock.kind, 'mail');
  const ulkPg = await econ.forceUnlockItem('gm', 'recover', realm, item.instance_id);
  assert.equal(ulkPg.lock, null);
  const trTokPg = await econ.prepareTransferItem(realm, 'buyer', item.instance_id, 'seller', 'bank');
  const mvPg = await econ.commitPreparedTransfer(trTokPg, 'jspg_prep_mv');
  assert.equal(mvPg.account_id, 'seller');
  await econ.setTemplateRule('gm', 'patch_cap', realm, 'phoenix_feather', 10, 'unbound', false, false);

  // RiskEngine + baseline reset + GDPR anonymize + checkpoints + archival + invariants
  const risk = new tm.RiskEngine(econ);
  const updated = await risk.refreshBaselines();
  assert.ok(updated >= 1);
  const flags = await risk.pollOutbox('js_consumer', 200, { same_guild: false, min_account_age_days: 30 });
  assert.ok(Array.isArray(flags));

  await econ.resetMarketBaseline('gm', 'patch', realm, ['phoenix_feather'], 24);
  const base = await risk.getBaseline(realm, 'phoenix_feather', 'gold');
  assert.equal(base.confidence_level, 'unpriced');

  const anon = await econ.anonymizeSubject('dpo', 'art17', realm, 'seller');
  assert.equal(anon.external_account_id, null);
  const dp = await econ.debugPlayer(realm, anon.subject_id);
  assert.ok(dp.items.length >= 1);

  const cps = await econ.writeBalanceCheckpoints();
  assert.equal(cps.length, 1);
  assert.equal(cps[0].net_account_sum, 0);

  const detached = await econ.detachExpiredPartitions(90);
  assert.ok(Array.isArray(detached));

  const inv = await econ.verifyInvariants();
  assert.deepEqual(inv.violations, []);
});
