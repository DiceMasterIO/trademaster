// The rest of the film. Same rules as scenes.js: moments, words, and pictures, no results.

import { clamp, mix, smooth, islandAt, BEAM } from './world.js';
import { IVORY, GOLD, RED, DIM, FAINT, PAPER, PEN, PENCIL, RULE, BRICK, OCHRE, MOSS, DISPLAY, CODE, W, H, M, easeOut, easeInOut, during, num } from './draw.js';
import { isWrite, playerName } from './data.js';

const cap = (s) => s[0].toUpperCase() + s.slice(1);
const PLAIN = { ItemMinted: 'Ore found', ItemSplit: 'Stack split', ItemMerged: 'Stack merged', ItemCrafted: 'Sword forged', TradeItemAdded: 'Offered in a trade', TradeCommitted: 'Traded to Tobin', AuctionPosted: 'Listed at auction', AuctionBidPlaced: 'Bid placed', AuctionOutbidRefunded: 'Bidder refunded', AuctionSoftCloseExtended: 'Auction extended', AuctionExpired: 'Sold to Isolde', ItemMetadataPatched: 'Engraved', ItemLocked: 'Locked for repair', ItemUnlocked: 'Lock released', AuctionPayoutSettled: 'Tobin paid', rejected: 'Attempt refused' };
const RUSTY = `let swap = player
    .commit_trade(&realm, &alice, trade, revision, &key)
    .await?;`;
const PYTHON = `swap = econ.commit_trade(
    realm, "alice",
    trade["trade_id"],
    trade["revision"], "py_commit")`;
const NODE = `const swap = await econ.commitTrade(
  realm, 'alice', trade.trade_id,
  trade.revision, 'js_commit');`;

export function more(film) {
  const { d, s, p } = film, day = (d.began('day') ?? 0) - 4000, life = (from) => (u) => day + (from + u) * 1000;
  const behind = () => ({ dim: 0.66, blur: 1, lamps: 0.8 }), PX = M, PY = 244, PW = 830, PH = 640;
  const HOME = [[-5, 12, 33], [1, 3.4, -4], 37], THERE = [[4, 13, 34], [0, 3.4, -4], 37];
  const illustration = (u) => film.note('Illustration. Your game draws the windows; the call beside each step is the engine.', during(u, 1.5));
  const slot = (x, y, r, kind, n, k = 1) => { p.box(x - r, y - r, 2 * r, 2 * r, 5, 'rgba(29,26,22,.07)', RULE, 2); if (kind) p.with(k, () => { p.thing(kind, x, y - 4, r * 0.6); if (n > 1) p.digits(num(n), x + r - 12, y + r - 14, 32, PEN, { align: 'right' }); }, 0, (1 - k) * -26); };
  const list = [];
  // Keeps a scene inside its chapter, so that it does not run into what was recorded next.
  const within = (chapter, T) => Math.min(T, (d.ended(chapter) ?? T) + 1500);
  // A closing sentence is only said when the chapter's own check held.
  const held = (chapter, text) => film.held(chapter, text);
  // A dark ground under numbers that stand on the picture.
  const floor = (k, top = 700) => p.with(k, () => { const g = p.c.createLinearGradient(0, top, 0, 964); g.addColorStop(0, 'rgba(5,9,12,0)'); g.addColorStop(0.45, 'rgba(5,9,12,.82)'); g.addColorStop(1, 'rgba(5,9,12,.92)'); p.c.fillStyle = g; p.c.fillRect(0, top, W, 964 - top); });

  // ---------------------------------------------------------------- act one
  list.push({
    id: 'loot', dur: 20, time: life(34), look: behind, cam: [[0, ...HOME], [20, ...THERE]], cues: [[1.4, 'paper'], [2.4, 'steel', 0.5], [8, 'paper'], [13.4, 'stamp', 0.6]],
    type: (u) => {
      film.heading(u, [[0.2, 7.7, 'Mira finds iron ore.'], [7.8, 13.1, 'She splits the stack.'], [13.2, 21, 'And puts it back together.']]);
      p.with(during(u, 0.7), () => {
        p.paper(PX, PY, PW, PH); p.crest('mira', PX + 76, PY + 78, 32); p.text('Mira’s backpack', PX + 126, PY + 90, 38, PEN, { face: DISPLAY, weight: 500 });
        const whole = d.call('loot.mint')?.res.quantity ?? 0, part = d.call('loot.split')?.res.child.quantity ?? 0, cut = u > 8.9 && u < 14.4, back = easeInOut((u - 13.9) / 0.6), out = easeOut((u - 8.9) / 0.5);
        for (let i = 0; i < 12; i++) { const x = PX + 132 + (i % 4) * 188, y = PY + 214 + Math.floor(i / 4) * 164; slot(x, y, 70); }
        const x0 = PX + 132, y0 = PY + 214; if (u > 2.4) { p.with(during(u, 2.4), () => { p.ore(x0, y0 - 6, 44); p.digits(num(cut ? whole - part : whole), x0 + 58, y0 + 56, 32, PEN, { align: 'right' }); }); if (cut) { const x = x0 + 188 * out * (1 - back); p.ore(x, y0 - 6, 44); p.digits(num(part), x + 58, y0 + 56, 32, PEN, { align: 'right' }); } }
        slot(PX + 132 + 188 * 3, PY + 214, 70, 'hammer', 1);
      }, 0, (1 - during(u, 0.7)) * 40);
      illustration(u);
      const o = [[1.4, 7.8, { id: 'loot.mint', who: 'The wolf den drops loot', mark: ['12'], note: 'Every stack has an id of its own, for life.' }], [7.8, 13.2, { id: 'loot.split', who: 'Five of them on the side', mark: ['5'] }], [13.2, 99, { id: 'loot.merge', who: 'One stack again' }]].find(([a, b]) => u >= a && u < b); if (o) film.panel(u, film.voice && o[0] === 1.4 ? 4.6 : o[0], o[2]);
    },
  });
  list.push({
    id: 'craft', dur: 14, time: life(54), look: behind, cam: [[0, ...THERE], [14, ...HOME]], cues: [[1.2, 'paper'], [4.4, 'stamp'], [5.0, 'stamp', 0.7], [5.8, 'steel'], [6.4, 'chime', 0.7]],
    type: (u) => {
      const made = d.call('craft')?.res, out = made?.minted_outputs[0], go = easeInOut((u - 4.2) / 1.6), k = easeOut((u - 5.8) / 0.7);
      film.heading(u, [[0.2, 6.3, 'Eight ore and 25 gold go in.'], [6.4, 15, 'A sword comes out. All of it, or none of it.']]);
      p.with(during(u, 0.7), () => {
        p.paper(PX, PY, PW, PH); p.text('Forge', PX + PW / 2, PY + 86, 40, PEN, { face: DISPLAY, weight: 500, align: 'center' });
        const cx = PX + PW / 2, cy = PY + 390; p.with(1 - clamp(go * 1.2 - 0.2), () => { p.ore(mix(PX + 150, cx, go), mix(PY + 220, cy, go), 56); if (go < 0.1) p.text('8 iron ore', PX + 150, PY + 320, 30, PEN, { align: 'center' }); p.coin(mix(PX + PW - 150, cx, go), mix(PY + 220, cy, go), 44); if (go < 0.1) p.text('25 gold', PX + PW - 150, PY + 320, 30, PEN, { align: 'center' }); });
        p.hammer(PX + 150, PY + 480, 50); p.text('Hammer: needed,', PX + 150, PY + 566, 26, PENCIL, { align: 'center' }); p.text('not used up', PX + 150, PY + 598, 26, PENCIL, { align: 'center' });
        if (out && k > 0) p.with(k, () => { p.sword(cx, cy - 10, 400 * mix(1.2, 1, k), 0, { glow: 1.1 }); p.text(out.metadata.name, cx, PY + 598, 40, PEN, { face: DISPLAY, weight: 500, align: 'center' }); p.text(`Damage ${out.metadata.damage}`, PX + PW - 150, PY + 480, 30, PEN, { align: 'center' }); p.text(`Made by ${out.metadata.made_by}`, PX + PW - 150, PY + 522, 30, PEN, { align: 'center' }); });
      }, 0, (1 - during(u, 0.7)) * 40);
      illustration(u); film.panel(u, 1.2, { id: 'craft', who: 'The recipe Mira sends', size: 24, wait: 99 });
    },
  });
  list.push({
    id: 'wallet', dur: 14, time: life(139), look: behind, cam: [[0, ...HOME], [14, ...THERE]], cues: [[1.2, 'paper'], [5.4, 'coin'], [6.0, 'coin', 0.7]],
    type: (u) => {
      film.heading(u, [[0.2, 4.9, 'A purse can hold different kinds of money.'], [5.0, 15, 'Isolde pays 150. Gold that expires goes first.']]);
      const read = (m) => Object.fromEntries((d.mark(m)?.v ?? []).map(([c, b, n]) => [`${c} ${b}`, n])), a = read('wallet.before'), b = read('wallet.after'), k = easeInOut((u - 5.8) / 1.2);
      p.with(during(u, 0.7), () => {
        p.paper(PX, PY, PW, PH); p.crest('isolde', PX + 76, PY + 78, 32); p.text('Isolde’s purse', PX + 126, PY + 90, 38, PEN, { face: DISPLAY, weight: 500 });
        [['gold promo_expiring', 'Festival gold', 'expires in 2 days', 'coin'], ['gold free', 'Earned gold', '', 'coin'], ['gold paid', 'Bought gold', 'refund rules apply', 'coin'], ['gems paid', 'Gems', 'a second currency', 'gem']].forEach(([key, label, sub, kind], i) => p.with(film.lit(key), () => { const y = PY + 194 + i * 116, v = Math.round(mix(a[key] ?? 0, b[key] ?? 0, k)), change = (b[key] ?? 0) - (a[key] ?? 0);
          p.thing(kind, PX + 86, y + 4, 26); p.text(label, PX + 140, y + (sub ? 0 : 14), 34, PEN, { weight: 500 }); if (sub) p.text(sub, PX + 140, y + 34, 25, PENCIL); p.digits(num(v), PX + PW - 60, y + 14, 46, change && k > 0 ? BRICK : PEN, { align: 'right' }); if (change && k > 0.9) p.with(during(u, 7), () => p.text(`−${num(-change)}`, PX + PW - 240, y + 12, 32, BRICK, { align: 'right', weight: 500 })); p.line(PX + 40, y + 58, PX + PW - 40, y + 58, RULE); }));
      }, 0, (1 - during(u, 0.7)) * 40);
      illustration(u); film.panel(u, 5.0, { id: 'wallet.spend', who: 'Isolde pays Tobin', mark: ['150', 'order'], note: 'order = SoonestExpiringFirst. Other orders: free first, paid first.' });
    },
  });
  list.push({
    id: 'keep', dur: 16, time: life(153), look: behind, cam: [[0, ...THERE], [16, ...HOME]], cues: [[1.2, 'paper'], [1.8, 'stamp'], [4.2, 'refuse'], [7, 'paper'], [7.4, 'steel', 0.6], [11.4, 'stamp', 0.7], [13, 'refuse', 0.7]],
    type: (u) => {
      const a = u < 6.6 ? 0 : u < 11.2 ? 1 : 2; film.heading(u, [[0.2, 6.5, 'Some things stay with whoever wears them.'], [6.6, 11.1, 'Your game can write on an item.'], [11.2, 17, 'And lock it while something is being done to it.']]);
      p.with(during(u, 0.7), () => {
        p.paper(PX, PY, PW, PH); const cx = PX + PW / 2;
        if (a === 0) { p.ring(cx, PY + 230, 100); p.text('Warden’s Ring', cx, PY + 420, 42, PEN, { face: DISPLAY, weight: 500, align: 'center' }); p.text(u < 1.8 ? 'Binds when worn' : 'Bound to Isolde’s knight', cx, PY + 470, 31, u < 1.8 ? PENCIL : OCHRE, { align: 'center', weight: 500 }); if (u > 3.8) p.with(during(u, 3.8), () => { p.text('Offer it at auction?', cx - 24, PY + 560, 32, PEN, { align: 'right' }); if (u > 4.4) { p.seal(cx + 34, PY + 550, 24, BRICK, 'no'); p.text('refused', cx + 72, PY + 560, 32, BRICK, { weight: 500 }); } }); }
        else { p.sword(cx, PY + 235, 360, 0.7, { glow: 0.6 }); p.text('Greywake', cx, PY + 452, 42, PEN, { face: DISPLAY, weight: 500, align: 'center' }); if (a === 2) { p.text('On the anvil until the repair is done', cx, PY + 500, 31, OCHRE, { align: 'center', weight: 500 }); if (u > 13) p.with(during(u, 13), () => { p.seal(cx - 176, PY + 562, 22, BRICK, 'no'); p.text('Giving it away is refused', cx - 142, PY + 572, 30, BRICK, { weight: 500 }); }); } else p.with(during(u, 7.4), () => p.text(`“${d.call('metadata')?.res.metadata.engraving ?? ''}”`, cx, PY + 520, 38, OCHRE, { align: 'center' })); }
      }, 0, (1 - during(u, 0.7)) * 40);
      illustration(u);
      if (u < 3.8) film.panel(u, 1.0, { id: 'bind', who: 'Isolde puts it on' }); else if (u < 6.6) film.panel(u, 3.8, { id: 'bind.refused', who: 'She tries to sell it', wait: 0.7 }); else if (u < 11.2) film.panel(u, 6.6, { id: 'metadata', who: 'Your data on the item, versioned' }); else film.panel(u, 11.2, { id: 'lock.refused', name: 'lock', who: 'The smith locks it. Then Isolde tries to give it away.', wait: 1.7 });
    },
  });
  list.push({
    id: 'trace', dur: 14, time: life(169), look: behind, cam: [[0, ...HOME], [14, ...THERE]], cues: [[0.6, 'whoosh', 0.6], [1.4, 'paper'], [8, 'soft']],
    type: (u) => {
      film.heading(u, [[0.2, 15, 'Where has this sword been?']]); const all = (d.mark('trace')?.v ?? []), t0 = all[0] ? +new Date(all[0].at) : 0, shown = all.filter((e) => PLAIN[e.what]).slice(0, 15);
      p.with(during(u, 0.7), () => {
        p.paper(PX, PY, W - 2 * M, PH - 150); shown.forEach((e, i) => { const col = Math.floor(i / 5), x = PX + 60 + col * 590, y = PY + 96 + (i % 5) * 82; p.with(during(u, 1.2 + i * 0.16, undefined, 0.3) * film.lit(PLAIN[e.what]), () => { p.digits(`${((+new Date(e.at) - t0) / 1000).toFixed(1)} s`, x + 92, y, 28, PENCIL, { face: 'Text', weight: 400, align: 'right' }); p.c.beginPath(); p.c.arc(x + 118, y - 9, 6, 0, 7); p.c.fillStyle = e.what === 'rejected' ? BRICK : OCHRE; p.c.fill(); p.text(PLAIN[e.what], x + 146, y, 36, e.what === 'rejected' ? BRICK : PEN, { weight: 500 }); }); });
      }, 0, (1 - during(u, 0.7)) * 40);
      p.with(during(u, 6.2), () => { p.slate(M, 754, W - 2 * M, 130); p.text(film.code.trace?.split('\n').find((l) => l.includes('trace_item')) ?? '', M + 40, 812, 30, IVORY, { face: CODE }); p.text('One query, for any item, trade, listing or player. The database refuses to change or delete history.', M + 40, 858, 28, DIM); });
    },
  });
  list.push({
    id: 'tools', dur: 19, time: life(183), look: behind, cam: [[0, ...THERE], [19, ...HOME]], cues: [[1, 'stamp'], [4.6, 'stamp'], [8.4, 'coin'], [12.4, 'paper'], [15.6, 'soft']],
    type: (u) => {
      film.heading(u, [[0.2, 20, 'Tools for the people who run the game.']]); const f = (id) => d.call(id), claw = f('chargeback')?.res, gone = f('erase')?.res;
      [[1.0, 'Freeze one kind of item', 'admin.set_template_rule(gm, &rule)', `Isolde tries to trade: ${f('rule.refused')?.code ?? '?'}`, 'sword'], [4.6, 'Pause all trading', 'admin.set_trading_paused(gm, realm, true)', film.voice ? `Trades wait. Engraving still works: ${f('pause.others')?.ok ? 'yes' : 'no'}` : `Everyone is told: ${f('pause.refused')?.code ?? '?'}`, 'coin'],
        [8.4, 'Card payment disputed', 'admin.execute_chargeback_clawback(..)', `${num(claw?.clawed_back_amount ?? 0)} ${claw?.currency_id ?? ''} taken back, once`, 'gem'], [12.4, 'A player asks to be forgotten', 'admin.anonymize_subject(gm, realm, player)', gone && !gone.external_account_id ? 'Name erased, the books still balance' : 'not finished', 'leaf']].forEach(([a, title, call, result, icon], i) => {
        const x = M + (i % 2) * 876, y = 250 + Math.floor(i / 2) * 322, k = film.voice ? (film.spot === i ? 1 : 0) : during(u, a); if (film.voice && k) { p.c.save(); p.c.translate(W / 2, 560); p.c.scale(1.7, 1.7); p.c.translate(-x - 426, -y - 150); } p.with(k, () => { p.paper(x, y, 852, 300); p.thing(icon, x + 92, y + 98, 42); p.text(title, x + 170, y + 94, 42, PEN, { face: DISPLAY, weight: 500 }); p.text(call, x + 170, y + 150, 26, PENCIL, { face: CODE }); p.with(film.voice ? 1 : during(u, a + 0.9), () => { p.line(x + 40, y + 190, x + 812, y + 190, RULE); p.text(result, x + 46, y + 244, 31, OCHRE, { weight: 500 }); }); }, 0, (1 - k) * 30); if (film.voice && k) p.c.restore(); });
      film.note('Each of these needs an operator and a reason, and both are written into the history.', during(u, 15.6));
    },
  });
  list.push({
    id: 'events', dur: 12, time: life(202), look: () => ({ dim: 0.7, blur: 0.8 }), cam: [[0, [-6, 9, 24], [-2, 4.5, -2], 38], [12, [4, 8, 23], [2, 4.5, -2], 38]], cues: [[0.6, 'whoosh', 0.5], [2, 'tick'], [2.6, 'tick'], [3.2, 'tick'], [6, 'soft']],
    type: (u) => {
      film.heading(u, [[0.2, 13, 'The rest of your game hears about it.', 'Every change is also an event, saved in the same transaction.']]); const ours = (d.mark('events')?.v.ours ?? []).filter((e) => e !== 'CurrencyGranted').slice(6);
      p.c.save(); p.c.beginPath(); p.c.rect(M, 330, 800, 560); p.c.clip(); ours.forEach((e, i) => { const y = 900 + i * 58 - (u - 1) * 118; if (y > 300 && y < 940) { const c = clamp((y - 330) / 90) * clamp((900 - y) / 60); p.with(c, () => { p.c.beginPath(); p.c.arc(M + 14, y - 10, 7, 0, 7); p.c.fillStyle = GOLD; p.c.fill(); p.text(e, M + 44, y, 33, IVORY, { face: CODE }); }); } }); p.c.restore();
      film.panel(u, 1.6, { y: 330, h: 554, name: 'events', id: 'none', who: 'A quest service reads along', size: 26 });
    },
  });
  list.push({
    id: 'languages', dur: 15, time: life(214), look: () => ({ dim: 0.55, blur: 0.8 }), cam: [[0, ...THERE], [11, [0, 15, 40], [0, 4.4, -3], 38]], cues: [[0.6, 'paper'], [1.4, 'paper'], [2.2, 'paper']],
    type: (u) => {
      film.heading(u, [[0.2, 12, 'The same engine in Rust, Python and Node.js.']]);
      [['Rust', RUSTY], ['Python', PYTHON], ['Node.js', NODE]].forEach(([name, code], i) => { const x = M + i * 584, k = during(u, 0.6 + i * 0.8); p.with(k * film.lit(name), () => { const Y = film.voice ? 90 : 0; p.c.translate(0, Y); p.slate(x, 250, 560, 390); p.text(name, x + 34, 314, 40, GOLD, { face: DISPLAY, weight: 500 }); p.code(code.replace('.commit_trade(&realm, &alice, trade, revision, &key)', '.commit_trade(\n        &realm, &alice, trade,\n        revision, &key,\n    )'), x + 34, 380, 22.5, { lead: 1.6 }); }, 0, (1 - k) * 30); });
if (!film.voice) p.with(during(u, 4), () => { p.text('Also in the box, explained in the docs:', M, 756, 30, IVORY, { weight: 500 });
        ['your own SQL inside a trade’s transaction', 'an engine in memory for tests', 'an admin command line', 'a worker for expiry and upkeep', 'Kubernetes examples', 'account quarantine', 'price baselines', 'archiving old history'].forEach((t, i) => { const x = M + (i % 4) * 436, y = 808 + Math.floor(i / 4) * 46; p.c.beginPath(); p.c.arc(x + 7, y - 9, 5, 0, 7); p.c.fillStyle = GOLD; p.c.fill(); p.text(t.length > 34 ? 'your SQL in the same transaction' : t, x + 24, y, 27, DIM); });
        p.text('It lives inside your server process and needs one PostgreSQL, version 15 to 18.', M, 918, 30, IVORY); });
    },
  });

  // ---------------------------------------------------------------- act two
  list.push({
    id: 'retry', dur: 25, time: (u) => (d.began('retry') ?? 0) + u * 120, look: () => ({ dim: 0.8, blur: 1, hush: 0.4 }), cam: [[0, ...HOME], [25, ...THERE]], cues: [[0.3, 'low', 0.6], [3.6, 'tick'], [4.0, 'tick'], [4.3, 'tick'], [4.6, 'tick'], [4.9, 'tick'], [6.4, 'hold', 0.8], [10.4, 'chime'], [15.6, 'soft'], [20, 'refuse', 0.7]],
    type: (u) => {
      const v = d.proof('retry')?.v ?? {}, tries = [0, 1, 2, 3, 4].map((n) => d.call(`retry.${n}`)).filter(Boolean).sort((a, b) => a.t - b.t), t0 = tries[0]?.t ?? 0;
      film.heading(u, [[0.2, 3.3, 'Tobin pays 100 gold. The reply gets lost.'], [3.4, 6.2, 'So he clicks again. And again.'], [10.4, 15.3, held('retry', 'Once.')], [15.4, 26, 'One payment, one key. Every retry gets the first answer.']]);
      if (!film.voice) s.title('How often does he pay?', during(u, 6.4, 10.3, 0.25), { x: W / 2, y: 470, size: 104, align: 'center', width: 1700 });
      if (u > 3.4 && u < 6.3 || u > 10.4) p.with(u < 6.3 ? during(u, 3.4, 6.3) : during(u, 10.4), () => { p.slate(M, 250, 1010, 420); tries.forEach((c, i) => { if (u < 6.3 && u < 3.6 + i * 0.32) return; const y = 318 + i * 72; p.text(`Request ${i + 1}`, M + 44, y, 34, IVORY, { weight: 500 }); if (u > 10.4) p.with(during(u, 10.5 + i * 0.18), () => { p.text('transaction', M + 270, y, 28, DIM); p.text(c.res.tx_id.slice(-12), M + 430, y, 34, GOLD, { face: CODE }); p.text(`${Math.round(c.ms)} ms`, M + 960, y, 30, DIM, { align: 'right' }); }); }); });
      if (u > 11.8) p.with(during(u, 11.8), () => { const x = 1160; p.text('Tobin before', x, 312, 32, DIM); p.digits(num(v.before ?? 0), x, 372, 62, IVORY); p.text('Tobin after', x, 470, 32, DIM); p.digits(num(v.after ?? 0), x, 530, 62, GOLD); p.text(`${v.sent} requests, ${v.transactions} transaction`, x, 624, 34, IVORY, { weight: 500 }); });
      if (u > 15.4 && u < 20) film.panel(u, 15.4, { x: M, y: 694, w: W - 2 * M, h: 200, name: 'retry', id: 'none', who: 'Sent five times, unchanged', mark: ['key'], size: 30 }); else if (u >= 20) p.with(during(u, 20), () => { p.slate(M, 694, W - 2 * M, 200); p.text('And the same key with another amount?', M + 36, 752, 32, IVORY, { weight: 500 }); p.text(`Err(${d.call('retry.conflict')?.code})`, M + 36, 830, 36, RED, { face: CODE }); });
    },
  });

  { // A server dies.
    const open = d.mark('kill.open')?.v ?? { at: 0, calls: [] }, K = open.at, sl = 1, home = d.firstHome(K) ?? K + 5000, S = d.servers[sl]?.find((e) => e.t > K && e.st === 'serving')?.t ?? K + 12000, v = d.proof('kill')?.v ?? {}, pid = d.servers[sl]?.find((e) => e.st === 'killed')?.pid;
    const I = islandAt(sl), near = [[I[0] - 9.5, 4.6, I[2] + 13], [I[0] - 2, 2.4, I[2]], 40], calls = open.calls.slice(0, 6), done = calls.filter((c) => c.happened).length;
    list.push({
      id: 'kill', dur: 46, cues: [[0, 'low', 0.5], [6, 'kill'], [11.4, 'hold', 0.7], [20, 'whoosh'], [22, 'whoosh', 0.7], [25, 'soft'], [28.4, 'chime', 0.7], [34, 'soft'], [40, 'revive']],
      time: (u) => within('kill', u < 6 ? K - (6 - u) * 1000 : u < 11 ? K + (u - 6) * 500 : u < 20 ? K + 2500 + (u - 11) * 60 : u < 29 ? home - 300 + (u - 20) * 700 : u < 38 ? home + 6000 + (u - 29) * 100 : S - 1500 + (u - 38) * 900),
      look: (u) => ({ dim: during(u, 11.2, 19.8) * 0.5 + during(u, 29, 37.8) * 0.72, blur: during(u, 11.2, 19.8) * 0.7 + during(u, 29, 37.8), stretch: 1 }),
      cam: [[0, [I[0] - 12, 6, I[2] + 17], [I[0] - 3, 2.6, I[2]], 40], [5.6, ...near], [6.2, [near[0][0] + 0.8, 4.4, near[0][2] - 1], near[1], 38], [11, [near[0][0] + 0.4, 5, near[0][2]], near[1], 39], [19.5, [2, 10, 30], [6, 3, -3], 40], [28, [0, 15, 38], [1, 4, -3], 39], [46, [5, 13, 37], [4, 3.6, -3], 39]],
      type: (u, T) => {
        film.heading(u, [[0.3, 5.9, 'Server 2 is in the middle of a trade.'], [6.5, 11.1, 'Killed.', `SIGKILL to process ${pid ?? ''}. No warning, no goodbye.`], [11.3, 19.8, open.calls.length === 1 ? 'One call was on its way. Did it happen?' : `${open.calls.length} calls were on their way. Did they happen?`, 'Nobody can tell. The answer died with the server.'], [20.2, 28.9, 'Its players reconnect elsewhere, and simply ask again.', 'Same calls, same keys, other servers.'], [29.1, 37.8, 'What had happened is not repeated. The rest is done now.'], [38.2, 47, held('kill', 'Server 2 is back. No call was lost, none was done twice.')]]);
        s.labels(T, u > 19.8 && u < 28.9 || u > 38.2 ? 1 : 0, { database: false });
        const rows = (y, solved) => calls.forEach((c, i) => { const yy = y + i * 78, who = +(c.op.who ?? c.op.from ?? c.op.seller ?? 'p0').slice(1); p.with(solved ? 1 : during(u, 12.2 + i * 0.3), () => { p.text(cap(c.name), M + 44, yy, 36, IVORY, { weight: 500 }); p.text(playerName(who), M + 430, yy, 32, DIM); if (solved) p.with(during(u, 29.6 + i * 0.35), () => { const ok = c.key in (d.mark('kill.settled')?.v.keys ?? {}); p.text(c.happened ? 'had happened: same answer again' : ok ? 'had not: done now, once' : 'had not: refused now', M + 860, yy, 34, c.happened ? GOLD : IVORY, { weight: 500 }); }); else p.text('?', M + 860, yy, 44, RED, { face: DISPLAY, weight: 500 }); }); });
        if (u > 11.8 && u < 19.9) p.with(during(u, 11.8, 19.9), () => { p.slate(M, 330, 1100, 60 + calls.length * 78, 0.8); rows(394, false); });
        if (u > 29 && u < 38) p.with(during(u, 29.2, 37.9), () => { p.slate(M, 250, W - 2 * M, 60 + calls.length * 78, 0.86); rows(314, true); const y = 340 + calls.length * 78; p.slate(M, y, W - 2 * M, 190); p.text('The key belongs to the request, not to the server. The engine stores it with the result, in the same transaction.', M + 40, y + 56, 30, IVORY); p.text('commit_trade(realm, seller, id, revision, key)', M + 40, y + 126, 30, '#d8d4c8', { face: CODE }); });
        if (u > 40) floor(during(u, 40.3)); if (u > 40) p.with(during(u, 40.6), () => { const x = M; [[num(v.open ?? 0), 'calls without an answer'], [num(v.before ?? 0), 'had already happened'], [num(v.twice ?? 0), 'happened twice']].forEach(([n, l], i) => { p.digits(n, x + i * 420, 840, 74, i === 2 ? GOLD : IVORY); p.text(l, x + i * 420, 888, 28, DIM); }); });
      },
    });
  }

  { // The database dies.
    const K = d.db.find((e) => e.st === 'killed')?.t ?? 0, up = d.db.find((e) => e.st === 'up' && e.t > K), U = up?.t ?? K, v = d.proof('database')?.v ?? {}, gap = U - K, wait = clamp(gap / 1000, 7, 10), pace = wait * 1000 / Math.max(gap, 1), B = 5 + wait;
    list.push({
      id: 'database', dur: B + 21, cues: [[0, 'low', 0.5], [5, 'kill'], [B - 1.5, 'revive'], [B + 6.2, 'soft'], [B + 11, 'chime', 0.8]],
      time: (u) => within('database', u < 5 ? K - (5 - u) * 1000 : u < B ? K + (u - 5) / wait * gap : U + (u - B) * 1000 * (u < B + 6 ? 1 : 0.3) + (u < B + 6 ? 0 : 4200)),
      look: (u) => ({ dim: during(u, B + 6, undefined, 0.8) * 0.76, blur: during(u, B + 6, undefined, 0.8) }), cam: [[0, [6, 10, 31], [0, 6.4, -2], 40], [5, [3, 8, 27], [0, 6.8, 0], 40], [5 + wait * 0.5, [-2, 7, 25], [0, 6.6, 0], 41], [B, [-6, 9, 29], [0, 6.2, -1], 40], [B + 6, [0, 14, 37], [0, 4, -3], 38], [B + 21, [3, 14, 38], [0, 4, -3], 38]],
      type: (u, T) => {
        film.heading(u, [[0.3, 4.9, 'And if the database itself dies?'], [5.4, B - 0.2, 'Nobody can trade. Their calls wait and try again.', `PostgreSQL was killed with SIGKILL.${pace > 1.05 ? ` Shown ${pace.toFixed(1)} times slower.` : pace < 0.95 ? ` Shown ${(1 / pace).toFixed(1)} times faster.` : ''}`], [B + 0.3, B + 5.8, `Back after ${(gap / 1000).toFixed(1)} seconds.`, 'It repaired itself from its log. No server was restarted, nobody did anything.'], [B + 6.2, B + 22, 'Was any confirmed trade lost?']]);
        s.hud(T, u < B + 6 ? 1 : 0);
        if (u > B + 6.2) { p.with(during(u, B + 7), () => { p.slate(M, 250, W - 2 * M, 250); p.text('PostgreSQL’s own words', M + 40, 304, 24, DIM); (up?.log ?? []).slice(-3).forEach((l, i) => p.text(l.replace(/ system usage.*/, ''), M + 40, 358 + i * 52, 30, IVORY, { face: CODE })); });
          p.with(during(u, B + 10.6), () => { [[num(v.confirmed ?? 0), 'changes confirmed to players before the crash', IVORY], [num(v.lost ?? 0), 'of them missing afterwards', GOLD]].forEach(([n, l, c], i) => { p.digits(n, M + i * 860, 640, 96, c); p.text(l, M + i * 860, 692, 32, DIM); }); });
          p.with(during(u, B + 14.4), () => { p.text('A player is told “yes” only once the change is on disk.', M, 800, 38, IVORY, { weight: 500 }); p.text('fsync = on, synchronous_commit = on', M, 854, 30, DIM, { face: CODE }); }); }
      },
    });
  }

  { // Every server is replaced.
    const a = d.began('rolling') ?? 0, b = d.ended('rolling') ?? a, from = d.servers.flat().filter((e) => e.t > a && e.st === 'draining').sort((x, y) => x.t - y.t)[0]?.t ?? a, to = d.proof('rolling')?.t ?? b, speed = Math.max(1, (to - from) / 17000);
    const inside = d.ops.filter((o) => o.t >= from && o.t < to), bad = inside.filter((o) => o.c.includes(':')).length, pids = d.servers.flat().filter((e) => e.t > from && e.t < to && e.st === 'serving').length;
    list.push({
      id: 'rolling', dur: 25, cues: [[0.2, 'low', 0.4], [2, 'whoosh'], [6, 'whoosh', 0.8], [10, 'whoosh', 0.8], [14, 'whoosh', 0.8], [19.6, 'chime']], time: (u) => within('rolling', u < 2 ? from - (2 - u) * 1000 : from + (u - 2) * 1000 * speed), look: () => ({ stretch: Math.min(speed, 2.5) }),
      cam: [[0, [0, 15, 39], [0, 4.2, -3], 38], [25, [-7, 16, 38], [0, 3.6, -3], 38]],
      type: (u, T) => { film.heading(u, [[0.3, 19, 'Update day. Every server is replaced, one by one.', `Its players move over first.${speed > 1.05 ? ` Shown ${speed.toFixed(1)} times faster.` : ''}`], [19.4, 26, bad ? 'This did not hold in this run.' : held('rolling', 'Nobody was thrown out of the game.')]]); s.labels(T, 1, { database: false }); s.hud(T);
        floor(during(u, 19.8)); p.with(during(u, 20.2), () => [[num(pids), 'servers replaced', IVORY], [num(inside.length), 'calls answered meanwhile', IVORY], [num(bad), 'failed because of it', GOLD]].forEach(([n, l, c], i) => { p.digits(n, M + i * 440, 836, 74, c); p.text(l, M + i * 440, 886, 28, DIM); })); },
    });
  }

  { // Gold sellers.
    const v = d.proof('sellers')?.v ?? {}, flags = d.mark('sellers.flags')?.v ?? [], skip = flags.find((f) => f.rule_ids.includes('AH_ORDERBOOK_SKIP')), ring = flags.find((f) => f.rule_ids.includes('WASH_CYCLE')), why = v.others_rules?.[0]?.[0] === 'AH_ORDERBOOK_SKIP' ? 'Most of them paid several times the lowest price: these programs shop at random.' : 'These programs trade at random, which real players do not.', l = d.mark('sellers.listed')?.v ?? { others: [], price: 0 }, F = { ask: 5, how: 9, held: 13.6, ring: 20.4, flag: 25.6, honest: 30.6 };
    list.push({
      id: 'sellers', dur: 38, time: (u) => (d.began('sellers') ?? 0) + u * 90, look: (u) => ({ dim: mix(0.8, 0.9, smooth(F.ring - 0.5, F.ring + 0.5, u)), blur: 1, hush: 0.5 }), cam: [[0, ...THERE], [38, ...HOME]], cues: [[0.3, 'low', 0.6], [2.4, 'coin'], [F.ask, 'soft'], [F.held, 'stamp'], [F.ring, 'low', 0.5], [F.ring + 1, 'coin'], [F.ring + 1.8, 'coin'], [F.ring + 2.6, 'coin'], [F.flag, 'stamp'], [F.honest, 'soft']],
      type: (u) => {
        film.heading(u, [[0.3, F.ask - 0.1, `Somebody pays ${num(l.price)} for a herb that costs ${num(l.others[0] ?? 0)}.`], [F.ask, F.how - 0.1, 'A mistake?'], [F.how, F.held - 0.1, 'No. He bought gold on a website. This is the delivery.'], [F.held, F.ring - 0.1, held('sellers', 'The seller’s money is held before he can touch it.')], [F.ring, F.flag - 0.1, 'Then 30,000 gold runs in a circle, to look like trade.'], [F.flag, F.honest - 0.1, 'Flagged as well, within moments.'], [F.honest, 39, 'It flags. People decide.']]);
        if (u < F.ring) { p.with(during(u, 0.8), () => { p.paper(PX, PY, PW, PH); p.text('Auction house: silverleaf', PX + 46, PY + 78, 38, PEN, { face: DISPLAY, weight: 500 }); [...['Osric', 'Wenna', 'Halvar', 'Edda'].map((n, i) => [n, l.others[i]]), ['Rook', l.price]].forEach(([n, price], i) => { const y = PY + 172 + i * 92, odd = i === 4; if (odd && u > 2.2) p.box(PX + 28, y - 54, PW - 56, 80, 4, 'rgba(168,50,26,.16)'); p.leaf(PX + 82, y - 12, 26); p.text(`Silverleaf, from ${n}`, PX + 134, y, 32, PEN, { weight: odd ? 500 : 400 }); p.digits(num(price ?? 0), PX + PW - 60, y, 40, odd ? BRICK : PEN, { align: 'right' }); p.line(PX + 40, y + 34, PX + PW - 40, y + 34, RULE); }); if (u > 2.4) p.with(during(u, 2.4), () => p.text('Sold to Magpie', PX + 134, PY + 610, 30, BRICK, { weight: 500 })); }, 0, (1 - during(u, 0.8)) * 40);
          if (u > F.held) p.with(during(u, F.held), () => { p.slate(984, PY, 840, PH); p.text('The sale’s own answer', 1020, PY + 54, 24, DIM); [['payout_held', String(v.held)], ['reason', (v.reasons ?? []).join(', ')], ['rook’s balance', num(v.rook ?? 0)]].forEach(([a, b], i) => { const w = p.text(`${a}: `, 1020, PY + 118 + i * 56, 32, '#b7bfc0', { face: CODE }); p.text(b, 1020 + w, PY + 118 + i * 56, 32, GOLD, { face: CODE }); }); p.para('Four sellers asked far less. That is checked while the sale settles, not afterwards.', 1020, PY + 330, 34, IVORY, 760); if (skip) p.with(during(u, F.held + 2.6), () => { p.line(1020, PY + 460, 1788, PY + 460, 'rgba(239,232,218,.18)'); p.text(skip.rule_ids.join(', '), 1020, PY + 524, 34, RED, { face: CODE }); p.text(`score ${skip.score}, ${skip.severity}`, 1020, PY + 576, 32, IVORY); }); });
        } else if (u < F.honest) { const c = [W / 2 - 240, 560], R = 200, who = ['magpie', 'starling', 'wren'], at = (i) => { const a = -Math.PI / 2 + i * Math.PI * 2 / 3; return [c[0] + Math.cos(a) * R * 1.25, c[1] + Math.sin(a) * R + 20]; }; p.with(during(u, F.ring), () => { who.forEach((n, i) => { const [x, y] = at(i), [x2, y2] = at((i + 1) % 3), k = clamp((u - F.ring - 1 - i * 0.8) / 0.7), e = easeInOut(k); p.line(x, y, mix(x, x2, e), mix(y, y2, e), GOLD, 4); if (k > 0 && k < 1) p.coin(mix(x, x2, e), mix(y, y2, e), 22); }); who.forEach((n, i) => { const [x, y] = at(i); p.crest(n, x, y, 54); p.text(cap(n), x, y + 92, 32, IVORY, { face: DISPLAY, weight: 500, align: 'center' }); }); p.digits('30,000', c[0], c[1] + 40, 46, GOLD, { align: 'center' }); });
          if (ring && u > F.flag) p.with(during(u, F.flag), () => { p.slate(1180, 330, 644, 360); p.text('Flag for the game masters', 1220, 388, 24, DIM); p.text(ring.rule_ids.join(', '), 1220, 446, 36, RED, { face: CODE }); p.text(`score ${ring.score}, ${ring.severity}`, 1220, 502, 32, IVORY); p.para('With the accounts, the amounts and the path of the money as evidence.', 1220, 570, 30, IVORY, 560); });
        } else p.with(during(u, F.honest + 0.4), () => { p.digits(num(v.others_flagged ?? 0), M, 470, 130, IVORY); p.para(`other cases were flagged in this run, among ${num(v.others_trades ?? 0)} payments, trades and sales of our simulated players. ${why}`, M + 380, 408, 38, IVORY, 1300); p.para('A flag is a hint, not a verdict. The thresholds are yours, and by default nobody is locked out automatically.', M + 380, 640, 38, DIM, 1300); });
      },
    });
  }

  { // Stolen goods.
    const b = d.mark('stolen.before')?.v ?? {}, thief = b.thief ?? 'jackdaw', who = ['isolde', thief, 'tobin', 'mira'], X = (i) => 330 + i * 420, Y = 468, G = { s1: 3.2, s2: 6.4, ask: 10, refuse: 14.6, u2: 20.4, u1: 23.4, u0: 26.4, proof: 31 }, v = d.proof('stolen')?.v ?? {}, msg = d.call('stolen.refused')?.msg?.replace(/`?([0-9a-f]{8})-[0-9a-f]{4}-[0-9a-f-]+`?/g, '$1…') ?? '';
    const place = (u) => { const go = (a) => easeInOut((u - a) / 1.1); let x = 1 + go(G.s1) + go(G.s2); if (u > G.u2) x = 3 - go(G.u2) - go(G.u1) - go(G.u0); return x; };
    list.push({
      id: 'stolen', dur: 39, time: (u) => (d.began('stolen') ?? 0) + u * 150, look: () => ({ dim: 0.82, blur: 1, hush: 0.5 }), cam: [[0, ...HOME], [39, ...THERE]], cues: [[0.3, 'low', 0.6], [G.s1, 'coin'], [G.s2, 'coin'], [G.ask, 'soft'], [G.refuse + 0.9, 'refuse'], [G.u2, 'whoosh', 0.7], [G.u2 + 1, 'coin', 0.7], [G.u1, 'whoosh', 0.7], [G.u1 + 1, 'coin', 0.7], [G.u0, 'whoosh', 0.7], [G.u0 + 1, 'steel'], [G.proof, 'chime']],
      type: (u) => {
        film.heading(u, [[0.3, G.ask - 0.1, `${cap(thief)} sells the stolen sword. Then it is sold again.`], [G.ask, G.refuse - 0.1, 'Isolde writes to support. Take it back from Mira?', 'Mira and Tobin paid for it in good faith.'], [G.refuse, G.u2 - 0.1, 'Undoing only the theft is refused.'], [G.u2, G.proof - 0.1, 'So it is unwound, newest sale first.'], [G.proof, 40, held('stolen', 'Isolde has her sword. Everybody has their money back.')]]);
        p.with(during(u, 0.6), () => { for (let i = 0; i < 3; i++) { p.line(X(i) + 84, Y, X(i + 1) - 84, Y, 'rgba(239,232,218,.25)', 3); } who.forEach((n, i) => { p.crest(n, X(i), Y, film.spot === n ? 76 : 62); p.text(cap(n), X(i), Y + 112, 38, IVORY, { face: DISPLAY, weight: 500, align: 'center' }); });
          const label = (i, text, a, z) => { if (u > a && u < z) p.with(during(u, a, z), () => p.text(text, (X(i) + X(i + 1)) / 2, Y - 30, 30, GOLD, { align: 'center', weight: 500 })); }; label(0, 'stolen', 0.8, G.u0 + 0.6); label(1, num(d.mark('stolen.sold1')?.v.price ?? 0), G.s1 + 1, G.u1 + 0.6); label(2, num(d.mark('stolen.sold2')?.v.price ?? 0), G.s2 + 1, G.u2 + 0.6);
          for (const [a, i, dir] of [[G.s1, 1, -1], [G.s2, 2, -1], [G.u2, 2, 1], [G.u1, 1, 1]]) { const k = clamp((u - a) / 1.1); if (k > 0 && k < 1) { const e = easeInOut(k); p.coin(dir < 0 ? mix(X(i + 1), X(i), e) : mix(X(i), X(i + 1), e), Y + 34 + Math.sin(k * Math.PI) * 50, 20); } }
          const at = place(u), i = Math.floor(at + 1e-6), f = at - i; p.sword(X(i) + f * 420, Y - 112 - Math.sin(f * Math.PI) * 34, 158, 0.5 + 0.2 * Math.sin(f * Math.PI), { glow: 0.9 }); });
        if (u > G.refuse && u < G.u2) p.with(during(u, G.refuse, G.u2), () => { p.slate(M, 612, W - 2 * M, 280); p.code(film.reflow(film.code['stolen.refused'], 80), M + 40, 656, 29, {}); if (u > G.refuse + 0.9) p.with(during(u, G.refuse + 0.9), () => { p.text(`Err(${d.call('stolen.refused')?.code})`, M + 40, 806, 34, RED, { face: CODE }); p.text(msg.split('blocked: ')[1] ?? msg, M + 40, 856, 28, IVORY, { face: CODE }); }); });
        if (u > G.u2 && u < G.proof) p.with(during(u, G.u2, G.proof), () => { p.slate(M, 612, W - 2 * M, 280); p.code(film.reflow(film.code['stolen.undo'], 80), M + 40, 656, 29, { mark: ['tx'] }); [['second', G.u2], ['first', G.u1], ['theft', G.u0]].forEach(([k, a], i) => { const c = d.call(`stolen.${k}`), own = d.mark(`stolen.${k}`)?.v.owner; if (c && u > a + 0.8) p.with(during(u, a + 0.8), () => { p.seal(M + 62 + i * 560, 836, 20, MOSS, 'yes'); p.text(`${{ second: 'Second sale', first: 'First sale', theft: 'Theft' }[k]} undone:`, M + 96 + i * 560, 830, 28, DIM); p.text(`${cap(own ?? '')} has it`, M + 96 + i * 560, 868, 32, IVORY, { weight: 500 }); }); }); });
        if (u > G.proof) p.with(during(u, G.proof + 0.4), () => { p.slate(M, 612, W - 2 * M, 280); p.text('Gold before the first sale, and now', M + 40, 656, 28, DIM); [['thief', cap(thief)], ['tobin', 'Tobin'], ['mira', 'Mira']].forEach(([k, n], i) => { const x = M + 40 + i * 480; p.text(n, x, 724, 34, IVORY, { weight: 500 }); p.digits(`${num(v.before?.[k] ?? 0)}  =  ${num(v.after?.[k] ?? 0)}`, x, 786, 46, GOLD); }); p.text('Each step is one transaction, and is written into the history with the operator’s name.', M + 40, 856, 30, IVORY); });
      },
    });
  }

  // ---------------------------------------------------------------- act three
  { const steps = (d.marks['scale.step'] ?? []).slice(-(d.proof('scale')?.v.steps.length ?? 4)).map((m) => m.v), each = 5, top = Math.max(1, ...steps.map((x) => x.rate)), end = 4 + steps.length * each, first = steps[0], last = steps.at(-1);
    // The narrated film shows the bars of the separate load test. They appear while the servers of
    // this run do, and say that they are not of this run.
    const loadTest = (u) => {
      const m = film.measured, x = 1104, w = 720, y = 330; if (u <= 4) return; const bars = m?.scaling ?? [], most = Math.max(1, ...bars.map((b) => b.calls_per_second)), step = (end - 4) / Math.max(1, bars.length), lead = Math.min(100, 400 / Math.max(1, bars.length)), foot = m ? p.wrap(m.settings, 24, w - 72) : [];
      p.with(during(u, 4), () => {
        p.slate(x, 190, w, 236 + bars.length * lead + foot.length * 32, 0.84); p.text('Load test: calls a second', x + 36, 244, 34, IVORY, { weight: 500 }); if (!m) { p.text('Not measured yet', x + 36, 330, 40, RED, { weight: 500 }); return; }
        p.text(`${num(m.scaling_players)} players without any pause`, x + 36, 282, 27, DIM);
        bars.forEach((b, i) => p.with(during(u, 4 + i * step), () => { const Y = y + 22 + i * lead, k = easeOut((u - 4 - i * step) / 1.8); p.text(`${b.pods} server${b.pods > 1 ? 's' : ''}`, x + 36, Y, 34, IVORY, { weight: 500 }); p.digits(num(Math.floor(b.calls_per_second * k)), x + w - 36, Y, 46, GOLD, { align: 'right' }); p.box(x + 36, Y + 16, (w - 72) * b.calls_per_second / most * k, 14, 3, GOLD); }));
        const Y = y + 24 + bars.length * lead; p.line(x + 36, Y - 14, x + w - 36, Y - 14, 'rgba(239,232,218,.2)', 2); foot.forEach((l, i) => p.text(l, x + 36, Y + 24 + i * 32, 24, DIM)); p.text(`Measured on ${m.date}, not in the run behind.`, x + 36, Y + 28 + foot.length * 32, 24, DIM);
      });
    };
    list.push({
      id: 'scale', dur: end + 9, time: (u) => { if (!first) return 0; if (u < 4) return first.from - (4 - u) * 400; const i = Math.min(steps.length - 1, Math.floor((u - 4) / each)); return Math.min(steps[i].from + (u - 4 - i * each) * Math.min(1000, (steps[i].to - steps[i].from) / each), last.to + 1000) + Math.max(0, u - end) * (film.voice ? 300 : 60); },
      cues: [[0.3, 'soft'], ...steps.map((x, i) => [4 + i * each, 'whoosh', 0.7]), ...steps.map((x, i) => [4 + i * each + 2, 'coin', 0.6]), [end + 0.5, 'chime', 0.7]], look: (u) => film.voice ? { stretch: 0.8, lamps: 0.8, focus: { islands: 1 - 0.7 * during(u, end), lamps: 1 - 0.6 * during(u, end) } } : { stretch: 0.8, lamps: 0.8, dim: during(u, end) * 0.84, blur: during(u, end) },
      cam: [[0, [-13, 9, 29], [-5, 4.4, -3], 40], [4, [-8, 11, 32], [1, 4.4, -3], 40], [end, [6, 26, 48], [10.5, 3.4, 0], 40], [end + 9, [8, 27, 49], [10.5, 3.4, 0], 40]],
      type: (u, T) => { film.heading(u, [[0.3, 3.9, 'How far does it go?', `${num(d.setup?.players ?? 0)} players who never pause, on one server.`], [4, end - 0.1, 'More servers, more calls.'], [end, end + 10, 'The game servers multiply. The database is shared.', 'Sooner or later its disk or its locks are the limit.']]);
        if (film.voice) { loadTest(u); if (u > end) s.labels(T, during(u, end + 0.3), { servers: false, size: 40 }); return; }
        const x = 1148, y = 316; if (u > 4) p.with(during(u, 4), () => p.slate(x - 44, y - 62, 720, steps.length * 112 + 74, 0.78)); if (u > 4) p.with(1, () => steps.forEach((q, i) => { const a = 4 + i * each; if (u < a) return; p.with(during(u, a), () => { const yy = y + i * 112, k = easeOut((u - a) / 2.2), now = k < 1 ? q.rate * k : q.rate; p.text(`${q.servers} server${q.servers > 1 ? 's' : ''}`, x, yy, 36, IVORY, { weight: 500 }); p.box(x, yy + 18, 640 * q.rate / top * k, 16, 3, GOLD); p.digits(num(now), x + 640, yy, 50, i === steps.length - 1 ? GOLD : IVORY, { align: 'right' }); }); }));
        if (u > 4) p.with(during(u, 5), () => p.text('calls answered per second, measured now', x, y + steps.length * 112 - 22, 27, DIM));
        p.with(during(u, end + 0.8), () => { p.para(`Measured on this machine: ${d.setup?.machine.replace(', shared by pods and database', '') ?? ''}, players, servers and database together. ${d.setup?.postgres ?? ''}.`, M, 400, 32, IVORY, 900); p.para('Your numbers will differ. The demo prints them for your machine.', M, 600, 32, DIM, 900); }); },
    }); }
  { const led = d.mark('tamper.ledger') ?? { t: 0, v: {} }, ed = d.mark('tamper.edit') ?? led, un = d.mark('tamper.undone') ?? led, f = d.mark('tamper.found')?.v ?? { violations: [] }, seen = d.sums.find((x) => x.t > ed.t && x.missing)?.t ?? ed.t, ok = d.sums.find((x) => x.t > un.t && x.missing === 0)?.t ?? un.t, bad = f.violations.find((x) => x.kind === 'account_ledger_mismatch') ?? {};
    list.push({
      id: 'tamper', dur: 29, time: (u) => u < 10 ? led.t - 1500 + u * 60 : u < 20 ? seen - 900 + Math.min((u - 10) * 1000, un.t - seen + 800) * (u < 13 ? 1 : 0.6) : ok - 600 + (u - 20) * 800, look: (u) => ({ dim: u < 9.6 ? 0.55 : 0.12, blur: u < 9.6 ? 0.8 * (1 - smooth(9, 9.6, u)) : 0, hush: 0.3 }),
      cam: [[0, [-3, 9, 21], [0, 6, 0], 38], [9.4, [-3, 9, 20], [0, 6.6, 0], 38], [11, [1, 8.6, 17], [2.7, 7.4, 0], 42], [20, [3, 8.8, 18], [2.9, 7.4, 0], 42], [29, [0, 13, 36], [0, 4, -3], 38]], cues: [[0.4, 'low', 0.5], [5, 'refuse'], [10.9, 'break'], [15, 'stamp'], [20.8, 'revive', 0.7]],
      type: (u) => { film.heading(u, [[0.3, 9.7, 'Is that counter at the bottom real?', 'We go around the engine, straight into the database.'], [10.4, 19.8, 'We add a million gold to one wallet.', 'The scale tips, the counter turns red.'], [20.4, 30, held('tamper', 'Taken out again. Level.')]]);
        if (u < 9.8) p.with(during(u, 1.6, 9.8), () => { p.slate(M, 340, W - 2 * M, 330); p.text('Rewriting history', M + 40, 398, 26, DIM); p.text(led.v.sql ?? '', M + 40, 458, 34, IVORY, { face: CODE }); if (u > 4.8) p.with(during(u, 4.8), () => { p.text('ERROR', M + 40, 546, 34, RED, { face: CODE }); p.para((led.v.error ?? '').replace(/_\d{4}w\d+/, ''), M + 170, 546, 30, IVORY, 1500, { face: CODE }); p.text('The guard sits in the database itself, not in the library.', M + 40, 628, 32, IVORY); }); });
        if (u > 14.4 && u < 20) p.with(during(u, 14.6, 20), () => { p.slate(1160, 330, 664, 420); p.text(film.code['tamper.verify'].match(/admin\(\)\.\w+\(\)/)?.[0] ?? '', 1200, 388, 30, IVORY, { face: CODE }); [['kind', bad.kind], ['balance', num(bad.balance ?? 0)], ['ledger total', num(bad.ledger_total ?? 0)]].forEach(([a, b], i) => { p.text(a, 1200, 456 + i * 80, 27, DIM); p.text(String(b), 1200, 490 + i * 80, 31, i === 1 ? RED : IVORY, { face: CODE }); }); }); },
    }); }
  { const st = d.mark('audit.stopped')?.t ?? 0, v = d.proof('audit')?.v ?? {}, ok = d.proof('audit')?.ok;
    list.push({
      id: 'audit', dur: 25, time: (u) => u < 8 ? st - 5000 + u * 800 : st + 1400 + (u - 8) * 40, look: (u) => ({ dim: during(u, 7) * 0.84, blur: during(u, 7) }), cam: [[0, [0, 14, 38], [0, 4, -3], 38], [8, [-3, 10, 30], [0, 5, -2], 38], [25, [0, 9, 26], [0, 5.4, -1], 38]], cues: [[0.4, 'soft'], [7, 'low', 0.4], [9, 'tick'], [11, 'tick'], [13, 'tick'], [15, 'tick'], [18.4, 'chime']],
      type: (u, T) => { film.heading(u, [[0.3, 6.8, 'The players go home. Now we count.'], [7, 18, 'Every answer they got, against the database.', 'Each server kept its own diary. The audit reads those, not the engine’s word.'], [18.2, 26, ok ? 'Everything adds up.' : `${num(v.problems ?? 0)} problems found.`]]); s.labels(T, u < 6.8 ? 1 : 0, { database: false });
        const y = 400; [[9, 'Confirmed calls, each found exactly once', num(v.confirmed ?? 0)], [11, 'Refused calls, none carried out', num(v.refused ?? 0)], [13, 'Ledger entries added up again', num(v.entries ?? 0)], [15, 'Swords in the world, every one with the right owner', num(v.swords ?? 0)], [17, 'Differences', num(v.problems ?? 0)]].forEach(([a, l, n], i) => p.with(during(u, a), () => { const yy = y + i * 92, end = i === 4; p.text(l, M, yy, 38, end ? IVORY : DIM, { weight: end ? 500 : 400 }); p.digits(n, W - M, yy, 56, end ? (ok ? GOLD : RED) : IVORY, { align: 'right' }); p.line(M, yy + 28, W - M, yy + 28, 'rgba(239,232,218,.18)'); })); },
    }); }
  list.push({
    id: 'limits', dur: 16, bare: true, time: () => (d.proof('audit')?.t ?? d.last) - 200, look: () => ({ dim: 0.84, blur: 1 }), cam: [[0, [0, 9, 26], [0, 5.4, -1], 38], [16, [-4, 9, 27], [0, 5, -1], 38]], cues: [[0.4, 'soft'], [3, 'tick'], [5.6, 'tick'], [8.2, 'tick'], [10.8, 'tick']],
    type: (u) => { film.heading(u, [[0.3, 17, 'What this does not show.']]); [[2.6, 'One PostgreSQL per world.', 'It is the shared core and the limit. Protect it like one: replicas and backups are your job.'], [5.2, 'Pre-release.', 'Tested hard, but no live game has run on it so far.'], [7.8, 'Simulated players.', `${num(d.setup?.players ?? 0)} programs are not ${num(d.setup?.players ?? 0)} people.`], [10.4, 'One computer.', 'Servers, players and database shared it. No network in between.']].forEach(([a, t, b], i) => p.with(during(u, a), () => { p.text(t, M, 340 + i * 150, 46, IVORY, { face: DISPLAY, weight: 500 }); p.text(b, M, 392 + i * 150, 33, DIM); }, 0, (1 - during(u, a)) * 14)); },
  });
  const mark = new Image(); mark.src = '/mark.svg'; film.wait.push(mark.decode());
  list.push({
    id: 'try', dur: 21, bare: true, time: life(20), look: (u) => ({ dim: 0.66 * (1 - during(u, 13.4)) + 0.12, blur: 0.9 * (1 - during(u, 13.4)), fade: 1 - smooth(19.4, 20.9, u) }), cam: [[0, [4, 11, 32], [3, 4.4, -3], 38], [13, [6, 9, 30], [6, 4.6, -3], 38], [21, [0, 8, 33], [0, 5.8, -3], 38]], cues: [[0.4, 'soft'], [1.4, 'paper'], [6.6, 'paper'], [13.4, 'swell'], [14, 'chime']],
    type: (u) => {
      film.heading(u, [[0.3, 13.1, 'Try it.']]);
      if (u < 13.4) { p.with(during(u, 1.2, 13.3), () => { p.slate(M, 250, 1130, 250); p.text('Add it to a Rust server (Python and Node.js build from the same repository)', M + 40, 304, 26, DIM); p.code('[dependencies]\ntrademaster-pg = {\n  git = "https://github.com/DiceMasterIO/trademaster" }', M + 40, 362, 30); }); p.with(during(u, 6.4, 13.3), () => { p.slate(M, 530, 1130, 300); p.text('Run this whole demo on your own machine. Needs Docker and Rust.', M + 40, 584, 26, DIM); p.code('git clone https://github.com/DiceMasterIO/trademaster\ncd trademaster\ndemo/run.sh', M + 40, 646, 32); }); }
      else p.with(during(u, 13.6), () => { p.c.drawImage(mark, W / 2 - 80, 190, 160, 160); p.text('TradeMaster', W / 2, 470, 108, IVORY, { face: DISPLAY, weight: 500, align: 'center' }); p.text('Every coin accounted for.', W / 2, 536, 42, DIM, { align: 'center' }); p.text('github.com/DiceMasterIO/trademaster', W / 2, 960, 40, GOLD, { align: 'center' }); });
    },
  });
  void [isWrite, BEAM, PAPER, FAINT, MOSS, RULE];
  return list;
}
export const OTHER_LANGUAGES = { PYTHON, NODE };
