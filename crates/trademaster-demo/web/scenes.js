// The film: which moment of the log is shown when, from where, and with which words.
// Every number and every name of an error comes from the log; nothing here knows a result.

import { clamp, mix, mix3, smooth, hash } from './world.js';
import { IVORY, GOLD, RED, DIM, FAINT, PAPER, PEN, PENCIL, RULE, BRICK, OCHRE, MOSS, DISPLAY, CODE, W, H, M, easeOut, easeInOut, during, num } from './draw.js';
import { more } from './more.js';

const cap = (s) => s[0].toUpperCase() + s.slice(1);
const NAMES = { mira: 'Mira', tobin: 'Tobin', isolde: 'Isolde', crow: 'Crow', jackdaw: 'Jackdaw' };
const naming = (id) => NAMES[id] ?? cap(id);

// Breaks a long call at its commas, as a person would to fit it on a slide.
export function reflow(source, width) {
  const out = [];
  for (let line of source.replace(/\(\n\s+/g, '(').replace(/,\n\s*\)/g, ')').replace(/,\n\s+(?=[^\n]*\);)/g, ', ').split('\n')) {
    if (/^let \w+ = (player|admin|debug)\.\w+\(.*\);$/.test(line)) line = line.replace(/;$/, '.await?;');
    if (line.length <= width || !/\w\(.*\)/.test(line)) { out.push(line); continue; }
    const open = line.indexOf('('), close = line.lastIndexOf(')'), pad = ' '.repeat(line.length - line.trimStart().length);
    out.push(line.slice(0, open + 1)); let row = pad + '    ';
    for (const arg of line.slice(open + 1, close).split(/,\s*/)) { if (row.trim() && (row + arg).length + 1 > width) { out.push(row.trimEnd()); row = pad + '    '; } if (arg) row += arg + ', '; }
    out.push(row.trimEnd()); out.push(pad + line.slice(close));
  }
  return out.join('\n');
}

// Camera positions between which a scene moves.
const pose = (keys, u) => {
  let i = 0; while (i + 1 < keys.length && keys[i + 1][0] <= u) i++;
  const a = keys[i], b = keys[Math.min(i + 1, keys.length - 1)], k = a === b ? 0 : easeInOut((u - a[0]) / (b[0] - a[0]));
  return { eye: mix3(a[1], b[1], k), at: mix3(a[2], b[2], k), fov: mix(a[3], b[3], k) };
};
const FAR = [[0, 17, 41], [0, 3.6, -3], 38], HOME = [[-5, 12, 33], [1, 3.4, -4], 37];

// What to show of an answer.
const facts = {
  'loot.mint': (r) => [['quantity', r.quantity], ['owner', r.account_id]],
  'loot.split': (r) => [['parent', r.parent.quantity], ['child', r.child.quantity]],
  'loot.merge': (r) => [['quantity', r.quantity]],
  'wallet.spend': (r) => r.postings.filter((p) => p.delta < 0).map((p) => [p.account_key.split(':')[5] ?? 'from', p.delta]),
  'bind': (r) => [['binding_policy', r.binding_policy]],
  'metadata': (r) => [['version', r.version]],
  'trade.open': (r) => [['status', r.status], ['revision', r.revision]],
  'trade.item': (r) => [['revision', r.revision]],
  'trade.gold': (r) => [['revision', r.revision]],
  'trade.confirm': (r) => [['mira confirmed', r.initiator.confirmed], ['tobin confirmed', r.counterparty.confirmed]],
  'trade.lower': (r) => [['mira confirmed', r.initiator.confirmed], ['revision', r.revision]],
  'trade.commit': (r) => [['status', r.status]],
  'auction.list': (r) => [['status', r.status], ['starting_bid', r.starting_bid]],
  'auction.search': (r) => [['listings found', r.length]],
  'auction.bid1': (r) => [['highest_bid', r.listing.highest_bid]],
  'auction.bid2': (r) => [['highest_bid', r.listing.highest_bid], ['refunded to isolde', refund(r)]],
  'auction.bid3': (r) => [['highest_bid', r.listing.highest_bid], ['soft_close_extended', r.soft_close_extended]],
  'auction.buyout': (r) => [['seller_net_payout', r.seller_net_payout], ['tax_burned', r.tax_burned]],
};
const refund = (r) => r.postings.filter((p) => p.account_key.startsWith('player:') && p.delta > 0).reduce((a, p) => a + p.delta, 0);

export class Film {
  constructor(stage, data, code, cut) {
    this.s = stage; this.d = data; this.p = stage.pen; this.code = code; this.cues = []; this.wait = []; this.reflow = reflow;
    this.voice = cut === null; const mine = this.scenes(), rest = more(this), all = this.all = ORDER.map((id) => [...mine, ...rest].find((x) => x.id === id)); this.list = []; if (this.voice) return;
    const wanted = cut === 'full' ? ORDER.map((id) => [id, 0, FULL[id]]) : cut === 'short' ? SHORT : cut.split(',').map((c) => c.split(':')).map(([id, a, b]) => [id, a && +a, b && +b]);
    let t = 0;
    for (const [id, a = 0, b] of wanted) { const s = all.find((x) => x.id === id); if (!s) throw new Error(`no scene ${id}`); const from = a || 0, to = b === undefined ? s.dur : b < 0 ? s.dur + b : b; this.list.push({ s, start: t, from, to }); t += to - from; }
    this.length = t;
    for (const e of this.list) for (const [u, name, power = 1] of e.s.cues ?? []) if (u >= e.from && u < e.to) this.cues.push({ t: e.start + u - e.from, name, power, scene: e.s.id });
  }
  at(t) { return this.list.findLast((e) => e.start <= t) ?? this.list[0]; }
  frame(t) {
    const e = this.at(t), sc = e.s, u = t - e.start + e.from, T = sc.time(u, t), cam = pose(sc.cam, u), look = sc.look?.(u, T) ?? {};
    // A slow drift keeps still shots alive.
    cam.eye = [cam.eye[0] + Math.sin(t * 0.11) * 0.5, cam.eye[1] + Math.sin(t * 0.083 + 1) * 0.22, cam.eye[2]];
    const edge = Math.min(sc.cutIn ? 1 : smooth(0, 0.35, t - e.start), sc.cutOut ? 1 : smooth(0, 0.3, e.start + e.to - e.from - t));
    this.p.clear(); this.s.world.setCamera(cam.eye, cam.at, cam.fov); this.p.c.globalAlpha = edge; sc.type(u, T); this.p.c.globalAlpha = 1;
    if (!sc.bare) this.s.strip(T, sc.strip?.(u) ?? 1);
    this.s.draw(T, { cam, time: t, ...look, fade: (look.fade ?? 1) * mix(0.25, 1, edge) });
  }

  // ---------------------------------------------------------------- shared pieces
  // The call that does it, and what came back. Appears at `a`, the answer at `a + wait`.
  panel(u, a, { x = 984, y = 244, w = 840, h = 640, name, id, who, mark = [], more, size = 30, wait = 0.9, width, note }) {
    width ??= Math.floor((w - 72) / (size * 0.602));
    const p = this.p, k = during(u, a), c = this.d.call(id); if (k <= 0) return;
    p.with(k, () => {
      p.slate(x, y, w, h); p.text(who ?? 'The call', x + 36, y + 54, 24, DIM);
      const source = reflow(this.code[name ?? id] ?? `missing: ${name ?? id}`, width), used = p.code(source, x + 36, y + 112, size, { mark, reveal: clamp((u - a) / 0.7) });
      const yy = y + 112 + used + 18;
      if (c && u > a + wait) p.with(during(u, a + wait), () => {
        p.line(x + 36, yy - 14, x + w - 36, yy - 14, 'rgba(239,232,218,.18)');
        if (c.ok) { p.text(`Answer after ${Math.max(1, Math.round(c.ms))} ms`, x + 36, yy + 28, 24, DIM); (facts[id]?.(c.res) ?? []).forEach(([label, value], i) => { const lw = p.text(`${label}: `, x + 36, yy + 78 + i * 46, 30, '#b7bfc0', { face: CODE }); p.text(String(value), x + 36 + lw, yy + 78 + i * 46, 30, GOLD, { face: CODE }); }); }
        else { p.text('Refused', x + 36, yy + 28, 24, DIM); p.text(`Err(${c.code})`, x + 36, yy + 80, 34, RED, { face: CODE }); if (more) p.para(more, x + 36, yy + 134, 31, IVORY, w - 72); }
      });
      if (note && u > a + wait) p.with(during(u, a + wait + 0.4), () => p.para(note, x + 36, y + h - 88, 31, IVORY, w - 72));
    }, (1 - k) * 30);
  }
  heading(u, list, o = {}) { if (this.voice) return; const any = Math.max(0, ...list.map(([a, b]) => during(u, a, b))); this.p.with(any, () => { const c = this.p.c, g = c.createLinearGradient(0, 0, 0, 380); g.addColorStop(0, 'rgba(5,9,12,.66)'); g.addColorStop(0.6, 'rgba(5,9,12,.42)'); g.addColorStop(1, 'rgba(5,9,12,0)'); c.fillStyle = g; c.fillRect(0, 0, W, 380); }); for (const [a, b, text, sub] of list) { const k = during(u, a, b); if (k > 0) { const h = this.s.title(text, k, { y: 176, size: 68, width: 1640, ...o }); if (sub) this.s.body(sub, during(u, a + 0.3, b), { y: 176 + h - 12, size: 34, width: 1300, ...o.sub }); } } }
  note(text, alpha) { this.p.with(alpha, () => this.p.text(text, M, 926, 23, DIM)); }
  // While the voice names one thing, everything else steps back.
  lit(name) { return this.spot === null || this.spot === undefined || this.spot === name ? 1 : 0.26; }
  held(chapter, text) { return this.d.proof(chapter)?.ok ? text : 'This did not hold in this run.'; }
  purse(x, y, amount, align = 'left') { const p = this.p, t = num(amount), w = p.width(t, 34, DISPLAY, 500); const left = align === 'right' ? x - w - 40 : x; p.coin(left + 14, y - 11, 14); p.text(t, left + 40, y, 34, PEN, { face: DISPLAY, weight: 500 }); }

  scenes() {
    const d = this.d, s = this.s, p = this.p, day = (d.began('day') ?? 0) - 4000;
    // Act one plays over one stretch of ordinary life, in real time.
    const life = (from) => (u) => day + (from + u) * 1000;
    const dimmed = (a = 0.62, b = 1) => () => ({ dim: a, blur: b, lamps: 0.8 });
    const list = [];

    // ------------------------------------------------------------ what it is
    list.push({
      id: 'what', dur: 13, time: life(0), bare: true, cues: [[0, 'dawn'], [1.2, 'swell'], [7.2, 'soft']],
      cam: [[0, [-13, 2.6, 27], [-20, 3.4, -4], 34], [13, [-7, 7.5, 37], [-11, 4.6, -4], 36]],
      look: (u) => ({ fade: smooth(0, 2.2, u) }),
      type: (u) => {
        s.title('TradeMaster is the trading and economy backend for online games.', during(u, 1.2, 12.7, 0.9), { y: 250, size: 88, width: 960 });
        s.body('You add it to your game server. It keeps track of who owns what.', during(u, 5.0, 12.7, 0.8), { y: 590, size: 42, width: 820 });
      },
    });
    list.push({
      id: 'map', dur: 21, time: life(13), strip: (u) => smooth(12, 12.8, u), cues: [[0.6, 'soft'], [4.6, 'soft'], [9, 'swell'], [12.2, 'chime']],
      cam: [[0, [-7, 7.5, 37], [-11, 4.6, -4], 36], [6, [0, 14, 39], [0, 4.6, -3], 38], [21, [3, 14.5, 40], [0, 4.6, -3], 38]],
      type: (u, T) => {
        s.labels(T, during(u, 1.0, 21, 0.8), { database: u > 4.4 });
        this.heading(u, [
          [0.6, 4.4, 'These are your game servers.', `${d.setup?.servers ?? 0} processes. Every lamp is a simulated player.`],
          [4.8, 8.8, 'In the middle, one PostgreSQL database.', 'It holds every item and every coin.'],
          [9.2, 13.6, 'Every light crossing the water is one real call.', 'None are added and none are left out. They are drawn slower than they happen.'],
          [14, 20.7, 'Your game draws the world.', 'TradeMaster is the engine behind it: one library call for each thing a player does.']]);
        s.hud(T, during(u, 9.2));
      },
    });

    // ------------------------------------------------------------ the trade window
    const T0 = { open: 1.6, item: 4.6, gold: 7.8, confirm: 11.2, lower: 14.8, stale: 19.6, back: 24.2, yes: 25.4, commit: 27.4, end: 33.5 };
    list.push({
      id: 'trade', dur: 34, time: life(68), look: dimmed(), cam: [[0, ...HOME], [34, [3, 12.5, 33], [1, 3.4, -4], 37]],
      cues: [[T0.open, 'paper'], [T0.item, 'steel'], [T0.gold, 'coin'], [T0.confirm, 'stamp'], [T0.lower, 'crack'], [T0.stale + 0.9, 'refuse'], [T0.back, 'coin'], [T0.yes, 'stamp'], [T0.yes + 0.6, 'stamp'], [T0.commit + 0.8, 'chime']],
      type: (u) => {
        const c = T0, after = d.mark('trade.after')?.v ?? {};
        this.heading(u, [[0.2, c.lower - 0.2, 'Mira sells the sword to Tobin.'], [c.lower, c.stale - 0.1, 'Tobin lowers his offer. Her yes no longer counts.'], [c.stale, c.back - 0.1, 'He tries to close the old deal anyway.'], [c.back, c.commit + 0.7, 'Back to 400. Both say yes.'], [c.commit + 0.9, c.end + 1, 'Both sides change hands, or neither does.']]);
        p.with(during(u, 0.7), () => {
          const x = M, y = 244, w = 830, h = 640, mid = x + w / 2; p.paper(x, y, w, h);
          p.line(mid, y + 36, mid, y + h - 110, RULE, 2);
          const gold = u < c.gold ? 0 : u < c.lower ? 400 : u < c.back ? 40 : 400, done = clamp((u - c.commit - 0.8) / 1.1), go = easeInOut(done);
          const yes = [(u > c.confirm + 0.9 && u < c.lower + 0.9) || u > c.yes, u > c.yes + 0.6];
          ['mira', 'tobin'].forEach((who, i) => {
            const cx = x + w * (i ? 0.75 : 0.25); p.crest(who, cx, y + 86, 38); p.text(naming(who), cx, y + 166, 36, PEN, { face: DISPLAY, weight: 500, align: 'center' });
            p.text(done >= 1 ? 'receives' : 'offers', cx, y + 200, 24, PENCIL, { align: 'center' }); p.box(cx - 120, y + 222, 240, 206, 5, 'rgba(29,26,22,.06)', RULE, 2);
            const k = during(u, i ? c.yes + 0.6 : c.confirm + 0.9, undefined, 0.25);
            if (yes[i]) { p.seal(cx - 74, y + h - 152, 25 * mix(1.5, 1, easeOut(k)), MOSS, 'yes'); p.text('Confirmed', cx - 36, y + h - 142, 30, PEN, { weight: 500 }); }
            else if (i === 0 && u > c.lower + 0.9 && u < c.back) { const q = clamp((u - c.lower - 0.9) / 0.5); p.with(1 - q, () => p.seal(cx - 74, y + h - 152 + q * 26, 25, BRICK, 'no')); p.text('Confirmation reset', cx, y + h - 142, 30, BRICK, { weight: 500, align: 'center' }); }
            else p.text('Not confirmed', cx, y + h - 142, 28, PENCIL, { align: 'center' });
          });
          const ax = x + w * 0.25, bx = x + w * 0.75, oy = y + 316;
          if (u > c.item) { const k = easeOut((u - c.item) / 0.6), sx = mix(ax, bx, go), lift = Math.sin(go * Math.PI) * 70; p.with(k, () => { p.sword(sx, oy - lift - (1 - k) * 40, 165, 0.62 + go * Math.PI * 2, { glow: 0.6 }); if (done < 0.05 || done > 0.95) p.text('Greywake', sx, y + 414, 26, PEN, { align: 'center', weight: 500 }); }); }
          if (gold) { const k = easeOut((u - c.gold) / 0.5), sx = mix(bx, ax, go), drop = Math.sin(go * Math.PI) * 60, jolt = u > c.lower && u < c.lower + 0.4 ? Math.sin(u * 60) * 5 : 0; p.with(k, () => { p.coin(sx + jolt, oy - 26 + drop, 40); p.digits(num(gold), sx + jolt, y + 408 + drop, 42, gold < 400 ? BRICK : PEN, { align: 'center' }); }); }
          p.line(x + 30, y + h - 104, x + w - 30, y + h - 104, RULE, 2);
          if (done >= 1) { p.with(during(u, c.commit + 2), () => { p.text('Mira now has', x + 40, y + h - 44, 26, PENCIL); this.purse(x + 210, y + h - 42, after.mira ?? 0); p.text(`Greywake belongs to ${naming(after.owner ?? '?')}`, x + w - 40, y + h - 44, 28, PEN, { align: 'right', weight: 500 }); }); }
          else p.text(u < c.yes ? 'Trade open' : 'Ready to swap', mid, y + h - 44, 26, PENCIL, { align: 'center' });
        }, 0, (1 - during(u, 0.7)) * 40);
        this.note('Illustration. Your game draws the windows; the call beside each step is the engine.', during(u, 2.5));
        this.panel(u, c.open, u < c.item ? { id: 'trade.open', who: 'Mira opens a trade' } : { id: 'trade.open' }.x ?? {});
      },
    });
    // The panel changes with every step; kept apart from the window for legibility.
    const trade = list.at(-1), steps = [['open', { id: 'trade.open', who: 'Mira opens a trade' }], ['item', { id: 'trade.item', who: 'Mira offers the sword' }], ['gold', { id: 'trade.gold', who: 'Tobin offers gold' }], ['confirm', { id: 'trade.confirm', who: 'Mira confirms what she sees', mark: ['revision'] }],
      ['lower', { id: 'trade.lower', who: 'Tobin changes his offer', mark: ['40'], note: 'Every change raises the revision and clears both confirmations.' }], ['stale', { id: 'trade.stale', who: 'Tobin commits the revision she had confirmed', mark: ['revision'], more: 'Wrong revision. He is told so, and nothing moves.' }], ['back', { id: 'trade.commit', who: 'Mira closes the trade', mark: ['revision'], wait: T0.commit + 0.9 - T0.back, note: 'One database transaction: sword and gold together.' }]];
    const drawTrade = trade.type;
    trade.type = (u, T) => { const real = this.panel; this.panel = () => {}; drawTrade(u, T); this.panel = real; steps.forEach(([k, o], i) => { const a = T0[k], b = steps[i + 1] ? T0[steps[i + 1][0]] : 99; if (u >= a && u < b) this.panel(u, a, o); }); };

    // ------------------------------------------------------------ the auction house
    const A = { list: 1.4, search: 5.2, bid1: 9.6, bid2: 13.0, late: 17.6, bid3: 19.4, sold: 23.8, buy: 30.0, end: 37 };
    list.push({
      id: 'auction', dur: 37, time: life(102), look: dimmed(), cam: [[0, [3, 12.5, 33], [1, 3.4, -4], 37], [37, [-4, 13, 34], [0, 3.4, -4], 37]],
      cues: [[A.list, 'paper'], [A.search, 'soft'], [A.bid1, 'coin'], [A.bid2, 'coin'], [A.bid2 + 1, 'coin', 0.6], [A.late, 'tick'], [A.late + 0.6, 'tick'], [A.late + 1.2, 'tick'], [A.bid3, 'stamp'], [A.sold, 'gavel'], [A.buy, 'paper'], [A.buy + 1, 'chime', 0.6]],
      type: (u) => {
        const c = A, sold = d.mark('auction.sold')?.v, b = (n) => d.call(`auction.bid${n}`)?.res?.listing.highest_bid ?? 0, found = d.call('auction.search')?.res ?? [];
        this.heading(u, [[0.2, c.search - 0.1, 'Tobin puts it up for auction.'], [c.search, c.bid1 - 0.1, 'Every player can find it.'], [c.bid1, c.bid2 - 0.1, 'Isolde bids. The gold is set aside at once.'], [c.bid2, c.late - 0.1, 'Mira bids more. Isolde is refunded at once.'], [c.late, c.bid3 - 0.1, 'Two seconds left.'], [c.bid3, c.sold - 0.1, 'A last-second bid extends the auction.'], [c.sold, c.buy - 0.1, 'Sold to Isolde.'], [c.buy, c.end + 1, 'Or buy at a fixed price, with your own check in between.']]);
        const x = M, y = 244, w = 830, h = 640;
        p.with(during(u, 0.7), () => {
          p.paper(x, y, w, h);
          if (u < c.search) { // the listing form
            const k = during(u, c.list); p.text('New listing', x + 46, y + 76, 36, PEN, { face: DISPLAY, weight: 500 }); p.sword(x + 190, y + 320, 340, 0.5, { glow: 0.5 }); p.text('Greywake', x + 190, y + 560, 34, PEN, { align: 'center', weight: 500 });
            const r = d.call('auction.list')?.res; if (r) p.with(k, () => [['Starting bid', num(r.starting_bid)], ['Deposit, returned on sale', num(r.listing_deposit)], ['Tax on the sale', `${r.tax_bps / 100} %`], ['A late bid adds', `${r.extend_on_late_bid_secs} s`]].forEach(([l, v], i) => { p.text(l, x + 390, y + 190 + i * 92, 28, PENCIL); p.text(v, x + 390, y + 230 + i * 92, 36, PEN, { face: DISPLAY, weight: 500 }); p.line(x + 390, y + 248 + i * 92, x + w - 46, y + 248 + i * 92, RULE); }));
          } else if (u < c.bid1) { // search results
            p.text('Auction house: longswords', x + 46, y + 76, 36, PEN, { face: DISPLAY, weight: 500 }); p.text('Price now', x + 610, y + 132, 24, PENCIL, { align: 'right' }); p.text('Buy now', x + w - 50, y + 132, 24, PENCIL, { align: 'right' });
            found.slice(0, 5).forEach((r, i) => p.with(during(u, c.search + 0.9 + i * 0.12), () => { const yy = y + 196 + i * 92, ours = r.metadata.name === 'Greywake'; if (ours) p.box(x + 28, yy - 52, w - 56, 78, 4, 'rgba(224,176,86,.28)'); p.sword(x + 76, yy - 12, 62, 0.7); p.text(r.metadata.name ?? 'Longsword', x + 130, yy, 31, PEN, { weight: ours ? 500 : 400 }); p.digits(num(r.current_price), x + 610, yy, 34, PEN, { align: 'right' }); p.text(r.buyout_price ? num(r.buyout_price) : 'none', x + w - 50, yy, 31, r.buyout_price ? PEN : PENCIL, { align: 'right' }); p.line(x + 40, yy + 34, x + w - 40, yy + 34, RULE); }));
          } else if (u < c.buy) { // the bidding
            p.sword(x + 134, y + 138, 178, 0.6, { glow: 0.5 }); p.text('Greywake', x + 250, y + 90, 40, PEN, { face: DISPLAY, weight: 500 }); p.text('sold by Tobin', x + 250, y + 126, 26, PENCIL);
            // Time left, from the listing's own dates.
            const l = d.call('auction.list')?.res, l3 = d.call('auction.bid3')?.res?.listing; if (l && l3) {
              const start = +new Date(l.created_at), first = +new Date(l.expires_at), last = +new Date(l3.expires_at), total = last - start, now = u < c.late ? mix(start + 1500, first - 3400, (u - c.bid1) / (c.late - c.bid1)) : u < c.bid3 ? mix(first - 3400, first - 2400, (u - c.late) / (c.bid3 - c.late)) : u < c.sold ? mix(first - 2400, last, (u - c.bid3) / (c.sold - c.bid3)) : last;
              const end = u < c.bid3 + 0.6 ? first : mix(first, last, easeOut((u - c.bid3 - 0.6) / 0.6)), bx = x + 250, bw = w - 300, at = (t) => bx + bw * (t - start) / total;
              p.box(bx, y + 160, at(end) - bx, 16, 8, 'rgba(29,26,22,.14)'); p.box(bx, y + 160, Math.max(10, at(Math.min(now, end)) - bx), 16, 8, u > c.late ? BRICK : OCHRE); if (u > c.bid3 + 0.6) p.box(at(first), y + 160, at(end) - at(first), 16, 0, 'rgba(62,90,44,.45)');
              const left = Math.max(0, (end - now) / 1000); p.text(u < c.sold ? `${left.toFixed(1)} s left` : 'Closed', bx, y + 214, 28, u > c.late && u < c.sold ? BRICK : PEN, { weight: 500 }); if (u > c.bid3 + 0.9 && u < c.sold) p.text('extended', x + w - 50, y + 214, 28, MOSS, { align: 'right', weight: 500 });
            }
            const rows = [[c.bid1, 'isolde', b(1), c.bid2 + 0.9], [c.bid2, 'mira', b(2), c.bid3 + 0.9], [c.bid3, 'isolde', b(3)]];
            rows.forEach(([a, who, amount, over], i) => p.with(during(u, a + 0.6), () => { const yy = y + 292 + i * 78, out = over && u > over; p.crest(who, x + 72, yy - 10, 26); p.text(naming(who), x + 118, yy, 32, out ? PENCIL : PEN, { weight: out ? 400 : 500 }); p.digits(num(amount), x + 440, yy, 38, out ? PENCIL : PEN, { align: 'right' }); if (out) { p.with(during(u, over), () => p.text(`${num(amount)} returned`, x + w - 50, yy, 28, MOSS, { align: 'right', weight: 500 })); } else p.text(u > c.sold ? 'wins' : 'held in escrow', x + w - 50, yy, 28, OCHRE, { align: 'right', weight: 500 }); p.line(x + 40, yy + 30, x + w - 40, yy + 30, RULE); }));
            if (u > c.sold && sold) p.with(during(u, c.sold + 0.5), () => { const li = sold.listing, tax = li.highest_bid - li.payout_amount; [['Tobin receives', li.payout_amount], ['Tax, taken out of the game', tax], ['Deposit back to Tobin', li.listing_deposit]].forEach(([l2, v], i) => p.with(during(u, c.sold + 0.5 + i * (this.voice ? 1.5 : 0)), () => { p.text(l2, x + 50, y + 524 + i * 40, 28, PENCIL); p.digits(num(v), x + w - 50, y + 524 + i * 40, 32, PEN, { align: 'right' }); })); });
          } else { // buy now
            const r = d.call('auction.buyout')?.res, k = clamp((u - c.buy - 1.6) / 1); p.text('Ash Buckler', x + w / 2, y + 90, 40, PEN, { face: DISPLAY, weight: 500, align: 'center' }); p.shield(mix(x + 240, x + w - 240, easeInOut(k)), y + 270 - Math.sin(k * Math.PI) * 40, 88); p.crest('mira', x + 240, y + 440, 32); p.crest('tobin', x + w - 240, y + 440, 32);
            if (r) p.with(during(u, c.buy + 2.4), () => { p.text('Tobin pays', x + 60, y + 540, 28, PENCIL); this.purse(x + 216, y + 542, r.seller_net_payout + r.tax_burned); p.text('Mira receives', x + 430, y + 540, 28, PENCIL); this.purse(x + 624, y + 542, r.seller_net_payout); });
          }
        }, 0, (1 - during(u, 0.7)) * 40);
        this.note('Illustration. Your game draws the windows; the call beside each step is the engine.', during(u, 1.5));
        const at = [['list', { id: 'auction.list', who: 'The listing Tobin posts' }], ['search', { id: 'auction.search', who: 'Search, from a table made for browsing' }], ['bid1', { id: 'auction.bid1', name: 'auction.bid', who: 'Isolde bids' }], ['bid2', { id: 'auction.bid2', name: 'auction.bid', who: 'Mira bids', note: 'New bid and refund are one transaction.' }], ['bid3', { id: 'auction.bid3', name: 'auction.bid', who: 'Isolde bids again', mark: ['soft_close'] }], ['buy', { id: 'auction.buyout', who: 'Buy now, in two steps', size: 26 }]];
        at.forEach(([k, o], i) => { const a = c[k], e = at[i + 1] ? c[at[i + 1][0]] : 99; if (u >= a && u < e) this.panel(u, a, o); });
      },
    });

    // ------------------------------------------------------------ one sword, two buyers
    list.push(this.dupe());
    return list;
  }

  dupe() {
    const d = this.d, p = this.p, s = this.s, D = { ask: 6.2, naive: 10.4, both: 17.6, how: 20.6, many: 28, ours: 35.4, win: 40.4, why: 44.6, proof: 53, end: 61 };
    const nv = d.duels.naive, en = d.duels.engine, hero = d.mark('dupe.naive')?.v.hero ?? 0, n0 = nv[hero], e0 = en[0], base = d.began('dupe') ?? 0;
    const cx = W / 2, L = 470, R = W - 470, facts2 = d.proof('dupe')?.v ?? {}, after = d.mark('dupe.naive')?.v ?? {};
    // Both attempts on one real time line, drawn slower.
    const lanes = (u, a, dur, duel, ours) => {
      if (!duel) return; const t0 = Math.min(duel.x.a, duel.y.a), t1 = Math.max(duel.x.b, duel.y.b), span = t1 - t0, now = t0 + span * clamp((u - a) / dur, 0, 1.08), x0 = 640, x1 = W - 150, X = (t) => x0 + (x1 - x0) * (t - t0) / span;
      ['x', 'y'].forEach((k, i) => {
        const q = duel[k], y = 700 + i * 118, who = i ? 'jackdaw' : 'crow'; p.crest(who, M + 34, y - 10, 32); p.text(`Give it to ${naming(who)}`, M + 84, y, 32, IVORY, { weight: 500 }); p.text(i ? 'from server B' : 'from server A', M + 84, y + 32, 23, DIM);
        p.line(x0, y - 8, x1, y - 8, 'rgba(239,232,218,.16)', 3); const lost = q.c !== 'ok', color = ours ? (lost ? RED : GOLD) : RED;
        if (now > q.a) p.line(X(q.a), y - 8, X(Math.min(now, q.b)), y - 8, ours && lost ? 'rgba(239,106,76,.75)' : IVORY, 7);
        const dot = (t, label, up, c = IVORY) => { if (now >= t) p.with(clamp((now - t) / span * 22), () => { p.c.beginPath(); p.c.arc(X(t), y - 8, 10, 0, 7); p.c.fillStyle = c; p.c.fill(); p.text(label, clamp(X(t), x0 + 40, x1 - 60), y + (up ? -34 : 36), 24, c, { align: 'center' }); }); };
        if (!ours) { dot(q.st[0], 'owns 1: yes', true); dot(q.st[2], 'saved', false, RED); } else { if (lost && now > q.a) p.with(during(u, a + 0.6), () => p.text('waits for the first one to finish', (X(q.a) + X(q.b)) / 2, y - 34, 24, IVORY, { align: 'center' })); dot(q.b, lost ? 'refused' : 'delivered', false, color); }
      });
      p.text(`Replay of a recorded attempt, ${Math.round(dur * 1000 / span / (this.rate ?? 1))} times slower. The whole line is ${span.toFixed(0)} ms.`, M, 926, 23, DIM);
      return { now, X };
    };
    const field = (u, a, dur, list, ours) => { // one mark per sword
      const cols = 80, gap = 21.65, x0 = M, y0 = 430, shown = Math.floor(list.length * clamp((u - a) / dur)); let twice = 0;
      for (let i = 0; i < list.length; i++) { const x = x0 + (i % cols) * gap, y = y0 + Math.floor(i / cols) * 17.6, on = i < shown, two = on && list[i].x.c === 'ok' && list[i].y.c === 'ok', c = p.c; if (two) twice++; const fresh = on && shown - i < 60 && shown < list.length ? 1.5 : 1;
        c.fillStyle = !on ? 'rgba(239,232,218,.13)' : two ? RED : GOLD; if (two) { c.fillRect(x, y, 5 * fresh, 11); c.fillRect(x + 8, y, 5 * fresh, 11); } else c.fillRect(x + (on ? 3 : 4), y, (on ? 5 : 4) * fresh, 11); }
      return { shown, twice };
    };
    return {
      id: 'dupe', dur: 61, time: (u) => base + 400 + u * 160, look: (u) => ({ dim: mix(0.45, 0.86, smooth(5.8, 6.6, u)), blur: mix(0.55, 1, smooth(5.8, 6.6, u)), lamps: 0.7, hush: 0.4, tint: [1, 0.86, 0.72, 0.25] }), strip: () => 1,
      cam: [[0, [-13, 4.6, 6], [-15, 2.2, -7], 40], [6, [-9, 5, 15], [-8, 3, -7], 40], [19, [0, 13, 38], [0, 3.6, -3], 38], [61, [3, 14, 39], [0, 3.6, -3], 38]],
      cues: [[0, 'low'], [3.0, 'steel'], [D.ask, 'hold'], [D.naive, 'low'], [D.both, 'break'], [D.how, 'soft'], [D.many, 'rattle'], [D.many + 4, 'break', 0.7], [D.ours, 'low', 0.6], [D.win, 'chime'], [D.win + 0.5, 'refuse'], [D.why, 'soft'], [D.proof, 'swell'], [D.proof + 3.6, 'chime']],
      type: (u) => {
        this.heading(u, [
          [0.3, 3.1, 'Isolde’s account has been stolen.'], [3.2, D.ask - 0.1, 'The thief sends her sword to two friends.', 'From two servers, at the same instant.'],
          [D.naive, D.both - 0.1, 'First, the way most of us wrote it once.', 'Check, then write, inside a transaction. Running live beside TradeMaster.'],
          [D.both, D.how - 0.1, 'Now there are two.'], [D.how, D.many - 0.1, 'Both looked before either one wrote.'],
          [D.many, D.ours - 0.1, `The same attack ${num(nv.length)} times.`], [D.ours, D.win - 0.1, 'The same attack on TradeMaster.'], [D.win, D.why - 0.1, this.held('dupe', 'One gets it. The other gets an error.')],
          [D.why, D.proof - 0.1, 'The second one waits, looks again, and is refused.'], [D.proof, D.end + 1, `${num(facts2.attempts ?? 0)} attempts.`]]);
        const heroSword = (mode) => {
          const y = 420, up = Math.sin(u * 1.6) * 6;
          if (mode === 'wait') { p.sword(cx, y + 30 + up, 400, 0, { glow: 1.1 }); }
          return y;
        };
        const friends = (k, dimL = 1, dimR = 1) => p.with(k, () => { p.with(dimL, () => { p.crest('crow', L, 450, 62); p.text('Crow', L, 556, 36, IVORY, { face: DISPLAY, weight: 500, align: 'center' }); }); p.with(dimR, () => { p.crest('jackdaw', R, 450, 62); p.text('Jackdaw', R, 556, 36, IVORY, { face: DISPLAY, weight: 500, align: 'center' }); }); });
        if (u < D.ask) { p.with(during(u, 0.4), () => { heroSword('wait'); }); if (u > 3.2) { friends(during(u, 3.2)); const k = easeOut((u - 3.6) / 1); p.line(cx - 90, 440, mix(cx - 90, L + 90, k), 440, GOLD, 3); p.line(cx + 90, 440, mix(cx + 90, R - 90, k), 440, GOLD, 3); } p.with(during(u, 0.8, 3.1), () => p.text('Greywake', cx, 700, 40, IVORY, { face: DISPLAY, weight: 500, align: 'center' })); }
        if (u >= D.ask && u < D.naive) { heroSword('wait'); friends(1); p.line(cx - 90, 440, L + 90, 440, GOLD, 3); p.line(cx + 90, 440, R - 90, 440, GOLD, 3); if (!this.voice) s.title('Who gets the sword?', during(u, D.ask, D.naive - 0.1, 0.25), { x: cx, y: 760, size: 104, align: 'center', width: 1700 }); }
        if (u >= D.naive && u < D.how) { friends(1); lanes(u, D.naive + 0.6, D.both - D.naive - 0.8, n0, false); const k = easeInOut((u - D.both) / 0.55); if (u < D.both) p.sword(cx, 474, 290, 0, { glow: 0.8 }); else for (const side of [-1, 1]) p.sword(cx + side * mix(0, (R - cx) - 190, k), 474, 290, side * 0.16 * k, { glow: 0.5, tint: null }); }
        if (u >= D.how && u < D.many) p.with(during(u, D.how, D.many), () => { p.slate(M, 244, 1040, 640); p.text('The naive version, from the source of this demo', M + 40, 298, 24, DIM); p.code(this.code['naive.give'], M + 40, 352, 29, { mark: this.spot === 'look' ? ['self.look(&mut tx, from, item)'] : this.spot === 'write' ? ['self.save(&mut tx, from, item, have - 1)', 'self.add_one(&mut tx, to, item)'] : ['SELECT qty', 'SET qty = $3', 'have - 1'], lead: 1.32, reveal: clamp((u - D.how) / 0.8) });
          if (this.spot) return; const x = 1204, t0 = n0 ? Math.min(n0.x.a, n0.y.a) : 0; [['crow', n0?.x], ['jackdaw', n0?.y]].forEach(([who, q], i) => { if (q) p.with(during(u, D.how + 1 + i * 0.5), () => { const y = 320 + i * 170; p.crest(who, x + 34, y, 34); p.text(`at ${(q.st[0] - t0).toFixed(1)} ms: has 1, fine`, x + 92, y - 6, 32, IVORY); p.text(`at ${(q.st[2] - t0).toFixed(1)} ms: saved`, x + 92, y + 36, 32, RED); }); }); p.with(during(u, D.how + 2.6), () => p.para('Every test with one player at a time passes.', x, 700, 42, IVORY, 600, { weight: 500 })); });
        if (u >= D.many && u < D.ours) { const f = field(u, D.many + 0.4, 3.8, nv, false); p.with(1, () => { p.digits(num(f.shown), M, 360, 76, IVORY); p.text('swords sent to two people', M + p.width('2,000', 76, DISPLAY, 500) + 26, 356, 32, DIM); p.digits(num(f.shown + f.twice), 1010, 360, 76, f.twice ? RED : IVORY); p.text('swords in the world afterwards', 1010 + p.width('4,000', 76, DISPLAY, 500) + 26, 356, 32, DIM); }); }
        if (u >= D.ours && u < D.why) { const won = e0?.x.c === 'ok' ? 'crow' : 'jackdaw', k = easeInOut((u - D.win) / 0.6), to = won === 'crow' ? L : R; friends(1, u > D.win && won !== 'crow' ? 0.45 : 1, u > D.win && won === 'crow' ? 0.45 : 1); lanes(u, D.ours + 0.6, D.win - D.ours - 0.8, e0, true); p.sword(mix(cx, to + (won === 'crow' ? 190 : -190), k), 474, 290, 0, { glow: 0.9 });
          if (u > D.win + 0.4) { const o = won === 'crow' ? R : L; p.with(during(u, D.win + 0.4), () => p.text('UnauthorizedOwner', o, 616, 30, RED, { face: CODE, align: 'center' })); } }
        if (u >= D.why && u < D.proof) { const lost = e0?.x.c === 'ok' ? e0?.y : e0?.x; p.with(during(u, D.why, D.proof), () => { p.slate(M, 330, W - 2 * M, 540); p.text('The call, made by both servers', M + 40, 386, 24, DIM); p.code(reflow(this.code['engine.give'], 84), M + 40, 440, 30, { reveal: clamp((u - D.why) / 0.7) });
          p.with(during(u, D.why + 1.6), () => { p.line(M + 40, 590, W - M - 40, 590, 'rgba(239,232,218,.18)'); p.text('What the second one got back', M + 40, 634, 24, DIM); p.text(`Err(${lost?.c})`, M + 40, 686, 34, RED, { face: CODE }); const m = (lost?.m ?? '').replace(/`([0-9a-f]{8})-[0-9a-f-]+`/g, '`$1…`'); p.para(m, M + 40, 738, 27, IVORY, W - 2 * M - 80, { face: CODE }); });
          p.with(during(u, D.why + 3.2), () => p.text('Inside: SELECT … FOR UPDATE locks the sword’s row before anything is checked. Then the check runs.', M + 40, 838, 30, IVORY)); }); }
        if (u >= D.proof) { const f = field(u, D.proof + 0.4, 3.2, en, true); p.digits(num(f.shown), M, 360, 76, IVORY); p.text('swords, each delivered once', M + p.width('2,000', 76, DISPLAY, 500) + 26, 356, 32, DIM); p.with(during(u, D.proof + 3.6), () => { p.digits(num(f.twice), 1010, 360, 76, GOLD); p.text('duplicated', 1010 + p.width(num(f.twice), 76, DISPLAY, 500) + 26, 356, 32, DIM); }); }
      },
    };
  }
}

const ORDER = 'what map loot craft trade auction wallet keep trace tools events languages dupe retry kill database rolling sellers stolen scale tamper audit limits try'.split(' ');
// Seconds left off the end of a scene in the full version.
const FULL = { loot: -1, craft: -1, trade: -1, auction: -1, wallet: -1, trace: -1, tools: -0.6, events: -1.4, languages: -1, dupe: -2, retry: -1, kill: -2, database: -2.5, rolling: -2, sellers: -1.6, stolen: -2, scale: -1.5, tamper: -1.5, audit: -1.5, limits: -1 };
// The short version: scenes and the part of each, in seconds.
const SHORT = [['what', 0.4, 8.4], ['map', 8.8, 17.4], ['trade', 10.6, 24.0], ['trade', 27.2, 31.4], ['auction', 12.8, 24.0], ['auction', 24.0, 26.8], ['dupe', 0.2, 20.4], ['dupe', 28, 32.4], ['dupe', 35.4, 44.4], ['kill', 4, 9.6], ['kill', 11.3, 15.4], ['kill', 29.0, 33.6], ['database', 4.0, 15], ['scale', 4, 14], ['audit', 7.2, 21.4], ['try', 6.2, 21]];
