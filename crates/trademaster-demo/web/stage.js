// Puts a moment of the log on the screen: the world, and the layer of type above it.

import { World, islandAt, ground, ISLAND, BEAM, clamp, mix, mix3, smooth, hash } from './world.js';
import { Pen, W, H, M, IVORY, GOLD, RED, DIM, FAINT, DISPLAY, CODE, TEXT, easeOut, easeInOut, during, num } from './draw.js';
import { isWrite } from './data.js';

// How long a light is on its way, in milliseconds of the log. The calls themselves take a few
// hundredths of a second, too short to see.
const OUT = 640, BACK = 560, MOVE = 1500;
const WARM = [1.0, 0.60, 0.26], GOLDEN = [1.0, 0.70, 0.28], PALE = [0.42, 0.56, 0.66], EMBER = [1.0, 0.20, 0.08];

export class Stage {
  constructor(canvas, data) {
    this.world = new World(canvas); this.data = data;
    const k = canvas.width / W; this.page = new OffscreenCanvas(W * k, H * k); this.pen = new Pen(this.page.getContext('2d'), k); this.seats = [];
  }
  // A player's spot on their island.
  seat(p) {
    return this.seats[p] ??= (() => {
      const a = hash(p * 1.37 + 2) * Math.PI * 2, r = Math.sqrt(hash(p * 2.11 + 5)) * ISLAND * 0.86;
      return [Math.cos(a) * r, 0.16 + 0.32 * hash(p * 3.3), Math.sin(a) * r, 0.55 + 0.9 * hash(p * 4.7)];
    })();
  }
  spot(p, slot) { const s = this.seat(p), i = islandAt(slot); return [i[0] + s[0], ground(s[0], s[2], slot) + s[1], i[2] + s[2]]; }
  // Position and strength of a player's lamp.
  lamp(p, T) {
    const h = this.data.homeAt(p, T); if (!h) return null;
    const here = this.spot(p, h.s), lag = hash(p * 9.1) * 1100, k = clamp((T - h.t - lag) / MOVE);
    if (h.from !== h.s && k < 1) {
      const from = this.spot(p, h.from), e = easeInOut(k), q = mix3(from, here, e), arc = Math.sin(e * Math.PI);
      // Boats go around the middle, not through it.
      const d = Math.hypot(q[0], q[2]), want = Math.max(d, 7.2 * arc), f = d > 0.01 ? want / d : 1;
      return { at: [q[0] * f + (d <= 0.01 ? want : 0), q[1] * (1 - arc * 0.7) + 0.25 * arc, q[2] * f], on: 1 + arc * 1.2, adrift: 0 };
    }
    if (T >= h.t && h.from === h.s && T - h.t < 1200) return { at: here, on: clamp((T - h.t - lag) / 300), adrift: 0 };
    const s = this.data.serverAt(h.s, T);
    if (s?.st === 'killed') {
      const since = T - s.t, out = easeOut(since / 2200) * (0.35 + 0.5 * hash(p * 6.7)), i = islandAt(h.s);
      return { at: [mix(here[0], i[0] + (here[0] - i[0]) * 1.6, out), mix(here[1], 0.2, out), mix(here[2], i[2] + (here[2] - i[2]) * 1.6, out)], on: 0.55, adrift: smooth(0, 160, since) };
    }
    return { at: here, on: 1, adrift: 0 };
  }
  tilt(T) {
    const s = this.data.sumAt(T); if (!s || s.down) return this.lastTilt ?? 0;
    const i = this.data.sums.indexOf(s), before = this.data.sums.slice(0, i).findLast((q) => !q.down), lean = (q) => clamp((q?.missing ?? 0) / 1e6, -1, 1) * 0.2;
    const x = clamp((T - s.t) / 1400), k = 1 - Math.pow(1 - x, 3) * Math.cos(x * 9);
    return this.lastTilt = mix(lean(before), lean(s), k) + 0.006 * Math.sin(T / 1700);
  }
  // opts: cam {eye, at, fov}, time (seconds, for water and flicker), stretch (>1 keeps lights
  // longer when the log runs faster), dim, blur, fade, tint, hush (0..1 hides lights)
  draw(T, opts) {
    const { world, data } = this, { cam, time } = opts, stretch = opts.stretch ?? 1, hush = 1 - (opts.hush ?? 0);
    world.setCamera(cam.eye, cam.at, cam.fov ?? 36); world.begin();
    const islands = [...Array(8).keys()].map((slot) => {
      const events = data.servers[slot] ?? [], first = events[0], s = data.serverAt(slot, T);
      if (!s) return { show: 0, life: 0, heat: 0 };
      const age = T - s.t, left = s.st === 'stopped' && slot >= (data.setup?.servers ?? 8), show = smooth(0, 1500, T - first.t) * (left ? 1 - smooth(1200, 3600, age) : 1);
      const life = { serving: smooth(0, 500, age), starting: 0.05 + 0.1 * Math.max(0, Math.sin(age / 90)), draining: 1, stopping: 1, stopped: 1 - smooth(0, 500, age), killed: age < 420 ? (Math.sin(age / 17) > 0.2 ? 0.7 : 0) * (1 - age / 420) : 0 }[s.st] ?? 0;
      return { show, life, heat: s.st === 'killed' ? Math.exp(-age / 620) * 1.6 : 0, s };
    });
    const db = data.dbAt(T), since = T - db.t, up = db.st === 'up';
    const focus = opts.focus ?? {}, of = (k) => focus[k] ?? 1; islands.forEach((i, n) => { i.life *= Array.isArray(focus.islands) ? focus.islands[n] ?? 1 : of('islands'); });
    const vault = (up ? smooth(0, 900, since) : db.st === 'killed' ? Math.max(0, 1 - since / 350) * (Math.sin(since / 15) > 0 ? 1 : 0.2) : db.st === 'starting' ? 0.06 + 0.08 * Math.max(0, Math.sin(since / 120)) : 0) * of('vault');
    const rate = data.rate(T, 700);
    // Players
    for (let p = 0; p < data.homes.length; p++) {
      const l = this.lamp(p, T); if (!l) continue;
      const s = this.seat(p), on = l.on * (0.72 + 0.28 * Math.sin(time * (0.8 + s[3]) + p * 2.4)) * (0.45 + 0.75 * s[3]) * (opts.lamps ?? 1) * of('lamps') * (focus.lampsOf === undefined || data.homeAt(p, T)?.s === focus.lampsOf ? 1 : 0.12), c = mix3(WARM, EMBER, l.adrift);
      world.light(...l.at, 0.10 + 0.055 * s[3], c[0] * on * 1.9, c[1] * on * 1.9, c[2] * on * 1.9, 0.8);
    }
    islands.forEach((i, slot) => { if (i.life > 0.02) { const p = islandAt(slot); world.light(p[0], 4.05, p[2], 0.62, 1.7 * i.life, 1.0 * i.life, 0.42 * i.life, 1.2); } });
    // Calls
    if (hush > 0.01) for (const o of data.around(T, (OUT + BACK) * stretch)) this.call(o, T, time, stretch, focus.solo ? (o === focus.solo ? 3 : 0.10) : hush * of('calls'));
    for (const extra of opts.extra ?? []) world.light(...extra);
    const work = clamp(rate / 700, 0, 1.6);
    if (vault > 0.02) world.light(0, BEAM.y, 0, 0.9 + work * 0.35, 2.1 * vault, 1.35 * vault, 0.55 * vault, 1.4);
    world.render({ time, tilt: opts.tilt ?? this.tilt(T), vault: vault * (0.75 + work * 0.35), vaultHeat: up ? 0 : Math.exp(-(T - (data.db.findLast((d) => d.st === 'killed' && d.t <= T)?.t ?? -1e9)) / 900) * 0.8, islands,
      dim: opts.dim, blur: opts.blur, fade: opts.fade, tint: opts.tint }, this.page);
  }
  call(o, T, time, stretch, hush) {
    const out = OUT * stretch, back = BACK * stretch, w = this.world, arrive = o.t + out, leave = Math.max(arrive, o.e), write = isWrite(o);
    if (T > leave + back) return;
    if (!o.a) { const l = this.lamp(this.data.who(o), o.t); o.a = l ? l.at : this.spot(0, o.s); const a = hash(o.t * 3.1) * Math.PI * 2; o.b = [Math.cos(a) * 2.2, 1.5 + 1.2 * hash(o.t * 1.9), Math.sin(a) * 2.2]; o.h = 2.2 + 2.4 * hash(o.t * 5.3); }
    const path = (k) => { const q = mix3(o.a, o.b, k); q[1] += Math.sin(k * Math.PI) * o.h; return q; };
    const col = write ? GOLDEN : PALE, power = (write ? 3.4 : 1.7) * hush, size = write ? 0.17 : 0.12;
    const trail = (k, dir, c) => { for (let i = 0; i < 7; i++) { const q = k - dir * i * 0.017; if (q < 0 || q > 1) continue; const f = Math.pow(1 - i / 7, 1.7) * smooth(0, 0.05, k) * power; w.light(...path(q), size * (1 - i * 0.09), c[0] * f, c[1] * f, c[2] * f, i ? 0.2 : 1); } };
    if (T < arrive) trail(easeInOut((T - o.t) / out) * 0.999, 1, col);
    else if (T < leave) { // waiting for the database, circling around it
      const a = Math.atan2(o.b[2], o.b[0]) + (T - arrive) / 5200, r = 5.7 + 1.5 * hash(o.t * 8.8), f = smooth(0, 500, T - arrive), y = 0.5 + 2.3 * hash(o.t * 1.9) + 0.12 * Math.sin(time * 2 + o.t);
      w.light(mix(o.b[0], Math.cos(a) * r, f), mix(o.b[1], y, f), mix(o.b[2], Math.sin(a) * r, f), size * 1.1, col[0] * power, col[1] * power * 0.85, col[2] * power * 0.7, 1);
    } else {
      const no = o.c !== 'ok', c = no ? EMBER : col; trail(1 - easeInOut((T - leave) / back), -1, c);
    }
  }

  // ---------------------------------------------------------------- the layer of type
  // `ring` draws attention, `only` to one part: `bar`, `missing` or `dupes`.
  strip(T, alpha = 1, ring = 0, only = null) {
    const p = this.pen, s = this.data.sumAt(T); if (!s || alpha <= 0) return;
    const last = s.down ? this.data.sums.findLast((q) => q.t <= T && !q.down) : s, bad = !s.down && (s.missing !== 0 || s.dupes !== 0), y = H - 116;
    p.with(alpha, () => {
      p.box(0, y, W, 116, 0, bad ? 'rgba(58,16,8,.94)' : 'rgba(7,11,13,.90)'); p.line(0, y, W, y, bad ? RED : 'rgba(224,176,86,.55)', 2);
      const single = only === 'missing' || only === 'dupes';
      const cell = (x, label, value, color, id) => p.with(single && id !== only ? 0.22 : 1, () => { p.text(label, x, y + 40, 23, DIM); p.digits(value, x, y + 88, 42, color); });
      cell(M, 'Gold created', num(last?.made ?? 0), IVORY); cell(M + 356, 'Gold in the world', num(last?.world ?? 0), IVORY); cell(M + 712, 'Paid in fees', num(last?.burned ?? 0), IVORY);
      p.line(M + 934, y + 24, M + 934, y + 92, 'rgba(239,232,218,.22)');
      if (s.down) { p.text('Counting stopped', M + 974, y + 40, 23, RED); p.text('no database', M + 974, y + 88, 42, IVORY, { face: DISPLAY, weight: 500 }); } else {
        const m = s.missing; cell(M + 974, m < 0 ? 'Gold from nowhere' : 'Gold missing', num(Math.abs(m)), m === 0 ? GOLD : RED, 'missing'); cell(M + 1226, 'Swords duplicated', num(s.dupes), s.dupes === 0 ? GOLD : RED, 'dupes');
      }
      if (ring > 0) for (const [id, x, w] of [['missing', M + 954, 200], ['dupes', M + 1206, 236], ['bar', M - 28, W - 2 * M + 56]]) if (only ? id === only : id !== 'bar') p.with(ring, () => p.box(x, y + 10, w, 94, 8, null, GOLD, 4));
      ['TradeMaster’s books,', 'counted live from', 'the raw tables'].forEach((l, i) => p.text(l, W - M, y + 38 + i * 26, 21, DIM, { align: 'right' }));
    });
  }
  hud(T, alpha = 1) {
    const p = this.pen, d = this.data; if (!d.setup) return;
    p.with(alpha, () => {
      const n = d.setup.players, r = d.rate(T, 1000); let x = W - M; const y = 66;
      const put = (value, label) => { const w = p.text(label, x, y, 24, DIM, { align: 'right' }); x -= w + 10; p.digits(value, x, y, 34, IVORY, { align: 'right' }); x -= p.width(value, 34, DISPLAY, 500) + 38; };
      put(num(r), 'calls a second'); put(num(n), 'players online');
    });
  }
  // Names above the islands and the database.
  labels(T, alpha = 1, { servers = true, database = true, size = 27 } = {}) {
    const p = this.pen, w = this.world;
    if (servers) this.data.servers.forEach((l, slot) => {
      const s = this.data.serverAt(slot, T); if (!s || (s.st === 'stopped' && slot >= (this.data.setup?.servers ?? 8))) return; const i = islandAt(slot), [x, y] = w.project([i[0], 5.3, i[2]]); if (x < 60 || x > W - 60 || y < 60) return;
      const count = this.count(slot, T), dead = s.st === 'killed', state = { serving: `${num(count)} players`, starting: 'starting', draining: 'handing over its players', stopping: 'stopping', stopped: 'stopped', killed: 'killed (SIGKILL)' }[s.st];
      p.with(alpha, () => { p.text(`Server ${slot + 1}`, x, y - 26, size, dead ? RED : IVORY, { face: DISPLAY, weight: 500, align: 'center' }); p.text(state, x, y + 3, 22, dead ? RED : DIM, { align: 'center' }); });
    });
    if (database) { const [x, y] = w.project([0, 11.0, 0]), db = this.data.dbAt(T), t = { up: 'PostgreSQL', killed: 'PostgreSQL, killed', down: 'PostgreSQL, down', starting: 'PostgreSQL, starting' }[db.st]; p.with(alpha, () => p.text(t, x, y, size, db.st === 'up' ? GOLD : RED, { face: DISPLAY, weight: 500, align: 'center' })); }
  }
  count(slot, T) {
    if (this.counted?.T !== T) { const n = Array(8).fill(0); for (let q = 0; q < this.data.homes.length; q++) { const h = this.data.homeAt(q, T); if (h) n[h.s]++; } this.counted = { T, n }; }
    return this.counted.n[slot];
  }
  // Large type at the left: one thought at a time.
  title(text, alpha, { y = 190, size = 84, width = 1200, color = IVORY, x = M, align } = {}) {
    let h = 0; this.pen.with(alpha, () => { const c = this.pen.c; c.shadowColor = 'rgba(4,8,10,.75)'; c.shadowBlur = 26 * this.pen.k; h = this.pen.para(text, x, y, size, color, width, { face: DISPLAY, weight: 500, lead: 1.1, align }); }, 0, (1 - alpha) * 16); return h;
  }
  body(text, alpha, { y = 300, size = 38, width = 980, color = IVORY, x = M, align } = {}) {
    let h = 0; this.pen.with(alpha, () => { const c = this.pen.c; c.shadowColor = 'rgba(4,8,10,.8)'; c.shadowBlur = 18 * this.pen.k; h = this.pen.para(text, x, y, size, color, width, { lead: 1.34, align }); }, 0, (1 - alpha) * 12); return h;
  }
}
export { during, easeOut, easeInOut, num, TEXT, CODE };
