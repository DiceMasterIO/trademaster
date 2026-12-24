// The narrated film. Each line of the script has its shots: a scene, and which moment of the
// scene belongs to which word. The voice sets the pace; the picture waits for it.

import { clamp, mix, smooth, islandAt } from './world.js';
import { IVORY, GOLD, RED, DIM, PEN, PENCIL, RULE, OCHRE, DISPLAY, CODE, W, M, easeOut, easeInOut, during, num } from './draw.js';
import { Film } from './scenes.js';
import { playerName } from './data.js';

const LEAD = 1.4, GAP = 0.85, BORDER = 1.9; // seconds before the film, between lines, between chapters
const CX = W / 2;
// The same measure as `weight` in narration.rs: punctuation takes time as well.
const weight = (text) => [...text].reduce((a, c) => a + (',:'.includes(c) ? 4 : '.?!'.includes(c) ? 7 : 1), 0);

const posed = (keys, u) => {
  let i = 0; while (i + 1 < keys.length && keys[i + 1][0] <= u) i++;
  const a = keys[i], b = keys[Math.min(i + 1, keys.length - 1)], k = a === b ? 0 : easeInOut((u - a[0]) / (b[0] - a[0])), m = (x, y) => x.map((v, n) => mix(v, y[n], k));
  return { eye: m(a[1], b[1]), at: m(a[2], b[2]), fov: mix(a[3], b[3], k) };
};

export class Narrated {
  constructor(stage, data, code, lines, draft, measured, part) {
    this.measured = measured;
    this.doubts = [];
    this.f = new Film(stage, data, code, null); this.wait = this.f.wait; this.s = stage; this.d = data; this.p = stage.pen; this.lines = lines; this.p.instant = true; this.f.measured = measured;
    const own = this.own(), scenes = new Map([...this.f.all, ...own].map((x) => [x.id, x])), plan = this.plan();
    this.chapters = [...new Set(lines.map((l) => l.chapter))]; this.shots = []; this.placed = [];
    // A part can be given by its first and last line. Only what is shown has to be true.
    const wanted = /^\d\d-\d\d:/.test(part ?? '') ? part.split(':') : null; let t = LEAD;
    lines.forEach((l, i) => {
      const given = plan[l.id]; if (!given) throw new Error(`no picture for line ${l.id}`);
      if (!wanted || (l.id >= wanted[0] && l.id <= wanted[1])) for (const [name, held] of [...(given.needs ?? []), ['its recording is of the current text', !l.outdated]]) if (!held) { const what = `line ${l.id} says "${l.text}", but this does not hold: ${name}`; if (!draft) throw new Error(what); this.doubts.push(what); }
      const next = lines[i + 1], gap = !next ? 3.5 : next.chapter !== l.chapter ? BORDER : GAP, end = t + l.secs + gap + (given.after ?? 0);
      // When a word is spoken: known if the voice was aligned, otherwise from its place in the line.
      const when = (w) => { if (typeof w === 'number') return t + w * l.secs; const at = l.text.toLowerCase().indexOf(w.toLowerCase()); if (at < 0) throw new Error(`line ${l.id} does not say "${w}"`); if (l.words) return t + l.words[l.text.slice(0, at).split(' ').length - 1]; return t + weight(l.text.slice(0, at)) / weight(l.text) * l.secs; };
      this.placed.push({ ...l, t, end });
      given.shots.forEach((shot, n) => {
        const scene = scenes.get(shot.scene); if (!scene) throw new Error(`no scene ${shot.scene}`);
        const from = n ? when(shot.at) - 0.12 : i ? t - 0.25 : 0, to = given.shots[n + 1] ? when(given.shots[n + 1].at) - 0.12 : next ? end - 0.25 : end;
        const keys = (shot.keys ?? [[0, 0], [1, l.secs]]).map(([w, u]) => [w === 0 && n === 0 ? from : w === 1 ? to : Math.max(from, when(w) - 0.1), u]);
        if (keys[0][0] > from) keys.unshift([from, Math.max(0, keys[0][1] - (keys[0][0] - from))]);
        const before = this.shots.at(-1), glide = !!before && before.scene === scene && before.p === shot.p && Math.abs(before.keys.at(-1)[1] - keys[0][1]) < 1.6;
        this.shots.push({ line: l.id, chapter: l.chapter, title: l.title, scene, from, to, keys, glide, label: shot.label, p: shot.p, spots: (shot.spots ?? []).map(([w, name]) => [when(w) - 0.1, name]), ring: shot.ring, cut: n > 0 });
      });
      t = end;
    });
    this.length = t; this.span = wanted ? [Math.max(0, this.placed.find((l) => l.id === wanted[0]).t - 0.6), this.placed.find((l) => l.id === wanted[1]).end] : null;
    // The payment whose light is followed is one made at that very moment of the run.
    const then = this.life(this.shots.find((x) => x.scene.id === 'guide' && x.keys[0][1] >= 20).from); this.first = data.ops.find((o) => o.t > then && o.o === 'pay' && o.c === 'ok' && o.s === 0 && data.homeAt(o.p, o.t)) ?? data.ops[0];
    // Shots of one scene in a row share a clock, so that the sea behind them moves on.
    let start = 0; this.shots.forEach((x, i) => { if (!i || this.shots[i - 1].scene !== x.scene) start = x.from; x.entered = start; });
    this.cues = { lines: this.placed.map(({ id, t: at }) => ({ id, t: at })), sounds: this.sounds() };
  }
  shotAt(t) { return this.shots.findLast((x) => x.from <= t) ?? this.shots[0]; }
  // The moment of the scene, and how fast it runs.
  moment(x, t) {
    const k = x.keys, i = Math.max(0, k.findLastIndex(([at]) => at <= t)), [t0, u0] = k[i], next = k[i + 1]; if (!next) return [u0, 1];
    const [t1, u1] = next, span = t1 - t0, way = u1 - u0; if (span <= 0) return [u1, 1];
    if (x.scene.flow || way >= span) return [mix(u0, u1, clamp((t - t0) / span)), way / span];
    // Plays at its own speed, waits, and gets to the next key just in time.
    const tail = Math.min(0.5, way / 2), rest = u1 - tail; return [t > t1 - tail ? u1 - (t1 - t) : Math.min(u0 + (t - t0), rest), 1];
  }
  clock(x, u, t) { const c = x.scene; if (c.at) return c.at(u, t, x); if (c.flow) return c.time(u, t); if (c.act === 1) return this.life(t); return c.time(0) + (t - x.entered) * 130; }
  life(t) { const from = (this.d.began('day') ?? 0) - 4000, end = (this.d.began('dupe') ?? this.d.last) - 1500; return Math.min(from + t * 1000, end); }

  frame(t) {
    const x = this.shotAt(t), [u, rate] = this.moment(x, t), T = this.clock(x, u, t), f = this.f, p = this.p, s = this.s, sc = x.scene;
    f.rate = rate; f.spot = x.spots.findLast(([at]) => at <= t)?.[1] ?? null; f.arg = x.p; this.sinceSpot = t - (x.spots.findLast(([at]) => at <= t)?.[0] ?? t);
    const cam = posed(sc.cam, u), look = { ...(sc.look?.(u, T, t) ?? {}) }, after = this.shots[this.shots.indexOf(x) + 1];
    cam.eye = [cam.eye[0] + Math.sin(t * 0.11) * 0.5, cam.eye[1] + Math.sin(t * 0.083 + 1) * 0.22, cam.eye[2]];
    const soft = x.cut ? 0.22 : 0.4, edge = Math.min(x.glide ? 1 : smooth(0, soft, t - x.from), after && !after.glide ? 1 - smooth(-soft * 0.8, 0, t - x.to) : 1);
    p.clear(); s.world.setCamera(cam.eye, cam.at, cam.fov);
    p.c.globalAlpha = edge; sc.type(u, T, t); p.c.globalAlpha = 1;
    if (!sc.bare) s.strip(T, 1, x.ring ? 0.7 + 0.3 * Math.sin((t - x.from) * 4) : 0, x.ring ? f.spot : null);
    this.furniture(x, t, edge);
    if (sc.flow && !sc.bare && (look.blur ?? 0) < 0.5) this.pace(x, t);
    s.draw(T, { cam, time: t, ...look, fade: (look.fade ?? 1) * mix(0.18, 1, edge) * smooth(0, 1.6, t) * (1 - smooth(this.length - 1.8, this.length - 0.1, t)) });
  }
  // Where we are, and a few words on what is shown.
  furniture(x, t, edge) {
    const p = this.p, n = this.chapters.indexOf(x.chapter), first = this.shots.find((q) => q.chapter === x.chapter).from, a = during(t, first + 0.4, undefined, 0.6);
    p.with(a, () => {
      p.text(String(n + 1), M, 78, 30, GOLD, { face: DISPLAY, weight: 500 }); p.text(x.title, M + (n > 8 ? 46 : 30), 78, 30, IVORY, { face: DISPLAY, weight: 500 });
      for (let i = 0; i < this.chapters.length; i++) p.box(M + i * 22, 98, 16, 4, 2, i < n ? 'rgba(224,176,86,.55)' : i === n ? GOLD : 'rgba(239,232,218,.20)');
    });
    if (this.doubts.length) p.text('DRAFT', W - M, 78, 40, RED, { face: DISPLAY, weight: 500, align: 'right' });
    if (x.label) p.with(edge * during(t, x.from + 0.15, undefined, 0.5), () => { p.c.shadowColor = 'rgba(4,8,10,.85)'; p.c.shadowBlur = 24 * p.k; p.text(x.label, M, 196, 58, IVORY, { face: DISPLAY, weight: 500 }); });
  }
  // Says so when the picture runs slower or faster than what happened.
  pace(x, t) {
    const T = (q) => { const y = this.shotAt(q); return y === x ? this.clock(y, this.moment(y, q)[0], q) : null; }, a = T(t - 0.1), b = T(t + 0.1); if (a === null || b === null) return;
    const r = (b - a) / 200, text = r < 0 ? '' : r < 0.02 ? 'Picture held still' : r < 0.88 ? `Shown ${(1 / r).toFixed(1)} times slower` : r > 1.13 ? `Shown ${r.toFixed(1)} times faster` : '';
    if (text) this.p.text(text, W - M, 944, 23, DIM, { align: 'right' });
  }
  // Sounds sit at moments of a scene; this finds when the voice brings each of them.
  sounds() {
    const out = []; let last = null;
    for (let t = 0; t < this.length; t += 1 / 60) {
      const x = this.shotAt(t), [u] = this.moment(x, t), from = last && (last.x === x || (last.x.scene === x.scene && x.glide)) ? last.u : u - 0.0001;
      for (const [at, name, power = 1] of x.scene.cues ?? []) if (at > from && at <= u) out.push({ t: +t.toFixed(3), name, power, line: x.line });
      last = { x, u };
    }
    this.shots.forEach((x, i) => { if (i && x.chapter !== this.shots[i - 1].chapter) out.push({ t: +x.from.toFixed(3), name: 'whoosh', power: 0.35, line: x.line }); });
    return out.sort((a, b) => a.t - b.t);
  }

  // ---------------------------------------------------------------- scenes only this film has
  own() {
    const { d, s, p, f } = this, K = d.mark('kill.open')?.v.at ?? 0, day = (d.began('day') ?? 0) - 4000, sea = [[0, [-3, 8, 34], [0, 5, -4], 38], [30, [3, 9, 33], [0, 5, -4], 38]], list = [], add = (x) => list.push(x);
    const shade = (top) => { const g = p.c.createLinearGradient(0, top, 0, 964); g.addColorStop(0, 'rgba(5,9,12,0)'); g.addColorStop(0.5, 'rgba(5,9,12,.85)'); g.addColorStop(1, 'rgba(5,9,12,.92)'); p.c.fillStyle = g; p.c.fillRect(0, top, W, 1080 - top); };
    // Rows of text next to a pointer line: to its right, or to its left where that would leave the
    // picture. Never across it.
    const beside = (line, rows) => { const wide = Math.max(...rows.map(([text, , size, , o]) => p.width(text, size, o.face, o.weight))), right = line + 22 + wide <= W - M; for (const [text, y, size, color, o] of rows) p.text(text, right ? line + 22 : line - 22, y, size, color, { ...o, align: right ? 'left' : 'right' }); };
    const calm = (dim = 0.74) => () => ({ dim, blur: 1, lamps: 0.8 }), town = islandAt(0), alone = [1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1];
    const name = (text, x, y, size = 36) => p.text(text, x, y, size, IVORY, { face: DISPLAY, weight: 500, align: 'center' });
    const arrow = (x1, x2, y, k, color) => { if (k <= 0) return; const x = mix(x1, x2, easeInOut(k)), way = Math.sign(x2 - x1); p.line(x1, y, x, y, color, 6); p.c.beginPath(); p.c.moveTo(x + way * 24, y); p.c.lineTo(x - way * 4, y - 16); p.c.lineTo(x - way * 4, y + 16); p.c.fillStyle = color; p.c.fill(); };
    const turning = (x, y, len, u, glow = 1) => { const c = p.c; c.save(); c.translate(x, y); c.scale(Math.cos(0.95 * Math.sin(u * 0.75)), 1); p.sword(0, 0, len, 0, { glow }); c.restore(); };
    const halo = (x, y, r, a = 1) => { const g = p.c.createRadialGradient(x, y, 0, x, y, r); g.addColorStop(0, `rgba(255,196,110,${0.95 * a})`); g.addColorStop(0.12, `rgba(255,196,110,${0.5 * a})`); g.addColorStop(1, 'rgba(255,196,110,0)'); p.c.fillStyle = g; p.c.fillRect(x - r, y - r, 2 * r, 2 * r); };
    const drum = (x, y, r) => { const c = p.c, disc = (Y, color) => { c.beginPath(); c.ellipse(x, Y, r, r * 0.32, 0, 0, 7); c.fillStyle = color; c.fill(); }; p.box(x - r, y - r * 0.7, 2 * r, r * 1.4, 0, '#96702b'); disc(y + r * 0.7, '#96702b'); disc(y - r * 0.7, '#d3a551'); };

    add({ id: 'deal', act: 1, bare: true, cam: [[0, [-9, 2.4, 24], [-14, 3.2, -6], 36], [5.5, [-8.6, 2.6, 24.5], [-14, 3.2, -6], 36], [8.5, [-24, 5, 30], [-42, 4, -8], 38], [20, [-25, 5.4, 31], [-43, 4, -8], 38]], look: (u) => ({ dim: mix(0.25, 0.7, smooth(6, 7.5, u)), blur: mix(0.35, 0.9, smooth(6, 7.5, u)) }), cues: [[0.2, 'dawn'], [2.4, 'soft'], [3.2, 'soft'], [7.4, 'soft'], [10.4, 'coin']],
      type: (u) => {
        const k = easeInOut((u - 2) / 2.4), L = mix(-80, 520, k), R = mix(W + 80, W - 520, k); halo(L, 520, 150); halo(R, 520, 150);
        if (u < 7) { turning(CX, 540, 560, u, 1.2); return; }
        const g = clamp((u - 7.4) / 1.6), c = clamp((u - 10.2) / 1.4); name('She', L, 650, 40); name('He', R, 650, 40);
        arrow(L + 110, R - 130, 430, g, IVORY); p.sword(mix(L + 40, R - 40, easeInOut(g)), 330, 190, 0.6, { glow: 0.8 });
        arrow(R - 110, L + 130, 610, c, GOLD); if (c > 0) p.coin(mix(R - 40, L + 40, easeInOut(c)), 690, 34);
      } });
    add({ id: 'crowd', bare: true, flow: true, at: (u, t) => u < 5 ? this.life(t) : K - 500 + (u - 5) * 700, cues: [[0.1, 'swell'], [5.75, 'kill', 0.6]], cam: [[0, [-9, 5, 27], [-6, 4, -6], 38], [4.99, [0, 17, 42], [0, 3.6, -3], 40], [5, [7, 6, 17], [15, 2.6, -3], 40], [12, [6, 9, 24], [11, 3, -3], 40]], type: () => {} });
    add({ id: 'name', act: 1, bare: true, cues: [[0.1, 'swell'], [0.6, 'chime']], cam: [[0, [-6, 6, 24], [-8, 5.4, -2], 38], [16, [-3, 8, 31], [-10, 5, -3], 38]], look: () => ({ dim: 0.05 }),
      type: (u) => { p.with(during(u, 0.3, undefined, 0.9), () => p.text('TradeMaster', M, 330, 132, IVORY, { face: DISPLAY, weight: 500 })); s.body('Trading and economy backend for online games', during(u, 2.2, undefined, 0.8), { y: 420, size: 44, width: 900 }); s.body('Part of your game server. Keeps track of who owns what.', during(u, 7, undefined, 0.8), { y: 560, size: 38, width: 760, color: DIM }); } });
    add({ id: 'dive', act: 1, bare: true, cues: [[0.2, 'whoosh', 0.6]], cam: [[0, [-3, 8, 31], [-10, 5, -3], 38], [6, [town[0] + 5, 5, town[2] + 14], [town[0], 2, town[2]], 38]], type: () => {} });

    // How to read the picture.
    add({ id: 'guide', flow: true, at: (u, t) => u >= 20 && u < 30 ? this.first.t - 120 + (u - 20) * 165 : this.life(t), cues: [[10.2, 'soft'], [15, 'soft'], [20.4, 'soft'], [30.2, 'swell'], [40, 'soft']],
      cam: [[0, [-9, 13, 36], [0, 4.4, -3], 38], [9.9, [7, 14, 38], [0, 4.4, -3], 38], [10, [town[0] + 4, 5.4, town[2] + 14.5], [town[0] + 2.4, 2.4, town[2]], 38], [19.9, [town[0] + 3.4, 4.6, town[2] + 12.5], [town[0] + 2.2, 2.2, town[2]], 38], [20, [town[0] + 8, 9, town[2] + 23], [town[0] + 8, 3.2, town[2]], 40], [29.9, [town[0] + 9, 9, town[2] + 23], [town[0] + 8.6, 3.2, town[2]], 40], [30, [-1, 9, 27], [0, 6, 0], 38], [39.9, [2, 10, 26], [0, 6, 0], 38], [40, [-4, 15, 41], [0, 4.4, -3], 38], [54, [3, 7.5, 27], [0, 5.6, -1], 38]],
      look: (u) => u < 10 ? {} : u < 20 ? { focus: { islands: alone, lamps: u < 15 ? 0.25 : 1, lampsOf: 0, calls: 0.12, vault: 0.2 } } : u < 30 ? { focus: { solo: this.first, islands: alone, lamps: 0.35, vault: 0.7 } } : u < 40 ? { focus: { islands: 0.12, lamps: 0.12, calls: 0.25 } } : { dim: 0.62, blur: 0.55 },
      type: (u) => {
        const tag = (at, title, sub, k) => { const [x, y] = s.world.project(at); p.with(k, () => { p.line(x, y, x, y - 136, GOLD, 3); beside(x, [[title, y - 104, 46, IVORY, { face: DISPLAY, weight: 500 }], [sub, y - 64, 28, DIM, {}]]); }); };
        if (u >= 10 && u < 15) tag([town[0], 4.9, town[2]], 'Game server', `one process, 1 of ${d.setup?.servers ?? 4}`, during(u, 10.4));
        if (u >= 15 && u < 20) { const q = s.spot(0, 0); tag([q[0], q[1] + 0.2, q[2]], 'Simulated player', `1 of ${num(d.setup?.players ?? 0)}`, during(u, 15.2)); }
        if (u >= 20 && u < 30) p.with(during(u, 20.6), () => { shade(690); p.text(`${playerName(this.first.p)} pays ${num(this.first.g ?? 0)} gold`, M, 820, 44, IVORY, { face: DISPLAY, weight: 500 }); p.text(`The call took ${this.first.d} ms. Lights cross slower than that, or you would not see them.`, M, 868, 30, DIM); });
        if (u >= 40) { const at = { bar: [M, 'Counted twice a second', 'by a query of its own, not by the engine'], missing: [M + 954, 'Gold missing', 'created − paid in fees − in the world'], dupes: [M + 1206, 'Swords duplicated', 'swords that exist − swords ever made'] }[f.spot]; if (at) p.with(during(this.sinceSpot, 0.1), () => { const [x, a, b] = at, line = x + 40; shade(640); p.line(line, 966, line, 800, GOLD, 3); beside(line, [[a, 838, 52, IVORY, { face: DISPLAY, weight: 500 }], [b, 886, 32, DIM, {}]]); }); }
        if (u >= 30 && u < 40) tag([0, 10.2, 0], 'PostgreSQL', 'every item, every coin', during(u, 30.5));
      } });

    // Somebody new: colour, sign, name, and what they are.
    const ROLES = { mira: ['Mira', 'Blacksmith'], tobin: ['Tobin', 'Traveller'], isolde: ['Isolde', 'Knight'], ada: ['Ada', 'Game master'], thief: ['The thief', 'in Isolde’s account'], rook: ['Rook', 'Gold seller'] };
    add({ id: 'who', at: (u, t, x) => x.chapter < '08' ? this.life(t) : (d.began(x.chapter < '13' ? 'dupe' : 'sellers') ?? 0) + u * 60, cues: [[0.15, 'soft']], cam: sea, look: calm(0.8), type: (u) => { const [who, role] = ROLES[f.arg], k = during(u, 0.1, undefined, 0.5); p.with(k, () => { halo(620, 520, 330, 0.16); p.crest(f.arg, 620, 520, 170 * mix(0.94, 1, k)); p.text(who, 880, 520, 128, IVORY, { face: DISPLAY, weight: 500 }); p.text(role, 884, 590, 48, GOLD); }); } });
    add({ id: 'hero', act: 1, cues: [[0.2, 'steel'], [0.8, 'swell']], cam: sea, look: calm(0.8), type: (u) => { turning(CX - 330, 540, 620, u * 0.8, 1.3); p.with(during(u, 0.8, undefined, 0.8), () => { p.text('Greywake', CX - 60, 540, 150, IVORY, { face: DISPLAY, weight: 500 }); p.text(`Item ${(d.mark('sword')?.v.id ?? '').slice(0, 18)}…`, CX - 54, 608, 32, DIM, { face: CODE }); }); } });
    add({ id: 'forge', act: 1, cues: [[1.5, 'paper'], [3, 'coin'], [4.5, 'stamp'], [6, 'steel'], [6.3, 'chime', 0.7], [9, 'stamp', 0.8]], cam: sea, look: calm(),
      type: (u) => {
        const made = d.call('craft')?.res.minted_outputs[0]?.metadata ?? {}, x = 200, y = 244, w = W - 400, h = u < 9 ? 640 : 430, step = u < 1.5 ? -1 : u < 3 ? 0 : u < 4.5 ? 1 : u < 6 ? 2 : u < 9 ? 3 : 9;
        p.with(during(u, 0.2), () => {
          p.paper(x, y, w, h);
          const cell = (i, at, draw, title, sub) => { const X = x + 220 + i * 360; p.with(u < at ? 0.12 : step === i || step === 9 ? 1 : 0.42, () => { p.box(X - 130, y + 70, 260, 230, 6, 'rgba(29,26,22,.06)', step === i ? OCHRE : RULE, step === i ? 5 : 2); draw(X, y + 182); p.text(title, X, y + 350, 34, PEN, { align: 'center', weight: 500 }); p.text(sub, X, y + 390, 27, PENCIL, { align: 'center' }); }); };
          cell(0, 1.5, (X, Y) => p.ore(X, Y, 74), '8 iron ore', 'used up'); cell(1, 3, (X, Y) => p.coin(X, Y, 58), '25 gold', 'the fee'); cell(2, 4.5, (X, Y) => p.hammer(X, Y, 62), 'Hammer', 'needed, stays'); cell(3, 6, (X, Y) => p.sword(X, Y + 12, 205, 0.55, { glow: 1 }), 'A sword', `damage ${made.damage ?? ''}, made by ${made.made_by ?? ''}`);
          for (let i = 0; i < 3; i++) p.text(i < 2 ? '+' : '=', x + 400 + i * 360, y + 204, 60, PENCIL, { align: 'center' });
        });
        if (u < 9) { f.note('Illustration. Your game draws the windows.', during(u, 0.8)); return; }
        p.with(during(u, 9), () => p.box(x + 50, y + 46, w - 100, 366, 12, null, GOLD, 6));
        p.with(during(u, 9.4), () => { const c = d.call('craft'); p.slate(x, 700, w, 190); p.text('One call, one database transaction', x + 40, 756, 28, DIM); p.text('player.craft(&recipe, key).await?', x + 40, 818, 38, IVORY, { face: CODE }); if (c) p.text(`done after ${Math.round(c.ms)} ms`, x + w - 40, 818, 30, GOLD, { align: 'right' }); });
      } });
    add({ id: 'listed', act: 1, cues: [[1.2, 'stamp'], [3, 'refuse', 0.7]], cam: sea, look: calm(), type: (u) => {
      p.with(during(u, 0.1), () => {
        p.paper(M, 244, 830, 640); p.sword(M + 415, 500, 420, 0.6, { glow: 0.6 }); p.text('Greywake', M + 415, 760, 42, PEN, { face: DISPLAY, weight: 500, align: 'center' }); const k = easeOut((u - 1.1) / 0.35), X = M + 600, Y = 640, c = p.c;
        p.with(k, () => { c.strokeStyle = '#80878b'; c.lineWidth = 15; c.beginPath(); c.arc(X, Y - 42 - (1 - k) * 30, 31, Math.PI, 0); c.stroke(); p.line(X - 31, Y - 42 - (1 - k) * 30, X - 31, Y - 10, '#80878b', 15); p.line(X + 31, Y - 42 - (1 - k) * 30, X + 31, Y - 10, '#80878b', 15); p.box(X - 54, Y - 14, 108, 84, 9, OCHRE, '#5c3f0c', 3); c.beginPath(); c.arc(X, Y + 22, 9, 0, 7); c.fillStyle = '#3a2705'; c.fill(); c.fillRect(X - 4, Y + 24, 8, 24); });
        p.text(u > 1.1 ? 'Locked: listed for sale' : 'Listed for sale', M + 415, 812, 31, OCHRE, { align: 'center', weight: 500 });
      });
      f.panel(u, 2.2, { id: 'auction.locked', who: 'Tobin tries to hand it to Mira on the side', wait: 0.8 });
    } });

    // The lost reply, as it was recorded.
    const lostCall = d.call('retry.lost'), back = (chapter) => (u, t, x) => (d.began(chapter) ?? 0) + (t - x.entered) * 100;
    add({ id: 'lost', at: back('retry'), cues: [[1.6, 'soft'], [4.3, 'crack'], [5.4, 'hold', 0.5], [10, 'soft'], [13.4, 'soft']], cam: sea, look: calm(0.84), type: (u) => {
      if (u >= 10) { [['Don’t send it again', 'The payment may be lost.', 10.2], ['Send it again', 'He may pay twice.', 13.4]].forEach(([a, b, at], i) => p.with(during(u, at) * (u > 13.4 && !i ? 0.45 : 1), () => { const x = 200 + i * 800; p.slate(x, 330, 720, 380); p.text(a, x + 50, 440, 60, IVORY, { face: DISPLAY, weight: 500 }); p.line(x + 50, 490, x + 670, 490, 'rgba(239,232,218,.2)', 2); p.text(b, x + 50, 590, 46, RED); })); return; }
      const y = 470, X = [430, 960, 1490], out = easeInOut((u - 1.2) / 2), home = clamp((u - 3.2) / 1.1), cutAt = (X[1] + X[2]) / 2;
      p.with(during(u, 0.1), () => {
        p.line(X[0] + 80, y, X[1] - 80, y, 'rgba(239,232,218,.25)', 3); p.line(X[1] + 80, y, X[2] - 90, y, u > 4.2 ? 'rgba(239,106,76,.5)' : 'rgba(239,232,218,.25)', 3);
        p.crest('tobin', X[0], y, 62); name('Tobin', X[0], y + 116); p.box(X[1] - 60, y - 60, 120, 120, 8, '#1a242a', 'rgba(239,232,218,.5)', 3); for (let i = 0; i < 3; i++) { p.box(X[1] - 40, y - 40 + i * 30, 80, 18, 3, '#33424a'); halo(X[1] + 26, y - 31 + i * 30, 12); } name('Game server', X[1], y + 116); drum(X[2], y, 64); name('Database', X[2], y + 116);
        if (u > 1.2 && out < 1) halo(mix(X[0] + 80, X[2] - 80, out), y, 60); if (home > 0 && home < 1) halo(mix(X[2] - 80, cutAt, home), y, 60);
        if (u > 4.2) { p.line(cutAt - 26, y - 26, cutAt + 26, y + 26, RED, 9); p.line(cutAt + 26, y - 26, cutAt - 26, y + 26, RED, 9); p.text('connection cut', cutAt, y - 60, 32, RED, { align: 'center', weight: 500 }); }
      });
      if (u > 5 && lostCall) p.with(during(u, 5), () => { p.slate(M, 690, W - 2 * M, 190); p.text('What the game server heard', M + 40, 746, 27, DIM); p.text(lostCall.ok ? 'an answer after all' : `Err(${lostCall.code}): ${lostCall.msg.split(':')[0]}`, M + 40, 806, 36, RED, { face: CODE }); p.text('Did the gold move?', M + 40, 858, 32, IVORY, { weight: 500 }); });
    } });
    const keyName = d.call('retry.conflict')?.msg?.match(/`([^`]+)`/)?.[1] ?? '';
    add({ id: 'key', at: back('retry'), cues: [[1, 'paper'], [2.6, 'chime', 0.5]], cam: sea, look: calm(0.84), type: (u) => p.with(during(u, 0.2), () => { p.slate(M, 290, W - 2 * M, 480); p.text('The key is made once, together with the request', M + 50, 360, 30, DIM); p.code(`let key = "${keyName}";\n\nplayer.transfer_currency(\n    realm, tobin, None, mira, None, gold, 100, order, key,\n).await?;`, M + 50, 434, 38, { mark: u > 2.4 ? ['key', keyName] : [], lead: 1.62 }); }) });

    // Two numbers, large.
    add({ id: 'zeros', at: (u, t, x) => x.chapter < '17' ? (d.began('tamper') ?? 0) - 1500 + u * 100 : (d.proof('audit')?.t ?? d.last) - 100, cues: [[0.3, 'soft'], [1.4, 'soft']], cam: [[0, [0, 9, 27], [0, 5.4, -1], 38], [14, [0, 10, 30], [0, 5.4, -1], 38]], look: calm(0.86),
      type: (u, T) => { const q = d.sumAt(T); [['Gold missing', q?.missing], ['Swords duplicated', q?.dupes]].forEach(([l, n], i) => p.with(during(u, 0.2 + i * (f.arg === 'end' ? 1.6 : 0.3)), () => { const x = i ? 1340 : 580; p.digits(num(n ?? 0), x, 610, 330, n === 0 ? GOLD : RED, { align: 'center' }); p.text(l, x, 710, 44, IVORY, { align: 'center' }); })); } });
    add({ id: 'night', at: (u, t, x) => (d.began('dupe') ?? 0) - 900 + (t - x.entered) * 150, cues: [[0.2, 'low', 0.8], [2.4, 'low']], cam: [[0, [town[0] + 9, 7, town[2] + 19], [town[0] + 3, 3, town[2]], 38], [8, [town[0] + 4, 4, town[2] + 11], [town[0] + 1, 2.2, town[2]], 38]], look: (u) => ({ dim: mix(0, 0.45, smooth(1.4, 3, u)), tint: [1, 0.45, 0.32, 0.5 * smooth(1.8, 3.2, u)] }), type: () => {} });
    // The results of the separate load test. Rates are rounded down and latencies up.
    const m = this.measured, quiet = (u, t, x) => (d.ended('scale') ?? 0) - 1200 + (t - x.entered) * 60, missing = () => p.text('Not measured yet', M, 420, 60, RED, { weight: 500 });
    const source = (y, k) => p.with(k, () => { p.wrap(`${m.machine}. ${m.settings}. Load test of ${m.date}.`.replace(/\.\./g, '.'), 26, W - 2 * M).slice(0, 2).forEach((l, i) => p.text(l, M, y + i * 34, 26, DIM)); });
    add({ id: 'measured', at: quiet, cues: [[0.2, 'soft'], [0.8, 'coin', 0.6], [1.5, 'coin', 0.6], [2.2, 'coin', 0.6]], cam: sea, look: calm(0.88), type: (u) => {
      if (!m) { missing(); return; }
      const n = m.players.length, wide = (W - 2 * M) / n;
      m.players.forEach((r, i) => p.with(during(u, 0.2 + i * 0.7), () => {
        const x = M + i * wide, late = r.p99_ms < 10 ? (Math.ceil(r.p99_ms * 10) / 10).toFixed(1) : num(Math.ceil(r.p99_ms)); if (i) p.line(x - 34, 290, x - 34, 800, 'rgba(239,232,218,.2)', 2);
        p.digits(num(r.players), x, 384, n > 2 ? 118 : 140, GOLD); p.text('players online at once', x + 4, 434, 34, IVORY); p.text(`on ${num(r.pods)} server${r.pods > 1 ? 's' : ''}`, x + 4, 474, 28, DIM);
        p.digits(num(Math.floor(r.calls_per_second)), x, 584, 74, IVORY); p.text('calls a second', x + 4, 624, 30, DIM);
        const w = p.digits(late, x, 720, 74, IVORY); p.text('ms', x + w + 12, 720, 40, IVORY); p.text('or less for 99 % of the answers', x + 4, 760, 30, DIM); p.wrap(r.note, 28, wide - 70).slice(0, 1).forEach((l) => p.text(l, x + 4, 812, 28, GOLD));
      }));
      source(888, during(u, 0.8));
    } });
    add({ id: 'endurance', at: quiet, cues: [[0.2, 'low', 0.5], [1.4, 'stamp', 0.6], [2.0, 'stamp', 0.6], [2.6, 'stamp', 0.6], [3.2, 'stamp', 0.6], [5, 'chime', 0.8]], cam: sea, look: calm(0.88), type: (u) => {
      if (!m) { missing(); return; }
      const e = m.endurance, wide = (W - 2 * M) / 4, many = (n, a, b) => n === 1 ? a : b;
      p.with(during(u, 0.1, undefined, 0.6), () => p.text(`${num(e.minutes)} minutes, ${num(e.players)} players, and we kept breaking things`, M, 196, 58, IVORY, { face: DISPLAY, weight: 500 }));
      [[e.servers_killed, many(e.servers_killed, 'server killed', 'servers killed')], [e.connections_cut, 'times all connections\ncut or silenced'], [e.rolling_updates, many(e.rolling_updates, 'time every server\nreplaced', 'times every server\nreplaced')], [e.database_faults, many(e.database_faults, 'restart or kill\nof the database', 'restarts or kills\nof the database')]].forEach(([n, l], i) => p.with(during(u, 1.4 + i * 0.6), () => { const x = M + i * wide; p.digits(num(n), x, 400, 112, IVORY); l.split('\n').forEach((q, k) => p.text(q, x + 4, 452 + k * 38, 32, DIM)); }));
      p.with(during(u, 4.4), () => p.line(M, 540, W - M, 540, 'rgba(239,232,218,.25)', 2));
      [[e.lost, many(e.lost, 'coin lost', 'coins lost'), 5], [e.duplicated, many(e.duplicated, 'item duplicated', 'items duplicated'), 5.5]].forEach(([n, l, at], i) => p.with(during(u, at), () => { const x = M + i * 2 * wide, w = p.digits(num(n), x, 720, 190, n === 0 ? GOLD : RED); p.text(l, x + w + 34, 716, 56, IVORY, { weight: 500 }); }));
      p.with(during(u, 6), () => p.text(`${num(e.confirmed_changes)} confirmed changes, all compared with the database afterwards.`, M + 4, 800, 32, IVORY)); source(888, during(u, 6.4));
    } });
    add({ id: 'worlds', at: (u, t, x) => (d.ended('scale') ?? 0) - 1200 + (t - x.entered) * 60, cues: [[0.3, 'soft'], [2.4, 'swell']], cam: sea, look: calm(0.88), type: (u) => {
      [['World 1', 0.2, 560], ['World 2', 2.4, 1360]].forEach(([title, at, x]) => p.with(during(u, at), () => { for (let i = 0; i < 5; i++) { const a = -Math.PI * (0.06 + 0.22 * i), X = x + Math.cos(a) * 270, Y = 600 + Math.sin(a) * 200; p.line(x, 600, X, Y, 'rgba(224,176,86,.4)', 3); p.box(X - 34, Y - 26, 68, 52, 6, '#1a242a', IVORY, 3); halo(X + 16, Y, 16); } drum(x, 605, 70); name(title, x, 760, 50); p.text('its own servers and database', x, 806, 30, DIM, { align: 'center' }); }));
      p.text('A drawing, not part of the recorded run', M, 926, 24, DIM);
    } });

    // The end.
    const mark = new Image(); mark.src = '/mark.svg'; this.wait.push(mark.decode()); const close = (u, t, x) => day + 8000 + (t - x.entered) * 1000;
    add({ id: 'dawn', bare: true, at: close, cues: [[0.3, 'swell'], [1, 'chime', 0.7]], cam: [[0, [-8, 9, 34], [-10, 6.2, -3], 38], [14, [-9, 11, 37], [-10, 5.6, -3], 38]], look: () => ({ dim: 0.1 }), type: (u) => p.with(during(u, 0.4, undefined, 0.8), () => { p.text('TradeMaster', M, 330, 120, IVORY, { face: DISPLAY, weight: 500 }); p.text('Open source, Apache-2.0', M, 400, 42, GOLD); p.with(during(u, 3.4), () => p.text('PostgreSQL 15 to 18', M, 456, 42, DIM)); }) });
    add({ id: 'quiet', bare: true, at: close, cues: [[0.3, 'soft']], cam: [[0, [town[0] + 8, 6, town[2] + 20], [town[0] + 4, 3, town[2]], 38], [12, [town[0] + 6, 5, town[2] + 17], [town[0] + 4, 3, town[2]], 38]], look: () => ({ focus: { islands: alone, lampsOf: 0, calls: 0.15, vault: 0.12 } }), type: () => {} });
    add({ id: 'command', bare: true, at: close, cues: [[2.4, 'paper'], [8, 'soft']], cam: sea, look: () => ({ dim: 0.8, blur: 1 }), type: (u) => { p.with(during(u, 2.2), () => { p.slate(300, 380, W - 600, 230, 0.92); p.text('demo/run.sh', CX, 530, 110, IVORY, { face: CODE, align: 'center' }); }); p.with(during(u, 6), () => { p.text('Needs Docker, Rust and a browser', CX, 690, 36, DIM, { align: 'center' }); p.text('github.com/DiceMasterIO/trademaster', CX, 780, 48, GOLD, { align: 'center' }); }); } });
    add({ id: 'farewell', bare: true, at: close, cues: [[0.2, 'steel', 0.5], [1, 'swell'], [3, 'chime', 0.6]], cam: [[0, [0, 9, 32], [0, 5.6, -3], 38], [12, [0, 12, 38], [0, 5, -3], 38]], look: () => ({ dim: 0.6, blur: 0.7 }), type: (u) => { p.with(during(u, 1.2), () => shade(620)); turning(CX, 440, 460, u * 0.9, 1.2); p.with(during(u, 1.6, undefined, 0.8), () => { p.c.drawImage(mark, CX - 330, 758, 92, 92); p.text('TradeMaster', CX - 216, 832, 84, IVORY, { face: DISPLAY, weight: 500 }); p.text('github.com/DiceMasterIO/trademaster', CX, 930, 38, GOLD, { align: 'center' }); }); } });
    const known = (id) => this.f.all.find((x) => x.id === id);
    for (const id of ['loot', 'trade', 'auction', 'wallet', 'keep', 'trace', 'tools', 'events', 'languages']) known(id).act = 1;
    for (const id of ['kill', 'database', 'rolling', 'scale', 'tamper', 'audit']) known(id).flow = true;
    return list;
  }

  // ---------------------------------------------------------------- line by line
  plan() {
    const { d } = this, ok = (id) => d.proof(id)?.ok === true, one = (scene, keys, o = {}) => ({ shots: [{ scene, keys, ...o }], after: o.after, needs: o.needs });
    const crash = d.db.find((e) => e.st === 'killed')?.t ?? 0, up = d.db.find((e) => e.st === 'up' && e.t > crash)?.t ?? crash, B = 5 + clamp((up - crash) / 1000, 7, 10), S = 4 + (d.proof('scale')?.v.steps.length ?? 4) * 5;
    const naive = d.mark('dupe.naive')?.v ?? {}, within = (id, o) => o.t > (d.began(id) ?? 0) && o.t < (d.ended(id) ?? 0), tested = [['there are results of the load test (demo/voiceover/scale-results.json)', !!this.measured]], smoothly = !d.ops.some((o) => o.c.includes(':') && within('rolling', o));
    return {
      '01-01': one('deal', [[0, 0], ['Two players', 2], [1, 6]]), '01-02': one('deal', [[0, 7], ['Take the sword', 7.4], ['move the gold', 10.2], [1, 13]]),
      '01-03': one('crowd', [[0, 0], ['Servers crash', 5.2], [1, 11]]), '01-04': one('name', [[0, 0], ['trading and economy', 2.2], ['You add it', 7], [1, 14]]), '01-05': one('dive', [[0, 0], [1, 6]]),
      '02-01': one('guide', [[0, 0], [1, 9.8]]), '02-02': one('guide', [[0, 10], ['Each lamp', 15.1], [1, 19.8]]), '02-03': one('guide', [[0, 20], [1, 29.8]]), '02-04': one('guide', [[0, 30], [1, 39.8]]), '02-05': one('guide', [[0, 40], [1, 54]], { ring: true, spots: [[0, 'bar'], ['gold missing', 'missing'], ['swords duplicated', 'dupes']] }),
      '03-01': one('who', undefined, { p: 'mira' }), '03-02': one('loot', [[0, 0.2], ['iron ore drops', 2.4], ['For the studio', 4.6], [1, 7.6]], { label: 'Loot' }), '03-03': one('loot', [[0, 7.7], ['split', 8], ['put back', 13.2], [1, 19.5]], { label: 'Split and merge' }),
      '03-04': one('forge', [[0, 0.2], ['Ore goes in', 1.5], ['a small fee', 3], ['her hammer', 4.5], ['a sword comes', 6], [1, 8.8]], { label: 'Crafting' }), '03-05': one('forge', [[0, 8.9], [1, 14]], { label: 'All of it, or none of it' }), '03-06': one('hero', [[0, 0], [1, 9]]),
      '04-01': one('who', undefined, { p: 'tobin' }), '04-02': one('trade', [[0, 1.2], ['puts in', 4.6], ['offers', 7.8], ['confirms', 11.2], [1, 14.6]]), '04-03': one('trade', [[0, 14.65], ['lowers', 14.8], [1, 15.6]]),
      '04-04': one('trade', [[0, 15.65], [1, 19.5]], { label: 'Confirmation reset' }), '04-05': one('trade', [[0, 19.6], ['says no', 20.5], [1, 24.1]], { label: 'Old deal refused' }), '04-06': one('trade', [[0, 24.2], ['Both say yes', 25.4], ['change hands', 27.6], [1, 33.2]]),
      '05-01': one('auction', [[0, 0.4], [1, 4.6]], { label: 'A new listing' }), '05-02': one('listed', [[0, 0], ['nobody can', 1.1], [1, 7]]),
      '05-03': { shots: [{ scene: 'who', p: 'isolde', keys: [[0, 0], [1, 3]] }, { at: 'searches', scene: 'auction', keys: [['searches', 5.2], ['finds it', 7], ['bids four', 9.6], [1, 12.8]] }] },
      '05-04': one('auction', [[0, 12.9], ['bids four', 13.0], ['gets her gold', 14], [1, 17.4]], { label: 'Outbid, and refunded' }), '05-05': one('auction', [[0, 17.6], ['bids five', 19.4], ['a little longer', 20.1], [1, 23.6]]),
      '05-06': one('auction', [[0, 23.8], ['Tobin gets', 24.3], ['the tax', 25.8], ['his deposit', 27.3], [1, 29.8]], { label: 'Sold' }), '05-07': one('auction', [[0, 30], [1, 36.5]], { label: 'Buy it now' }),
      '06-01': one('wallet', [[0, 0.3], [1, 4.6]], { spots: [['Gold they earned', 'gold free'], ['money they paid', 'gold paid'], ['rewards', 'gold promo_expiring']] }), '06-02': one('wallet', [[0, 4.8], ['the money that', 5.6], [1, 13]]),
      '06-03': one('keep', [[0, 0.3], ['puts on', 1.8], ['this ring', 3.7], [1, 6.4]]), '06-04': one('keep', [[0, 6.6], ['an engraving', 7.3], ['locked', 11.2], [1, 15.5]]),
      '07-01': one('who', undefined, { p: 'ada' }), '07-02': one('trace', [[0, 0.3], [1, 13]], { label: 'The life of one item', spots: [['forged by', 'Sword forged'], ['sold to', 'Traded to Tobin'], ['won by', 'Sold to Isolde']] }),
      '07-03': one('tools', [[0, 0], [1, 19]], { p: 'tools', spots: [[0, 0], ['pause all', 1]] }), '07-04': one('tools', [[0, 0], [1, 19]], { p: 'tools', spots: [[0, 2]] }), '07-05': one('tools', [[0, 0], [1, 19]], { p: 'tools', spots: [[0, 3]] }),
      '07-06': one('events', [[0, 0.4], [1, 11.4]], { label: 'Events' }), '07-07': one('languages', [[0, 0.2], ['from Rust', 2.4], [1, 14]], { spots: [['from Rust', 'Rust'], ['from Node', 'Node.js'], ['from Python', 'Python']], after: 0.8 }),
      '08-01': one('night', [[0, 0], [1, 7]]), '08-02': { shots: [{ scene: 'who', p: 'thief' }, { at: 'She has', scene: 'dupe', keys: [['She has', 0.6], ['two friends', 3.2], [1, 3.6]] }] }, '08-03': one('dupe', [[0, 3.6], ['she gives', 4.2], [1, 6.1]]),
      '08-04': one('dupe', [[0, 21], [1, 24]], { spots: [[0, 'code'], ['Look whether', 'look'], ['Then hand', 'write']], label: 'The usual way' }), '08-05': one('dupe', [[0, 10.6], ['both said yes', 16.8], ['two swords', 17.7], [1, 20.4]], { needs: [['a round in which both looked first', naive.hero !== null && naive.hero !== undefined]] }),
      '08-06': one('dupe', [[0, 28], [1, 33.2]], { label: 'The usual way, 2,000 times', needs: [['two thousand times', naive.before === 2000], ['almost every sword became two', naive.twice > 0.85 * naive.before]] }), '08-07': one('dupe', [[0, 33.3], [1, 35.2]], { label: 'The usual way, 2,000 times' }),
      '08-08': one('dupe', [[0, 35.4], [1, 36.6]], { label: 'TradeMaster' }), '08-09': { shots: [{ scene: 'dupe', keys: [[0, 36.6], ['looks again', 40.5], [1, 43]], label: 'TradeMaster' }, { at: 'and finds', scene: 'dupe', keys: [['and finds', 44.6], [1, 51]] }] }, '08-10': one('dupe', [[0, 53], ['delivered exactly', 57], [1, 60.6]], { label: 'TradeMaster, 2,000 times', needs: [['dupe', ok('dupe')]], after: 0.8 }),
      '09-01': one('lost', [[0, 0], ['You send', 1.2], ['the reply', 3.4], ['Did it', 5.6], [1, 9.5]], { needs: [['the reply was lost', d.mark('retry.lost')?.v.lost]] }), '09-02': one('lost', [[0, 10], ['If you do,', 13.4], [1, 18]]), '09-03': one('key', [[0, 0], ['its own key', 2.5], [1, 8]]),
      '09-04': one('retry', [[0, 3.4], ['paid once', 10.45], [1, 15.2]], { label: 'Five requests, one payment', needs: [['retry', ok('retry')]] }), '09-05': one('retry', [[0, 20], [1, 24]], { label: 'Same key, other payment' }),
      '10-01': one('kill', [[0, 0], [1, 5.5]]), '10-02': one('kill', [[0, 5.55], ['kill it', 6.02], [1, 10.8]]), '10-03': one('kill', [[0, 20], [1, 28.6]]), '10-04': one('kill', [[0, 29.1], [1, 37.6]], { label: 'The calls that were under way', needs: [['kill', ok('kill')]] }), '10-05': one('kill', [[0, 38.2], [1, 45.6]], { ring: true }),
      '11-01': one('database', [[0, 0], [1, 4.6]]), '11-02': one('database', [[0, 4.7], ['kill', 5.02], [1, 6.6]]), '11-03': one('database', [[0, 6.6], [1, B - 0.7]]), '11-04': one('database', [[0, B - 0.6], ['reads its own', B + 6.3], [1, B + 10.2]]), '11-05': one('database', [[0, B + 10.4], [1, B + 18.5]], { label: 'Was anything lost?', needs: [['database', ok('database')]] }),
      '12-01': one('rolling', [[0, 0], [1, 1.9]]), '12-02': one('rolling', [[0, 2], [1, 24.4]], { needs: [['rolling', ok('rolling') && smoothly]], after: 7 }),
      '13-01': one('who', undefined, { p: 'rook' }), '13-02': one('sellers', [[0, 0.3], ['one of them', 2.3], [1, 13.4]]), '13-03': one('sellers', [[0, 13.6], [1, 20.2]], { label: 'The payment is held', needs: [['sellers', ok('sellers')]] }), '13-04': one('sellers', [[0, 20.4], ['back to the first', 23.8], [1, 30.4]]), '13-05': one('sellers', [[0, 30.6], [1, 37.4]], { label: 'A flag, not a verdict' }),
      '14-01': one('stolen', [[0, 0.3], [1, 3]]), '14-02': one('stolen', [[0, 3.1], ['sells it to', 3.2], ['sells it on', 6.4], [1, 9.8]]), '14-03': one('stolen', [[0, 10], ['only undo', 14.6], ['So that is refused', 15.5], [1, 20.2]]), '14-04': one('stolen', [[0, 20.4], [1, 29.5]], { label: 'Newest first' }), '14-05': one('stolen', [[0, 31], [1, 38.4]], { spots: [[0, 'mira'], ['Tobin has', 'tobin'], ['And Greywake', 'isolde']], needs: [['stolen', ok('stolen')]] }),
      '15-01': one('scale', [[0, 0], [1, 3.9]]), '15-02': one('scale', [[0, 4], [1, S - 0.2]], { after: 6, needs: tested }),
      // The results stay a little after the line, then the long run follows without words.
      '15-03': { shots: [{ scene: 'scale', keys: [[0, S - 0.1], [1, S + 5]] }, { at: 'We show', scene: 'measured', label: 'What we measured, and where' }, { at: 1.6, scene: 'endurance', keys: [[0, 0], [1, 11]] }], after: 16, needs: tested }, '15-04': one('worlds', [[0, 0], ['each world', 2.4], [1, 9]]),
      '16-01': one('zeros', undefined, { ring: true }), '16-02': one('tamper', [[0, 0.6], ['The database refuses', 4.8], [1, 9.4]], { label: 'Rewriting the ledger' }), '16-03': one('tamper', [[0, 10], [1, 10.6]]), '16-04': one('tamper', [[0, 10.6], ['jumps', 11.4], ['the audit', 14.5], [1, 19.6]], { ring: true, needs: [['tamper', ok('tamper')]] }), '16-05': one('tamper', [[0, 20], [1, 28.4]]),
      '17-01': one('audit', [[0, 0], [1, 6.6]]), '17-02': one('audit', [[0, 8.8], [1, 17.8]], { label: 'What players were told, against the database' }), '17-03': one('zeros', undefined, { p: 'end', needs: [['audit', ok('audit')]], after: 1.5 }),
      '18-01': one('dawn'), '18-02': one('quiet'), '18-03': one('command', [[0, 0], ['one command', 2.4], ['Run it', 6], [1, 14]]), '18-04': one('farewell', undefined, { after: 2 }),
    };
  }
}
