// The log of a run, and questions about any moment of it.

import { hash } from './world.js';

const LONG = 6000; // milliseconds
const WRITES = new Set(['pay', 'give item', 'trade open', 'trade add item', 'trade set gold', 'trade confirm', 'trade commit', 'trade cancel', 'post auction', 'bid', 'buyout', 'cancel auction', 'craft']);
export const isWrite = (op) => WRITES.has(op.o);

// First index whose value is greater than x.
export const upper = (list, x, get = (v) => v) => {
  let a = 0, b = list.length;
  while (a < b) { const m = (a + b) >> 1; if (get(list[m]) <= x) a = m + 1; else b = m; }
  return a;
};

export class Data {
  constructor() {
    this.ops = []; this.ends = []; this.sums = []; this.db = []; this.busy = [];
    this.servers = Array.from({ length: 8 }, () => []); this.homes = []; this.calls = {}; this.marks = {};
    this.proofs = {}; this.duels = { naive: [], engine: [] }; this.chapters = []; this.problems = []; this.setup = null; this.boot = [];
    this.last = 0; this.sorted = true; this.long = []; this.reads = [];
  }
  add(e) {
    this.last = Math.max(this.last, e.t);
    switch (e.k) {
      case 'op': e.e = e.t + (e.d ?? 0); this.ops.push(e); this.sorted = false; break;
      case 'sum': this.sums.push(e); break;
      case 'srv': (this.servers[e.s] ??= []).push(e); break;
      case 'home': (this.moves ??= []).push(e.t); for (const p of e.p) (this.homes[p] ??= []).push({ t: e.t, s: e.s }); break;
      case 'call': (this.calls[e.id] ??= []).push(e); break;
      case 'mark': (this.marks[e.id] ??= []).push(e); break;
      case 'proof': (this.proofs[e.id] ??= []).push(e); break;
      case 'duel': this.duels[e.side].push(e); break;
      case 'chapter': this.chapters.push(e); break;
      case 'db': this.db.push(e); break;
      case 'busy': this.busy.push(e); break;
      case 'problem': this.problems.push(e); break;
      case 'setup': this.setup = e; break;
      case 'boot': this.boot.push(e); break;
    }
  }
  // Calls are logged when they are answered, so they arrive almost sorted by when they began.
  sort() {
    if (this.sorted) return;
    this.ops.sort((a, b) => a.t - b.t);
    this.long = this.ops.filter((o) => o.d > LONG);
    this.ends = Float64Array.from(this.ops, (o) => o.e).sort();
    for (const d of Object.values(this.duels)) d.sort((a, b) => a.n - b.n);
    this.sorted = true;
  }
  call(id) { return this.calls[id]?.at(-1); }
  mark(id) { return this.marks[id]?.at(-1); }
  proof(id) { return this.proofs[id]?.at(-1); }
  began(chapter) { return this.chapters.findLast((c) => c.id === chapter && c.st === 'begin')?.t; }
  ended(chapter) { return this.chapters.findLast((c) => c.id === chapter && c.st === 'end')?.t; }
  firstHome(after) { return this.moves?.find((t) => t > after); }
  answered(from, to) { return upper(this.ends, to) - upper(this.ends, from); }
  rate(T, window = 1000) { return this.answered(T - window, T) * 1000 / window; }
  sumAt(T) { return this.sums[upper(this.sums, T, (s) => s.t) - 1]; }
  dbAt(T) { return this.db[upper(this.db, T, (s) => s.t) - 1] ?? { st: 'up', t: -1e9 }; }
  serverAt(slot, T) { const l = this.servers[slot]; return l[upper(l, T, (s) => s.t) - 1] ?? null; }
  // Where a player is, and where they came from: { s, t, from }.
  homeAt(player, T) {
    const l = this.homes[player]; if (!l) return null;
    const i = upper(l, T, (h) => h.t) - 1; if (i < 0) return null;
    return { s: l[i].s, t: l[i].t, from: i > 0 ? l[i - 1].s : l[i].s };
  }
  // Calls to draw at T: begun within `life` before it, or still without an answer.
  around(T, life) {
    const from = upper(this.ops, T - LONG - life, (o) => o.t), to = upper(this.ops, T, (o) => o.t), found = [];
    for (let i = from; i < to; i++) { const o = this.ops[i]; if (T - o.t < life || T - o.e < life) { found.push(o); } }
    // Few calls take this long, such as those that waited for the database to return.
    for (const o of this.long) if (o.t <= T - LONG - life && T - o.e < life) found.push(o);
    return found;
  }
  // The player a call belongs to. Reads do not say who asked, so somebody on that server is picked.
  who(op) {
    if (op.p !== undefined && op.p !== null) return op.p;
    if (op.w === undefined) {
      op.w = Math.floor(hash(op.t) * this.homes.length);
      for (let k = 0; k < 24; k++) {
        const p = Math.floor(hash(op.t + k * 7.7) * this.homes.length);
        if (this.homeAt(p, op.t)?.s === op.s) { op.w = p; break; }
      }
    }
    return op.w;
  }
  latency(from, to, writes = true) {
    const l = [];
    for (let i = upper(this.ops, from, (o) => o.t); i < this.ops.length && this.ops[i].t < to; i++) { const o = this.ops[i]; if (o.d != null && (!writes || isWrite(o))) l.push(o.d); }
    l.sort((a, b) => a - b);
    return { n: l.length, p50: l[Math.floor(l.length * 0.5)] ?? 0, p99: l[Math.floor(l.length * 0.99)] ?? 0 };
  }
}

// Names. The engine knows players and items by id; a game shows names, so the demo invents them.
const FIRST = 'Alda Berrin Caeda Dorn Elowen Farrin Gisla Hob Ivo Jorun Kell Lysa Marek Nessa Orin Petra Quill Ragna Soren Thea Ulf Vesna Wystan Yara Aldric Brenna Corin Dagny Eamon Freya Garrick Hild Ingrid Joss Kestrel Leif Moira Nils Odette Perrin Rowan Sigrun Tamsin Una Viggo Wilmot'.split(' ');
const LAST = 'Ashdown Blackwater Coldbrook Dunmere Eastgate Fenwick Greywood Hollow Ironside Kettle Longacre Marsh Northway Oakes Pike Quarry Reed Stone Thorn Underhill Vale Westfall Yarrow Brook Carver Fletcher'.split(' ');
export const playerName = (i) => `${FIRST[i % FIRST.length]} ${LAST[Math.floor(i / FIRST.length * 7 + i) % LAST.length]}`;
const BLADE = 'Ash Bitter Cinder Dawn Ember Frost Gale Hollow Iron Night Raven Salt Storm Thorn Winter Wolf'.split(' ');
const KIND = 'edge fang brand song bite mark ward tongue'.split(' ');
export const itemName = (id) => { const n = parseInt(id.slice(-6), 16); return BLADE[n % 16] + KIND[(n >> 4) % 8]; };
