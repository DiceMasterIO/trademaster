// The interactive version: the world as it is this moment, a button for every chapter, and the
// chapter's film from what was just recorded.

import { Data } from './data.js';
import { Stage } from './stage.js';
import { Film } from './scenes.js';
import { DISPLAY, GOLD, IVORY, RED, DIM, W, M, during, num } from './draw.js';

// The scenes of the film that show a chapter.
const SCENES = { day: 'loot,craft,trade,auction,wallet,keep,trace,tools,events', dupe: 'dupe', retry: 'retry', kill: 'kill', database: 'database', rolling: 'rolling', sellers: 'sellers', stolen: 'stolen', scale: 'scale', tamper: 'tamper', audit: 'audit' };
// What the numbers of a chapter's check are called on screen.
const CALLED = { attempts: 'attempts', delivered: 'swords delivered', twice: 'done twice', neither: 'delivered to nobody', retries: 'asked to try again', owner: 'owner in the end', sent: 'requests sent', transactions: 'transactions', open: 'calls without an answer', now: 'done in the end', refused: 'refused', confirmed: 'confirmed changes', lost: 'lost', secs: 'seconds', servers: 'servers', held: 'payout held', rook: 'seller’s balance', others_flagged: 'others flagged', others_trades: 'others’ trades', players: 'players', found: 'gold found', after: 'afterwards', before: 'before', entries: 'ledger entries', problems: 'differences', gold: 'gold created', missing: 'gold missing', swords: 'swords', dupes: 'duplicated' };
const LAG = 400; // shows the world a moment late, so that everything has arrived

export function start(canvas, state, code) {
  const data = new Data(), stage = new Stage(canvas, data), menu = document.getElementById('menu'), rows = new Map();
  let origin = null, film = null, running = null, seen = 0, note = 'Starting the database';
  menu.hidden = false; menu.classList.add('open');
  const intro = Object.assign(document.createElement('p'), { textContent: 'Choose a chapter. It runs now, for real. Then watch it explained.' });
  menu.append(Object.assign(document.createElement('h1'), { textContent: 'TradeMaster, live' }), intro);
  for (const { id, title } of state.chapters) {
    const go = Object.assign(document.createElement('button'), { textContent: title, disabled: true }), watch = Object.assign(document.createElement('button'), { textContent: 'Watch it explained', className: 'film', disabled: true });
    go.onclick = () => { film = null; fetch(`/chapter/${id}`, { method: 'POST', headers: { 'x-demo': '1' } }); };
    watch.onclick = async () => { data.sort(); const f = new Film(stage, data, code, SCENES[id]); await Promise.all(f.wait); film = { f, began: performance.now() }; menu.classList.remove('open'); watch.blur(); };
    menu.append(go, watch); rows.set(id, { go, watch, title });
  }
  const update = () => {
    const ready = data.boot.some((b) => b.step === 'open'); running = null;
    for (const [id, r] of rows) {
      const last = data.chapters.findLast((c) => c.id === id); if (last?.st === 'begin') running = r.title;
      r.watch.disabled = !(last?.st === 'end' && !last.error); r.done = last?.st === 'end' ? last.error ? `Did not hold: ${last.error}` : null : null;
    }
    // The last chapter stops the servers to compare the books.
    const closed = data.chapters.some((c) => c.id === 'audit' && c.st === 'end'); if (closed) intro.textContent = 'The books are closed, so nothing more can run. Start demo/run.sh again to play on.';
    for (const r of rows.values()) r.go.disabled = !ready || closed || running !== null;
    note = !ready ? { database: 'Starting the database', players: 'Handing out gold and swords' }[data.boot.at(-1)?.step] ?? 'Starting' : null;
  };
  const events = new EventSource('/events');
  events.onmessage = (m) => {
    let news = false; for (const e of JSON.parse(m.data)) { data.add(e); news ||= e.k === 'chapter' || e.k === 'boot'; }
    // The clock of the page runs by itself and only follows the log when it falls behind.
    const now = data.last - performance.now(); origin = origin === null || now > origin ? now : origin; if (news) update();
  };
  events.onerror = () => { note = 'The demo has ended. Start demo/run.sh again.'; };
  const facts = (T, alpha) => {
    const p = stage.pen, e = data.chapters.findLast((c) => c.t <= T), last = Object.values(data.proofs).flat().filter((x) => x.t <= T).sort((a, b) => a.t - b.t).at(-1);
    if (running) stage.title(running, alpha, { y: 176, size: 68, width: 1500 });
    else if (e?.error) { stage.title('This chapter did not hold.', alpha, { y: 176, size: 68, color: RED }); stage.body(e.error.slice(0, 300), alpha, { y: 240, size: 30, width: 1600 }); }
    else if (last) p.with(alpha, () => { p.text(rows.get(last.id)?.title ?? last.id, M, 176, 56, IVORY, { face: DISPLAY, weight: 500 }); Object.entries(last.v).filter(([k, v]) => CALLED[k] && ['number', 'string', 'boolean'].includes(typeof v)).slice(0, 6).forEach(([k, v], i) => { const x = M + (i % 3) * 420, y = 240 + Math.floor(i / 3) * 84; p.text(CALLED[k], x, y, 24, DIM); p.text(typeof v === 'number' ? (Number.isInteger(v) ? num(v) : v.toFixed(1)) : v.length > 24 ? `${v.slice(0, 22)}…` : String(v), x, y + 38, 34, last.ok ? GOLD : RED, { face: DISPLAY, weight: 500 }); }); });
  };
  const frame = () => {
    requestAnimationFrame(frame); const now = performance.now(), time = now / 1000;
    data.sort();
    if (film) { const t = (now - film.began) / 1000; if (t < film.f.length) { film.f.frame(t); return; } film = null; menu.classList.add('open'); }
    const T = origin === null ? 0 : Math.min(data.last, now + origin - LAG), sway = Math.sin(time * 0.05) * 7, cam = { eye: [sway, 14.5, 40], at: [0, 4.4, -3], fov: 38 };
    stage.pen.clear(); stage.world.setCamera(cam.eye, cam.at, cam.fov);
    if (note) stage.title(note, 1, { y: 176, size: 68 }); else { facts(T, 1); stage.labels(T, 1, { database: !data.chapters.length }); stage.hud(T); }
    stage.strip(T); stage.draw(T, { cam, time, stretch: 1 }); seen++;
  };
  // For checking from outside that frames are drawn.
  window.demo = { data, frames: () => seen, during };
  requestAnimationFrame(frame);
}
