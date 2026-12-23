// Starts whatever /state asks for: a film, single pictures, or the live view.

import { Data } from './data.js';
import { Stage } from './stage.js';
import { Film } from './scenes.js';
import { Narrated } from './voice.js';

const canvas = document.getElementById('view');
const post = (path, body) => fetch(path, { method: 'POST', body, headers: { 'x-demo': '1' } });

async function fonts() {
  await Promise.all(['400 20px Text', '500 20px Text', '500 20px Display', '400 20px Code'].map((f) => document.fonts.load(f, 'abc')));
}

async function draw(state, code) {
  canvas.width = 1920 * state.scale; canvas.height = 1080 * state.scale;
  const data = new Data();
  for (const line of (await (await fetch('/log')).text()).split('\n')) if (line) data.add(JSON.parse(line));
  data.sort();
  const stage = new Stage(canvas, data), film = state.voice ? new Narrated(stage, data, code, state.voice, state.draft, state.measured, state.part) : new Film(stage, data, code, state.cut), pixels = new Uint8Array(canvas.width * canvas.height * 4);
  await Promise.all(film.wait); for (const doubt of film.doubts ?? []) await post('/doubt', doubt); let sent = Promise.resolve();
  const show = async (t) => { film.frame(t); stage.world.pixels(pixels); const copy = pixels.slice(); await sent; sent = post('/frame', copy); };
  if (state.mode === 'stills') for (const t of state.eachLine != null ? film.placed.map((l) => l.t + l.secs * state.eachLine) : state.stills) await show(Math.min(t, film.length - 0.001));
  else {
    const [from, to] = film.span ?? (state.part ? state.part.split(':').map(Number) : [0, film.length]);
    const cues = Array.isArray(film.cues) ? { sounds: film.cues, lines: [] } : film.cues, within = (list) => list.map((c) => ({ ...c, t: c.t - from })).filter((c) => c.t >= 0 && c.t < to - from);
    await post('/cues', JSON.stringify({ sounds: within(cues.sounds), lines: within(cues.lines) }));
    for (let i = 0; i < Math.round((Math.min(to, film.length) - from) * state.fps); i++) await show(from + i / state.fps);
  }
  await sent; await post('/done', '');
}

try {
  const [state, code] = await Promise.all(['/state', '/snippets'].map(async (p) => (await fetch(p)).json()));
  await fonts();
  if (state.mode === 'live') (await import('./live.js')).start(canvas, state, code); else await draw(state, code);
} catch (error) {
  document.body.append(Object.assign(document.createElement('pre'), { textContent: error.stack, style: 'position:absolute;inset:20px;z-index:9' }));
  await post('/failed', String(error.stack));
}
