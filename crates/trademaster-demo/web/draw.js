// Drawing on the page layer: type, windows, code, and the few pictures of things.

import { clamp, mix, smooth } from './world.js';

export const INK = '#0b1013', IVORY = '#efe8da', GOLD = '#e0b056', RED = '#ef6a4c', DIM = 'rgba(239,232,218,.62)', FAINT = 'rgba(239,232,218,.36)';
export const PAPER = '#ece4d3', PEN = '#1d1a16', PENCIL = 'rgba(29,26,22,.62)', RULE = 'rgba(29,26,22,.16)', BRICK = '#a8321a', OCHRE = '#8a5f12', MOSS = '#3e5a2c';
export const TEXT = 'Text', DISPLAY = 'Display', CODE = 'Code';
export const W = 1920, H = 1080, M = 96;

export const easeOut = (x) => 1 - Math.pow(1 - clamp(x), 3);
export const easeInOut = (x) => { x = clamp(x); return x < 0.5 ? 4 * x * x * x : 1 - Math.pow(-2 * x + 2, 3) / 2; };
// 0 before a, 1 between, 0 after b, with soft ends.
export const during = (u, a, b, i = 0.45, o = 0.35) => Math.min(easeOut((u - a) / i), b === undefined ? 1 : 1 - smooth(b - o, b, u));
export const num = (n) => Math.round(n).toLocaleString('en-US');

export class Pen {
  constructor(ctx, k = 1) { this.c = ctx; this.k = k; } // everything is laid out in 1920x1080 and drawn `k` times as fine
  clear() { const c = this.c; c.setTransform(this.k, 0, 0, this.k, 0, 0); c.globalAlpha = 1; c.clearRect(0, 0, W, H); c.textBaseline = 'alphabetic'; }
  with(alpha, fn, dx = 0, dy = 0, scale = 1, cx = 0, cy = 0) {
    if (alpha <= 0.002) return; const c = this.c; c.save(); c.globalAlpha *= clamp(alpha);
    if (dx || dy) c.translate(dx, dy); if (scale !== 1) { c.translate(cx, cy); c.scale(scale, scale); c.translate(-cx, -cy); }
    fn(); c.restore();
  }
  font(size, face = TEXT, weight = 400) { this.c.font = `${weight} ${size}px ${face}`; }
  text(s, x, y, size, color = IVORY, { face = TEXT, weight = 400, align = 'left', track = 0, tab = false } = {}) {
    const c = this.c; this.font(size, face, weight); c.fillStyle = color; c.textAlign = align; c.letterSpacing = `${track}px`;
    c.fontVariantNumeric = 'normal'; c.fillText(s, x, y); const w = c.measureText(s).width; c.letterSpacing = '0px'; return w;
  }
  width(s, size, face = TEXT, weight = 400) { this.font(size, face, weight); return this.c.measureText(s).width; }
  // Numbers whose digits all take the same room, so that they do not jump while counting.
  digits(s, x, y, size, color, { face = DISPLAY, weight = 500, align = 'left' } = {}) {
    const c = this.c; this.font(size, face, weight); c.fillStyle = color; c.textAlign = 'left';
    const zero = c.measureText('0').width, wide = [...s].map((ch) => /\d/.test(ch) ? zero : c.measureText(ch).width), all = wide.reduce((a, b) => a + b, 0);
    let at = align === 'right' ? x - all : align === 'center' ? x - all / 2 : x;
    [...s].forEach((ch, i) => { c.fillText(ch, at + (wide[i] - c.measureText(ch).width) / 2, y); at += wide[i]; });
    return all;
  }
  wrap(s, size, width, face = TEXT, weight = 400) {
    this.font(size, face, weight); const lines = [];
    for (const part of s.split('\n')) { let line = ''; for (const word of part.split(' ')) { const t = line ? `${line} ${word}` : word; if (this.c.measureText(t).width > width && line) { lines.push(line); line = word; } else line = t; } lines.push(line); }
    return lines;
  }
  para(s, x, y, size, color, width, { lead = 1.28, ...o } = {}) {
    const lines = this.wrap(s, size, width, o.face, o.weight); lines.forEach((l, i) => this.text(l, x, y + i * size * lead, size, color, o)); return lines.length * size * lead;
  }
  box(x, y, w, h, r, fill, stroke, line = 1.5) {
    const c = this.c; c.beginPath(); c.roundRect(x, y, w, h, r); if (fill) { c.fillStyle = fill; c.fill(); } if (stroke) { c.strokeStyle = stroke; c.lineWidth = line; c.stroke(); }
  }
  line(x1, y1, x2, y2, color, width = 1.5) { const c = this.c; c.beginPath(); c.moveTo(x1, y1); c.lineTo(x2, y2); c.strokeStyle = color; c.lineWidth = width; c.stroke(); }
  paper(x, y, w, h) {
    const c = this.c; c.save(); c.shadowColor = 'rgba(0,0,0,.55)'; c.shadowBlur = 50 * this.k; c.shadowOffsetY = 18 * this.k; this.box(x, y, w, h, 6, PAPER); c.restore();
    this.box(x + 9, y + 9, w - 18, h - 18, 3, null, 'rgba(29,26,22,.22)', 1.5);
  }
  slate(x, y, w, h, alpha = 0.86) { this.box(x, y, w, h, 6, `rgba(9,13,16,${alpha})`, 'rgba(239,232,218,.16)', 1.5); }

  // `instant` shows code at once: a narrated picture may wait at any moment.
  // Rust with a little colour. `mark` is a list of parts to emphasise.
  code(source, x, y, size, { mark = [], lead = 1.5, dim = 1, reveal = 1 } = {}) {
    const lines = source.split('\n'), rx = /((?<!:)\/\/.*$)|("(?:[^"\\]|\\.)*"?)|\b(let|await|async|None|Some|true|false|return|else|if|mut|const|import|from|fn)\b|(\b[A-Z][A-Za-z]+\b)|(\b\d[\d_]*\b)|(\b[a-z_]\w*(?=\())/g;
    if (this.instant) reveal = 1; this.font(size, CODE); const cw = this.c.measureText('0').width; let shown = reveal * source.length;
    lines.forEach((line, i) => {
      const yy = y + i * size * lead; let part = line.slice(0, Math.max(0, Math.ceil(shown))); shown -= line.length; if (!part) return;
      for (const m of mark) { let at = line.indexOf(m); while (at >= 0) { if (at < part.length) this.box(x + at * cw - 5, yy - size * 0.98, m.length * cw + 10, size * 1.36, 4, 'rgba(224,176,86,.20)'); at = line.indexOf(m, at + m.length); } }
      this.c.globalAlpha *= dim; this.text(part, x, yy, size, '#d8d4c8', { face: CODE });
      let hit; rx.lastIndex = 0;
      while ((hit = rx.exec(line))) { if (hit.index >= part.length) break; const color = hit[1] ? '#8d978f' : hit[2] ? '#d9b98a' : hit[3] ? '#9fb4c4' : hit[4] ? '#c9c2ae' : hit[5] ? '#e0b056' : '#f6f0e2';
        const t = hit[0].slice(0, part.length - hit.index), at = x + hit.index * cw; this.text(t, at, yy, size, color, { face: CODE }); }
      this.c.globalAlpha /= dim;
    });
    return lines.length * size * lead;
  }

  // ---------------------------------------------------------------- pictures
  sword(x, y, len, angle, { alpha = 1, glow = 0, ghost = 0, tint = null } = {}) {
    const c = this.c; c.save(); c.translate(x, y); c.rotate(angle); c.scale(len / 200, len / 200); c.globalAlpha *= alpha;
    if (glow > 0) { const g = c.createRadialGradient(0, -20, 8, 0, -20, 150); g.addColorStop(0, `rgba(255,214,140,${0.30 * glow})`); g.addColorStop(1, 'rgba(255,214,140,0)'); c.fillStyle = g; c.fillRect(-160, -180, 320, 320); }
    // Blade, pointing up, with a fuller.
    const side = (s, a, b) => { c.beginPath(); c.moveTo(0, -122); c.lineTo(s * 8.2, -104); c.lineTo(s * 9.6, 32); c.lineTo(0, 32); c.closePath(); const g = c.createLinearGradient(0, -120, 0, 32); g.addColorStop(0, a); g.addColorStop(0.55, b); g.addColorStop(1, a); c.fillStyle = g; c.fill(); };
    side(-1, tint ?? '#f3f5f4', tint ?? '#b9c3c8'); side(1, tint ?? '#9aa6ad', tint ?? '#66727a');
    c.fillStyle = 'rgba(40,50,56,.55)'; c.beginPath(); c.moveTo(-1.6, 30); c.lineTo(-1.2, -74); c.lineTo(1.2, -74); c.lineTo(1.6, 30); c.fill();
    c.strokeStyle = 'rgba(12,16,18,.65)'; c.lineWidth = 1.3; c.beginPath(); c.moveTo(0, -122); c.lineTo(8.2, -104); c.lineTo(9.6, 32); c.lineTo(-9.6, 32); c.lineTo(-8.2, -104); c.closePath(); c.stroke();
    // Guard, curved toward the blade.
    const brass = c.createLinearGradient(0, 28, 0, 46); brass.addColorStop(0, '#f4d58c'); brass.addColorStop(0.5, '#c08a34'); brass.addColorStop(1, '#6f4a17');
    c.fillStyle = brass; c.beginPath(); c.moveTo(-34, 24); c.quadraticCurveTo(-20, 36, 0, 32); c.quadraticCurveTo(20, 36, 34, 24); c.quadraticCurveTo(38, 30, 32, 35); c.quadraticCurveTo(18, 45, 0, 43); c.quadraticCurveTo(-18, 45, -32, 35); c.quadraticCurveTo(-38, 30, -34, 24); c.fill(); c.stroke();
    c.fillStyle = '#4a2f22'; c.beginPath(); c.roundRect(-5.2, 43, 10.4, 32, 3); c.fill(); c.stroke(); c.strokeStyle = 'rgba(224,176,86,.75)'; c.lineWidth = 1.6; for (let i = 0; i < 5; i++) { c.beginPath(); c.moveTo(-5, 50 + i * 5.4); c.lineTo(5, 47 + i * 5.4); c.stroke(); }
    c.fillStyle = brass; c.beginPath(); c.arc(0, 81, 8, 0, 7); c.fill(); c.strokeStyle = 'rgba(12,16,18,.65)'; c.lineWidth = 1.3; c.stroke(); c.fillStyle = '#7d2a1c'; c.beginPath(); c.arc(0, 81, 3.4, 0, 7); c.fill();
    c.restore(); void ghost;
  }
  coin(x, y, r) { const c = this.c, g = c.createLinearGradient(x - r, y - r, x + r, y + r); g.addColorStop(0, '#f7dc96'); g.addColorStop(1, '#a9761f'); c.beginPath(); c.arc(x, y, r, 0, 7); c.fillStyle = g; c.fill(); c.strokeStyle = '#7a5414'; c.lineWidth = Math.max(1, r * 0.09); c.stroke(); c.beginPath(); c.arc(x, y, r * 0.68, 0, 7); c.stroke(); }
  gem(x, y, r) { const c = this.c; c.beginPath(); c.moveTo(x - r, y - r * 0.2); c.lineTo(x - r * 0.5, y - r * 0.8); c.lineTo(x + r * 0.5, y - r * 0.8); c.lineTo(x + r, y - r * 0.2); c.lineTo(x, y + r); c.closePath(); c.fillStyle = '#3f7f86'; c.fill(); c.strokeStyle = '#1f474c'; c.lineWidth = 2; c.stroke(); c.beginPath(); c.moveTo(x - r, y - r * 0.2); c.lineTo(x + r, y - r * 0.2); c.moveTo(x - r * 0.4, y - r * 0.2); c.lineTo(x, y + r); c.lineTo(x + r * 0.4, y - r * 0.2); c.stroke(); }
  ore(x, y, r) { const c = this.c, p = [[-0.9, 0.5], [-0.75, -0.25], [-0.2, -0.75], [0.45, -0.6], [0.92, 0], [0.7, 0.6], [0, 0.75]]; c.beginPath(); p.forEach(([a, b], i) => c[i ? 'lineTo' : 'moveTo'](x + a * r, y + b * r)); c.closePath(); c.fillStyle = '#77716a'; c.fill(); c.strokeStyle = '#3b3733'; c.lineWidth = 2; c.stroke(); c.fillStyle = '#b5643c'; for (const [a, b, s] of [[-0.3, 0, 0.17], [0.3, -0.2, 0.13], [0.2, 0.35, 0.15]]) { c.beginPath(); c.arc(x + a * r, y + b * r, s * r, 0, 7); c.fill(); } }
  hammer(x, y, r) { const c = this.c; c.save(); c.translate(x, y); c.rotate(0.6); c.fillStyle = '#7b5232'; c.fillRect(-r * 0.12, -r * 0.5, r * 0.24, r * 1.5); c.fillStyle = '#80878b'; c.strokeStyle = '#33383b'; c.lineWidth = 2; c.beginPath(); c.roundRect(-r * 0.7, -r * 0.85, r * 1.4, r * 0.55, 3); c.fill(); c.stroke(); c.restore(); }
  ring(x, y, r) { const c = this.c; c.beginPath(); c.arc(x, y + r * 0.2, r * 0.62, 0, 7); c.strokeStyle = '#7a5414'; c.lineWidth = r * 0.3; c.stroke(); c.strokeStyle = '#d9ab4e'; c.lineWidth = r * 0.2; c.stroke(); this.gem(x, y - r * 0.52, r * 0.34); }
  shield(x, y, r) { const c = this.c; c.beginPath(); c.moveTo(x - r * 0.8, y - r * 0.8); c.lineTo(x + r * 0.8, y - r * 0.8); c.lineTo(x + r * 0.76, y + r * 0.1); c.quadraticCurveTo(x + r * 0.5, y + r * 0.75, x, y + r); c.quadraticCurveTo(x - r * 0.5, y + r * 0.75, x - r * 0.76, y + r * 0.1); c.closePath(); c.fillStyle = '#7b5a38'; c.fill(); c.strokeStyle = '#33383b'; c.lineWidth = 3; c.stroke(); c.beginPath(); c.arc(x, y - r * 0.1, r * 0.22, 0, 7); c.fillStyle = '#9aa1a5'; c.fill(); c.stroke(); }
  leaf(x, y, r) { const c = this.c; c.strokeStyle = '#4c6b53'; c.lineWidth = 2.5; c.beginPath(); c.moveTo(x, y + r); c.lineTo(x, y - r * 0.8); c.stroke(); c.fillStyle = '#9db8a2'; for (const [d, s] of [[-0.55, 1], [-0.05, 1], [0.4, 1], [-0.55, -1], [-0.05, -1], [0.4, -1]]) { c.beginPath(); c.ellipse(x + s * r * 0.36, y + d * r, r * 0.4, r * 0.17, s * -0.5, 0, 7); c.fill(); } }
  thing(kind, x, y, r) {
    if (kind === 'sword') this.sword(x + r * 0.1, y + r * 0.1, r * 2.3, 0.78); else this[kind]?.(x, y, r);
  }
  // A crest per person: shape and colour, never a face.
  crest(who, x, y, r) {
    const c = this.c, look = { mira: ['#9c4a2b', 'hammer'], tobin: ['#33596b', 'road'], isolde: ['#6d4c7a', 'star'], crow: ['#23282b', 'bird'], jackdaw: ['#4a4038', 'bird'], magpie: ['#30353a', 'bird'], rook: ['#23282b', 'bird'], ada: ['#8a5f12', 'key'], thief: ['#4d1a12', 'mask'], wren: ['#4a4038', 'bird'], starling: ['#2d3b36', 'bird'] }[who] ?? ['#555', 'star'];
    c.beginPath(); c.arc(x, y, r, 0, 7); c.fillStyle = look[0]; c.fill(); c.strokeStyle = GOLD; c.lineWidth = r * 0.08; c.stroke();
    c.fillStyle = c.strokeStyle = IVORY; const k = r * 0.56;
    if (look[1] === 'hammer') { c.save(); c.translate(x, y); c.rotate(0.7); c.fillRect(-k * 0.12, -k * 0.4, k * 0.24, k * 1.4); c.fillRect(-k * 0.65, -k * 0.85, k * 1.3, k * 0.5); c.restore(); }
    if (look[1] === 'star') { c.beginPath(); for (let i = 0; i < 8; i++) { const a = i / 8 * Math.PI * 2 - Math.PI / 2, q = i % 2 ? k * 0.3 : k; c[i ? 'lineTo' : 'moveTo'](x + Math.cos(a) * q, y + Math.sin(a) * q); } c.fill(); }
    if (look[1] === 'key') { c.lineWidth = k * 0.24; c.beginPath(); c.arc(x - k * 0.42, y - k * 0.1, k * 0.38, 0, 7); c.stroke(); c.fillRect(x - k * 0.06, y - k * 0.22, k * 1.1, k * 0.24); c.fillRect(x + k * 0.55, y, k * 0.18, k * 0.42); c.fillRect(x + k * 0.86, y, k * 0.18, k * 0.34); }
    if (look[1] === 'mask') { c.beginPath(); c.moveTo(x - k, y - k * 0.25); c.quadraticCurveTo(x, y - k * 0.75, x + k, y - k * 0.25); c.quadraticCurveTo(x + k * 0.95, y + k * 0.5, x + k * 0.35, y + k * 0.38); c.quadraticCurveTo(x, y + k * 0.05, x - k * 0.35, y + k * 0.38); c.quadraticCurveTo(x - k * 0.95, y + k * 0.5, x - k, y - k * 0.25); c.fill(); c.fillStyle = look[0]; for (const q of [-1, 1]) { c.beginPath(); c.ellipse(x + q * k * 0.45, y - k * 0.06, k * 0.22, k * 0.12, q * 0.2, 0, 7); c.fill(); } }
    if (look[1] === 'road') { c.beginPath(); c.moveTo(x - k * 0.16, y - k * 0.7); c.lineTo(x + k * 0.16, y - k * 0.7); c.lineTo(x + k * 0.75, y + k * 0.8); c.lineTo(x - k * 0.75, y + k * 0.8); c.fill(); c.fillStyle = look[0]; for (const [t, h] of [[-0.45, 0.2], [0.0, 0.26], [0.5, 0.26]]) c.fillRect(x - k * 0.06, y + k * t, k * 0.12, k * h); }
    if (look[1] === 'bird') { c.beginPath(); c.moveTo(x + k * 1.05, y - k * 0.28); c.lineTo(x + k * 0.55, y - k * 0.5); c.quadraticCurveTo(x + k * 0.25, y - k * 0.75, x, y - k * 0.35); c.quadraticCurveTo(x - k * 0.3, y - k * 0.1, x - k * 1.0, y + k * 0.55); c.lineTo(x - k * 0.25, y + k * 0.42); c.quadraticCurveTo(x + k * 0.5, y + k * 0.45, x + k * 0.6, y - k * 0.2); c.closePath(); c.fill(); c.fillRect(x - k * 0.02, y + k * 0.38, k * 0.09, k * 0.4); c.fillRect(x + k * 0.2, y + k * 0.36, k * 0.09, k * 0.42); c.fillStyle = look[0]; c.beginPath(); c.arc(x + k * 0.36, y - k * 0.38, k * 0.07, 0, 7); c.fill(); }
  }
  seal(x, y, r, color, sign) { // wax seal: ✓ or ✗ drawn, not typed
    const c = this.c; c.beginPath(); for (let i = 0; i <= 40; i++) { const a = i / 40 * Math.PI * 2, q = r * (1 + 0.05 * Math.sin(i * 2.7) + 0.03 * Math.sin(i * 5.1)); c[i ? 'lineTo' : 'moveTo'](x + Math.cos(a) * q, y + Math.sin(a) * q); } c.fillStyle = color; c.fill();
    c.strokeStyle = PAPER; c.lineWidth = r * 0.17; c.lineCap = c.lineJoin = 'round'; c.beginPath(); if (sign === 'yes') { c.moveTo(x - r * 0.42, y + r * 0.02); c.lineTo(x - r * 0.1, y + r * 0.36); c.lineTo(x + r * 0.45, y - r * 0.34); } else { c.moveTo(x - r * 0.33, y - r * 0.33); c.lineTo(x + r * 0.33, y + r * 0.33); c.moveTo(x + r * 0.33, y - r * 0.33); c.lineTo(x - r * 0.33, y + r * 0.33); } c.stroke(); c.lineCap = 'butt';
  }
}
export { clamp, mix, smooth };
