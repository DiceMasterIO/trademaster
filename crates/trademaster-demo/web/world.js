// The place everything happens in: a night sea, one island town per game server, and in the
// middle the island of the database, which carries a balance. Plain WebGL 2.

const TAU = Math.PI * 2;
export const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x));
export const mix = (a, b, t) => a + (b - a) * t;
export const smooth = (a, b, x) => { const t = clamp((x - a) / (b - a)); return t * t * (3 - 2 * t); };
export const hash = (n) => { const x = Math.sin(n * 127.1 + 311.7) * 43758.5453; return x - Math.floor(x); };
export const mix3 = (a, b, t) => [mix(a[0], b[0], t), mix(a[1], b[1], t), mix(a[2], b[2], t)];
const sub = (a, b) => [a[0] - b[0], a[1] - b[1], a[2] - b[2]];
const cross = (a, b) => [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]];
const dot = (a, b) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
const norm = (a) => { const l = Math.hypot(...a) || 1; return [a[0] / l, a[1] / l, a[2] / l]; };

export const ISLAND = 4.3;
const RING = 17;
// Default servers form a half circle behind the database; more of them close it.
const ANGLES = [-99, 99, -143, 143, -58, 58, -21, 21].map((a) => a * Math.PI / 180);
export const islandAt = (slot) => {
  const a = ANGLES[slot % 8], r = RING + (slot >= 4 ? 1.5 : 0);
  return [Math.sin(a) * r, 0, Math.cos(a) * r];
};
const ground = (x, z, seed) => {
  const r = Math.hypot(x, z), a = Math.atan2(z, x);
  const edge = ISLAND * (0.9 + 0.1 * Math.sin(a * 3 + seed * 5) + 0.05 * Math.sin(a * 7 + seed * 11));
  return 0.62 * smooth(edge, edge * 0.8, r) + 0.42 * smooth(edge * 0.7, 0, r) - 0.12;
};

// ---------------------------------------------------------------- matrices, column-major
const mul = (a, b) => {
  const o = new Float32Array(16);
  for (let c = 0; c < 4; c++) for (let r = 0; r < 4; r++) {
    o[c * 4 + r] = a[r] * b[c * 4] + a[4 + r] * b[c * 4 + 1] + a[8 + r] * b[c * 4 + 2] + a[12 + r] * b[c * 4 + 3];
  }
  return o;
};
const lookAt = (e, t) => {
  const f = norm(sub(t, e)), s = norm(cross(f, [0, 1, 0])), u = cross(s, f);
  return new Float32Array([s[0], u[0], -f[0], 0, s[1], u[1], -f[1], 0, s[2], u[2], -f[2], 0, -dot(s, e), -dot(u, e), dot(f, e), 1]);
};
const perspective = (deg, aspect, n, f) => {
  const k = 1 / Math.tan(deg * Math.PI / 360);
  return new Float32Array([k / aspect, 0, 0, 0, 0, k, 0, 0, 0, 0, (f + n) / (n - f), -1, 0, 0, 2 * f * n / (n - f), 0]);
};
const ortho = (s, n, f) => new Float32Array([1 / s, 0, 0, 0, 0, 1 / s, 0, 0, 0, 0, 2 / (n - f), 0, 0, 0, (f + n) / (n - f), 1]);
const place = (x, y, z, rz = 0) => {
  const c = Math.cos(rz), s = Math.sin(rz);
  return new Float32Array([c, s, 0, 0, -s, c, 0, 0, 0, 0, 1, 0, x, y, z, 1]);
};

// ---------------------------------------------------------------- shapes
class Shape {
  constructor() { this.v = []; }
  tri(a, b, c, color, glow = 0, metal = 0) {
    const n = norm(cross(sub(b, a), sub(c, a)));
    for (const p of [a, b, c]) this.v.push(...p, ...n, ...color, glow, metal);
  }
  quad(a, b, c, d, color, glow, metal) { this.tri(a, b, c, color, glow, metal); this.tri(a, c, d, color, glow, metal); }
  box(x, y, z, w, h, d, color, turn = 0, glow, metal) {
    const c = Math.cos(turn), s = Math.sin(turn);
    const p = (i, j, k) => { const a = i * w / 2, b = k * d / 2; return [x + a * c - b * s, y + j * h, z + a * s + b * c]; };
    const [A, B, C, D] = [p(-1, 0, -1), p(1, 0, -1), p(1, 0, 1), p(-1, 0, 1)];
    const [E, F, G, H] = [p(-1, 1, -1), p(1, 1, -1), p(1, 1, 1), p(-1, 1, 1)];
    this.quad(A, E, F, B, color, glow, metal); this.quad(B, F, G, C, color, glow, metal);
    this.quad(C, G, H, D, color, glow, metal); this.quad(D, H, E, A, color, glow, metal);
    this.quad(E, H, G, F, color, glow, metal);
  }
  house(x, y, z, w, h, d, turn, wall, roof, id) {
    this.box(x, y, z, w, h, d, wall, turn);
    const c = Math.cos(turn), s = Math.sin(turn);
    const p = (a, b, k) => [x + a * c - b * s, y + k, z + a * s + b * c];
    const o = 1.16, W = w / 2 * o, D = d / 2 * o, T = h + w * 0.55;
    const [a, b, e, f] = [p(-W, -D, h), p(W, -D, h), p(W, D, h), p(-W, D, h)];
    const [m, n] = [p(0, -D, T), p(0, D, T)];
    this.quad(a, f, n, m, roof); this.quad(b, m, n, e, roof); this.tri(a, m, b, wall); this.tri(f, e, n, wall);
    // Lit windows; the number decides which are on.
    const g = 1 + (id % 97) / 100;
    for (const [side, along] of [[D / o + 0.012, 1], [-D / o - 0.012, -1]]) for (const at of w > 0.42 ? [-0.24, 0.24] : [0]) {
      const q = 0.055, cx = at * w * 1.05;
      this.quad(p(cx - q * along, side, h * 0.35), p(cx + q * along, side, h * 0.35), p(cx + q * along, side, h * 0.72), p(cx - q * along, side, h * 0.72), [1, 0.66, 0.3], g);
    }
  }
  // Turns a profile of [radius, height] around the y axis, with smooth normals.
  lathe(profile, color, { x = 0, y = 0, z = 0, n = 64, metal = 0, glow = 0 } = {}) {
    for (let i = 0; i + 1 < profile.length; i++) {
      const [r0, h0] = profile[i], [r1, h1] = profile[i + 1];
      const l = Math.hypot(r1 - r0, h1 - h0) || 1, nr = (h1 - h0) / l, ny = (r0 - r1) / l;
      for (let k = 0; k < n; k++) {
        const pt = (r, h, a) => [[x + Math.cos(a) * r, y + h, z + Math.sin(a) * r], [Math.cos(a) * nr, ny, Math.sin(a) * nr]];
        const a = k / n * TAU, b = (k + 1) / n * TAU;
        const q = [pt(r0, h0, a), pt(r1, h1, a), pt(r1, h1, b), pt(r0, h0, b)];
        for (const j of [0, 1, 2, 0, 2, 3]) this.v.push(...q[j][0], ...q[j][1], ...color, glow, metal);
      }
    }
  }
  torus(R, r, color, { x = 0, y = 0, z = 0, metal = 1, glow = 0, upright = true } = {}) {
    const N = 72, M = 14;
    const pt = (i, j) => {
      const a = i / N * TAU, b = j / M * TAU, k = R + Math.cos(b) * r;
      const p = [Math.cos(a) * k, Math.sin(a) * k, Math.sin(b) * r], q = [Math.cos(a) * Math.cos(b), Math.sin(a) * Math.cos(b), Math.sin(b)];
      return upright ? [[x + p[0], y + p[1], z + p[2]], q] : [[x + p[0], y + p[2], z + p[1]], [q[0], q[2], q[1]]];
    };
    for (let i = 0; i < N; i++) for (let j = 0; j < M; j++) {
      const q = [pt(i, j), pt(i + 1, j), pt(i + 1, j + 1), pt(i, j + 1)];
      for (const k of [0, 1, 2, 0, 2, 3]) this.v.push(...q[k][0], ...q[k][1], ...color, glow, metal);
    }
  }
}

function buildIsland(slot) {
  const s = new Shape(), n = 44, grass = [0.085, 0.115, 0.10], rock = [0.17, 0.16, 0.15];
  const at = (i, k) => {
    const x = (i / n - 0.5) * 2.2 * ISLAND, z = (k / n - 0.5) * 2.2 * ISLAND;
    return [x, ground(x, z, slot) + 0.05 * (hash(i * 71 + k * 13 + slot) - 0.5), z];
  };
  for (let i = 0; i < n; i++) for (let k = 0; k < n; k++) {
    const q = [at(i, k), at(i, k + 1), at(i + 1, k + 1), at(i + 1, k)];
    if (Math.max(...q.map((p) => p[1])) < -0.07) continue;
    const low = Math.min(...q.map((p) => p[1])) < 0.22;
    s.quad(...q, mix3(low ? rock : grass, [0.1, 0.1, 0.1], hash(i + k * 91) * 0.35));
  }
  const spots = [];
  for (let tries = 0; spots.length < 62 && tries < 900; tries++) {
    const a = hash(tries * 3 + slot * 100) * TAU, r = (0.24 + 0.58 * Math.sqrt(hash(tries * 3 + 1 + slot * 100))) * ISLAND;
    const x = Math.cos(a) * r, z = Math.sin(a) * r;
    if (spots.some((o) => Math.hypot(o[0] - x, o[1] - z) < 0.62)) continue;
    spots.push([x, z]);
    const w = 0.36 + 0.2 * hash(tries + 5), d = 0.45 + 0.35 * hash(tries + 6), h = 0.3 + 0.3 * hash(tries + 7);
    const tone = 0.75 + 0.5 * hash(tries + 9);
    s.house(x, ground(x, z, slot) - 0.05, z, w, h, d, a + Math.PI / 2 + (hash(tries + 8) - 0.5) * 0.5,
      [0.20 * tone, 0.185 * tone, 0.165 * tone], hash(tries + 11) < 0.5 ? [0.20, 0.10, 0.075] : [0.10, 0.12, 0.15], Math.floor(hash(tries + 12) * 1000));
  }
  const y = ground(0, 0, slot);
  s.lathe([[0.62, 0], [0.52, 0.5], [0.40, 2.5], [0.56, 2.62], [0.56, 2.76], [0.3, 2.8]], [0.27, 0.26, 0.24], { y, n: 28 });
  s.lathe([[0.27, 2.8], [0.27, 3.15]], [1, 0.72, 0.36], { y, n: 20, glow: 3 });
  s.lathe([[0.42, 3.15], [0, 3.6]], [0.16, 0.12, 0.10], { y, n: 20 });
  return s;
}

const BRASS = [0.86, 0.62, 0.26], STONE = [0.29, 0.29, 0.29];
export const BEAM = { y: 8.7, half: 3.5 };
function buildVault() {
  const s = new Shape();
  s.lathe([[5.4, -0.3], [5.2, 0.22], [4.5, 0.24], [4.45, 0.62], [3.6, 0.64], [3.55, 1.02], [2.5, 1.04]], STONE, { n: 96 });
  for (const [r, y] of [[4.85, 0.25], [4.02, 0.65]]) s.torus(r, 0.035, BRASS, { y, upright: false, glow: 0 });
  // The vault itself: a drum with a brass door ring on every side.
  s.lathe([[2.5, 1.04], [2.42, 1.2], [2.3, 1.25], [2.3, 2.75], [2.42, 2.8], [2.5, 2.95], [2.3, 3.1], [1.2, 3.3], [0.62, 3.6]], [0.24, 0.245, 0.25], { n: 96 });
  for (let k = 0; k < 24; k++) {
    const a = k / 24 * TAU;
    s.box(Math.cos(a) * 2.32, 1.35, Math.sin(a) * 2.32, 0.07, 1.3, 0.16, BRASS, a, 0, 1);
    s.box(Math.cos(a + TAU / 48) * 2.305, 1.75, Math.sin(a + TAU / 48) * 2.305, 0.03, 0.5, 0.17, [1, 0.7, 0.3], a + TAU / 48, 4);
  }
  s.torus(2.44, 0.06, BRASS, { y: 1.25, upright: false }); s.torus(2.44, 0.06, BRASS, { y: 2.84, upright: false });
  s.lathe([[0.62, 3.6], [0.36, 3.9], [0.24, 5.2], [0.2, 7.6], [0.34, 7.75], [0.34, 7.9], [0.15, 8.0]], [0.44, 0.44, 0.43], { metal: 0.5 });
  s.torus(0.55, 0.1, BRASS, { y: 8.7 });
  s.lathe([[0.09, 9.3], [0.16, 9.45], [0, 10.1]], BRASS, { metal: 1, n: 20 });
  return s;
}
function buildBeam() {
  const s = new Shape(), n = 26;
  for (const side of [-1, 1]) for (let i = 0; i < n; i++) {
    const p = (k) => { const t = k / n; return [side * (0.5 + t * (BEAM.half - 0.5)), 0.32 * Math.sin(t * Math.PI) * (1 - 0.3 * t), 0.16 * (1 - t) + 0.045]; };
    const [a, b] = [p(i), p(i + 1)], w = 0.075;
    const q = (o, dy, dz) => [o[0], o[1] + dy, dz * o[2]];
    for (const [u, v] of [[[w, 1], [w, -1]], [[-w, -1], [-w, 1]], [[-w, 1], [w, 1]], [[w, -1], [-w, -1]]]) {
      s.quad(q(a, ...u), q(b, ...u), q(b, ...v), q(a, ...v), BRASS, 0, 1);
    }
  }
  s.lathe([[0.0, -0.12], [0.16, 0], [0, 0.12]], [1, 0.72, 0.36], { n: 24, glow: 3 });
  return s;
}
function buildPan() {
  const s = new Shape(), R = 1.35, drop = 3.1;
  for (let k = 0; k < 3; k++) {
    const a = k / 3 * TAU + 0.5, e = [Math.cos(a) * R, -drop, Math.sin(a) * R], w = 0.022;
    const side = [Math.sin(a) * w, 0, -Math.cos(a) * w];
    s.quad([side[0], 0, side[2]], [-side[0], 0, -side[2]], [e[0] - side[0], e[1], e[2] - side[2]], [e[0] + side[0], e[1], e[2] + side[2]], BRASS, 0, 1);
  }
  const bowl = [];
  for (let i = 0; i <= 14; i++) { const t = i / 14 * Math.PI / 2; bowl.push([Math.sin(t) * R, -drop - 0.55 * Math.cos(t)]); }
  s.lathe(bowl, BRASS, { metal: 1, n: 56 });
  s.torus(R, 0.045, BRASS, { y: -drop, upright: false });
  s.lathe([[1.16, -drop - 0.12], [0.85, -drop + 0.12], [0.45, -drop + 0.3], [0, -drop + 0.36]], [0.95, 0.68, 0.25], { metal: 1, n: 40, glow: 0.12 });
  return s;
}

// ---------------------------------------------------------------- shaders
const HEAD = '#version 300 es\nprecision highp float;precision highp int;precision highp sampler2DShadow;\n';
const SKY = `vec3 sky(vec3 d){float h=max(d.y,0.);vec3 c=mix(vec3(.0125,.023,.030),vec3(.0018,.0036,.0075),pow(smoothstep(0.,.5,h),.55));
 c+=vec3(.030,.021,.013)*exp(-h*11.)*.55;return c;}`;
const SOLID_V = HEAD + `layout(location=0)in vec3 p;layout(location=1)in vec3 n;layout(location=2)in vec3 c;layout(location=3)in vec2 g;
uniform mat4 vp,m,sun;out vec3 w,N,C;out vec2 G;out vec4 S;void main(){vec4 q=m*vec4(p,1.);w=q.xyz;N=mat3(m)*n;C=c;G=g;S=sun*q;gl_Position=vp*q;}`;
const SOLID_F = HEAD + SKY + `in vec3 w,N,C;in vec2 G;in vec4 S;out vec4 o;
uniform vec3 eye,moon,lampAt;uniform float life,warm,clipY,time,heat;uniform sampler2DShadow shade;
void main(){if(w.y<clipY)discard;vec3 V=normalize(eye-w),n=normalize(N);if(dot(n,V)<0.)n=-n;
 vec3 s=S.xyz/S.w*.5+.5;float lit=0.;if(s.x>0.&&s.x<1.&&s.y>0.&&s.y<1.){for(int i=-1;i<=1;i++)for(int j=-1;j<=1;j++)lit+=texture(shade,vec3(s.xy+vec2(i,j)*.00065,s.z-.0012));lit/=9.;}else lit=1.;
 float d=max(dot(n,moon),0.)*lit;vec3 amb=mix(vec3(.022,.026,.034),vec3(.058,.076,.10),n.y*.5+.5);
 vec3 L=lampAt-w;float f=max(dot(n,normalize(L)),0.)*.7+.3;vec3 lamp=vec3(1.,.56,.24)*f*warm/(1.+dot(L,L)*.09);
 vec3 light=amb+vec3(.50,.62,.80)*d*.62+lamp;vec3 H=normalize(moon+V);
 vec3 R=reflect(-V,n);float sp=pow(max(dot(n,H),0.),mix(18.,70.,G.y))*lit;
 vec3 env=sky(vec3(R.x,abs(R.y),R.z))*3.+vec3(1.,.62,.3)*pow(max(R.y*.5+.5,0.),3.)*.12*(.3+warm*.2);
 vec3 c=C*light*(1.-G.y*.55)+G.y*C*(env*9.+sp*vec3(1.5,1.6,1.7)+lamp*.9)+(1.-G.y)*sp*.06;
 if(G.x>0.){float on=life;if(G.x<2.){float r=fract(G.x);on*=step(.34,fract(r*7.3))*(.8+.2*sin(time*1.7+r*90.));}c=mix(c*(G.x>=1.&&G.x<2.?.10:.5),C*(G.x<2.?1.5:G.x*1.15),clamp(on,0.,1.)*step(.05,G.x)*(G.x<.5?G.x:1.));}
 c+=vec3(.55,.035,.012)*heat*(.12+.5*max(dot(n,normalize(lampAt-w+vec3(0,2,0))),0.))*.30;
 float fog=1.-exp(-pow(length(eye-w)*.0105,2.4));o=vec4(mix(c,sky(normalize(w-eye)),fog),1.);}`;
const DEPTH_V = HEAD + 'layout(location=0)in vec3 p;uniform mat4 vp,m;void main(){gl_Position=vp*m*vec4(p,1.);}';
const DEPTH_F = HEAD + 'void main(){}';
const SEA_V = HEAD + 'uniform mat4 vp;uniform vec3 eye;out vec3 w;out vec4 c;void main(){vec2 q=vec2(gl_VertexID&1,gl_VertexID>>1)*2.-1.;w=vec3(eye.x+q.x*1500.,0.,eye.z+q.y*1500.);c=vp*vec4(w,1.);gl_Position=c;}';
const SEA_F = HEAD + SKY + `in vec3 w;in vec4 c;out vec4 o;uniform sampler2D mirror;uniform vec3 eye,moon;uniform float time;
float n2(vec2 p){vec2 i=floor(p),f=fract(p);f=f*f*(3.-2.*f);vec4 h=fract(sin(vec4(dot(i,vec2(127.1,311.7)),dot(i+vec2(1,0),vec2(127.1,311.7)),dot(i+vec2(0,1),vec2(127.1,311.7)),dot(i+1.,vec2(127.1,311.7))))*43758.5453);return mix(mix(h.x,h.y,f.x),mix(h.z,h.w,f.x),f.y);}
float H(vec2 p){return n2(p*.55+time*vec2(.16,.09))*.55+n2(p*1.5-time*vec2(.13,.2))*.28+n2(p*4.1+time*vec2(.3,-.22))*.1;}
void main(){vec2 e=vec2(.06,0.);float far=length(eye-w);float k=1./(1.+far*.018);
 vec2 g=vec2(H(w.xz+e)-H(w.xz-e),H(w.xz+e.yx)-H(w.xz-e.yx))/(2.*e.x);vec3 n=normalize(vec3(-g.x*.17*k,1.,-g.y*.17*k));
 vec3 V=normalize(eye-w);float F=.025+.975*pow(1.-max(dot(n,V),0.),5.);
 vec2 uv=c.xy/c.w*.5+.5;uv+=n.xz*vec2(.10,.20)*(.35+.65*k);vec3 r=texture(mirror,clamp(uv,.002,.998)).rgb;
 vec3 col=mix(vec3(.0035,.0095,.0125),r,clamp(F*1.25+.10,0.,1.));
 vec3 h=normalize(moon+V);col+=vec3(.55,.66,.8)*pow(max(dot(n,h),0.),260.)*.16;
 float fog=1.-exp(-pow(far*.0085,2.6));o=vec4(mix(col,sky(normalize(vec3(-V.x,.0,-V.z))),fog),1.);}`;
const SKY_V = HEAD + 'out vec2 q;void main(){q=vec2(gl_VertexID&1,gl_VertexID>>1)*2.-1.;gl_Position=vec4(q,.99999,1.);}';
const SKY_F = HEAD + SKY + `in vec2 q;out vec4 o;uniform vec3 X,Y,Z;uniform float time;void main(){vec3 d=normalize(Z+q.x*X+q.y*Y);vec3 c=sky(vec3(d.x,abs(d.y),d.z));
 vec3 p=floor(d*210.),f=fract(d*210.)-.5;float h=fract(sin(dot(p,vec3(12.9,78.2,37.7)))*43758.5);if(h>.9975&&d.y>.02)c+=vec3(.75,.85,1.)*smoothstep(.36,0.,length(f))*(h-.9975)*150.*(.7+.3*sin(time*2.+h*900.));o=vec4(c,1.);}`;
// Lights: one quad each, always facing the camera. pos.xyz size | color.rgb softness
const GLOW_V = HEAD + `layout(location=0)in vec4 a;layout(location=1)in vec4 b;uniform mat4 vp;uniform float aspect,flip;out vec2 q;out vec4 B;
void main(){q=vec2(gl_VertexID&1,gl_VertexID>>1)*2.-1.;B=b;vec4 p=vp*vec4(a.x,a.y*flip,a.z,1.);float s=max(a.w,p.w*.0011);B.rgb*=min(1.,a.w*a.w/(s*s)*1.2+.12);p.xy+=q*s*vec2(1.7/aspect,1.7);gl_Position=a.w>0.?p:vec4(2.,2.,2.,1.);}`;
const GLOW_F = HEAD + 'in vec2 q;in vec4 B;out vec4 o;void main(){float r=length(q);if(r>1.)discard;float c=exp(-r*r*18.)*1.5+exp(-r*r*4.5)*.20*B.a;o=vec4(B.rgb*c*(1.-r*r),0.);}';
const FULL_V = HEAD + 'out vec2 uv;void main(){vec2 q=vec2(gl_VertexID&1,gl_VertexID>>1);uv=q;gl_Position=vec4(q*2.-1.,0.,1.);}';
const DOWN_F = HEAD + `in vec2 uv;out vec4 o;uniform sampler2D t;uniform vec2 px;uniform float first;
void main(){vec3 s=texture(t,uv).rgb*4.;for(int i=0;i<4;i++){vec2 d=vec2(i&1,i>>1)*2.-1.;s+=texture(t,uv+d*px).rgb*2.;}s+=(texture(t,uv+vec2(px.x*2.,0)).rgb+texture(t,uv-vec2(px.x*2.,0)).rgb+texture(t,uv+vec2(0,px.y*2.)).rgb+texture(t,uv-vec2(0,px.y*2.)).rgb);s/=16.;
 if(first>0.)s=min(s,vec3(14.));o=vec4(s,1.);}`;
const UP_F = HEAD + `in vec2 uv;out vec4 o;uniform sampler2D t,u;uniform vec2 px;uniform float k;void main(){vec3 s=vec3(0);for(int i=-1;i<=1;i++)for(int j=-1;j<=1;j++)s+=texture(t,uv+vec2(i,j)*px).rgb*float((2-abs(i))*(2-abs(j)));o=vec4(texture(u,uv).rgb+s/16.*k,1.);}`;
const FINAL_F = HEAD + `in vec2 uv;out vec4 o;uniform sampler2D scene,bloom,soft,page;uniform float dim,blur,fade,seed,grain;uniform vec4 tint;
vec3 tone(vec3 x){x*=1.45;return clamp((x*(2.51*x+.03))/(x*(2.43*x+.59)+.14),0.,1.);}
void main(){vec3 c=mix(texture(scene,uv).rgb,texture(soft,uv).rgb*.55,blur)+texture(bloom,uv).rgb*.045*(1.-blur*.4);
 float v=length((uv-.5)*vec2(1.05,.9));c*=1.-smoothstep(.35,.95,v)*.62;c*=1.-dim;c=mix(c,tint.rgb*dot(c,vec3(.33)),tint.a);c=pow(tone(c),vec3(1./2.2));
 uvec3 k=uvec3(uvec2(gl_FragCoord.xy),uint(seed*977.));k=k*1664525u+1013904223u;k.x+=k.y*k.z;k.y+=k.z*k.x;k.z+=k.x*k.y;k^=k>>16u;k.x+=k.y*k.z;float g=float(k.x>>8)/16777216.-.5;c+=g*grain;
 vec4 p=texture(page,vec2(uv.x,1.-uv.y));c=c*fade;c=c*(1.-p.a)+p.rgb;o=vec4(c+g*.004,1.);}`;

const MOON = norm([-0.55, 0.62, 0.62]);

export class World {
  constructor(canvas) {
    const gl = this.gl = canvas.getContext('webgl2', { antialias: false, alpha: false, preserveDrawingBuffer: true, powerPreference: 'high-performance' });
    if (!gl || !gl.getExtension('EXT_color_buffer_float')) throw new Error('this browser cannot draw WebGL 2 with float buffers');
    gl.getExtension('OES_texture_float_linear');
    this.w = canvas.width; this.h = canvas.height; this.k = this.w / 1920; this.finer = Math.round(Math.log2(this.k));
    const make = (v, f) => {
      const p = gl.createProgram();
      for (const [type, text] of [[gl.VERTEX_SHADER, v], [gl.FRAGMENT_SHADER, f]]) {
        const s = gl.createShader(type); gl.shaderSource(s, text); gl.compileShader(s);
        if (!gl.getShaderParameter(s, gl.COMPILE_STATUS)) throw new Error(gl.getShaderInfoLog(s));
        gl.attachShader(p, s);
      }
      gl.linkProgram(p);
      if (!gl.getProgramParameter(p, gl.LINK_STATUS)) throw new Error(gl.getProgramInfoLog(p));
      const u = {};
      for (let i = 0; i < gl.getProgramParameter(p, gl.ACTIVE_UNIFORMS); i++) { const n = gl.getActiveUniform(p, i).name; u[n] = gl.getUniformLocation(p, n); }
      return { p, u };
    };
    this.solid = make(SOLID_V, SOLID_F); this.depth = make(DEPTH_V, DEPTH_F); this.sea = make(SEA_V, SEA_F);
    this.skyP = make(SKY_V, SKY_F); this.glow = make(GLOW_V, GLOW_F);
    this.down = make(FULL_V, DOWN_F); this.up = make(FULL_V, UP_F); this.final = make(FULL_V, FINAL_F);
    this.empty = gl.createVertexArray();
    this.islands = [...Array(8).keys()].map((s) => this.mesh(buildIsland(s)));
    this.vault = this.mesh(buildVault()); this.beam = this.mesh(buildBeam()); this.pan = this.mesh(buildPan());
    this.capacity = 60000; this.lights = new Float32Array(this.capacity * 8); this.count = 0;
    this.lightVao = gl.createVertexArray(); this.lightBuf = gl.createBuffer();
    gl.bindVertexArray(this.lightVao); gl.bindBuffer(gl.ARRAY_BUFFER, this.lightBuf); gl.bufferData(gl.ARRAY_BUFFER, this.lights.byteLength, gl.DYNAMIC_DRAW);
    for (const i of [0, 1]) { gl.enableVertexAttribArray(i); gl.vertexAttribPointer(i, 4, gl.FLOAT, false, 32, i * 16); gl.vertexAttribDivisor(i, 1); }
    // Targets
    this.ms = gl.createFramebuffer(); gl.bindFramebuffer(gl.FRAMEBUFFER, this.ms);
    for (const [at, fmt] of [[gl.COLOR_ATTACHMENT0, gl.RGBA16F], [gl.DEPTH_ATTACHMENT, gl.DEPTH_COMPONENT24]]) {
      const r = gl.createRenderbuffer(); gl.bindRenderbuffer(gl.RENDERBUFFER, r);
      gl.renderbufferStorageMultisample(gl.RENDERBUFFER, 4, fmt, this.w, this.h); gl.framebufferRenderbuffer(gl.FRAMEBUFFER, at, gl.RENDERBUFFER, r);
    }
    this.scene = this.target(this.w, this.h); this.mirror = this.target(this.w >> 1, this.h >> 1, true);
    this.chain = []; this.ups = [];
    // With more pixels the glow needs more steps to look the same.
    for (let i = 1; i <= 7 + this.finer; i++) this.chain.push(this.target(this.w >> i, this.h >> i));
    for (let i = 1; i <= 6 + this.finer; i++) this.ups.push(this.target(this.w >> i, this.h >> i));
    this.page = gl.createTexture(); this.param(this.page, gl.LINEAR);
    this.shadowSize = 4096; this.shadowTex = gl.createTexture(); gl.bindTexture(gl.TEXTURE_2D, this.shadowTex);
    gl.texStorage2D(gl.TEXTURE_2D, 1, gl.DEPTH_COMPONENT24, this.shadowSize, this.shadowSize);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_COMPARE_MODE, gl.COMPARE_REF_TO_TEXTURE);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR); gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
    this.shadowFb = gl.createFramebuffer(); gl.bindFramebuffer(gl.FRAMEBUFFER, this.shadowFb);
    gl.framebufferTexture2D(gl.FRAMEBUFFER, gl.DEPTH_ATTACHMENT, gl.TEXTURE_2D, this.shadowTex, 0);
    this.sun = mul(ortho(26, 1, 120), lookAt([MOON[0] * 60, MOON[1] * 60, MOON[2] * 60], [0, 0, 0]));
  }
  param(tex, filter) {
    const gl = this.gl; gl.bindTexture(gl.TEXTURE_2D, tex);
    for (const [k, v] of [[gl.TEXTURE_MIN_FILTER, filter], [gl.TEXTURE_MAG_FILTER, filter], [gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE], [gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE]]) gl.texParameteri(gl.TEXTURE_2D, k, v);
  }
  target(w, h, depth) {
    const gl = this.gl, tex = gl.createTexture(), fb = gl.createFramebuffer();
    this.param(tex, gl.LINEAR); gl.texStorage2D(gl.TEXTURE_2D, 1, gl.RGBA16F, w, h);
    gl.bindFramebuffer(gl.FRAMEBUFFER, fb); gl.framebufferTexture2D(gl.FRAMEBUFFER, gl.COLOR_ATTACHMENT0, gl.TEXTURE_2D, tex, 0);
    if (depth) { const r = gl.createRenderbuffer(); gl.bindRenderbuffer(gl.RENDERBUFFER, r); gl.renderbufferStorage(gl.RENDERBUFFER, gl.DEPTH_COMPONENT24, w, h); gl.framebufferRenderbuffer(gl.FRAMEBUFFER, gl.DEPTH_ATTACHMENT, gl.RENDERBUFFER, r); }
    return { tex, fb, w, h };
  }
  mesh(shape) {
    const gl = this.gl, vao = gl.createVertexArray(), data = new Float32Array(shape.v);
    gl.bindVertexArray(vao); gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer()); gl.bufferData(gl.ARRAY_BUFFER, data, gl.STATIC_DRAW);
    [[3, 0], [3, 12], [3, 24], [2, 36]].forEach(([n, o], i) => { gl.enableVertexAttribArray(i); gl.vertexAttribPointer(i, n, gl.FLOAT, false, 44, o); });
    return { vao, n: data.length / 11 };
  }
  begin() { this.count = 0; }
  light(x, y, z, size, r, g, b, halo = 1) {
    if (this.count >= this.capacity) return;
    this.lights.set([x, y, z, size, r, g, b, halo], this.count++ * 8);
  }
  setCamera(eye, at, fov) {
    this.eye = eye; this.at = at; this.fov = fov;
    this.vp = mul(perspective(fov, this.w / this.h, 0.5, 2500), lookAt(eye, at));
  }
  // Where a point of the world is on the screen, in pixels, and how far away.
  project([x, y, z]) {
    const m = this.vp, w = m[3] * x + m[7] * y + m[11] * z + m[15];
    return [((m[0] * x + m[4] * y + m[8] * z + m[12]) / w * 0.5 + 0.5) * 1920, (0.5 - (m[1] * x + m[5] * y + m[9] * z + m[13]) / w * 0.5) * 1080, w];
  }
  parts(look) {
    const list = [{ m: this.vault, at: place(0, 0, 0), life: look.vault, warm: 1.2 * look.vault, lamp: [0, 5.2, 3.6], heat: look.vaultHeat }];
    const t = look.tilt, c = Math.cos(t), s = Math.sin(t);
    list.push({ m: this.beam, at: place(0, BEAM.y, 0, t), life: look.vault, warm: look.vault, lamp: [0, 6, 3] });
    for (const side of [-1, 1]) list.push({ m: this.pan, at: place(side * BEAM.half * c, BEAM.y + side * BEAM.half * s, 0), life: look.vault, warm: 0.9 * look.vault, lamp: [0, 6, 3] });
    look.islands.forEach((i, slot) => {
      if (i.show > 0.001) { const p = islandAt(slot); list.push({ m: this.islands[slot], at: place(p[0], (i.show - 1) * 2.2, p[2]), life: i.life, warm: 1.5 * i.life, lamp: [p[0], 2.4, p[2]], heat: i.heat }); }
    });
    return list;
  }
  solids(parts, vp, eye, clipY, time) {
    const gl = this.gl, { p, u } = this.solid; gl.useProgram(p);
    gl.uniformMatrix4fv(u.vp, false, vp); gl.uniformMatrix4fv(u.sun, false, this.sun); gl.uniform3fv(u.eye, eye); gl.uniform3fv(u.moon, MOON);
    gl.uniform1f(u.clipY, clipY); gl.uniform1f(u.time, time); gl.activeTexture(gl.TEXTURE0); gl.bindTexture(gl.TEXTURE_2D, this.shadowTex); gl.uniform1i(u.shade, 0);
    for (const part of parts) {
      gl.uniformMatrix4fv(u.m, false, part.at); gl.uniform1f(u.life, part.life); gl.uniform1f(u.warm, part.warm); gl.uniform3fv(u.lampAt, part.lamp); gl.uniform1f(u.heat, part.heat || 0);
      gl.bindVertexArray(part.m.vao); gl.drawArrays(gl.TRIANGLES, 0, part.m.n);
    }
  }
  backdrop(eye, at, fov, time, flip) {
    const gl = this.gl, { p, u } = this.skyP, f = norm(sub(at, eye)), s = norm(cross(f, [0, 1, 0])), up = cross(s, f), k = Math.tan(fov * Math.PI / 360);
    gl.useProgram(p); gl.uniform3fv(u.X, s.map((x) => x * k * this.w / this.h)); gl.uniform3fv(u.Y, up.map((x) => x * k * flip)); gl.uniform3fv(u.Z, f); gl.uniform1f(u.time, time);
    gl.bindVertexArray(this.empty); gl.depthMask(false); gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4); gl.depthMask(true);
  }
  glows(vp, flip) {
    const gl = this.gl, { p, u } = this.glow; gl.useProgram(p); gl.uniformMatrix4fv(u.vp, false, vp); gl.uniform1f(u.aspect, this.w / this.h); gl.uniform1f(u.flip, flip);
    gl.enable(gl.BLEND); gl.blendFunc(gl.ONE, gl.ONE); gl.depthMask(false); gl.bindVertexArray(this.lightVao);
    gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, this.count); gl.depthMask(true); gl.disable(gl.BLEND);
  }
  pass(prog, target, set, textures) {
    const gl = this.gl; gl.bindFramebuffer(gl.FRAMEBUFFER, target ? target.fb : null); gl.viewport(0, 0, target ? target.w : this.w, target ? target.h : this.h);
    gl.useProgram(prog.p); textures.forEach(([name, tex], i) => { gl.activeTexture(gl.TEXTURE0 + i); gl.bindTexture(gl.TEXTURE_2D, tex); gl.uniform1i(prog.u[name], i); });
    set(prog.u); gl.bindVertexArray(this.empty); gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
  }
  // look: { time, tilt, vault, vaultHeat, islands: [{show, life, heat}], dim, blur, fade, tint }
  render(look, pageCanvas) {
    const gl = this.gl, parts = this.parts(look), time = look.time;
    gl.bindBuffer(gl.ARRAY_BUFFER, this.lightBuf); gl.bufferSubData(gl.ARRAY_BUFFER, 0, this.lights.subarray(0, this.count * 8));
    gl.enable(gl.DEPTH_TEST); gl.disable(gl.BLEND);
    // Shadows
    gl.bindFramebuffer(gl.FRAMEBUFFER, this.shadowFb); gl.viewport(0, 0, this.shadowSize, this.shadowSize); gl.clear(gl.DEPTH_BUFFER_BIT);
    gl.useProgram(this.depth.p); gl.uniformMatrix4fv(this.depth.u.vp, false, this.sun);
    for (const part of parts) { gl.uniformMatrix4fv(this.depth.u.m, false, part.at); gl.bindVertexArray(part.m.vao); gl.drawArrays(gl.TRIANGLES, 0, part.m.n); }
    // The world mirrored in the water
    const flipY = new Float32Array([1, 0, 0, 0, 0, -1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1]), under = mul(this.vp, flipY);
    gl.bindFramebuffer(gl.FRAMEBUFFER, this.mirror.fb); gl.viewport(0, 0, this.mirror.w, this.mirror.h); gl.clearColor(0, 0, 0, 1); gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
    this.backdrop(this.eye, this.at, this.fov, time, 1);
    this.solids(parts, under, [this.eye[0], -this.eye[1], this.eye[2]], 0.0, time); this.glows(this.vp, -1);
    // The world
    gl.bindFramebuffer(gl.FRAMEBUFFER, this.ms); gl.viewport(0, 0, this.w, this.h); gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
    this.solids(parts, this.vp, this.eye, -0.5, time);
    { const { p, u } = this.sea; gl.useProgram(p); gl.uniformMatrix4fv(u.vp, false, this.vp); gl.uniform3fv(u.eye, this.eye); gl.uniform3fv(u.moon, MOON); gl.uniform1f(u.time, time);
      gl.activeTexture(gl.TEXTURE0); gl.bindTexture(gl.TEXTURE_2D, this.mirror.tex); gl.uniform1i(u.mirror, 0); gl.bindVertexArray(this.empty); gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4); }
    gl.depthFunc(gl.LEQUAL); this.backdrop(this.eye, this.at, this.fov, time, 1); gl.depthFunc(gl.LESS);
    this.glows(this.vp, 1);
    gl.bindFramebuffer(gl.READ_FRAMEBUFFER, this.ms); gl.bindFramebuffer(gl.DRAW_FRAMEBUFFER, this.scene.fb);
    gl.blitFramebuffer(0, 0, this.w, this.h, 0, 0, this.w, this.h, gl.COLOR_BUFFER_BIT, gl.NEAREST);
    gl.disable(gl.DEPTH_TEST);
    let from = this.scene;
    this.chain.forEach((to, i) => { this.pass(this.down, to, (u) => { gl.uniform2f(u.px, 1 / from.w, 1 / from.h); gl.uniform1f(u.first, i === 0 ? 1 : 0); }, [['t', from.tex]]); from = to; });
    for (let i = this.ups.length - 1; i >= 0; i--) {
      this.pass(this.up, this.ups[i], (u) => { gl.uniform2f(u.px, 1 / from.w, 1 / from.h); gl.uniform1f(u.k, 0.95); }, [['t', from.tex], ['u', this.chain[i].tex]]); from = this.ups[i];
    }
    gl.activeTexture(gl.TEXTURE0); gl.bindTexture(gl.TEXTURE_2D, this.page); gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, true);
    gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA, gl.RGBA, gl.UNSIGNED_BYTE, pageCanvas); gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
    this.pass(this.final, null, (u) => {
      gl.uniform1f(u.dim, look.dim || 0); gl.uniform1f(u.blur, look.blur || 0); gl.uniform1f(u.fade, look.fade ?? 1); gl.uniform1f(u.seed, (time * 60) % 97); gl.uniform1f(u.grain, 0.013 * Math.pow(this.k, 0.6)); gl.uniform4fv(u.tint, look.tint || [1, 1, 1, 0]);
    }, [['scene', this.scene.tex], ['bloom', this.ups[this.finer].tex], ['soft', this.ups[2 + this.finer].tex], ['page', this.page]]);
  }
  pixels(buffer) { const gl = this.gl; gl.bindFramebuffer(gl.FRAMEBUFFER, null); gl.readPixels(0, 0, this.w, this.h, gl.RGBA, gl.UNSIGNED_BYTE, buffer); }
}
export { ground };
