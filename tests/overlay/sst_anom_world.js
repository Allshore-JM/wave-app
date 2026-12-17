'use strict';
// The world of tests/overlay/sst_anom_flow.test.js (not a test file itself): the playback suite's stubbed controller
// (fetch, createImageBitmap, document and Leaflet stubbed; copied from playback.test.js's head by reviewer G100) and a
// fake SST bucket serving one manifest to both SST stores, whose answers can be held to stage races.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const GRID = { cols: 1440, rows: 721, lon0: -180, lat0: 90, dlon: 0.25, dlat: -0.25, registration: 'center', lon_periodic: true };
const HALF = { cols: 720, rows: 361, lon0: -180, lat0: 90, dlon: 0.5, dlat: -0.5, registration: 'center', lon_periodic: true };
const HS = { lo: 0, hi: 15, legend: [0, 12], units: 'm', interpolation: 'bilinear' };
const WIND = { lo: 0, hi: 41.15555555555556, legend: [0, 30.866666666666667], units: 'm/s', interpolation: 'bilinear' };
const PDIR = { lo: 0, hi: 360, legend: [0, 360], units: 'deg', interpolation: 'circular', resolutions: ['full', 'half'], circular: true, convention: 'from' };
const WDIR = Object.assign({}, PDIR, { resolutions: ['half'] });
const PRES = { lo: 920, hi: 1060, legend: [920, 1060], units: 'hPa', interpolation: 'bilinear', resolutions: ['half'] };
// The Great Lakes run (plan section 50): the published grid, hourly frames, the model's own ranges at full resolution only.
const LAKE_GRID = { cols: 831, rows: 401, lon0: -92.4, lat0: 49.2, dlon: 0.02, dlat: -0.02, registration: 'center', lon_periodic: false };
const LAKE_FIELDS = { hs: Object.assign({}, HS, { resolutions: ['full'] }), tp: { lo: 1, hi: 30, legend: [4, 22], units: 's', interpolation: 'bilinear', resolutions: ['full'] },
  pdir: Object.assign({}, PDIR, { resolutions: ['full'] }) };
function lakeManifest(run, runUtc, hours) {
  const frames = [];
  for (const h of hours || [...Array(150).keys()]) frames.push({ step: h, valid_utc: new Date(Date.parse(runUtc) + h * 3.6e6).toISOString().replace('.000Z', 'Z') });
  return { schema: 3, run, run_utc: runUtc, encoding: 'u8-linear-v2', complete: true, fields: LAKE_FIELDS, grid: LAKE_GRID, frames,
    files: { template: `glwu/v1/${run}/{res}{field}/f{step:03d}.png`, res: { full: '' } }, model: {} };
}
const lptr = (m) => ({ run: m.run, manifest: `glwu/v1/${m.run}/manifest-x.json`, complete: true, encoding: 'u8-linear-v2', frames: m.frames.length, published_utc: new Date().toISOString().replace(/\.\d+Z$/, 'Z') });

// Every manifest carries the direction fields of phase B (the animation is off unless a test ticks it).
// steps: the frame hours (default 0..240 every 3 h, the 81-frame runs published before plan section 22)
const FULL_HORIZON = [...Array(121).keys()].concat([...Array(88).keys()].map((i) => 123 + 3 * i));   // hourly to 120, 3-hourly to 384
function manifest(run, runUtc, tag, nodirs, steps) {
  const frames = [];
  for (const s of steps || [...Array(81).keys()].map((i) => 3 * i)) frames.push({ step: s, valid_utc: new Date(Date.parse(runUtc) + s * 3.6e6).toISOString().replace('.000Z', 'Z') });
  const fields = nodirs ? { hs: HS, wind: WIND } : { hs: HS, wind: WIND, pdir: PDIR, wdir: WDIR, pres: PRES };
  return { schema: 3, run, run_utc: runUtc, encoding: 'u8-linear-v2', complete: true, fields, grid: GRID, grid_half: HALF, frames,
    files: { template: `gfswave/0p25/v1/${run}/{res}{field}/f{step:03d}.png`, res: { full: '', half: 'half/' } }, model: {}, tag };
}
const ptr = (m) => ({ run: m.run, manifest: `gfswave/0p25/v1/${m.run}/manifest-x.json`, complete: true, published_utc: new Date().toISOString().replace(/\.\d+Z$/, 'Z') });
const tick = () => new Promise((r) => setImmediate(r));
async function settle(n) { for (let i = 0; i < (n || 6); i++) await tick(); }
// Tests that step or seek from "now" through run A (2026-09-22 12Z, 81 frames to +240 h) run on A's own day,
// with a clock that still advances (cooldowns and timers keep working).
async function onRunDay(fn) {
  const real = Date.now, t0 = real(), base = Date.parse('2026-09-23T00:00:00Z');
  Date.now = () => base + (real() - t0);
  try { await fn(); } finally { Date.now = real; }
}

// One world per test: stubs, a fresh module evaluation, and a controller with the DOM parts neutralised.
function world(opts) {
  const w = { pendingBitmaps: [], fetches: [], failNext: {}, hang: {}, pointer: null, manifests: {}, pendingCoast: [], coastAnswer: () => ({ ok: false, status: 500 }), pendingTerrain: [],
    lakePointer: null, lakeManifests: {} };
  const reg = { doc: {}, win: {}, map: {} };
  const on = (t) => (ev, fn) => { (reg[t][ev] = reg[t][ev] || []).push(fn); };
  const off = (t) => (ev, fn) => { reg[t][ev] = (reg[t][ev] || []).filter((f) => f !== fn); };
  const src = fs.readFileSync(process.env.OVJS || path.join(__dirname, '..', '..', 'static_overlay', 'overlay.js'), 'utf8');
  const g = {
    L: { GridLayer: { prototype: { initialize(o) { this.options = o; this._tiles = {}; } },
      extend(p) { function C(o) { p.initialize.call(this, o); } C.prototype = Object.assign({ setOpacity() {}, addTo() { return this; } }, p); return C; } },
      DomEvent: { disableClickPropagation() {}, disableScrollPropagation() {} } },
    document: { hidden: !!(opts && opts.hidden), addEventListener: on('doc'), removeEventListener: off('doc'),
      createElement() { return { width: 0, height: 0, getContext() { let bmp = null; return {
        clearRect() {}, drawImage(b) { bmp = b; }, getImageData(x, y, wd, h) { const d = new Uint8ClampedArray(wd * h * 4).fill(1); d[0] = bmp.tag; return { data: d }; } }; } }; } },
    sessionStorage: (opts && opts.storage) || { getItem() { return null; }, setItem() {} },
    createImageBitmap: (blob) => new Promise((res) => { const f = () => res({ width: blob.w, height: blob.h, tag: blob.tag, close() {} }); f.blob = blob; w.pendingBitmaps.push(f); }),
    fetch: (url, o) => {
      // the isobars' terrain asset (fix round 3): its own list, outside w.fetches (the frame-request pins); pending until
      // w.releaseTerrain() answers it (decoded by the canvas fake: code 1 everywhere, the tag at node 0)
      if (url.indexOf('/overlay/terrain_half.png') >= 0) {
        if (w.terrainAnswer) return Promise.resolve(w.terrainAnswer);                                   // a canned failure
        return new Promise((res) => { w.pendingTerrain.push(() => res({ ok: true, status: 200, headers: { get: () => null }, blob: () => Promise.resolve({ w: 720, h: 361, tag: 1, url }) })); });
      }
      w.fetches.push(url);
      if (o && o.signal && o.signal.aborted) return Promise.reject(Object.assign(new Error('aborted'), { name: 'AbortError' }));
      if (w.streams) { const sr = w.streams(url, o); if (sr) return Promise.resolve(sr); }   // a hand-made streamed answer (re-check R-1)
      if (/latest\.json$|manifest-x\.json$/.test(url)) (w.jsonSignals = w.jsonSignals || []).push({ url, signal: o && o.signal });   // re-check R-5
      if (/\/glwu\/v1\/latest\.json$/.test(url)) {                          // the lake run's pointer (plan section 50): none = no lake run
        if (!w.lakePointer) return Promise.resolve({ ok: false, status: 404 });
        const la = { ok: true, status: 200, headers: { get: () => null }, json: () => Promise.resolve(w.lakePointer) };
        if (w.holdLakePointer) return new Promise((res) => { (w.heldLakePointers = w.heldLakePointers || []).push(() => res(la)); });
        return Promise.resolve(la);
      }
      const lmm = /\/glwu\/v1\/(\d{10})\/manifest-x\.json$/.exec(url);
      if (lmm) return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, json: () => Promise.resolve(w.lakeManifests[lmm[1]]) });
      if (url.endsWith('latest.json')) {                                     // per model (w.pointers[prefix]), else the one pointer
        const pm = /(gfswave|ecmwf)\/0p25\/v1\/latest\.json$|(rrfs)\/v1\/frames\/latest\.json$/.exec(url), pp = w.pointers && pm ? w.pointers[pm[1] || pm[2]] : undefined;
        const answer = { ok: true, status: 200, json: () => Promise.resolve(pp !== undefined ? pp : w.pointer) };
        if (w.holdPointer) return new Promise((res) => { (w.heldPointers = w.heldPointers || []).push(() => res(answer)); });   // released by hand
        return Promise.resolve(answer);
      }
      const rm = /rrfs\/v1\/frames\/(\d{10})\/manifest-x\.json$/.exec(url);           // RRFS (plan section 99 D2)
      if (rm) return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve(JSON.parse(JSON.stringify(w.manifests['rrfs/' + rm[1]]))) });
      const mm = /(gfswave|ecmwf)\/0p25\/v1\/(\d{10})\/manifest-x\.json$/.exec(url);
      if (mm) {
        const answer = { ok: true, status: 200, json: () => Promise.resolve(w.manifests[mm[1] + '/' + mm[2]] || w.manifests[mm[2]]) };
        if (w.holdManifest) return new Promise((res) => { (w.heldManifests = w.heldManifests || []).push(() => res(answer)); });   // released by hand
        return Promise.resolve(answer);
      }
      if (w.hang[url] > 0) {                                                 // a download that never answers (until aborted)
        w.hang[url]--; (w.hung = w.hung || []).push({ url, signal: o && o.signal });
        return new Promise((res, rej) => { if (o && o.signal) o.signal.addEventListener('abort', () => rej(Object.assign(new Error('aborted'), { name: 'AbortError' }))); });
      }
      const fail = w.failNext[url]; if (fail) { delete w.failNext[url]; if (fail === 'network') return Promise.reject(new TypeError('Failed to fetch')); return Promise.resolve({ ok: false, status: fail }); }
      if (url.indexOf('/static/coast/') >= 0) return new Promise((res, rej) => {                  // released by hand, like decodes; aborts reject like a real fetch
        w.pendingCoast.push(() => res(w.coastAnswer(url)));
        if (o && o.signal) o.signal.addEventListener('abort', () => rej(Object.assign(new Error('aborted'), { name: 'AbortError' })));
      });
      const rr = /\/rrfs\/v1\/frames\/(\d{10})\/([a-z]+)\/(wind|wdir|precip)\//.exec(url);    // an RRFS region frame: its region's grid size (wdir: half)
      if (rr) { const g = rr[3] === 'wdir' ? RRFS_HALF[rr[2]] : RRFS_GRIDS[rr[2]]; return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, blob: () => Promise.resolve({ w: g.cols, h: g.rows, tag: 40 + Number(rr[1].slice(-2)), url }) }); }
      const run = /\/v1\/(\d{10})\//.exec(url)[1], half = url.indexOf('/half/') >= 0, lake = url.indexOf('/glwu/v1/') >= 0;
      return Promise.resolve({ ok: true, status: 200, headers: { get: () => null }, blob: () => Promise.resolve({ w: lake ? LAKE_GRID.cols : half ? 720 : 1440, h: lake ? LAKE_GRID.rows : half ? 361 : 721, tag: Number(run.slice(-2)), url }) });
    },
    setTimeout, clearTimeout, setInterval, clearInterval, Date, Math, console, Promise, Map, Array, Object, Number, String, Error, TypeError, JSON, isNaN, parseInt, parseFloat, AbortController,
    Uint8Array, Uint8ClampedArray, Float32Array, Float64Array, Symbol, matchMedia: undefined,
  };
  g.window = g; g.addEventListener = on('win'); g.removeEventListener = off('win');
  w.g = g;                                                                   // the module's window (a page global such as AllshoreBasemap)
  w.fire = (t, ev) => (reg[t][ev] || []).slice().forEach((f) => f({}));
  w.listeners = (t, ev) => (reg[t][ev] || []).length;
  w.doc = g.document;
  if (opts && opts.reduced) g.matchMedia = (q) => ({ matches: /reduced-motion/.test(q) });
  // timers never keep the test process alive (the module keeps a 30-min run-check interval while mounted)
  let st = (f, ms) => { const t = setTimeout(f, ms); if (t.unref) t.unref(); return t; }, ct = clearTimeout;
  let si = (f, ms) => { const t = setInterval(f, ms); if (t.unref) t.unref(); (w.intervals || (w.intervals = [])).push({ f, ms, t }); return t; }, ci = clearInterval, raf, caf;
  if (opts && opts.fakeTimers) {                 // a test that must not depend on the machine's speed (G28 K-2)
    let now = 0, seq = 0; const q = new Map();
    w.now = () => now;                             // the fake clock (a test pins Date.now to it: section 42's cadence)
    st = (f, ms) => { const id = ++seq; q.set(id, { f, at: now + (ms || 0) }); return id; };
    ct = (id) => { q.delete(id); };
    if (opts.fakeIntervals) {                      // intervals in the same queue (the teardown pin counts what is left after Off)
      si = (f, ms) => { const id = ++seq; q.set(id, { f, at: now + (ms || 1), every: ms || 1 }); return id; };
      ci = ct;
    }
    w.pendingTimers = () => q.size; w.timerSources = () => [...q.values()].map((x) => (x.every ? 'every ' + x.every + ' ' : '') + String(x.f).replace(/\s+/g, ' ').slice(0, 120));
    w.fade = async (ms) => {                       // the fake clock moves on; due timers run in order
      now += ms === undefined ? 330 : ms;
      for (;;) {
        const due = [...q].filter(([, x]) => x.at <= now).sort((a, b) => a[1].at - b[1].at)[0];
        if (!due) break;
        if (due[1].every) due[1].at += due[1].every; else q.delete(due[0]);
        due[1].f();
        await Promise.resolve();
      }
    };
    if (opts.raf) {                                // a fake animation frame: w.paint() runs the callbacks queued since (the paint gate)
      w.rafQ = new Map();
      raf = (f) => { const id = ++seq; w.rafQ.set(id, f); return id; };
      caf = (id) => { w.rafQ.delete(id); };
      w.paint = async () => { const cbs = [...w.rafQ.values()]; w.rafQ.clear(); for (const f of cbs) f(now); await w.fade(0); };
    }
  }
  // DecompressionStream is shadowed so the module takes the canvas path, whose stages the harness can hold
  const fn = new Function('L', 'document', 'sessionStorage', 'createImageBitmap', 'fetch', 'window', 'setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'AbortController', 'DecompressionStream', 'requestAnimationFrame', 'cancelAnimationFrame', src);
  fn(g.L, g.document, g.sessionStorage, g.createImageBitmap, g.fetch, g.window, st, ct, si, ci, AbortController, undefined, raf, caf);
  const I = g.AllshoreOverlay._internals, Overlay = I.Overlay;
  w.orig = {};                                                             // the stubbed methods' originals (a test may bind the real one)
  for (const k of ['render', '_syncUI', '_attribute', '_bindReadout', '_bindMap', '_bindDocument', '_unbindReadout', '_unattribute', '_removeSheet']) {
    if (k === '_bindDocument' && opts && opts.realDocument) continue;
    w.orig[k] = Overlay.prototype[k];
    Overlay.prototype[k] = function (st) { if (k === 'render') { this.last = st; this.ui = null; } };
  }
  Overlay.prototype._dims = () => ({ w: 1200, h: 800 });
  // the animator's DOM and drawing are neutralised (flow.test.js exercises them); its data flow stays real
  for (const k of ['attach', 'detach', '_rebuild', '_clear', 'stop', '_start']) I.FlowAnimator.prototype[k] = function () { (this.calls = this.calls || []).push(k); };
  // the isobar layer likewise: no canvas, no animation frame; setData / clearData keep their data flow (entry, frame)
  for (const k of ['attach', 'detach', '_schedule', '_clear', '_draw']) I.IsobarLayer.prototype[k] = function () { (this.calls = this.calls || []).push(k); };
  // the map's view: centred on the Great Lakes (the lake tests) unless a test sets w.view before the mount or moves it
  // (w.setView fires moveend: only an Overlay bound with the real _bindMap hears it)
  w.view = { lat: 44.8, lng: -84.2 };
  const map = { getPane: () => ({}), getZoom: () => 6, getSize: () => ({ x: 1200, y: 800 }), on: on('map'), off: off('map'), removeLayer() {},
    getPixelBounds: () => { const sc = Math.pow(2, map.getZoom()), p = I.worldXY(w.view.lng, w.view.lat), x = p[0] * sc - 600, y = p[1] * sc - 400; return { min: { x, y }, max: { x: x + 1200, y: y + 800 } }; },
    getContainer: () => ({ clientWidth: 1200, clientHeight: 800, classList: { add() {}, remove() {} }, style: { setProperty() {}, removeProperty() {} } }) };
  w.setView = (lat, lng) => { w.view = { lat, lng }; w.fire('map', 'moveend'); };
  w.I = I; w.map = map; w.L = g.L;
  // release one pending decode by kind (told apart by the frame's URL: the direction and the pressure frames are both half-size)
  const isLakeUrl = (u) => /\/glwu\//.test(u), isLakeDirUrl = (u) => isLakeUrl(u) && /\/pdir\//.test(u), isLakeFieldUrl = (u) => isLakeUrl(u) && !isLakeDirUrl(u);
  const isDirUrl = (u) => /\/(pdir|wdir)\//.test(u) && !isLakeUrl(u), isPresUrl = (u) => /\/pres\//.test(u), isFieldUrl = (u) => !isDirUrl(u) && !isPresUrl(u) && !isLakeUrl(u) && !/terrain_half/.test(u);
  const pick = (test, what) => { const i = w.pendingBitmaps.findIndex((f) => test(f.blob.url)); assert.ok(i >= 0, what + ' decode is pending'); return w.pendingBitmaps.splice(i, 1)[0]; };
  w.releaseDir = async () => { pick(isDirUrl, 'a direction')(); await settle(); };
  w.releaseField = async () => { pick(isFieldUrl, 'a field')(); await settle(); };
  w.releasePres = async () => { pick(isPresUrl, 'a pressure')(); await settle(); };
  w.holdDir = () => pick(isDirUrl, 'a direction');
  w.releaseTerrain = async () => { while (w.pendingTerrain.length) w.pendingTerrain.shift()(); await settle(); const i = w.pendingBitmaps.findIndex((f) => /terrain_half/.test(f.blob.url)); if (i >= 0) w.pendingBitmaps.splice(i, 1)[0](); await settle(); };
  w.holdPres = () => pick(isPresUrl, 'a pressure');
  w.releaseLake = async () => { pick(isLakeFieldUrl, 'a lake field')(); await settle(); };
  w.releaseLakeDir = async () => { pick(isLakeDirUrl, 'a lake direction')(); await settle(); };
  w.holdLake = () => pick(isLakeFieldUrl, 'a lake field');
  w.holdLakeDir = () => pick(isLakeDirUrl, 'a lake direction');
  w.lakePending = () => w.pendingBitmaps.filter((f) => isLakeUrl(f.blob.url)).length;
  w.releaseUrl = async (test) => { pick(test, 'the named')(); await settle(); };   // a decode by its URL: never an orphan of an aborted fetch
  // The scheduler tests keep their original baseline (animation and contours off unless a test turns them on); the
  // page's defaults (both on) are pinned by their own test.
  w.create = (extra) => { const o = g.AllshoreOverlay.create(map, Object.assign({ base: 'https://x/gfswave/0p25/v1', panel: {}, tz: 'UTC', getUnit: () => 'US', fmtTime: () => '', tzAbbr: () => '', pageCycle: () => null }, extra || {})); o.anim = false; o.contours = false; o.isobars = false; return o; };
  w.release = async (n) => { for (let i = 0; i < (n === undefined ? 1 : n) && w.pendingBitmaps.length; i++) w.pendingBitmaps.shift()(); await settle(); };
  w.releaseAll = async () => { while (w.pendingBitmaps.length) { w.pendingBitmaps.shift()(); await settle(); } };
  return w;
}
const A = manifest('2026092212', '2026-09-22T12:00:00Z', 12), B = manifest('2026092218', '2026-09-22T18:00:00Z', 18);
// RRFS (plan section 99 D2): the real dry-run manifest's regions, re-timed onto run A's day; frames hourly from +1 h.
const RRFS_FIX = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'fixtures', 'rrfs_frames', 'manifest.json'), 'utf8'));
const RRFS_GRIDS = Object.fromEntries(Object.entries(RRFS_FIX.regions).map(([k, v]) => [k, v.grid]));
const RRFS_HALF = Object.fromEntries(Object.entries(RRFS_FIX.regions).map(([k, v]) => [k, v.grid_half]));
function rrfsManifest(run, runUtc, signature) {
  const m = JSON.parse(JSON.stringify(RRFS_FIX)), t0 = Date.parse(runUtc);
  m.run = run; m.run_utc = runUtc; m.signature = signature || 'a1b2c3d4e5f60718';
  m.frames = m.frames.map((f, i) => ({ step: i + 1, valid_utc: new Date(t0 + (i + 1) * 3.6e6).toISOString().replace('.000Z', 'Z'), src: run, src_step: i + 1,
    files: Object.fromEntries(Object.keys(f.files).map((r) => [r, { wind: `rrfs/v1/frames/${run}/${r}/wind/f${String(i + 1).padStart(3, '0')}.png`, wdir: `rrfs/v1/frames/${run}/${r}/wdir/f${String(i + 1).padStart(3, '0')}.png` }])) }));
  return m;
}
const rptr = (m) => ({ run: m.run, manifest: `rrfs/v1/frames/${m.run}/manifest-x.json`, complete: true, encoding: 'u8-linear-v2', signature: m.signature, published_utc: new Date().toISOString().replace(/\.\d+Z$/, 'Z') });
const R = rrfsManifest('2026092213', '2026-09-22T13:00:00Z');
const THREE = ['gfswave', 'ecmwf', 'rrfs'];
const rrfsUrls = (w) => w.fetches.filter((u) => u.includes('/rrfs/v1/frames/') && u.endsWith('.png'));
const releaseRrfs = async (w) => { for (let k = 0; k < 6; k++) { const f = w.pendingBitmaps.filter((x) => x.blob.url.includes('/rrfs/')); w.pendingBitmaps = w.pendingBitmaps.filter((x) => !x.blob.url.includes('/rrfs/')); f.forEach((x) => x()); await settle(); } };
async function onRrfs(w, extra) {                              // mounted on GFS wind (run A, frame 10) with RRFS published, then switched to RRFS
  w.pointer = ptr(A); w.manifests[A.run] = A; w.manifests['rrfs/' + R.run] = R; w.pointers = Object.assign({ rrfs: rptr(R) }, w.pointers || {});
  const o = w.create(Object.assign({ models: THREE }, extra || {}));
  o.mount('wind'); await settle(); await w.release(1);
  o.seek(10); await settle(); await w.releaseAll();
  assert.equal(o.frameIndex, 10);
  o.setModel('rrfs'); await settle();
  await releaseRrfs(w);
  return o;
}

async function mounted(w, m, extra) {
  w.pointer = ptr(m); w.manifests[m.run] = m;
  const o = w.create(extra);
  o.mount('hs'); await settle();
  await w.release(1);                                          // the first frame lands; ring prefetch starts
  return o;
}
function drawnRun(o) { return o.layer._frame.q[0] === 12 ? A.run : o.layer._frame.q[0] === 18 ? B.run : '?'; }
// ---- G100 additions ----
function memStore(init) { const m = Object.assign({}, init || {}); return { getItem: (k) => (k in m ? m[k] : null), setItem: (k, v) => { m[k] = String(v); }, _m: m }; }
function sstDay(run, withAnom, extra) {
  const day = run.slice(0, 4) + '-' + run.slice(4, 6) + '-' + run.slice(6);
  const m = { format: 'sst-v1', day, run, complete: true, units: 'degC', range: [-2, 35], tier0: { key: 'sst/v1/' + run + '/B/t0.png', grid: GRID }, tiers: [] };
  if (withAnom !== false) m.anomaly = Object.assign({ units: 'degC', range: [-8, 8], baseline: { name: '1991-2020', years: [1991, 2020], credit: 'Baseline: NOAA OISST v2.1 1991-2020 normal (NOAA PSL)' },
    tier0: { key: 'sst/v1/' + run + '/B/anom/t0.png', grid: GRID }, tiers: [] }, extra || {});
  return m;
}
// net: { m: the manifest the bucket serves now, hold: bool, failAnomFrame: bool }; one net for both stores (one bucket)
function fakeBucket(o, net) {
  net.log = []; net.held = [];
  for (const st of [o.sst, o.sstA]) {
    if (!st) continue;
    st._json = (url) => new Promise((res, rej) => {
      net.log.push(st.product + ' ' + url);
      const m = net.m; const go = () => (net.fail ? rej(new Error('503')) : res(url.endsWith('latest.json') ? { format: 'sst-v1', complete: true, run: m.run, manifest: 'sst/v1/' + m.run + '/manifest.json' } : (net.byRun && net.byRun[/v1\/(\d{8})\//.exec(url)[1]]) || m));
      if (net.hold && (!net.holdOnly || net.holdOnly === st.product)) net.held.push(go); else go();
    });
    st._decode = (url) => new Promise((res, rej) => {
      net.log.push(st.product + ' ' + url);
      const go = () => (/anom\/t0/.test(url) ? (net.failAnomFrame ? rej(new Error('503')) : res({ q: new Uint8Array(1440 * 721).fill(128), cols: 1440, rows: 721, tag: url }))
        : res({ q: new Uint8Array(1440 * 721).fill(200), cols: 1440, rows: 721, tag: url }));
      if (net.hold && (!net.holdOnly || net.holdOnly === st.product)) net.held.push(go); else go();
    });
  }
  return net;
}
module.exports = { world, manifest, ptr, settle, tick, mounted, A, B, GRID, memStore, sstDay, fakeBucket, assert, test };
