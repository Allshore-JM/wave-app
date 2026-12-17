'use strict';
// The SST layer's "Anomalies" box, page side (no browser): the manifest's anomaly block and its rules, the anomaly store
// (its own tiers, frame and code range), the diverging scale (colours, signed ticks, the difference unit), the readout,
// the credit, and the controller's switch between the two stores (one cap: the other product's cells go).
//   node --test tests/overlay/sst_anom.test.js
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

function load() {
  const src = fs.readFileSync(path.join(__dirname, '..', '..', 'static_overlay', 'overlay.js'), 'utf8');
  global.L = {
    GridLayer: {
      prototype: { initialize(o) { this.options = o; this._tiles = {}; } },
      extend(p) {
        function C(o) { p.initialize.call(this, o); }
        C.prototype = Object.assign({ setOpacity() {}, addTo() { return this; } }, p);
        return C;
      }
    },
    DomEvent: { disableClickPropagation() {}, disableScrollPropagation() {} }
  };
  global.window = global;
  new Function(src)();
  return global.AllshoreOverlay._internals;
}
const I = load();
const settle = async () => { for (let i = 0; i < 8; i++) await new Promise((r) => setImmediate(r)); };

const GRID0 = { cols: 1440, rows: 721, lon0: -180, lat0: 90, dlon: 0.25, dlat: -0.25, registration: 'center', lon_periodic: true };
const toCode = (v, lo, hi) => 1 + Math.round((v - lo) / (hi - lo) * 254);
const anomAt = (lat) => 0.5 + lat / 30;                                     // deg C
function frame(fn, lo, hi) {
  const q = new Uint8Array(1440 * 721);
  for (let r = 0; r < 721; r++) for (let c = 0; c < 1440; c++) q[r * 1440 + c] = toCode(fn(90 - r * 0.25), lo, hi);
  return { q, cols: 1440, rows: 721 };
}
function manifest(withAnom) {
  const m = { format: 'sst-v1', day: '2026-12-15', run: '20261215', build: 'B', complete: true, published_utc: '2026-12-16T10:07:00Z', units: 'degC', range: [-2, 35],
    tier0: { key: 'sst/v1/20261215/B/t0.png', lo: -2, hi: 35, grid: GRID0 },
    tiers: [{ name: 't1', cell: 20, res: 0.05, px: 400, apron: 1, dir: 'sst/v1/20261215/B/t1', cells: { '20_-160': [22, 28, 1000] } }] };
  if (withAnom) {
    m.anomaly = { units: 'degC', range: [-8, 8], baseline: { name: '1991-2020', years: [1991, 2020], credit: 'Baseline: NOAA OISST v2.1 1991-2020 normal (NOAA PSL)' },
      tier0: { key: 'sst/v1/20261215/B/anom/t0.png', lo: -8, hi: 8, grid: GRID0 },
      tiers: [{ name: 't1', cell: 20, res: 0.05, px: 400, apron: 1, dir: 'sst/v1/20261215/B/anom/t1', cells: { '20_-160': [-1.5, 2.5, 1000] } }] };
  }
  return m;
}
const ptrOf = (m) => ({ format: 'sst-v1', day: m.day, run: m.run, manifest: 'sst/v1/' + m.run + '/manifest-x.json', complete: true, published_utc: m.published_utc });
function fakeStore(product, m) {
  const st = new I.SstStore('https://x', product), log = [];
  st._json = (url) => { log.push(url); return Promise.resolve(url.endsWith('/latest.json') ? ptrOf(st.fake.m) : st.fake.m); };
  st._decode = (url) => {
    log.push(url);
    if (url.endsWith('/anom/t0.png')) return Promise.resolve(frame(anomAt, -8, 8));
    if (url.endsWith('/t0.png')) return Promise.resolve(frame(() => 20, -2, 35));
    return Promise.reject(new Error('no cells in this test'));
  };
  st.fake = { m, log };
  return st;
}

test('validSstAnomaly: a named baseline and the anomaly\'s own range; validSstManifest still takes a day with or without the block', () => {
  const m = manifest(true);
  assert.equal(I.validSstManifest(m), true);
  assert.equal(I.validSstManifest(manifest(false)), true);
  assert.equal(I.validSstAnomaly(m), true);
  assert.equal(I.validSstAnomaly(manifest(false)), false, 'a day published before the box');
  const bad = (f) => { const c = JSON.parse(JSON.stringify(m)); f(c.anomaly); return I.validSstAnomaly(c); };
  assert.equal(bad((a) => { a.range = [-2, 35]; }), false, 'the temperature\'s range is not the anomaly\'s');
  assert.equal(bad((a) => { a.range = [-12, 12]; }), true, 'the job\'s -12..12 C');
  assert.equal(bad((a) => { a.range = [-10, 10]; }), false, 'no other range');
  assert.equal(bad((a) => { a.units = 'K'; }), false);
  assert.equal(bad((a) => { delete a.baseline; }), false);
  assert.equal(bad((a) => { a.baseline.name = '<b>1991</b>'; }), false, 'the note prints the name: years only');
  assert.equal(bad((a) => { a.tier0.key = '../x.png'; }), false);
  assert.equal(bad((a) => { a.tiers[0].cells['20_-160'] = [2, 1, 10]; }), false);
  assert.equal(I.validSstAnomaly(null), false);
});

test('sstStore: one store per product and bucket; the anomaly store reads the block\'s frame, tiers and range', async () => {
  assert.notEqual(I.sstStore('https://r'), I.sstStore('https://r', 'anom'));
  assert.equal(I.sstStore('https://r', 'anom'), I.sstStore('https://r', 'anom'));
  assert.equal(I.sstStore('https://r', 'anom').fdef, I.ANOM_FDEF);
  assert.equal(I.sstStore('https://r').fdef, I.SST_FDEF);
  const a = fakeStore('anom', manifest(true));
  assert.equal(await a.load(true), a);
  assert.ok(a.fake.log.indexOf('https://x/sst/v1/20261215/B/anom/t0.png') >= 0 && !a.fake.log.some((u) => /B\/t0\.png$/.test(u)));
  assert.equal(a.tiers.length, 1); assert.equal(a.tiers[0].dir, 'sst/v1/20261215/B/anom/t1');
  assert.equal(a.manifest.run, '20261215', 'the whole manifest is kept (the day line)');
  const none = fakeStore('anom', manifest(false));
  assert.equal(await none.load(true), null); assert.equal(none.status, 'failed', 'a day without the block');
  const t = fakeStore('sst', manifest(true));
  assert.equal(await t.load(true), t); assert.equal(t.tiers[0].dir, 'sst/v1/20261215/B/t1', 'the temperature is untouched by the block');
});

test('the anomaly store samples over its own -8..8 C codes: the frame read back at a point, through the layer\'s value scale', async () => {
  const a = fakeStore('anom', manifest(true)); await a.load(true);
  const out = new Float64Array(1);
  for (const [z, x, y] of [[3, 0, 3], [2, 1, 1], [4, 9, 4]]) {
    const coords = { z, x, y };
    a.sampleGrid(coords, 128, 128, 1, 1, out, 0);
    const nW = 256 * Math.pow(2, z), lat = Math.atan(Math.sinh(Math.PI * (1 - 2 * (y * 256 + 128.5) / nW))) * 180 / Math.PI;
    const v = I.ANOM_FDEF.lo + (out[0] - 1) / 254 * (I.ANOM_FDEF.hi - I.ANOM_FDEF.lo);
    assert.ok(Math.abs(v - anomAt(lat)) < 16 / 254 + 0.01, `${z}/${x}/${y}: ${v} vs ${anomAt(lat)}`);
  }
});

test('the diverging scale: near white at 0, blue below, red above; symmetric legend positions', () => {
  const lut = I.buildLut('ssta', I.ANOM_FDEF.legend), at = (v) => { const t = Math.round((v + 10) / 20 * 255); return [lut[t * 3], lut[t * 3 + 1], lut[t * 3 + 2]]; };
  const z = at(0); assert.ok(z.every((c) => c > 225), 'zero (balance: a warm near white): ' + z);
  const cold = at(-3), warm = at(3);
  assert.ok(cold[2] > cold[0] + 60, 'below: blue ' + cold); assert.ok(warm[0] > warm[2] + 60, 'above: red ' + warm);
  const near = (a, b) => a.every((c, i) => Math.abs(c - b[i]) <= 3);
  assert.ok(near(at(0), [0xf1, 0xec, 0xec]), 'cmocean balance: its near white at 0 ' + at(0));
  assert.ok(near(at(-10), [0x18, 0x1c, 0x43]) && near(at(10), [0x3c, 0x09, 0x12]), 'its ends: deep navy / deep maroon at +-18 F');
  for (let v = -10; v < 10; v += 0.25) {                  // one continuous ramp: no jump anywhere (the old +-9 F seam included)
    const a = at(v), b = at(v + 0.25); assert.ok(a.every((c, i) => Math.abs(c - b[i]) <= 32), v + ': ' + a + ' -> ' + b);
  }
  const lum = (c) => 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2];
  for (let v = 0; v < 10; v += 0.5) {                     // darker the farther from 0, both sides (the extremes read as the extremes)
    assert.ok(lum(at(v + 0.5)) < lum(at(v)) + 1 && lum(at(-v - 0.5)) < lum(at(-v)) + 1, 'monotone lightness at ' + v);
  }
  assert.equal(+I.legendPos('ssta', I.ANOM_FDEF.legend, 5).toFixed(4), 0.82); assert.equal(+I.legendPos('ssta', I.ANOM_FDEF.legend, -5).toFixed(4), 0.18);
  assert.equal(+I.legendPos('ssta', I.ANOM_FDEF.legend, 2).toFixed(4), 0.7); assert.equal(+I.legendPos('ssta', I.ANOM_FDEF.legend, -2).toFixed(4), 0.3);
});

test('signed ticks: -18..+18 F and -10..+10 C, a plus on the warm side, no "≤" at a saturating floor; the unit is a difference (1 C = 1.8 F)', () => {
  assert.deepEqual(I.legendTicks('ssta', I.ANOM_FDEF, 'US').map((t) => t.label), ['-18', '-9', '-4', '0', '+4', '+9', '+18 °F']);
  assert.deepEqual(I.legendTicks('ssta', I.ANOM_FDEF, 'Metric').map((t) => t.label), ['-10', '-5', '-2', '0', '+2', '+5', '+10 °C']);
  const pos = I.legendTicks('ssta', I.ANOM_FDEF, 'US').map((t) => +t.pos.toFixed(4));
  assert.deepEqual(pos, [0, 0.18, 0.2911, 0.5, 0.7089, 0.82, 1], '+-9 F at 18 % / 82 %, +-3.6 F at 30 % / 70 % (owner, G102-1)');
  assert.deepEqual(I.legendTicks('sst', I.SST_FDEF, 'US').map((t) => t.label), ['40', '50', '60', '70', '80', '95+ °F'], 'the temperature unchanged');
});

test('the readout: signed, never "-0.0", against the average; at the code ends "≥" / "≤"', () => {
  const f = I.ANOM_FDEF, us = { f: (v) => v * 1.8, d: 1, label: '°F' }, si = { f: (v) => v, d: 1, label: '°C' };
  assert.equal(I.sstAnomReadout(1.3, f, us), '+2.3 °F vs. average');
  assert.equal(I.sstAnomReadout(-1, f, si), '-1.0 °C vs. average');
  assert.equal(I.sstAnomReadout(-0.01, f, si), '0.0 °C vs. average');
  assert.equal(I.sstAnomReadout(0.02, f, si), '0.0 °C vs. average');
  assert.equal(I.sstAnomReadout(8, f, si), '+8.0 °C vs. average', 'past the old +-8 C: a value, not a cap');
  assert.equal(I.sstAnomReadout(8.6, f, us), '+15.5 °F vs. average');
  assert.equal(I.sstAnomReadout(12, f, si), '≥ +12.0 °C vs. average');
  assert.equal(I.sstAnomReadout(-12, f, us), '≤ -21.6 °F vs. average');
  assert.equal(I.sstAnomReadout(8, { lo: -8, hi: 8 }, us), '≥ +14.4 °F vs. average', 'an older day\'s -8..8 C codes: capped there');
  // G102-2: the day's ends only within one code step of them; a re-coded cap reads as the cap; a cell's value past it is a value
  const old = [-8, 8], E = (v) => I.sstAnomEnds(v, old, f);
  assert.equal(I.sstAnomReadout(8.047, E(8.047), us), '≥ +14.4 °F vs. average', 'tier 0 at an older day\'s cap (re-coded 8.047 C)');
  assert.equal(I.sstAnomReadout(-8.03, E(-8.03), us), '≤ -14.4 °F vs. average');
  assert.equal(I.sstAnomReadout(9.5, E(9.5), us), '+17.1 °F vs. average', 'a cell past 8 C on an older day: no "≥"');
  assert.equal(I.sstAnomReadout(7.5, E(7.5), us), '+13.5 °F vs. average');
  assert.equal(I.sstAnomReadout(12, I.sstAnomEnds(12, [-12, 12], f), si), '≥ +12.0 °C vs. average', 'a new day: the cap at 12 C');
  assert.deepEqual(I.sstAnomEnds(3, null, f), f, 'no range on the store: the client\'s ends');
});

test('the credit names the baseline in the link\'s title; the link text stays "NASA MUR SST"', () => {
  const c = I.sstAnomAttribution({ credit: 'Baseline: NOAA OISST v2.1 1991-2020 normal (NOAA PSL)' });
  assert.ok(c.indexOf('Baseline: NOAA OISST v2.1 1991-2020 normal (NOAA PSL).">NASA MUR SST</a>') > 0, c);
  assert.equal(I.sstAnomAttribution({ credit: '"><script>' }).indexOf('<script>'), -1, 'quotes and brackets never reach the markup');
  assert.equal(I.sstAnomAttribution(null), I.SST_ATTRIBUTION);
});

// ---- the controller: Overlay's own methods on a small stand-in ----
function ctl(o) {
  const Ov = I.Overlay.prototype, saved = {}, drawn = [];
  const sst = fakeStore('sst', manifest(o.anom !== false)), anom = fakeStore('anom', manifest(o.anom !== false));
  const ov = Object.create(Ov);
  Object.assign(ov, { sst, sstA: o.offered === false ? null : anom, sstAnom: !!o.on, _sstShown: 'sst', _sstAnomFailed: false, mode: 'obs', field: 'sst',
    contours: true, opts: { getUnit: () => o.unit || 'US' }, abort: new AbortController(), ui: {}, last: null,
    _attribute() {}, render() {} });
  ov.layer = { setSource(st) { drawn.push(['source', st.product]); }, setContours(cfg) { drawn.push(['contours', cfg && cfg.step, cfg && cfg.per, cfg && cfg.zero]); },
    setFrame(fr, g, field, fdef) { drawn.push(['frame', field, fdef.lo, fdef.hi]); } };
  return { ov, sst, anom, drawn, saved };
}

test('controller: the box off draws the temperature; on (with an anomaly that loads) the anomaly with its own lines; off again releases its cells', async () => {
  const w = ctl({ on: true });
  await w.sst.load(true);
  const st = await w.ov._sstPick(w.ov.abort.signal);
  assert.equal(st, w.anom); w.ov._sstDraw(st);
  assert.equal(w.ov._sstShown, 'anom');
  assert.deepEqual(w.drawn, [['source', 'anom'], ['contours', 2, 1.8, true], ['frame', 'ssta', -12, 12]], 'the F lines: every 2 F of DIFFERENCE (no offset)');
  let released = 0; w.anom.release = () => { released++; };
  w.ov.sstAnom = false;
  w.drawn.length = 0; w.ov._sstDraw(await w.ov._sstPick(w.ov.abort.signal));
  assert.equal(w.ov._sstShown, 'sst'); assert.equal(released, 1, 'one cap: the anomaly\'s cells go');
  assert.deepEqual(w.drawn[2], ['frame', 'sst', -2, 35]);
});

test('controller: a day without an anomaly, or no box offered, draws the temperature even with the box saved on', async () => {
  for (const o of [{ on: true, anom: false }, { on: true, offered: false }]) {
    const w = ctl(o); await w.sst.load(true);
    assert.equal(w.ov._sstAnomOffered(), false);
    assert.equal(await w.ov._sstPick(w.ov.abort.signal), w.sst);
    assert.equal(w.ov._sstAnomFailed, false, 'nothing failed: there is nothing to show');
  }
});

test('controller: an anomaly that cannot load falls back to the temperature and says so; a newer temperature day pulls the anomaly along', async () => {
  const w = ctl({ on: true }); await w.sst.load(true);
  w.anom._decode = () => Promise.reject(new Error('503'));
  assert.equal(await w.ov._sstPick(w.ov.abort.signal), w.sst);
  assert.equal(w.ov._sstAnomFailed, true);
  const v = ctl({ on: true }); await v.sst.load(true); await v.anom.load(true);
  const next = manifest(true); next.run = '20261216'; next.day = '2026-12-16';
  v.sst.fake.m = next; v.anom.fake.m = next; v.sst.newer = ptrOf(next); await v.sst.load(true);
  assert.equal(v.sst.manifest.run, '20261216');
  const st = await v.ov._sstPick(v.ov.abort.signal);
  assert.equal(st, v.anom); assert.equal(st.manifest.run, '20261216', 'not the old day under the new date');
});

test('controller: the contour settings follow the product shown and the site unit', () => {
  const w = ctl({ unit: 'Metric' });
  w.ov._sstShown = 'anom';
  assert.deepEqual(w.ov._contourCfg(), { step: 1, per: 1, off: 0, coarseBelow: I.SST_COARSE_BELOW, zero: true });
  w.ov._sstShown = 'sst';
  assert.deepEqual(w.ov._contourCfg(), { step: 1, per: 1, off: 0, coarseBelow: I.SST_COARSE_BELOW, zero: true });
  w.ov.opts.getUnit = () => 'US';
  assert.deepEqual(w.ov._contourCfg(), { step: 2, per: 1.8, off: 32, coarseBelow: I.SST_COARSE_BELOW, zero: true }, 'the temperature keeps its 32');
});

test('the anomaly\'s 0.05-degree cells are sampled over the anomaly\'s own -8..8 C codes (G100-2, mutant M27)', async () => {
  const a = fakeStore('anom', manifest(true));
  const ent = manifest(true).anomaly.tiers[0].cells['20_-160'], N = 402, res = 0.05;
  a._decode = (url) => {
    if (url.endsWith('/anom/t0.png')) return Promise.resolve(frame(anomAt, -8, 8));
    if (url.endsWith('/anom/t1/20_-160.png')) {
      const q = new Uint8Array(N * N);
      for (let r = 0; r < N; r++) for (let c = 0; c < N; c++) q[r * N + c] = toCode(anomAt(40 - r * res), ent[0], ent[1]);
      return Promise.resolve({ q, cols: N, rows: N, bytes: N * N });
    }
    return Promise.reject(new Error('no such cell'));
  };
  assert.equal(await a.load(true), a);
  const z = { z: 6, x: 5, y: 25 };
  a.tierFor(z); await settle();
  assert.equal(a.tierFor(z), 1, 'the cell is in hand');
  const out = new Float64Array(256 * 256);
  a.sampleGrid(z, 0, 0, 1, 256, out, 1);
  let checked = 0;
  for (let py = 0; py < 256; py += 9) for (let px = 0; px < 256; px += 9) {
    const ll = I.tilePixelLatLng(z, px, py);
    if (ll.lat < 20.5 || ll.lat > 39.5 || ll.lng < -159.5 || ll.lng > -140.5) continue;
    const v = I.ANOM_FDEF.lo + (out[py * 256 + px] - 1) / 254 * (I.ANOM_FDEF.hi - I.ANOM_FDEF.lo);
    assert.ok(Math.abs(v - anomAt(ll.lat)) < (ent[1] - ent[0]) / 254 + 16 / 254 / 2 + 0.002, `${px},${py}: ${v} vs ${anomAt(ll.lat)}`);
    checked++;
  }
  assert.ok(checked > 100, 'points checked: ' + checked);
});

test('recode: an older day\'s -8..8 C tier-0 codes onto the client\'s -12..12 C (0 stays none); the same values', () => {
  const q = new Uint8Array([0, 1, 128, 255, 64]);
  const val = (c, lo, hi) => lo + (c - 1) / 254 * (hi - lo);
  const before = Array.from(q).map((c) => c ? val(c, -8, 8) : null);
  I.recode(q, -8, 8, -12, 12);
  assert.equal(q[0], 0);
  Array.from(q).forEach((c, i) => { if (before[i] !== null) assert.ok(Math.abs(val(c, -12, 12) - before[i]) <= 12 / 254 + 1e-9, i + ': ' + val(c, -12, 12) + ' vs ' + before[i]); });
  assert.deepEqual(Array.from(q), [0, 43, 128, 213, 85]);
});

test('the anomaly ramp is cmocean balance: within 6/255 of its 256-entry table (tests/fixtures/cmocean-balance-rgb.txt) everywhere', () => {
  const tab = fs.readFileSync(path.join(__dirname, '..', 'fixtures', 'cmocean-balance-rgb.txt'), 'utf8').trim().split(/\r?\n/).map((l) => l.trim().split(/\s+/).map(Number));
  assert.equal(tab.length, 256);
  const ramp = I.buildRamp(I.RAMPS.ssta);                  // 256 colours by legend position
  let worst = 0;
  for (let i = 0; i < 256; i++) for (let c = 0; c < 3; c++) worst = Math.max(worst, Math.abs(ramp[i * 3 + c] - tab[i][c] * 255));
  assert.ok(worst <= 6, 'worst ' + worst.toFixed(2) + '/255');
});
