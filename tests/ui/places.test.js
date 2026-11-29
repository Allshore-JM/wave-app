'use strict';
// static_ui/places.js (plan section 51, steps 4 and 5): the lines-v1 decoder (a JS mirror of the builder's
// encoder, refusals, two real published cells against the Python decoder), the cells of a tile, the store (tier 0 /
// cells / stand-in, at most two downloads, LRU, final vs cooldown failures, idle), the per-kind and per-line zoom gates,
// the tile's paths (world copies, margins, the dateline guard), the drawing order, and create(): the pane, the settings,
// nothing fetched before the page is ready or while every kind is off.   node --test tests/ui/places.test.js
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { encodeLines, encodePlaces, leb, zz } = require('./placesenc.js');

const SRC = fs.readFileSync(path.join(__dirname, '..', '..', 'static_ui', 'places.js'), 'utf8');
function load(win) { new Function('window', SRC)(win); return win.AllshorePlaces; }
const P = load({});
const I = P._internals;
const FIX = path.join(__dirname, '..', 'fixtures', 'places');
const settle = async () => { for (let i = 0; i < 8; i++) await new Promise((r) => setImmediate(r)); };
const D = (deg) => Math.round(deg * 10000);
const ab = (b) => b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength);
// the tile holding (lat, lon) at zoom z
const tileOf = (lat, lon, z) => ({ z, x: Math.floor(I.lonToX(lon) * 2 ** z / 256), y: Math.floor(I.latToY(lat) * 2 ** z / 256) });

test('the decoder: a round trip of the builder\'s format (kinds, zooms, relative first points, zoom-0 pixels)', () => {
  const buf = encodeLines([
    [0, [[[D(-120), D(-119.5)], [D(42), D(42)], 20], [[D(-119.5), D(-119)], [D(42), D(41.5)], 86]]],
    [1, [[[D(-115), D(-114), D(-113)], [D(35), D(36), D(35.5)], 30]]],
    [2, [[[D(179), D(179.9999)], [D(60), D(61)], 0]]]
  ]);
  const d = I.decodeLines(buf);
  assert.equal(d.n, 3); assert.equal(d.cell, 10); assert.equal(d.q, 10000); assert.equal(d.kinds, 7);
  assert.deepEqual(Array.from(d.kind), [0, 1, 2]);
  assert.deepEqual(Array.from(d.lineStart), [0, 2, 3, 4]); assert.deepEqual(Array.from(d.vertStart), [0, 2, 4, 7, 9]);
  assert.deepEqual(Array.from(d.mz), [20, 86, 30, 0]);
  const at = (v) => [d.xy[2 * v], d.xy[2 * v + 1]];
  assert.ok(Math.abs(at(0)[0] - I.lonToX(-120)) < 1e-9 && Math.abs(at(0)[1] - I.latToY(42)) < 1e-9);
  assert.ok(Math.abs(at(3)[0] - I.lonToX(-119)) < 1e-9 && Math.abs(at(3)[1] - I.latToY(41.5)) < 1e-9, 'the second line starts from the first line\'s end');
  assert.ok(Math.abs(at(6)[0] - I.lonToX(-113)) < 1e-9);
  assert.ok(Math.abs(d.box[0] - I.lonToX(-120)) < 1e-9 && Math.abs(d.box[1] - I.latToY(42)) < 1e-9 && Math.abs(d.box[3] - I.latToY(41.5)) < 1e-9, 'box: west, north (y0), east, south');
  assert.equal(I.unzz(0), 0); assert.equal(I.unzz(1), -1); assert.equal(I.unzz(2), 1); assert.equal(I.unzz(4294967295), -2147483648);
  const big = new Float64Array(2); assert.equal(I.readVarints(new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x0f, 0x05]), 0, 6, big), 2); assert.equal(big[0], 4294967295);
});

test('the decoder refuses damaged or foreign files', () => {
  const good = encodeLines([[0, [[[D(1), D(2)], [D(1), D(2)], 0]]]]);
  const bad = (mut) => { const b = good.slice(0); mut(new DataView(b), new Uint8Array(b)); return b; };
  assert.throws(() => I.decodeLines(new ArrayBuffer(10)), /too short/);
  assert.throws(() => I.decodeLines(bad((dv, u8) => { u8[0] = 88; })), /not a lines file/);
  assert.throws(() => I.decodeLines(bad((dv) => dv.setUint32(8, 77, true))), /bad header/);
  assert.throws(() => I.decodeLines(bad((dv) => dv.setUint32(16, 5, true))), /bad header|counts|more lines/);
  assert.throws(() => I.decodeLines(good.slice(0, good.byteLength - 1)), /stream|counts/);
  const cut = new Uint8Array(good.slice(0)); cut[cut.length - 1] |= 0x80;
  assert.throws(() => I.decodeLines(cut.buffer), /inside a varint/);
  assert.throws(() => I.decodeLines(encodeLines([[3, [[[D(1), D(2)], [D(1), D(2)], 0]]]])), /unknown kind/);
  assert.throws(() => I.decodeLines(encodeLines([[0, [[[D(1)], [D(1)], 0]]]])), /bad line/);
  assert.throws(() => I.decodeLines(encodeLines([[0, [[[D(1), D(2)], [D(1), D(2)], 300]]]])), /bad line/);
  assert.throws(() => I.decodeLines(encodeLines([[0, [[[D(179), D(181)], [D(1), D(2)], 0]]]])), /out of range/);
  assert.throws(() => I.readVarints(new Uint8Array([0x80, 0x80, 0x80, 0x80, 0x80, 0x01]), 0, 6, new Float64Array(2)), /longer than 5 bytes/);
  const tail = new Uint8Array(good.byteLength + 1); tail.set(new Uint8Array(good)); tail[good.byteLength] = 5;
  assert.throws(() => I.decodeLines(tail.buffer), /counts/);
});

test('two published cells (static/places/v1/c/40_-120 and 30_70) decode to what the builder\'s own decoder reads', () => {
  const expect = JSON.parse(fs.readFileSync(path.join(FIX, 'lines_expect.json'), 'utf8'));
  for (const name of ['40_-120', '30_70']) {
    const e = expect[name], d = I.decodeLines(ab(fs.readFileSync(path.join(FIX, name + '.l.bin'))));
    assert.equal(d.cell, e.cell); assert.equal(d.q, e.q); assert.equal(d.kinds, e.kinds); assert.equal(d.n, e.pieces.length);
    e.pieces.forEach((pc, p) => {
      assert.equal(d.kind[p], pc.kind, name + ' piece ' + p);
      assert.ok(Math.abs(d.box[4 * p] - I.lonToX(pc.b[0] / e.q)) < 1e-9 && Math.abs(d.box[4 * p + 3] - I.latToY(pc.b[1] / e.q)) < 1e-9);
      pc.lines.forEach((ln, j) => {
        const l = d.lineStart[p] + j, v0 = d.vertStart[l], v1 = d.vertStart[l + 1];
        assert.equal(v1 - v0, ln[0]); assert.equal(d.mz[l], ln[1]);
        assert.ok(Math.abs(d.xy[2 * v0] - I.lonToX(ln[2][0] / e.q)) < 1e-9 && Math.abs(d.xy[2 * v0 + 1] - I.latToY(ln[2][1] / e.q)) < 1e-9, name + ' first point');
        assert.ok(Math.abs(d.xy[2 * v1 - 2] - I.lonToX(ln[3][0] / e.q)) < 1e-9 && Math.abs(d.xy[2 * v1 - 1] - I.latToY(ln[3][1] / e.q)) < 1e-9, name + ' last point');
      });
    });
  }
  assert.ok(I.decodeLines(ab(fs.readFileSync(path.join(FIX, '30_70.l.bin')))).kind.includes(I.KIND_DISPUTED), 'Kashmir\'s line of control is kind 2');
});

test('the cells of a tile: 10-degree south-west corners, world copies wrapped, the poles left out', () => {
  assert.deepEqual(I.cellsForTile({ z: 3, x: 1, y: 3 }, 10).sort(), I.cellsForTile({ z: 3, x: 9, y: 3 }, 10).sort(), 'a world copy');
  assert.deepEqual(I.cellsForTile(tileOf(21.5, -158, 8), 10), ['20_-160'], 'Oahu at zoom 8');
  const corner = I.cellsForTile(tileOf(40.01, -119.99, 6), 10).sort();
  assert.ok(corner.includes('40_-120') && corner.includes('30_-120'), 'a tile across 40 N lists both rows: ' + corner);
  const z0 = I.cellsForTile({ z: 0, x: 0, y: 0 }, 10);
  assert.equal(z0.length, 18 * 36, 'the whole world between 85 S and 85 N: rows -90 (Antarctica) to 80, 36 columns');
  assert.ok(z0.includes('-90_0') && !z0.some((n) => n.startsWith('90_')));
  const south = I.cellsForTile({ z: 3, x: 4, y: 4 }, 10);                     // its north edge is the equator
  assert.ok(south.length && south.every((n) => n.startsWith('-')), 'a tile whose north edge lies on a cell line takes no cell north of it: ' + south);
  const edge = I.cellsForTile({ z: 5, x: 0, y: 12 }, 10);                     // starts at -180
  assert.ok(edge.some((n) => n.endsWith('_-180')) && edge.every((n) => n.endsWith('_-180') || n.endsWith('_-170')), 'the first tile (-180..-168.75): ' + edge);
});

test('the zoom gates: one Borders setting: countries from tile zoom 3, states from 5, each line from its own zoom (tile zoom z serves map zooms below z + 0.5)', () => {
  const on = { borders: true };
  assert.deepEqual(I.kindsAt(2, on), {}); assert.deepEqual(I.kindsAt(3, on), { 0: true, 2: true }); assert.deepEqual(I.kindsAt(4, on), { 0: true, 2: true });
  assert.deepEqual(I.kindsAt(5, on), { 0: true, 1: true, 2: true });
  assert.deepEqual(I.kindsAt(6, { borders: false }), {}, 'off: no line of any kind');
  assert.deepEqual(I.kindsAt(6, { borders: false, states: true }), {}, 'a stray states flag draws nothing');
  assert.deepEqual(Object.keys(I.KEYS).sort(), ['borders', 'places'], 'two settings: Borders and City names');
  assert.equal(I.lineShown(74, 7), true); assert.equal(I.lineShown(75, 7), false); assert.equal(I.lineShown(75, 8), true);
  assert.equal(I.lineShown(0, 0), true); assert.equal(I.lineShown(34, 3), true); assert.equal(I.lineShown(35, 3), false, 'zoom 3.5 rounds to tile zoom 4');
});

test('a tile\'s paths: the pieces it meets, in tile pixels, per kind; world copies identical; a margin reaches a line just beyond the edge; per-line zooms; the dateline guard', () => {
  const set = I.decodeLines(encodeLines([
    [0, [[[D(-120), D(-110)], [D(40), D(40)], 0]]],                           // a border along 40 N
    [1, [[[D(-115), D(-115)], [D(35), D(45)], 0]]],                           // a state line along 115 W
    [1, [[[D(-114), D(-114)], [D(35), D(45)], 60]]],                          // a state line Natural Earth shows from zoom 6
    [0, [[[D(10), D(20)], [D(10), D(10)], 0]]]                                // far away
  ]));
  const z = 4, n = 16, all = { 0: true, 1: true, 2: true };
  const t = tileOf(40, -115, z);                                               // the border runs 14.6 px below this tile's top
  assert.deepEqual(t, { z, x: 2, y: 6 });
  const p = I.tilePaths(t, [set], all, 0);
  assert.equal(p[0].length, 1, 'the border'); assert.equal(p[1].length, 1, 'the zoom-0 state line only (the zoom-6 one waits)');
  const yb = I.latToY(40) * n - t.y * 256, xs = I.lonToX(-115) * n - t.x * 256;
  assert.ok(Math.abs(p[0][0][1] - yb) < 1e-9 && Math.abs(yb - 14.6) < 0.1);
  assert.ok(Math.abs(p[1][0][0] - xs) < 1e-9 && p[1][0].length === 4);
  const above = { z, x: 2, y: 5 };                                             // the border lies 14.6 px beyond its bottom edge
  assert.equal(I.tilePaths(above, [set], all, 3)[0], undefined, 'a 3-px margin does not reach 14.6 px');
  assert.equal(I.tilePaths(above, [set], all, 16)[0].length, 1, 'a 16-px margin does');
  assert.deepEqual(I.tilePaths({ z, x: t.x - n, y: t.y }, [set], all, 0), p, 'one world west');
  assert.deepEqual(I.tilePaths({ z, x: t.x + 2 * n, y: t.y }, [set], all, 0), p, 'two worlds east');
  assert.deepEqual(Object.keys(I.tilePaths(t, [set], { 0: true }, 0)), ['0'], 'states not wanted');
  assert.equal(I.tilePaths(tileOf(40, -114, 6), [set], all, 0)[1].length, 2, 'at tile zoom 6 the zoom-6 state line shows too (one tile holds both)');
  assert.equal(I.tilePaths(tileOf(40, -114, 5), [set], all, 0)[1].length, 1, 'at tile zoom 5 only the zoom-0 one');
  // a line drawn across the world (never written by the builder): split there, nothing drawn across
  const wide = I.decodeLines(encodeLines([[0, [[[D(-179), D(179), D(178)], [D(0), D(0.5), D(1)], 0]]]], 10));
  const w0 = I.tilePaths({ z: 0, x: 0, y: 0 }, [wide], all, 0);
  assert.ok(w0[0].length >= 1 && w0[0].every((pts) => { for (let i = 2; i < pts.length; i += 2) if (Math.abs(pts[i] - pts[i - 2]) > 128) return false; return true; }));
  // sub-pixel steps dropped at a low zoom, every step kept at a high one
  const dense = I.decodeLines(encodeLines([[0, [[Array.from({ length: 50 }, (_, i) => D(10 + i * 0.001)), Array.from({ length: 50 }, () => D(10)), 0]]]]));
  assert.ok(I.tilePaths(tileOf(10, 10.02, 3), [dense], all, 0)[0][0].length < 10);
  // at a high zoom every step inside the tile (grown by the margin) is kept, the line clipped where it leaves it
  const tz = tileOf(10, 10.0245, 18), zn = 2 ** 18, oxz = tz.x * 256, keep = [];
  for (let i = 0; i < 50; i++) { const x = I.lonToX(10 + i * 0.001) * zn - oxz; if (x > -300 && x < 556) keep.push(x); }
  const zp = I.tilePaths(tz, [dense], all, 300)[0];
  assert.equal(zp.length, 1);
  assert.equal(zp[0].length, 2 * (keep.length + 2), 'every inner vertex and the two clipped ends');
  assert.ok(Math.abs(zp[0][0] + 300) < 1e-6 && Math.abs(zp[0][zp[0].length - 2] - 556) < 1e-6, 'cut at the grown edges');
  for (let i = 0; i < keep.length; i++) assert.ok(Math.abs(zp[0][2 + 2 * i] - keep[i]) < 1e-6);
});

test('a line is clipped to its tile (grown by CLIP_PX): no point beyond it, the part inside exact; one run each time it enters', () => {
  assert.deepEqual(I.clipSegment(-10, 5, 10, 5, 0, 8), [0.5, 0.9]);
  assert.equal(I.clipSegment(-10, -5, 10, -5, 0, 8), null, 'outside');
  assert.deepEqual(I.clipSegment(2, 2, 3, 3, 0, 8), [0, 1], 'inside');
  assert.equal(I.clipSegment(0, -1, 0, -1, 0, 8), null, 'a point outside');
  // a long state line (zoom 0) from 30 N to 50 N along 100 W, seen by a zoom-10 tile at 40 N: only the tile's own part
  const z = 10, n = 2 ** z, all = { 0: true, 1: true, 2: true };
  const long = I.decodeLines(encodeLines([[1, [[[D(-100), D(-100), D(-99.95), D(-99.95)], [D(30), D(40), D(40.0001), D(50)], 0]]]]));
  const t = tileOf(40, -100.01, z), lo = -I.CLIP_PX, hi = 256 + I.CLIP_PX;
  const p = I.tilePaths(t, [long], all, 3)[1];
  assert.ok(p && p.length >= 1);
  p.forEach((pts) => { for (let i = 0; i < pts.length; i += 2) assert.ok(pts[i] >= lo - 1e-6 && pts[i] <= hi + 1e-6 && pts[i + 1] >= lo - 1e-6 && pts[i + 1] <= hi + 1e-6, 'inside the grown tile'); });
  // its offset is the line's length before it, in tile px: from 30 N to where it enters the grown tile
  const ent = p[0], y30 = I.latToY(30) * n - t.y * 256;
  assert.ok(Math.abs(ent[1] - hi) < 1e-6 && Math.abs(ent[ent.length - 1] - lo) < 1e-6, 'it enters at the grown bottom edge and leaves at the grown top');
  assert.ok(Math.abs(ent.off - (y30 - ent[1])) < 1e-6, "the length from the line's start (a straight north-south run)");
  // a line that leaves and comes back: two runs, the second offset by the whole way round
  const loop = I.decodeLines(encodeLines([[1, [[[D(-100.01), D(-100.01), D(-110), D(-110), D(-100.01), D(-100.01)], [D(40.001), D(40.002), D(40.002), D(40.003), D(40.003), D(40.004)], 0]]]]));
  const lp = I.tilePaths(tileOf(40.0025, -100.01, 14), [loop], all, 3)[1];
  assert.equal(lp.length, 2, 'out and back: two runs');
  assert.ok(lp[1].off > lp[0].off + 2000, 'the second run starts after the long way round');
});

test("the dash pattern runs on across a tile edge: each tile's run starts at the line's own length there", () => {
  // a dashed state line running east through two neighbouring zoom-12 tiles
  const z = 12, all = { 0: true, 1: true, 2: true };
  // (many vertices: each tile is entered several segments into the line, so its offset counts the segments before it)
  const lons = [-100.2, -100.13, -100.07, -100.02, -99.98, -99.95, -99.91, -99.85, -99.7];
  const line = I.decodeLines(encodeLines([[1, [[lons.map(D), lons.map(() => D(40.01)), 0]]]]));
  const a = tileOf(40.01, -100.0, z), b = { z, x: a.x + 1, y: a.y };
  const pa = I.tilePaths(a, [line], all, 3)[1][0], pb = I.tilePaths(b, [line], all, 3)[1][0];
  // the same point (b's left edge minus CLIP_PX, in a's px = 256 - CLIP_PX + 256 ... ) seen from both tiles has one phase:
  // phase(x) = off + (x - x_start) for a straight run, in each tile's own px
  const xa0 = pa[0], xb0 = pb[0];
  const atEdgeA = pa.off + (256 - xa0), atEdgeB = pb.off + (0 - xb0);
  assert.ok(Math.abs(atEdgeA - atEdgeB) < 1e-6, 'the shared edge has the same dash phase in both tiles');
  // the drawing sets each dashed run's offset before its stroke; a solid kind is one stroke
  const calls = [];
  const ctx = { set lineWidth(v) {}, set strokeStyle(v) {}, set lineJoin(v) {}, set lineCap(v) {}, set lineDashOffset(v) { calls.push(['o', v]); },
    setLineDash(d) { calls.push(['d', d.join(',')]); }, beginPath() {}, moveTo() {}, lineTo() {}, stroke() { calls.push(['stroke']); } };
  const r1 = [0, 0, 5, 5]; r1.off = 12; const r2 = [6, 6, 9, 9]; r2.off = 40;
  I.drawTile(ctx, { 0: [[0, 0, 10, 10], [1, 1, 2, 2]], 1: [r1, r2] });
  const strokes = calls.filter((c) => c[0] === 'stroke').length;
  assert.equal(strokes, 2 * (2 + 1), 'states: one stroke a run; the border: one stroke for both runs; twice (halo, core)');
  const offs = calls.filter((c) => c[0] === 'o').map((c) => c[1]);
  assert.deepEqual(offs, [12, 40, 12, 40, 0], 'each state run at its own offset, both passes; reset at the end');
});

test('the drawing: halos of every kind first, then the cores; countries over states; disputed and state lines dashed', () => {
  const calls = [];
  const ctx = { set lineWidth(v) { calls.push(['w', v]); }, set strokeStyle(v) { calls.push(['s', v]); }, set lineJoin(v) {}, set lineCap(v) {},
    setLineDash(d) { calls.push(['d', d.join(',')]); }, beginPath() {}, moveTo() {}, lineTo() {}, stroke() { calls.push(['stroke']); } };
  I.drawTile(ctx, { 0: [[0, 0, 10, 10]], 1: [[0, 0, 5, 5]], 2: [[1, 1, 2, 2]] });
  const strokes = []; let w = null, s = null, d = null;
  calls.forEach((c) => { if (c[0] === 'w') w = c[1]; else if (c[0] === 's') s = c[1]; else if (c[0] === 'd') d = c[1]; else strokes.push({ w, s, d }); });
  assert.equal(strokes.length, 6);
  assert.deepEqual(strokes.map((x) => x.w), [2, 2.5, 2.5, 1, 1, 1], 'halos (states 2 px, borders 2.5 px) then cores');
  assert.deepEqual(strokes.map((x) => x.d), ['4,3', '6,4', '', '4,3', '6,4', ''], 'states, disputed, settled: the settled border last (on top)');
  assert.ok(strokes.slice(0, 3).every((x) => /^rgba\(0,0,0/.test(x.s)) && strokes.slice(3).every((x) => /^rgba\(255,255,255/.test(x.s)));
  assert.equal(calls[calls.length - 1][0], 'd', 'the dash is reset at the end');
});

// ---- the store ----
const LINES0 = encodeLines([[0, [[[D(-120), D(-110)], [D(40), D(40)], 0]]]]);
const CELL_A = encodeLines([[0, [[[D(-120), D(-115)], [D(40), D(40)], 0]]]]);
const PLACES0 = encodePlaces([{ lat: 35.687, lon: 139.75, rank: 0, mz10: 17, pop: 35676000, flags: 1, name: 'Tokyo' },
  { lat: 21.303, lon: -157.858, rank: 1, mz10: 40, pop: 786000, flags: 0, name: 'Honolulu' }, { lat: 34.049, lon: -118.232, rank: 2, mz10: 20, pop: 12500000, flags: 0, name: 'Los Angeles' },
  { lat: 21.503, lon: -158.024, rank: 3, mz10: 67, pop: 174766, flags: 0, name: 'Wahiawa' }, { lat: 19.706, lon: -155.082, rank: 4, mz10: 51, pop: 52391, flags: 0, name: 'Hilo' }]);
const CELL_P = encodePlaces([{ lat: 21.4, lon: -157.74, rank: 4, mz10: 80, pop: 38635, flags: 2, name: 'Kailua' }, { lat: 21.59, lon: -158.1, rank: 5, mz10: 100, pop: 3970, flags: 2, name: 'Hale\u2018iwa' }]);
const INDEX = { format: 'places-v1', tier0: { lines: { file: 'world-lines.bin' }, places: { file: 'world-places.bin' } },
  tier1: { dir: 'c', cell: 10, min_zoom: 8, cells: { '40_-120': [CELL_A.byteLength, 0], '30_-120': [0, 50], '20_-160': [0, CELL_P.byteLength] } } };
const TIER0 = { 'index.json': { json: INDEX }, 'world-lines.bin': LINES0, 'world-places.bin': PLACES0 };
function fakeFetch(answers) {
  const asked = [], held = [];
  const f = (url, init) => {
    asked.push(url);
    const name = url.split('/static/places/v1/')[1];
    const a = answers[name];
    const p = new Promise((res, rej) => {
      const go = () => {
        if (init && init.signal && init.signal.aborted) return rej(new Error('aborted'));
        if (!a) return res({ ok: false, status: 404 });
        if (a === 'down') return res({ ok: false, status: 503 });
        if (a.json) return res({ ok: true, status: 200, headers: { get: () => '100' }, json: () => Promise.resolve(a.json) });
        return res({ ok: true, status: 200, headers: { get: () => String(a.byteLength) }, arrayBuffer: () => Promise.resolve(a) });
      };
      if (answers.hold) held.push(go); else go();
    });
    return p;
  };
  f.asked = asked; f.held = held;
  return f;
}
const BASE = 'https://m/static/places/v1';

test('the store: index + tier 0 at load; tier 0 up to zoom 7; from zoom 8 the tile\'s cells (none for a cell without lines), tier 0 standing in while they load', async () => {
  const f = fakeFetch({ ...TIER0, 'c/40_-120.l.bin': CELL_A });
  const st = new I.PlacesStore(BASE, f);
  assert.deepEqual(st.linesFor({ z: 3, x: 1, y: 3 }), { sets: [], complete: false }, 'not loaded: nothing');
  assert.equal(await st.load(), st);
  assert.deepEqual(f.asked, [BASE + '/index.json', BASE + '/world-lines.bin', BASE + '/world-places.bin']);
  assert.equal(st.status, 'ok'); assert.equal(st.lines0.n, 1); assert.equal(st.places0.n, 5);
  const t7 = { z: 7, x: 21, y: 48 };
  assert.deepEqual(st.linesFor(t7), { sets: [st.lines0], complete: true });
  let changes = 0; st.onChange = () => changes++;
  const t8 = tileOf(42, -119, 8);
  assert.deepEqual(I.cellsForTile(t8, 10), ['40_-120']);
  assert.deepEqual(st.linesFor(t8), { sets: [st.lines0], complete: false }, 'tier 0 stands in while the cell loads');
  await settle();
  const second = st.linesFor(t8);
  assert.equal(second.complete, true); assert.equal(second.sets.length, 1);
  assert.ok(second.sets[0] !== st.lines0 && second.sets[0].n === 1, 'the cell, not tier 0');
  assert.equal(changes, 1, 'one change: the cell landed');
  assert.deepEqual(st.linesFor(tileOf(35.5, -119.5, 8)), { sets: [], complete: true }, 'a cell the index lists without lines: nothing to draw, nothing asked');
  assert.ok(!f.asked.some((u) => /30_-120\.l\.bin/.test(u)), 'a cell without lines is never asked');
});

test('the store: at most two cell downloads at once; a 404 is final (tier 0 stays), a 503 is asked again after the cooldown; idle stops the queue', async () => {
  const cells = {}; ['40_-120', '40_-110', '40_-100', '40_-90'].forEach((n) => { cells[n] = [CELL_A.byteLength, 0]; });
  const idx = { ...INDEX, tier1: { ...INDEX.tier1, cells } };
  const f = fakeFetch({ ...TIER0, hold: true, 'index.json': { json: idx }, 'c/40_-120.l.bin': CELL_A, 'c/40_-110.l.bin': 'down' });
  const st = new I.PlacesStore(BASE, f);
  const loading = st.load(); while (f.held.length) f.held.shift()(); await settle(); while (f.held.length) f.held.shift()(); await loading;
  st.request(['40_-120.l', '40_-110.l', '40_-100.l', '40_-90.l']);
  assert.equal(Object.keys(st.inflight).length, I.MAX_INFLIGHT); assert.equal(st.queue.length, 2);
  while (f.held.length) f.held.shift()(); await settle();
  assert.ok(st.cells.has('40_-120.l')); assert.equal(typeof st.failed['40_-110.l'], 'number', '503: a cooldown');
  while (f.held.length) f.held.shift()(); await settle();
  assert.equal(st.failed['40_-100.l'], true, '404: final'); assert.equal(st.failed['40_-90.l'], true);
  st.request(['40_-100.l', '40_-110.l']); assert.equal(st.queue.length + Object.keys(st.inflight).length, 0, 'neither asked again now');
  // a tile over a final cell keeps tier 0, complete
  const t = tileOf(45, -95, 8);
  assert.deepEqual(I.cellsForTile(t, 10), ['40_-100']);
  assert.deepEqual(st.linesFor(t), { sets: [st.lines0], complete: true }, 'over a cell that cannot be served: tier 0 for good');
  assert.deepEqual(I.cellsForTile(tileOf(45, -105, 8), 10), ['40_-110']);
  assert.deepEqual(st.linesFor(tileOf(45, -105, 8)), { sets: [st.lines0], complete: false }, 'over a cell in its cooldown: tier 0, not final');
  st.request(['40_-120.l']); assert.equal(st.queue.length, 0, 'already decoded');
  // a cell file of another cell size is refused for good (tier 0 there)
  const other = encodeLines([[0, [[[D(-79), D(-78)], [D(41), D(41)], 0]]]], 5);
  const g = fakeFetch({ ...TIER0, 'index.json': { json: { ...INDEX, tier1: { ...INDEX.tier1, cells: { '40_-80': [other.byteLength, 0] } } } }, 'c/40_-80.l.bin': other });
  const so = new I.PlacesStore(BASE, g); await so.load(); so.request(['40_-80.l']); await settle();
  assert.equal(so.failed['40_-80.l'], true); assert.equal(so.cells.size, 0);
  st.queue.push('40_-90x'); st.idle(); assert.equal(st.queue.length, 0); assert.equal(st.retryTimer, null);
});

test('the store: a failed load answers null and is retried only after the cooldown; an index of another kind is refused; the LRU keeps 6 MB', async () => {
  const f = fakeFetch({ 'index.json': 'down' });
  const st = new I.PlacesStore(BASE, f);
  assert.equal(await st.load(), null); assert.equal(st.status, 'failed');
  assert.equal(await st.load(), null); assert.equal(f.asked.length, 1, 'no second request inside the cooldown');
  st.failedAt -= I.RETRY_MS + 1; await st.load(); assert.equal(f.asked.length, 2, 'retried after it');
  const g = fakeFetch({ ...TIER0, 'index.json': { json: { ...INDEX, format: 'coast-v1' } } });
  assert.equal(await new I.PlacesStore(BASE, g).load(), null);
  assert.equal(I.validIndex({ ...INDEX, tier1: { ...INDEX.tier1, cell: 5 } }), false); assert.equal(I.validIndex({ ...INDEX, tier1: { ...INDEX.tier1, dir: '../x' } }), false);
  assert.equal(I.validIndex({ ...INDEX, tier0: { ...INDEX.tier0, lines: { file: 'a/b.bin' } } }), false); assert.equal(I.validIndex({ ...INDEX, tier0: { lines: INDEX.tier0.lines } }), false); assert.equal(I.validIndex(INDEX), true);
  const lru = new I.PlacesStore(BASE, f);
  for (let i = 0; i < 10; i++) { lru.cells.set('c' + i, { bytes: 1 << 20 }); lru.bytes += 1 << 20; lru._trim(); }
  assert.ok(lru.bytes <= I.MAX_CELL_BYTES_KEPT); assert.ok(lru.cells.has('c9') && !lru.cells.has('c0'));
});

// ---- create() ----
// an element: style, class, text, children; never innerHTML
function el(tag) {
  const e = { tag, style: {}, className: '', textContent: '', hidden: false, children: [], attrs: {},
    setAttribute(k, v) { this.attrs[k] = v; }, appendChild(c) { this.children.push(c); return c; }, getContext: () => null };
  return e;
}
const fakeDoc = (mk) => ({ createElement: (tag) => (mk && tag === 'canvas' ? mk() : el(tag)) });
// a map at zoom z centred on (lat, lon), size x by y; the panes sit 100 x 50 px off the container (layer != container points)
function fakeMap(z, lat, lon, sx, sy) {
  const panes = {}, layers = new Set(), ev = {}, size = { x: sx || 800, y: sy || 600 }, controls = [], credits = [];
  const m = { zoom: z, center: { lat: lat === undefined ? 0 : lat, lon: lon === undefined ? 0 : lon }, size, controls, credits,
    getZoom() { return this.zoom; }, getSize: () => size,
    getPane: (n) => panes[n], createPane: (n) => (panes[n] = { style: {}, children: [], appendChild(c) { this.children.push(c); return c; } }), panes,
    hasLayer: (l) => layers.has(l), removeLayer: (l) => { layers.delete(l); }, _add: (l) => layers.add(l), layers,
    on: (e, f) => { e.split(' ').forEach((n) => { (ev[n] = ev[n] || []).push(f); }); }, fire: (e, d) => (ev[e] || []).forEach((f) => f(d)),
    _wpx() { const n = 2 ** this.zoom; return { x: I.lonToX(this.center.lon) * n, y: I.latToY(this.center.lat) * n, n }; },
    latLngToContainerPoint(ll) { const c = this._wpx(); return { x: I.lonToX(ll[1]) * c.n - c.x + size.x / 2, y: I.latToY(ll[0]) * c.n - c.y + size.y / 2 }; },
    latLngToLayerPoint(ll) { const p = this.latLngToContainerPoint(ll); return { x: p.x - 100, y: p.y - 50 }; },
    getBounds() {
      const c = this._wpx(), x0 = (c.x - size.x / 2) / c.n, x1 = (c.x + size.x / 2) / c.n, y0 = (c.y - size.y / 2) / c.n, y1 = (c.y + size.y / 2) / c.n;
      return { getWest: () => x0 / 256 * 360 - 180, getEast: () => x1 / 256 * 360 - 180, getNorth: () => I.yToLat(y0), getSouth: () => I.yToLat(y1) };
    },
    sheets: [],
    getContainer() { const mm = this; return { getBoundingClientRect: () => ({ left: 10, top: 20 }), querySelectorAll: (sel) => { if (sel === '.ov-sheet') return mm.sheets; mm.lastSel = sel; return controls; } }; },
    attributionControl: { addAttribution: (t) => credits.push('+' + t.slice(0, 7)), removeAttribution: (t) => credits.push('-' + t.slice(0, 7)) } };
  return m;
}
function fakeL(map) {
  return { GridLayer: { extend(p) { function C(o) { this.options = o; this._tiles = {}; } C.prototype = Object.assign({ addTo(m) { m._add(this); return this; } }, p); return C; } } };
}
function storage(init) { const m = new Map(Object.entries(init || {})); return { m, getItem: (k) => (m.has(k) ? m.get(k) : null), setItem: (k, v) => m.set(k, String(v)) }; }

test('create(): its own panes (lines z 340, names z 620 above the station icons, no pointer events); both settings on by default; nothing fetched before the page is ready, below zoom 3, or with both off; the settings stored; credits only once the data has loaded', async () => {
  const map = fakeMap(6), f = fakeFetch(TIER0);
  let start = null;
  const s = storage();
  const pl = P.create(map, { base: BASE, L: fakeL(map), document: fakeDoc(), storage: s, fetch: f, whenReady: (go) => { start = go; } });
  assert.equal(map.panes.placesLinePane.style.zIndex, 340); assert.equal(map.panes.placesLinePane.style.pointerEvents, 'none');
  assert.equal(map.panes.placesLabelPane.style.zIndex, 620); assert.equal(map.panes.placesLabelPane.style.pointerEvents, 'none');
  assert.ok(I.LABEL_PANE_Z > 600 && I.LABEL_PANE_Z < 650, 'above the marker pane (600), below the tooltips (650)');
  assert.equal(map.panes.placesLabelPane.children[0], pl.labels); assert.equal(pl.labels.attrs['aria-hidden'], 'true');
  assert.equal(pl.on('borders'), true); assert.equal(pl.on('places'), true); assert.equal(pl.on('states'), false, 'no states setting of its own');
  assert.ok(map.hasLayer(pl.layer));
  assert.equal(f.asked.length, 0, 'nothing before the page is ready');
  assert.deepEqual(map.credits, [], 'no credit before the data has loaded (V7-6)');
  start(); await settle();
  assert.deepEqual(f.asked, [BASE + '/index.json', BASE + '/world-lines.bin', BASE + '/world-places.bin']);
  assert.deepEqual(map.credits, ['+Borders', '+Places:'], 'credited once loaded');
  pl.set('borders', false);
  assert.equal(s.m.get('allshore.borders.v1'), '0'); assert.equal(s.m.has('allshore.states.v1'), false);
  assert.ok(!map.hasLayer(pl.layer), 'Borders off: the line layer goes, City names alone draws no tile (G34 B-7)'); assert.deepEqual(map.credits.slice(2), ['-Borders'], 'the borders credit goes once');
  assert.equal(pl.labels.hidden, false, 'the names stay');
  pl.set('places', false);
  assert.ok(!map.hasLayer(pl.layer), 'both off: no layer'); assert.equal(s.m.get('allshore.places.v1'), '0'); assert.deepEqual(map.credits.slice(3), ['-Places:']);
  pl.set('borders', true); assert.ok(map.hasLayer(pl.layer)); assert.equal(s.m.get('allshore.borders.v1'), '1'); assert.deepEqual(map.credits.slice(4), ['+Borders'], 'loaded: credited at once');
  pl.set('states', true); assert.equal(s.m.has('allshore.states.v1'), false, 'not a setting any more');
  pl.set('nope', true); assert.equal(s.m.has('nope'), false);
  // a fresh page at zoom 1 with the saved settings: nothing with both off; borders alone from zoom 3; places from 2
  const map2 = fakeMap(1), f2 = fakeFetch(TIER0);
  const pl2 = P.create(map2, { base: BASE, L: fakeL(map2), document: fakeDoc(), storage: storage({ 'allshore.borders.v1': '0', 'allshore.places.v1': '0', 'allshore.states.v1': '1' }), fetch: f2, whenReady: (go) => go() });
  assert.equal(pl2.on('borders'), false); assert.equal(pl2.on('places'), false);
  await settle(); map2.zoom = 6; map2.fire('zoomend'); await settle(); assert.equal(f2.asked.length, 0, 'both off: nothing at any zoom (an old states key changes nothing)');
  assert.equal(map2.hasLayer(pl2.layer), false);
  const map2b = fakeMap(1), f2b = fakeFetch(TIER0);
  P.create(map2b, { base: BASE, L: fakeL(map2b), document: fakeDoc(), storage: storage({ 'allshore.places.v1': '0' }), fetch: f2b, whenReady: (go) => go() });
  map2b.zoom = 2; map2b.fire('zoomend'); await settle(); assert.equal(f2b.asked.length, 0, 'borders alone: not before zoom 3');
  map2b.zoom = 3; map2b.fire('zoomend'); await settle(); assert.deepEqual(f2b.asked, [BASE + '/index.json', BASE + '/world-lines.bin'], 'Borders alone: no places file (re-check R-2)');
  const map3 = fakeMap(1), f3 = fakeFetch(TIER0);
  P.create(map3, { base: BASE, L: fakeL(map3), document: fakeDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: f3, whenReady: (go) => go() });
  await settle(); assert.deepEqual(f3.asked, [BASE + '/index.json', BASE + '/world-places.bin'], 'names from zoom 1 (the country names start at world view: plan section 114), no lines file (re-check R-2)');
  // a storage that throws: on, and changes never throw
  const pl3 = P.create(fakeMap(6), { base: BASE, L: fakeL(fakeMap(6)), document: fakeDoc(), storage: { getItem() { throw new Error('x'); }, setItem() { throw new Error('x'); } }, whenReady: () => {} });
  assert.equal(pl3.on('borders'), true); pl3.set('borders', false); assert.equal(pl3.on('borders'), false);
  // without a base the rows still work, nothing loads, and nothing is credited (V7-6)
  const map4 = fakeMap(6), pl4 = P.create(map4, { L: fakeL(map4), document: fakeDoc(), whenReady: (go) => go() });
  assert.equal(pl4.store, null); assert.equal(pl4.wanted(), false); await settle(); assert.deepEqual(map4.credits, []);
  // a load that fails: nothing credited
  const map5 = fakeMap(6), f5 = fakeFetch({ 'index.json': 'down' });
  P.create(map5, { base: BASE, L: fakeL(map5), document: fakeDoc(), storage: storage(), fetch: f5, whenReady: (go) => go() });
  await settle(); assert.ok(f5.asked.length >= 1); assert.deepEqual(map5.credits, [], 'no data: no credit');
});

test('create(): tiles painted from the store: halo and core strokes for a tile with a border, a blank tile while loading, redrawn when the data lands', async () => {
  const map = fakeMap(4), f = fakeFetch({ ...TIER0, hold: true });
  const strokes = [];
  const mkCanvas = () => { const c = { width: 0, height: 0, style: {} }; c.getContext = () => ({ setTransform() {}, clearRect() { strokes.push('clear'); }, setLineDash() {}, beginPath() {}, moveTo() {}, lineTo() {}, stroke() { strokes.push('stroke'); }, measureText: (t) => ({ width: t.length * 6 }) }); return c; };
  const pl = P.create(map, { base: BASE, L: fakeL(map), document: fakeDoc(mkCanvas), storage: storage({ 'allshore.places.v1': '0' }), fetch: f, whenReady: (go) => go() });
  const t = tileOf(40, -115, 4), empty = tileOf(-40, 60, 4);                    // the tile holding the 40 N border; one in the Indian Ocean
  const el = pl.layer.createTile.call(pl.layer, t), el2 = pl.layer.createTile.call(pl.layer, empty);
  pl.layer._tiles.a = { el, coords: t }; pl.layer._tiles.b = { el: el2, coords: empty };
  assert.equal(el._plComplete, false, 'blank while loading'); assert.ok(!strokes.includes('stroke'));
  while (f.held.length) f.held.shift()(); await settle(); while (f.held.length) f.held.shift()(); await settle();
  assert.equal(pl.store.status, 'ok');
  assert.equal(strokes.filter((x) => x === 'stroke').length, 2, 'redrawn once the data landed: the halo and the core of the one border tile');
  assert.equal(el._plComplete, true); assert.equal(el2._plComplete, true);
  strokes.length = 0; map.zoom = 2; pl.set('borders', true);
  assert.equal(strokes.filter((x) => x === 'stroke').length, 2, 'a setting change repaints (the tiles keep their own zoom)');
});

// ---- the places (step 5) ----
test('the places decoder: a round trip of the builder\'s format (degrees, ranks, zooms, populations, flags, UTF-8 names)', () => {
  const ps = [{ lat: 35.687, lon: 139.75, rank: 0, mz10: 17, pop: 35676000, flags: 1, name: 'Tokyo' }, { lat: 21.5928, lon: -158.1034, rank: 5, mz10: 100, pop: 3970, flags: 2, name: 'Hale\u2018iwa' },
    { lat: 21.5028, lon: -158.0236, rank: 4, mz10: 90, pop: 17821, flags: 2, name: 'Wahiaw\u0101' }, { lat: 66.5, lon: 180, rank: 5, mz10: 100, pop: 1000, flags: 2, name: 'Edge' }];
  const d = I.decodePlaces(encodePlaces(ps));
  assert.equal(d.n, 4); assert.equal(d.cell, 10); assert.equal(d.q, 10000);
  ps.forEach((p, k) => {
    assert.ok(Math.abs(d.lat[k] - p.lat) < 1e-9 && Math.abs(d.lon[k] - (p.lon >= 180 ? -180 : p.lon)) < 1e-9, p.name);
    assert.equal(d.rank[k], p.rank); assert.equal(d.mz[k], p.mz10); assert.equal(d.pop[k], p.pop); assert.equal(d.flags[k], p.flags); assert.equal(d.name[k], p.name);
  });
  assert.equal(I.decodePlaces(encodePlaces([])).n, 0);
});

test('the places decoder refuses damaged or foreign files', () => {
  const good = encodePlaces([{ lat: 1, lon: 2, rank: 5, mz10: 100, pop: 1000, flags: 2, name: 'A' }, { lat: 3, lon: 4, rank: 5, mz10: 100, pop: 1000, flags: 2, name: 'B' }]);
  const bad = (mut) => { const b = good.slice(0); mut(new DataView(b), new Uint8Array(b)); return b; };
  assert.throws(() => I.decodePlaces(new ArrayBuffer(10)), /too short/);
  assert.throws(() => I.decodePlaces(bad((dv, u8) => { u8[0] = 88; })), /not a places file/);
  assert.throws(() => I.decodePlaces(bad((dv) => dv.setUint32(8, 77, true))), /bad header/);
  assert.throws(() => I.decodePlaces(bad((dv) => dv.setUint32(16, 9999, true))), /bad header/);
  assert.throws(() => I.decodePlaces(bad((dv) => dv.setUint32(12, 3, true))), /counts/);
  assert.throws(() => I.decodePlaces(bad((dv, u8) => { u8[u8.length - 2] = 0x20; })), /names/);       // "A B": one name for two places
  assert.throws(() => I.decodePlaces(bad((dv, u8) => { u8[u8.length - 1] = 0xff; })), /./);           // a bad UTF-8 byte: the strict decoder throws
  assert.throws(() => I.decodePlaces(encodePlaces([{ lat: 1, lon: 2, rank: 5, mz10: 100, pop: 1, flags: 2, name: '' }])), /bad place|names/);
  assert.throws(() => I.decodePlaces(encodePlaces([{ lat: 95, lon: 2, rank: 5, mz10: 100, pop: 1, flags: 2, name: 'X' }])), /bad place/);
  assert.throws(() => I.decodePlaces(encodePlaces([{ lat: 1, lon: 2, rank: 300, mz10: 100, pop: 1, flags: 2, name: 'X' }])), /bad place/);
  assert.throws(() => I.decodeLines(good), /not a lines file/); assert.throws(() => I.decodePlaces(encodeLines([[0, [[[D(1), D(2)], [D(1), D(2)], 0]]]])), /not a places file/);
});

test('the published world places (a Pacific crop) and the Oahu cell decode to what the builder\'s own decoder reads', () => {
  const expect = JSON.parse(fs.readFileSync(path.join(FIX, 'places_expect.json'), 'utf8'));
  for (const [file, key] of [['world-places-crop.bin', 'crop'], ['20_-160.p.bin', '20_-160']]) {
    const e = expect[key], d = I.decodePlaces(ab(fs.readFileSync(path.join(FIX, file))));
    assert.equal(d.n, e.count); assert.equal(d.q, e.q); assert.equal(d.cell, e.cell);
    e.places.forEach((p, k) => {
      assert.ok(Math.abs(d.lat[k] - p[0] / e.q) < 1e-9 && Math.abs(d.lon[k] - p[1] / e.q) < 1e-9, file + ' ' + p[6]);
      assert.deepEqual([d.rank[k], d.mz[k], d.pop[k], d.flags[k], d.name[k]], [p[2], p[3], p[4], p[5], p[6]], file + ' ' + p[6]);
    });
  }
  const crop = I.decodePlaces(ab(fs.readFileSync(path.join(FIX, 'world-places-crop.bin'))));
  const tokyo = crop.name.indexOf('Tokyo'), hnl = crop.name.indexOf('Honolulu');
  assert.ok(tokyo >= 0 && crop.rank[tokyo] === 0 && (crop.flags[tokyo] & I.FLAG_CAPITAL), 'Tokyo: a capital');
  assert.ok(hnl >= 0 && crop.rank[hnl] === 1 && crop.mz[hnl] === 40);
  const cell = I.decodePlaces(ab(fs.readFileSync(path.join(FIX, '20_-160.p.bin'))));
  assert.ok(cell.name.includes('Kailua') && cell.name.includes('Hale\u2018iwa') && cell.flags.every((f) => f & I.FLAG_GEONAMES), 'the Oahu cell: GeoNames towns');
  assert.ok(cell.mz.every((z) => z >= 80) && cell.name.indexOf('Honolulu') < 0, 'from zoom 8; Honolulu is in tier 0');
});

test('cellsForBox: a box across the date line names both edge columns; the rows by the latitudes', () => {
  assert.deepEqual(I.cellsForBox(170, 50, 190, 60, 10).sort(), ['50_-180', '50_170']);
  assert.deepEqual(I.cellsForBox(-158.5, 21.2, -157.5, 21.8, 10), ['20_-160']);
  assert.deepEqual(I.cellsForBox(-158.5, 19.5, -157.5, 21.8, 10).sort(), ['10_-160', '20_-160']);
  assert.deepEqual(I.cellsForBox(-200, 0, -190, 5, 10), ['0_160'], 'a west longitude beyond -180 wraps');
});

test('the candidates: a place shows from its own zoom, once per world copy inside the view and its margin, the largest first', () => {
  const crop = I.decodePlaces(ab(fs.readFileSync(path.join(FIX, 'world-places-crop.bin'))));
  assert.equal(I.placeShown(40, 39), false); assert.equal(I.placeShown(40, 40), true);
  const names = (c) => c.map((x) => x.name);
  const hawaii = I.candidatesFor([crop], 40, -162, 18, -154, 23, 0);
  assert.deepEqual(names(hawaii), ['Honolulu'], 'at zoom 4.0 only Honolulu (Hilo 5.1, Wahiawa 6.7)');
  assert.deepEqual(names(I.candidatesFor([crop], 67, -162, 18, -154, 23, 0)), ['Honolulu', 'Wahiawa', 'Hilo', 'Wailuku', 'Lihue', 'Kailua-Kona'], 'rank, then population');
  assert.deepEqual(names(I.candidatesFor([crop], 50, -162, 18, -154, 23, 0)), ['Honolulu'], 'Hilo at 5.1 not yet at 5.0');
  const pacific = I.candidatesFor([crop], 40, 130, 18, 210, 40, 0);                 // Japan to Hawaii, across the date line (unwrapped)
  const hnl = pacific.filter((x) => x.name === 'Honolulu'), tky = pacific.filter((x) => x.name === 'Tokyo');
  assert.equal(hnl.length, 1); assert.ok(Math.abs(hnl[0].lon - 202.142) < 1e-9, 'Honolulu in the eastern copy');
  assert.equal(tky.length, 1); assert.equal(pacific[0].name, 'Tokyo', 'the capital first');
  const twice = I.candidatesFor([crop], 40, -170, 18, 210, 23, 0);
  assert.deepEqual(twice.filter((x) => x.name === 'Honolulu').map((x) => x.lon).sort((a, b) => a - b), [-157.858, 202.142], 'a view wider than the world: both copies');
  assert.equal(I.candidatesFor([crop], 40, -157, 18, -154, 23, 0).length, 0, 'just east of Honolulu: none');
  assert.deepEqual(names(I.candidatesFor([crop], 40, -162, 18, -157.858, 23, 0)), ['Honolulu'], 'a place on the east edge counts');
  assert.equal(I.candidatesFor([crop], 40, -157, 18, -154, 23, 1).length, 1, '... until the margin reaches it');
  const two = I.candidatesFor([crop, crop], 40, -162, 18, -154, 23, 0);
  assert.equal(two.length, 2, 'every set counts (the same place twice from two sets would thin to one)');
});

test('the thinning: no two kept labels overlap, the larger place wins, blocked rects are kept clear, the cap holds, and the result is the same every time', () => {
  const it = (x, y, w, name) => ({ x, y, w, name });
  const items = [it(100, 100, 50, 'big'), it(110, 104, 30, 'under big'), it(300, 100, 20, 'free'), it(100, 130, 50, 'below big'), it(100, 118, 50, 'touching big')];
  const kept = I.thin(items, [], 10).map((i) => i.name);
  assert.deepEqual(kept, ['big', 'free', 'below big'], 'under and touching overlap (the gap counts)');
  const box = (i) => ({ left: i.x - i.w / 2 - I.LABEL_GAP, top: i.y - I.LABEL_H / 2 - I.LABEL_GAP, right: i.x + i.w / 2 + I.LABEL_GAP, bottom: i.y + I.LABEL_H / 2 + I.LABEL_GAP });
  // a crowd: brute-force check that nothing kept overlaps
  const crowd = []; let seed = 7;
  const rnd = () => { seed = (seed * 1103515245 + 12345) % 2147483648; return seed / 2147483648; };
  for (let i = 0; i < 600; i++) crowd.push(it(Math.floor(rnd() * 800), Math.floor(rnd() * 600), 20 + Math.floor(rnd() * 60), 'p' + i));
  const k = I.thin(crowd, [{ left: 0, top: 0, right: 200, bottom: 60 }], 120);
  assert.ok(k.length > 30 && k.length <= 120, String(k.length));
  for (let a = 0; a < k.length; a++) {
    const ra = box(k[a]);
    assert.ok(!(ra.left < 200 && ra.right > 0 && ra.top < 60 && ra.bottom > 0), 'clear of the blocked rect: ' + k[a].name);
    for (let b = a + 1; b < k.length; b++) { const rb = box(k[b]); assert.ok(!(ra.left < rb.right && ra.right > rb.left && ra.top < rb.bottom && ra.bottom > rb.top), k[a].name + ' vs ' + k[b].name); }
  }
  assert.deepEqual(I.thin(crowd, [{ left: 0, top: 0, right: 200, bottom: 60 }], 120).map((i) => i.name), k.map((i) => i.name), 'deterministic');
  assert.equal(I.thin(crowd, [], 10).length, 10, 'the cap');
  // every candidate that survives keeps its order: the first (largest) is always kept
  assert.equal(I.thin(crowd, [], 120)[0], crowd[0]);
});

test('the thinning with the map size: a name is centred on its place and kept only with its whole text on the map; a name that would run off an edge is dropped, never shifted (plan section 52; was V7-4)', () => {
  const it = (x, y, w, name) => ({ x, y, w, name }), size = { x: 800, y: 600 }, hh = I.LABEL_H / 2;
  const k = I.thin([it(100, 100, 40, 'inside'), it(790, 200, 40, 'right edge'), it(18, 300, 40, 'left edge'), it(400, 400, 900, 'too long'),
    it(400, 5, 40, 'top edge'), it(400, 597, 40, 'bottom edge'), it(805, 250, 20, 'off the right'), it(-2, 450, 30, 'off the left'),
    it(20, 500, 40, 'flush left'), it(780, 550, 40, 'flush right'), it(400, hh, 40, 'flush top'), it(400, 600 - hh, 40, 'flush bottom')], [], 120, size);
  assert.deepEqual(k.map((i) => i.name), ['inside', 'flush left', 'flush right', 'flush top', 'flush bottom']);
  assert.ok(k.every((i) => i.side === undefined), 'no side: the text is never moved off its place');
  assert.deepEqual(I.thin([it(19, 300, 40, 'one over left')], [], 120, size), [], 'one pixel over the left edge: dropped');
  assert.deepEqual(I.thin([it(781, 300, 40, 'one over right')], [], 120, size), [], 'one pixel over the right edge: dropped');
  // a centred box blocks a later name: a name whose box meets the first one's is thinned
  const two = I.thin([it(400, 300, 60, 'big'), it(440, 300, 20, 'small')], [], 120, size);
  assert.deepEqual(two.map((i) => i.name), ['big'], 'big spans 370..430; small at 430..450 meets it through the gap');
  assert.deepEqual(I.thin([it(400, 300, 60, 'big'), it(449, 300, 20, 'clear')], [], 120, size).map((i) => i.name), ['big', 'clear'], 'a full gap apart: both');
  // without a size (the old callers) no fit rule applies
  assert.deepEqual(I.thin([it(-50, -50, 10, 'off')], [], 120).map((i) => i.name), ['off']);
  // a crowd: every kept box on the map and clear of the others
  const crowd = []; let seed = 11;
  const rnd = () => { seed = (seed * 1103515245 + 12345) % 2147483648; return seed / 2147483648; };
  for (let i = 0; i < 600; i++) crowd.push(it(Math.floor(rnd() * 840) - 20, Math.floor(rnd() * 640) - 20, 20 + Math.floor(rnd() * 80), 'p' + i));
  const kept = I.thin(crowd, [], 120, size);
  const box = (i) => ({ left: i.x - i.w / 2, right: i.x + i.w / 2, top: i.y - hh, bottom: i.y + hh });
  assert.ok(kept.length > 30, String(kept.length));
  assert.ok(crowd.some((c) => box(c).left < 0 || box(c).right > 800) && kept.every((i) => box(i).left >= 0 && box(i).right <= 800), 'names over an edge were dropped');
  for (let a = 0; a < kept.length; a++) {
    const ra = box(kept[a]);
    assert.ok(ra.left >= 0 && ra.top >= 0 && ra.right <= 800 && ra.bottom <= 600, 'on the map: ' + kept[a].name + JSON.stringify(ra));
    for (let b = a + 1; b < kept.length; b++) {
      const rb = box(kept[b]), g = I.LABEL_GAP * 2;
      assert.ok(!(ra.left - g < rb.right && ra.right + g > rb.left && ra.top - g < rb.bottom && ra.bottom + g > rb.top), kept[a].name + ' vs ' + kept[b].name);
    }
  }
});

test('the store: tier-0 places at every zoom; from tile zoom 8 the view\'s .p cells (a cell with no places file is never asked); labels rebuilt when a cell lands', async () => {
  const f = fakeFetch({ ...TIER0, 'c/20_-160.p.bin': CELL_P });
  const st = new I.PlacesStore(BASE, f); await st.load();
  assert.deepEqual(st.placesFor(-160, 20, -150, 25, 6), { sets: [st.places0], complete: true });
  const first = st.placesFor(-158.5, 21, -157.5, 22, 8);
  assert.deepEqual(first, { sets: [st.places0], complete: false }, 'the cell is on its way');
  await settle();
  const second = st.placesFor(-158.5, 21, -157.5, 22, 8);
  assert.equal(second.complete, true); assert.equal(second.sets.length, 2); assert.equal(second.sets[1].n, 2);
  assert.ok(f.asked.some((u) => /c\/20_-160\.p\.bin$/.test(u)) && !f.asked.some((u) => /20_-160\.l\.bin/.test(u)), 'the places file, not the (absent) lines file');
  assert.deepEqual(st.placesFor(-121, 41, -119, 42, 8), { sets: [st.places0], complete: true }, '40_-120 has lines but no places file: nothing asked');
  assert.ok(!f.asked.some((u) => /40_-120\.p\.bin/.test(u)));
});

// the window the module is loaded into: a frame queue stands in for requestAnimationFrame
function loadWithFrames() { const q = []; const win = { requestAnimationFrame: (fn) => { q.push(fn); return q.length; } }; const M = load(win); return { M, flush: () => { while (q.length) q.shift()(); } }; }
const oahuDoc = () => fakeDoc(() => { const c = el('canvas'); c.getContext = () => ({ setTransform() {}, clearRect() {}, setLineDash() {}, beginPath() {}, moveTo() {}, lineTo() {}, stroke() {}, measureText: (t) => ({ width: t.length * 6 }) }); return c; });

test('create(): the labels: text spans at the layer points, the largest first, the capital in bold, hidden while zooming and rebuilt after a move; off = none; the pool is reused', async () => {
  const { M, flush } = loadWithFrames();
  const crop = fs.readFileSync(path.join(FIX, 'world-places-crop.bin'));
  const f = fakeFetch({ ...TIER0, 'world-places.bin': ab(crop) });
  const map = fakeMap(6, 21.3, -157.9), pl = M.create(map, { base: BASE, L: fakeL(map), document: oahuDoc(), storage: storage(), fetch: f, whenReady: (go) => go() });
  await settle(); flush();
  const shown = () => pl.labels.children.filter((s) => !s.hidden).map((s) => s.textContent);
  assert.deepEqual(shown(), ['Honolulu', 'Hilo'], 'zoom 6.0: Honolulu (4.0) and Hilo (5.1); Wahiawa waits for 6.7');
  const hnl = pl.labels.children[0], lp = map.latLngToLayerPoint([21.303, -157.858]);
  assert.equal(hnl.className, 'place-label'); assert.equal(hnl.style.left, Math.round(lp.x) + 'px'); assert.equal(hnl.style.top, Math.round(lp.y) + 'px');
  assert.equal(hnl.innerHTML, undefined, 'text only');
  map.zoom = 6.7; map.fire('zoomstart'); assert.equal(pl.labels.hidden, true);
  map.fire('zoomend'); flush(); assert.equal(pl.labels.hidden, false);
  assert.deepEqual(shown(), ['Honolulu', 'Hilo', 'Wailuku', 'Lihue', 'Kailua-Kona'], 'zoom 6.7: Wahiawa is shown by its zoom but its centred label meets Honolulu (thinned); Kailua-Kona, centred, clears Hilo');
  map.zoom = 6.69; map.fire('zoomend'); flush();
  assert.ok(!shown().includes('Lihue'), 'zoom 6.69 is zoom 66 (the floor): Lihue waits for 67');
  map.zoom = 6.7; map.fire('zoomend'); flush();
  assert.ok(shown().includes('Lihue'), '... and shows at 6.7');
  map.zoom = 7.4; map.fire('zoomend'); flush();
  const s74 = shown();
  assert.deepEqual(s74.slice(0, 3), ['Honolulu', 'Wahiawa', 'Hilo'], 'zoom 7.4: clear of each other; then Wailuku, Lihue, Kailua-Kona');
  assert.equal(pl.labels.children.length, s74.length, 'one span per shown label in the pool');
  map.center = { lat: 35.7, lon: 139.8 }; map.zoom = 6; map.fire('moveend'); flush();
  const sj = shown();
  assert.equal(sj[0], 'Tokyo', 'the capital first, then Kyoto, Nagano ...'); assert.equal(pl.labels.children[0].className, 'place-label place-capital');
  assert.ok(sj.length > 3 && sj.indexOf('Kyoto') > 0);
  assert.equal(pl.labels.children.length, Math.max(s74.length, sj.length), 'the pool: spans reused, grown only when a view needs more');
  map.center = { lat: 30, lon: -170 }; map.fire('moveend'); flush();
  assert.deepEqual(shown(), [], 'open ocean: every span of the pool hidden');
  assert.equal(pl.labels.children.length, Math.max(s74.length, sj.length), 'and kept');
  map.center = { lat: 35.7, lon: 139.8 }; map.fire('moveend'); flush();
  pl.set('places', false); assert.equal(pl.labels.hidden, true);
  pl.set('places', true); assert.equal(pl.labels.hidden, false); assert.deepEqual(shown(), sj);
  // a narrow map keeps at most 60, a wide one 120
  assert.equal(pl.labels.children.filter((s) => !s.hidden).length <= 120, true);
});

test('create(): a label never sits under a control (the station icons are no obstacle); a crowd thins to the larger places; a cell landing rebuilds the labels once', async () => {
  const { M, flush } = loadWithFrames();
  const crop = fs.readFileSync(path.join(FIX, 'world-places-crop.bin')), cell = fs.readFileSync(path.join(FIX, '20_-160.p.bin'));
  const idx = { ...INDEX, tier1: { ...INDEX.tier1, cells: { ...INDEX.tier1.cells, '20_-160': [0, cell.length] } } };
  const f = fakeFetch({ ...TIER0, hold: true, 'index.json': { json: idx }, 'world-places.bin': ab(crop), 'c/20_-160.p.bin': ab(cell) });
  const map = fakeMap(10, 21.33, -157.86), pl = M.create(map, { base: BASE, L: fakeL(map), document: oahuDoc(), storage: storage(), fetch: f, whenReady: (go) => go() });
  while (f.held.length) f.held.shift()(); await settle(); while (f.held.length) f.held.shift()(); await settle(); flush();
  const shown = () => pl.labels.children.filter((s) => !s.hidden).map((s) => s.textContent);
  assert.deepEqual(shown(), ['Honolulu', 'Wahiawa'], 'tier 0 alone until the cell lands');
  assert.ok(f.asked.some((u) => /20_-160\.p\.bin$/.test(u)), 'the cell asked for at zoom 10');
  while (f.held.length) f.held.shift()(); await settle(); flush();
  const after = shown();
  assert.ok(after.length > 5 && after[0] === 'Honolulu', 'the towns joined, Honolulu first: ' + after.length);
  assert.ok(after.includes('Pearl City') || after.includes('Kailua') || after.includes('Kaneohe'));
  // a control over Honolulu's label (client rects: the container sits at 10, 20): Honolulu goes, the rest stays
  const p = map.latLngToContainerPoint([21.303, -157.858]);
  const ctl = { hidden: false, getBoundingClientRect: () => ({ left: p.x - 40 + 10, top: p.y - 6 + 20, right: p.x + 80 + 10, bottom: p.y + 6 + 20 }) };
  map.controls.push(ctl);
  pl.update();
  assert.ok(!shown().includes('Honolulu') && shown().length > 3, 'blocked by the control');
  ctl.hidden = true; pl.update(); assert.ok(shown().includes('Honolulu'), 'a hidden control blocks nothing');
  map.controls.length = 0; pl.update(); assert.ok(shown().includes('Honolulu'));
  assert.equal(map.lastSel, I.BLOCKED_SELECTOR, 'the rects asked for: controls and their panels, the sheet, the gridline labels, the fan and labels of the map tools');
  ['.leaflet-control', '.settings-panel', '.ov-sheet', '.graticule-label', '.tools-fan', '.tools-label', '.tools-ring-label'].forEach((c) => assert.ok(I.BLOCKED_SELECTOR.split(', ').includes(c), c));
  assert.equal(I.FLOAT_SELECTOR, '.fwin', 'and the floating windows (G34 B-1)');
  assert.ok(!/marker/.test(I.BLOCKED_SELECTOR), 'never the station icons: the names are drawn above them');
});

test('create(): a name is centred on its place (no dot, no side class); one that would run off the right edge is left out; a control corner or the overlay sheet changing size lays the names out again (V7-1, section 52)', async () => {
  const ros = [], mos = [], q = [];
  const win = { requestAnimationFrame: (fn) => { q.push(fn); return q.length; },
    ResizeObserver: class { constructor(cb) { this.cb = cb; this.els = []; ros.push(this); } observe(e) { this.els.push(e); } unobserve(e) { this.els = this.els.filter((x) => x !== e); } },
    MutationObserver: class { constructor(cb) { this.cb = cb; mos.push(this); } observe(t, o) { this.target = t; this.opts = o; } } };
  const M = load(win), flush = () => { while (q.length) q.shift()(); };
  const crop = fs.readFileSync(path.join(FIX, 'world-places-crop.bin'));
  const f = fakeFetch({ ...TIER0, 'world-places.bin': ab(crop) });
  // Honolulu 60 px from the right edge at zoom 6 (45.5 px a degree): its 48-px name, centred, fits with 36 px to spare
  const map = fakeMap(6, 21.3, -157.858 - 340 / (256 * 64 / 360));
  const corners = { topleft: { c: 'tl' }, topright: { c: 'tr' }, bottomleft: { c: 'bl' }, bottomright: { c: 'br' } };
  map._controlCorners = corners;
  const pl = M.create(map, { base: BASE, L: fakeL(map), document: oahuDoc(), storage: storage(), fetch: f, whenReady: (go) => go() });
  await settle(); flush();
  const hnl = pl.labels.children.find((sp) => sp.textContent === 'Honolulu' && !sp.hidden);
  assert.ok(hnl, 'Honolulu shown'); assert.equal(hnl.className, 'place-label', 'no side class: the text is centred by the CSS');
  const lp = map.latLngToLayerPoint([21.303, -157.858]);
  assert.equal(hnl.style.left, Math.round(lp.x) + 'px', 'the span sits on the place; CSS centres its text there');
  // the observers: the four corners watched; a sheet added to the container is watched too; a size change re-lays
  assert.equal(ros.length, 1); assert.deepEqual(ros[0].els.map((e) => e.c), ['tl', 'tr', 'bl', 'br']);
  assert.equal(mos.length, 1, 'no floating window on this page: one observer'); assert.deepEqual(mos[0].opts, { childList: true, subtree: true });
  const sheet = { className: 'ov-sheet' }; map.sheets.push(sheet);
  mos[0].cb([{ addedNodes: [sheet], removedNodes: [] }]); assert.ok(ros[0].els.includes(sheet), 'the overlay sheet watched once it is there');
  mos[0].cb([{ addedNodes: [sheet], removedNodes: [] }]); assert.equal(ros[0].els.filter((e) => e === sheet).length, 1, 'once');
  flush();
  mos[0].cb([{ addedNodes: [{ className: 'leaflet-tile' }, { className: 'place-label' }], removedNodes: [] }]);
  assert.equal(q.length, 0, 'a tile or a name of its own coming lays nothing out');
  mos[0].cb([{ addedNodes: [], removedNodes: [sheet] }]);
  assert.ok(!ros[0].els.includes(sheet), 'a sheet that goes is let go (G34 F-A4)'); assert.equal(q.length, 1, 'and the names laid out again');
  flush();
  mos[0].cb([{ addedNodes: [{ className: 'leaflet-marker-icon tools-fan leaflet-zoom-animated' }], removedNodes: [] }]);
  assert.equal(q.length, 1, 'the fan of a map tool coming lays the names out again (G34 B-2)'); flush();
  mos[0].cb([{ addedNodes: [], removedNodes: [{ className: 'leaflet-tooltip tools-label' }] }]); assert.equal(q.length, 1, 'a tool label going too'); flush();
  const p = map.latLngToContainerPoint([21.303, -157.858]);
  map.controls.push({ hidden: false, getBoundingClientRect: () => ({ left: p.x - 80 + 10, top: p.y - 8 + 20, right: p.x + 10 + 10, bottom: p.y + 8 + 20 }) });
  assert.ok(!hnl.hidden, 'nothing re-laid yet');
  ros[0].cb([]); flush();
  assert.ok(!pl.labels.children.some((sp) => sp.textContent === 'Honolulu' && !sp.hidden), 'a panel grew over it: laid out again, Honolulu goes');
  // 20 px from the edge the centred 48-px name would run 4 px off the map: left out, never shifted
  const map2 = fakeMap(6, 21.3, -157.858 - 380 / (256 * 64 / 360)); map2._controlCorners = corners;
  const pl2 = M.create(map2, { base: BASE, L: fakeL(map2), document: oahuDoc(), storage: storage(), fetch: fakeFetch({ ...TIER0, 'world-places.bin': ab(crop) }), whenReady: (go) => go() });
  await settle(); flush();
  assert.ok(!pl2.labels.children.some((sp) => sp.textContent === 'Honolulu' && !sp.hidden), 'Honolulu over the right edge: left out');
  assert.ok(pl2.labels.children.every((sp) => sp.hidden || !/place-left/.test(sp.className)), 'no place-left class anywhere');
});

test('the places decoder refuses a longitude of exactly 180 (the builder stores it as -180)', () => {
  const vals = [zz(10000), zz(1800000), 5, 100, 1000, 2], body = [];
  vals.forEach((v) => body.push(...leb(v)));
  const names = Buffer.from('Edge', 'utf8');
  const buf = new ArrayBuffer(36 + body.length + names.length), dv = new DataView(buf), u8 = new Uint8Array(buf);
  u8.set([80, 76, 67, 49], 0); dv.setUint16(4, 10, true); dv.setUint32(8, 10000, true); dv.setUint32(12, 1, true); dv.setUint32(16, body.length, true);
  u8.set(body, 36); u8.set(names, 36 + body.length);
  assert.throws(() => I.decodePlaces(buf), /bad place/);
  const ok = buf.slice(0); const u = new Uint8Array(ok); const lo = leb(zz(-1800000)); u.set(lo, 36 + leb(zz(10000)).length);   // -180: fine (same varint length)
  assert.equal(I.decodePlaces(ok).lon[0], -180);
});

test('create(): a narrow map keeps at most 60 labels, a wide one 120', async () => {
  const many = [];
  for (let r = 0; r < 14; r++) for (let c = 0; c < 14; c++) many.push({ lat: 20 + r * 0.6, lon: -160 + c * 1.5, rank: 5, mz10: 0, pop: 1000 + r * 14 + c, flags: 0, name: 'p' + r + '_' + c });
  const grid = encodePlaces(many);
  for (const [sx, sy, cap] of [[500, 400, 60], [800, 600, 120]]) {
    const { M, flush } = loadWithFrames();
    const f = fakeFetch({ ...TIER0, 'world-places.bin': grid });
    const map = fakeMap(6, 24, -150, sx, sy), pl = M.create(map, { base: BASE, L: fakeL(map), document: oahuDoc(), storage: storage(), fetch: f, whenReady: (go) => go() });
    await settle(); flush();
    const n = pl.labels.children.filter((s) => !s.hidden).length;
    assert.ok(n === cap, sx + ' px wide: ' + n + ' labels (cap ' + cap + ')');
  }
});

// ---- G34 fix round ----
test('G34 F-A1: a header that claims more than the stream holds is refused before anything is sized by it', () => {
  const buf = new ArrayBuffer(60), dv = new DataView(buf), u8 = new Uint8Array(buf);
  u8.set([76, 78, 83, 49], 0); dv.setUint16(4, 10, true); dv.setUint16(6, 1, true); dv.setUint32(8, 10000, true);
  dv.setUint32(12, 5e6, true); dv.setUint32(16, 5e6, true); dv.setUint32(20, 5e6, true);
  assert.throws(() => I.decodeLines(buf), /counts do not match the stream/, 'the count check comes first (not "stream shorter than its counts" after sizing 277 MB)');
});

test('G34 B-5: the tier-0 lines and places are two units: one failing keeps the other; the failed one is asked again after its cooldown, not the index', async () => {
  const answers = { ...TIER0, 'world-places.bin': 'down' }, f = fakeFetch(answers);
  const st = new I.PlacesStore(BASE, f);
  assert.equal(await st.load(), st, 'the lines usable');
  assert.equal(st.ok('l'), true); assert.equal(st.ok('p'), false); assert.equal(st.unit.p.status, 'failed');
  assert.deepEqual(st.placesFor(-160, 20, -150, 25, 6), { sets: [], complete: false });
  assert.deepEqual(st.linesFor({ z: 4, x: 2, y: 5 }), { sets: [st.lines0], complete: true });
  const n = f.asked.length;
  assert.equal(await st.load(), st); assert.equal(f.asked.length, n, 'inside the cooldown: nothing asked');
  answers['world-places.bin'] = PLACES0; st.unit.p.failedAt -= I.RETRY_MS + 1;
  assert.equal(await st.load(), st); assert.equal(st.ok('p'), true);
  assert.deepEqual(f.asked.slice(n), [BASE + '/world-places.bin'], 'only the failed file again, not the index');
  const g = fakeFetch({ ...TIER0, 'world-lines.bin': 'down' }), s2 = new I.PlacesStore(BASE, g);
  assert.equal(await s2.load(), s2); assert.equal(s2.ok('l'), false); assert.equal(s2.ok('p'), true, 'the reverse');
  const h = fakeFetch({ 'index.json': { json: INDEX } }), s3 = new I.PlacesStore(BASE, h);
  assert.equal(await s3.load(), null, 'neither kind: null'); assert.equal(s3.status, 'ok', 'the index kept');
  // on the page: the borders credited, no names and no places credit
  const map = fakeMap(6), pl = P.create(map, { base: BASE, L: fakeL(map), document: fakeDoc(), storage: storage(), fetch: fakeFetch({ ...TIER0, 'world-places.bin': 'down' }), whenReady: (go) => go() });
  await settle(); pl.update();
  assert.deepEqual(map.credits, ['+Borders'], 'only the kind that loaded is credited'); assert.equal(pl.labels.hidden, true);
  const map2 = fakeMap(6);
  P.create(map2, { base: BASE, L: fakeL(map2), document: fakeDoc(), storage: storage(), fetch: fakeFetch({ ...TIER0, 'world-lines.bin': 'down' }), whenReady: (go) => go() });
  await settle(); assert.deepEqual(map2.credits, ['+Places:'], 'and the reverse');
  // a move begins a new view (the cells it uses are kept while it lasts)
  const v = pl.store.view; map.fire('movestart'); assert.equal(pl.store.view, v + 1); map.fire('zoomstart'); assert.equal(pl.store.view, v + 2);
});

test('G34 F-A2: a file of another length than the index gives is refused (a tier-0 file: its unit fails; a cell: for good)', async () => {
  const idx = { ...INDEX, tier0: { lines: { file: 'world-lines.bin', bytes: LINES0.byteLength + 1 }, places: { file: 'world-places.bin', bytes: PLACES0.byteLength } },
    tier1: { ...INDEX.tier1, cells: { '40_-120': [CELL_A.byteLength - 1, 0] } } };
  const f = fakeFetch({ ...TIER0, 'index.json': { json: idx }, 'c/40_-120.l.bin': CELL_A });
  const st = new I.PlacesStore(BASE, f);
  assert.equal(await st.load(), st); assert.equal(st.ok('l'), false, 'the lines cut or grown: refused'); assert.equal(st.ok('p'), true, 'the places of the right length');
  const idx2 = { ...idx, tier0: { ...idx.tier0, lines: { file: 'world-lines.bin', bytes: LINES0.byteLength } } };
  const s2 = new I.PlacesStore(BASE, fakeFetch({ ...TIER0, 'index.json': { json: idx2 }, 'c/40_-120.l.bin': CELL_A }));
  await s2.load(); s2.request(['40_-120.l']); await settle();
  assert.equal(s2.failed['40_-120.l'], true, 'a cell of another length: final'); assert.equal(s2.cells.size, 0);
  assert.equal(I.expectOf(10), 10); assert.equal(I.expectOf(0), 0); assert.equal(I.expectOf(1.5), 0); assert.equal(I.expectOf('10'), 0); assert.equal(I.expectOf(undefined), 0);
});

test('G34 B-6: afterWait starts once the overlay promise settles, at once without one, and after WAIT_MAX_MS at the latest; create() waits for it after the page load', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let n = 0;
  I.afterWait(null, () => n++); I.afterWait(() => null, () => n++); I.afterWait(() => { throw new Error('x'); }, () => n++);
  assert.equal(n, 3, 'nothing to wait for: at once');
  let res; const p = new Promise((r) => { res = r; });
  I.afterWait(() => p, () => n++); assert.equal(n, 3); res(); await settle(); assert.equal(n, 4, 'when it settles');
  t.mock.timers.tick(I.WAIT_MAX_MS); assert.equal(n, 4, 'once');
  I.afterWait(() => new Promise(() => {}), () => n++); t.mock.timers.tick(I.WAIT_MAX_MS - 1); assert.equal(n, 4); t.mock.timers.tick(1); assert.equal(n, 5, 'the cap');
  I.afterWait(() => Promise.reject(new Error('no')), () => n++); await settle(); assert.equal(n, 6, 'a failure starts it too');
  assert.equal(I.WAIT_MAX_MS, 120000);
  const map = fakeMap(6), f = fakeFetch(TIER0); let go; const wait = new Promise((r) => { go = r; });
  P.create(map, { base: BASE, L: fakeL(map), document: { ...fakeDoc(), readyState: 'complete' }, storage: storage(), fetch: f, waitFor: () => wait });
  t.mock.timers.tick(1500); await settle();
  assert.equal(f.asked.length, 0, 'the load + 1.5 s passed: still waiting for the overlay');
  go(); await settle(); assert.deepEqual(f.asked.slice(0, 1), [BASE + '/index.json'], 'then the downloads');
});

test('G34 B-6 / F-A6: the tier-0 stall timer is re-armed by every chunk (a slow but moving link loads), a download with no byte for STALL_MS is given up; every request asks for a low priority', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const inits = [], pending = [];
  function streamFetch() {
    return (url, init) => {
      inits.push(init);
      const name = url.split('/static/places/v1/')[1], a = TIER0[name];
      if (a.json) return Promise.resolve({ ok: true, status: 200, headers: { get: () => '100' }, json: () => Promise.resolve(a.json) });
      const u8 = new Uint8Array(a), half = u8.length >> 1, parts = [u8.subarray(0, half), u8.subarray(half)];
      let i = 0;
      const reader = { read: () => new Promise((res, rej) => {
        pending.push(() => res(i < parts.length ? { done: false, value: parts[i++] } : { done: true }));
        init.signal.addEventListener('abort', () => rej(new Error('aborted')), { once: true });
      }), cancel() {} };
      return Promise.resolve({ ok: true, status: 200, headers: { get: () => String(u8.length) }, body: { getReader: () => reader } });
    };
  }
  const step = async () => { const now = pending.splice(0); now.forEach((fn) => fn()); await settle(); };
  const st = new I.PlacesStore(BASE, streamFetch()), loading = st.load();
  await settle();
  for (let k = 0; k < 3; k++) { t.mock.timers.tick(I.STALL_MS - 1000); await step(); }     // 42 s in all, a byte every 14 s
  assert.equal(await loading, st, 'loaded'); assert.equal(st.ok('l') && st.ok('p'), true);
  assert.ok(inits.every((o) => o.priority === 'low' && o.mode === 'cors'), 'low priority');
  pending.length = 0;
  const s2 = new I.PlacesStore(BASE, streamFetch()), l2 = s2.load();
  await settle(); await step();                                  // the first chunks, then nothing
  t.mock.timers.tick(I.STALL_MS); await settle();
  assert.equal(await l2, null, 'no byte for 15 s: given up'); assert.equal(s2.unit.l.status, 'failed'); assert.equal(s2.unit.p.status, 'failed');
});

test('G34 B-4: the cells are kept by their decoded size; a cell the current view uses is never evicted; the measured widths are bounded', async () => {
  const st = new I.PlacesStore(BASE, fakeFetch(TIER0));
  st.view = 3;
  for (let i = 0; i < 10; i++) { st.cells.set('c' + i, { bytes: 1 << 20, used: i < 8 ? 2 : 3 }); st.bytes += 1 << 20; }
  st._trim();
  assert.ok(st.bytes <= I.MAX_CELL_BYTES_KEPT); assert.ok(!st.cells.has('c0') && st.cells.has('c4') && st.cells.has('c9'), 'the oldest first');
  st.view = 4; for (const [, c] of st.cells) c.used = 4;
  for (let i = 10; i < 14; i++) { st.cells.set('c' + i, { bytes: 1 << 20, used: 4 }); st.bytes += 1 << 20; }
  st._trim();
  assert.equal(st.cells.size, 10, 'all in the current view: none evicted (over the cap for that view)');
  st.newView(); assert.equal(st.view, 5);
  const lines = I.decodeLines(CELL_A), places = I.decodePlaces(PLACES0);
  assert.equal(I.decodedBytes(lines), lines.box.byteLength + lines.xy.byteLength + lines.lineStart.byteLength + lines.vertStart.byteLength + lines.mz.byteLength + lines.kind.byteLength);
  assert.ok(I.decodedBytes(places) > places.name.reduce((a, s) => a + 2 * s.length, 0), 'names counted');
  // a landing cell carries its decoded size and the view it came for; a touch moves it to the view in use
  const idx = { ...INDEX, tier1: { ...INDEX.tier1, cells: { '40_-120': [CELL_A.byteLength, 0] } } };
  const s2 = new I.PlacesStore(BASE, fakeFetch({ ...TIER0, 'index.json': { json: idx }, 'c/40_-120.l.bin': CELL_A }));
  await s2.load(); s2.view = 7; s2.request(['40_-120.l']); await settle();
  const c = s2.cells.get('40_-120.l');
  assert.equal(c.bytes, I.decodedBytes(c.data)); assert.equal(c.used, 7);
  s2.view = 9; s2.linesFor(tileOf(42, -119, 8)); assert.equal(c.used, 9);
  assert.ok(I.WIDTH_CACHE_MAX >= 1000);
  const map = fakeMap(6), pl = P.create(map, { base: BASE, L: fakeL(map), document: oahuDoc(), storage: storage(), fetch: fakeFetch(TIER0), whenReady: () => {} });
  for (let i = 0; i < I.WIDTH_CACHE_MAX + 10; i++) pl.textWidth('n' + i, false);
  assert.equal(pl.textWidth('abc', false), 18, 'still measured after the cache started again');
});

test('G34 B-7 / F-A5 / M25 / M40: a tile without a line keeps a 1x1 canvas, one with a line is grown; a line within 3 px of the tile is drawn (its halo bleeds in); both kinds off stops the downloads', async () => {
  // a second line 2 px above the top edge of tile row 24 at zoom 6 (beside the 40 N line)
  const yNear = I.yToLat((24 * 256 - 2) / 64);
  const lines = encodeLines([[0, [[[D(-120), D(-110)], [D(40), D(40)], 0]]], [0, [[[D(-120), D(-110)], [D(yNear), D(yNear)], 0]]]]);
  const map = fakeMap(4), f = fakeFetch({ ...TIER0, 'world-lines.bin': lines }), strokes = [];
  const mkCanvas = () => { const c = { width: 0, height: 0, style: {} }; c.getContext = () => ({ setTransform() {}, clearRect() {}, setLineDash() {}, beginPath() {}, moveTo() {}, lineTo() {}, stroke() { strokes.push(c); }, measureText: (s) => ({ width: s.length * 6 }) }); return c; };
  const pl = P.create(map, { base: BASE, L: fakeL(map), document: fakeDoc(mkCanvas), storage: storage({ 'allshore.places.v1': '0' }), fetch: f, whenReady: (go) => go() });
  await settle();
  const border = pl.layer.createTile.call(pl.layer, tileOf(40, -115, 4)), sea = pl.layer.createTile.call(pl.layer, tileOf(-40, 60, 4));
  assert.equal(border.width, 256, 'a tile with a line: full size'); assert.equal(sea.width, 1, 'a tile with none: 1x1');
  assert.equal(border.style.width, '256px'); assert.equal(sea.style.width, '256px');
  // the tile just south of that line at zoom 6: the line lies under 3 px above its top edge
  const below = { z: 6, x: tileOf(yNear, -115, 6).x, y: 24 };
  const yLine = I.latToY(yNear) * 64, top = below.y * 256;
  assert.ok(top - yLine > 0 && top - yLine < 3, 'the line is ' + (top - yLine).toFixed(2) + ' px outside the tile');
  map.zoom = 6; strokes.length = 0;
  const edge = pl.layer.createTile.call(pl.layer, below);
  assert.ok(strokes.includes(edge), 'drawn: the 3-px margin at the call site'); assert.equal(edge.width, 256);
  // both off: queued and running cell downloads stop (M25)
  pl.store.queue.push('x.l'); let aborted = 0; pl.store.inflight['y.l'] = { abort: () => aborted++ };
  pl.set('borders', false);
  assert.equal(pl.store.queue.length, 0); assert.equal(aborted, 1); assert.deepEqual(pl.store.inflight, {}, 'City names was off already: both off now');
});

test('G34 B-8: the names are measured in the font they are drawn in (a hidden probe of each kind)', async () => {
  const fonts = [];
  const doc = {
    defaultView: { getComputedStyle: (e) => ({ fontSize: '14px', fontFamily: 'system-ui, sans-serif', fontWeight: /capital/.test(e.className) ? '700' : '600', fontStyle: 'normal', lineHeight: '14px' }) },
    createElement: (tag) => {
      const e = el(tag);
      e.removeChild = function (c) { this.children = this.children.filter((x) => x !== c); };
      if (tag === 'canvas') e.getContext = () => ({ set font(v) { this._f = v; }, get font() { return this._f; }, measureText(s) { fonts.push(this._f); return { width: s.length * 8 }; } });
      return e;
    }
  };
  const map = fakeMap(6, 21.3, -157.9), pl = P.create(map, { base: BASE, L: fakeL(map), document: doc, storage: storage(), fetch: fakeFetch(TIER0), whenReady: (go) => go() });
  await settle(); pl.update();
  assert.equal(pl.labels.children.filter((c) => c.style.visibility === 'hidden').length, 0, 'the probes removed');
  fonts.length = 0; pl.textWidth('Zzzq', false); pl.textWidth('Zzzr', true);
  assert.deepEqual(fonts, ['600 14px system-ui, sans-serif', '700 14px system-ui, sans-serif'], 'the drawn font, not the 11-px constant');
  // without getComputedStyle: the constants
  const map2 = fakeMap(6), fonts2 = [];
  const doc2 = { createElement: (tag) => { const e = el(tag); if (tag === 'canvas') e.getContext = () => ({ set font(v) { this._f = v; }, measureText(s) { fonts2.push(this._f); return { width: 1 }; } }); return e; } };
  const pl2 = P.create(map2, { base: BASE, L: fakeL(map2), document: doc2, storage: storage(), fetch: fakeFetch(TIER0), whenReady: (go) => go() });
  await settle(); pl2.update(); pl2.textWidth('Hilo', false);
  assert.deepEqual(fonts2, [I.LABEL_FONT]);
  // the label height follows the font: two names 24 px apart fit at the 14-px default, not at a 20-px line
  const items = () => [{ x: 100, y: 100, w: 30 }, { x: 100, y: 124, w: 30 }];
  assert.equal(I.thin(items(), [], 10, { x: 800, y: 600 }).length, 2);
  assert.equal(I.thin(items(), [], 10, { x: 800, y: 600 }, 20).length, 1);
});

test('G34 B-1: the floating windows (outside the map container) are obstacles while shown; a window opening, closing or moving lays the names out again', async () => {
  const ros = [], mos = [], q = [];
  const win = { requestAnimationFrame: (fn) => { q.push(fn); return q.length; },
    ResizeObserver: class { constructor(cb) { this.cb = cb; this.els = []; ros.push(this); } observe(e) { this.els.push(e); } unobserve() {} },
    MutationObserver: class { constructor(cb) { this.cb = cb; this.t = []; mos.push(this); } observe(tg, o) { this.t.push([tg, o]); } } };
  const M = load(win), flush = () => { while (q.length) q.shift()(); };
  const crop = fs.readFileSync(path.join(FIX, 'world-places-crop.bin'));
  const map = fakeMap(6, 21.3, -157.9);
  const p = map.latLngToContainerPoint([21.303, -157.858]);
  const fwin = { className: 'fwin forecast-win fw-min', hidden: false, getBoundingClientRect: () => ({ left: p.x - 20 + 10, top: p.y - 10 + 20, right: p.x + 120 + 10, bottom: p.y + 10 + 20 }) };
  const shut = { className: 'fwin live-win', hidden: true, getBoundingClientRect: () => ({ left: 0, top: 0, right: 2000, bottom: 2000 }) };
  const doc = { ...oahuDoc(), querySelectorAll: (sel) => (sel === '.fwin' ? [fwin, shut] : []) };
  const pl = M.create(map, { base: BASE, L: fakeL(map), document: doc, storage: storage(), fetch: fakeFetch({ ...TIER0, 'world-places.bin': ab(crop) }), whenReady: (go) => go() });
  await settle(); flush();
  const shown = () => pl.labels.children.filter((s) => !s.hidden).map((s) => s.textContent);
  assert.ok(!shown().includes('Honolulu') && shown().includes('Hilo'), 'under the forecast bar: Honolulu goes (a hidden window blocks nothing)');
  assert.ok(ros[0].els.includes(fwin) && ros[0].els.includes(shut), 'the windows watched for size');
  const attrMo = mos.find((m) => m.t.some(([tg]) => tg === fwin));
  assert.ok(attrMo, 'and for their class / style / hidden'); assert.deepEqual(attrMo.t[0][1], { attributes: true, attributeFilter: ['class', 'style', 'hidden'] });
  fwin.hidden = true; attrMo.cb([]); assert.equal(q.length, 1, 'a window closing lays the names out again'); flush();
  assert.ok(shown().includes('Honolulu'));
});

// ---- G34 re-check (fix round 2) ----
test('re-check R-2: only the files of the kinds that are on are loaded; each kind is drawn and credited as its file lands, in either order; a kind turned on later loads its file', async () => {
  const crop = fs.readFileSync(path.join(FIX, 'world-places-crop.bin'));
  const answers = { ...TIER0, 'world-places.bin': ab(crop) };
  // City names alone: the lines file is never asked for (re-check R-2: it held the names on a slow link)
  const map = fakeMap(6, 21.3, -157.9), f = fakeFetch(answers);
  const pl = P.create(map, { base: BASE, L: fakeL(map), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: f, whenReady: (go) => go() });
  await settle();
  assert.deepEqual(f.asked, [BASE + '/index.json', BASE + '/world-places.bin'], 'no lines with Borders off');
  assert.deepEqual(map.credits, ['+Places:']); assert.equal(pl.labels.hidden, false);
  pl.set('borders', true); await settle();
  assert.deepEqual(f.asked.slice(2), [BASE + '/world-lines.bin'], 'Borders turned on: its file, not the index again');
  assert.deepEqual(map.credits.slice(1), ['+Borders']);
  // both on, the places file first: the names and their credit at once, the lines still loading
  const strokes = [];
  const mk = () => { const c = { width: 0, height: 0, style: {} }; c.getContext = () => ({ setTransform() {}, clearRect() {}, setLineDash() {}, beginPath() {}, moveTo() {}, lineTo() {}, stroke() { strokes.push(1); }, measureText: (t) => ({ width: t.length * 6 }) }); return c; };
  const order = async (first) => {
    const m = fakeMap(4, 30, -130), g = fakeFetch({ ...answers, hold: true });
    const p = P.create(m, { base: BASE, L: fakeL(m), document: fakeDoc(mk), storage: storage(), fetch: g, whenReady: (go) => go() });
    const t = tileOf(40, -115, 4), tile = p.layer.createTile.call(p.layer, t); p.layer._tiles.a = { el: tile, coords: t };
    g.held.shift()(); await settle();                                   // the index
    assert.deepEqual(g.asked.slice(1), [BASE + '/world-lines.bin', BASE + '/world-places.bin']);
    strokes.length = 0;
    const lines = g.held[0], places = g.held[1];
    return { m, p, tile, lines, places };
  };
  let o = await order();
  o.places(); await settle();
  assert.equal(o.p.store.ok('p'), true); assert.equal(o.p.store.ok('l'), false);
  assert.deepEqual(o.m.credits, ['+Places:'], 'credited as it lands'); assert.equal(o.p.labels.hidden, false, 'the names shown although the lines are still on their way');
  assert.equal(strokes.length, 0, 'no line yet');
  o.lines(); await settle();
  assert.deepEqual(o.m.credits, ['+Places:', '+Borders']); assert.equal(strokes.length, 2, 'the border tile drawn once (halo + core)');
  // the lines file first: the borders and their credit at once, no names yet; then the names
  o = await order();
  o.p.update();                                                        // a layout while the places are not usable yet
  o.lines(); await settle();
  assert.deepEqual(o.m.credits, ['+Borders']); assert.equal(strokes.length, 2); assert.equal(o.p.labels.hidden, true);
  o.places(); await settle();
  assert.deepEqual(o.m.credits, ['+Borders', '+Places:']); assert.equal(o.p.labels.hidden, false, 'laid out when its file lands (the earlier layout found nothing to show)');
});

test('re-check R-33 / R-2: a failed tier-0 file is asked again on a later view change once its cooldown has passed (the other kind loaded); nothing inside the cooldown', async () => {
  const answers = { ...TIER0, 'world-places.bin': 'down' }, map = fakeMap(6), f = fakeFetch(answers);
  const pl = P.create(map, { base: BASE, L: fakeL(map), document: oahuDoc(), storage: storage(), fetch: f, whenReady: (go) => go() });
  await settle();
  assert.equal(pl.store.ok('l'), true); assert.equal(pl.store.ok('p'), false);
  const n = f.asked.length;
  map.fire('zoomend'); await settle(); assert.equal(f.asked.length, n, 'inside the cooldown: nothing');
  answers['world-places.bin'] = PLACES0; pl.store.unit.p.failedAt -= I.RETRY_MS + 1;
  map.fire('zoomend'); await settle();
  assert.deepEqual(f.asked.slice(n), [BASE + '/world-places.bin'], 'the failed file again, alone');
  assert.equal(pl.store.ok('p'), true); assert.deepEqual(map.credits, ['+Borders', '+Places:']);
});

test('re-check R-5: a file whose names are not UTF-8 is refused as damaged (a cell: final, never asked again)', async () => {
  const bad = new Uint8Array(CELL_P.slice(0)); bad[bad.length - 2] = 0xff;
  assert.throws(() => I.decodePlaces(bad.buffer), /places-v1: names are not UTF-8/);
  const idx = { ...INDEX, tier1: { ...INDEX.tier1, cells: { '20_-160': [0, bad.byteLength] } } };
  const f = fakeFetch({ ...TIER0, 'index.json': { json: idx }, 'c/20_-160.p.bin': bad.buffer });
  const st = new I.PlacesStore(BASE, f);
  await st.load(); st.request(['20_-160.p']); await settle();
  assert.equal(st.failed['20_-160.p'], true, 'final');
  st.request(['20_-160.p']); await settle();
  assert.equal(f.asked.filter((u) => u.endsWith('20_-160.p.bin')).length, 1, 'never asked again');
});

test('re-check R-19 / R-20 / R-21: the font is read again after a map resize; the label height follows the probe\'s line height; a new font drops the measured widths', async () => {
  let size = '14px', lh = '20px';
  const fonts = [];
  const doc = {
    defaultView: { getComputedStyle: () => ({ fontSize: size, fontFamily: 'system-ui', fontWeight: '600', fontStyle: 'normal', lineHeight: lh }) },
    createElement: (tag) => {
      const e = el(tag);
      e.removeChild = function (c) { this.children = this.children.filter((x) => x !== c); };
      if (tag === 'canvas') e.getContext = () => ({ set font(v) { this._f = v; }, get font() { return this._f; }, measureText(s) { fonts.push(this._f); return { width: s.length * 8 }; } });
      return e;
    }
  };
  const map = fakeMap(6, 21.3, -157.9), pl = P.create(map, { base: BASE, L: fakeL(map), document: doc, storage: storage(), fetch: fakeFetch(TIER0), whenReady: (go) => go() });
  await settle(); pl.update();
  assert.equal(pl.fontUsed().h, 20, 'the probe\'s line height (R-20)');
  pl.textWidth('Hilo', false); fonts.length = 0; pl.textWidth('Hilo', false); assert.deepEqual(fonts, [], 'measured once');
  size = '18px'; lh = 'normal';
  pl.update(); pl.textWidth('Hilo', false); assert.deepEqual(fonts, [], 'no new probe without a resize');
  map.fire('resize'); pl.update();
  assert.equal(pl.fontUsed().n, '600 18px system-ui', 'read again after a resize (R-19)'); assert.equal(pl.fontUsed().h, 22, 'no line height given: 1.2 x the size');
  pl.textWidth('Hilo', false);
  assert.ok(fonts.length >= 1 && fonts.every((x) => x === '600 18px system-ui'), 'the old widths dropped: the names measured again, in the new font (R-21): ' + JSON.stringify(fonts));
});

test('re-check R-27: the gear and tools panels inside the map are watched (their opening and closing lay the names out again)', async () => {
  const ros = [], mos = [];
  const win = { requestAnimationFrame: (fn) => { fn(); return 1; },
    ResizeObserver: class { constructor(cb) { this.cb = cb; this.els = []; ros.push(this); } observe(e) { this.els.push(e); } unobserve() {} },
    MutationObserver: class { constructor(cb) { this.cb = cb; this.t = []; mos.push(this); } observe(tg, o) { this.t.push([tg, o]); } } };
  const M = load(win), map = fakeMap(6, 21.3, -157.9);
  const panel = { className: 'settings-panel', hidden: true, getBoundingClientRect: () => ({ left: 0, top: 0, right: 0, bottom: 0 }) };
  map.controls.push(panel);
  M.create(map, { base: BASE, L: fakeL(map), document: { ...oahuDoc(), querySelectorAll: () => [] }, storage: storage(), fetch: fakeFetch(TIER0), whenReady: () => {} });
  assert.ok(ros[0].els.includes(panel), 'watched for size');
  assert.ok(mos.some((m) => m.t.some(([tg, o]) => tg === panel && o.attributes)), 'and for class / style / hidden');
});

test('re-check R-12: a cell download that keeps receiving bytes is never cut by the stall timer; one with no byte for STALL_MS is', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const idx = { ...INDEX, tier1: { ...INDEX.tier1, cells: { '20_-160': [0, CELL_P.byteLength] } } };
  const pending = [];
  const cellFetch = (url, init) => {
    const name = url.split('/static/places/v1/')[1];
    if (name === 'index.json') return Promise.resolve({ ok: true, status: 200, headers: { get: () => '100' }, json: () => Promise.resolve(idx) });
    if (name !== 'c/20_-160.p.bin') { const a = TIER0[name]; return Promise.resolve({ ok: true, status: 200, headers: { get: () => String(a.byteLength) }, arrayBuffer: () => Promise.resolve(a) }); }
    const u8 = new Uint8Array(CELL_P), parts = [u8.subarray(0, 10), u8.subarray(10, 20), u8.subarray(20)];
    let i = 0;
    const reader = { read: () => new Promise((res, rej) => {
      pending.push(() => res(i < parts.length ? { done: false, value: parts[i++] } : { done: true }));
      init.signal.addEventListener('abort', () => rej(new Error('aborted')), { once: true });
    }), cancel() {} };
    return Promise.resolve({ ok: true, status: 200, headers: { get: () => String(u8.length) }, body: { getReader: () => reader } });
  };
  const st = new I.PlacesStore(BASE, cellFetch);
  await st.load(); st.request(['20_-160.p']); await settle();
  for (let k = 0; k < 4; k++) { t.mock.timers.tick(I.STALL_MS - 1000); pending.splice(0).forEach((fn) => fn()); await settle(); }   // 56 s in all
  assert.ok(st.cells.has('20_-160.p'), 'landed: each chunk re-arms the timer');
  const s2 = new I.PlacesStore(BASE, cellFetch);
  await s2.load(); s2.request(['20_-160.p']); await settle();
  pending.splice(0).forEach((fn) => fn()); await settle();
  t.mock.timers.tick(I.STALL_MS); await settle();
  assert.equal(s2.cells.has('20_-160.p'), false); assert.ok(s2.failed['20_-160.p'], 'given up after STALL_MS with no byte');
});

test('re-check R-7 / R-8 / R-43: a streamed file over its cap is refused and its reader cancelled; the stall limit is 15 s', async () => {
  let cancelled = 0, i = 0;
  const reader = { read: () => Promise.resolve(i++ < 3 ? { done: false, value: new Uint8Array(6) } : { done: true }), cancel: () => { cancelled++; return Promise.resolve(); } };
  await assert.rejects(I.readAll(reader, 10, () => {}), /places: file too large/);
  assert.equal(cancelled, 1, 'the reader cancelled');
  i = 0; const ok = { read: () => Promise.resolve(i++ < 2 ? { done: false, value: new Uint8Array(5) } : { done: true }), cancel() {} };
  assert.equal((await I.readAll(ok, 10, () => {})).byteLength, 10, 'exactly the cap: kept');
  assert.equal(I.STALL_MS, 15000); assert.equal(I.WAIT_MAX_MS, 120000, 'the overlay is waited for at most 120 s (owner, re-check R-1)');
});

test('re-check R-2 (idle): with nothing to wait for, the downloads still start only 1.5 s after the page load', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const map = fakeMap(6), f = fakeFetch(TIER0);
  P.create(map, { base: BASE, L: fakeL(map), document: { ...fakeDoc(), readyState: 'complete' }, storage: storage(), fetch: f, waitFor: () => Promise.resolve() });
  await settle(); assert.equal(f.asked.length, 0, 'not at once');
  t.mock.timers.tick(1499); await settle(); assert.equal(f.asked.length, 0);
  t.mock.timers.tick(1); await settle(); assert.equal(f.asked[0], BASE + '/index.json', 'at load + 1.5 s');
});

test('re-check R-16 / R-18: the decoded size counts each name exactly; the width cache starts again past its bound (an old name is measured anew)', async () => {
  const places = I.decodePlaces(PLACES0);
  const typed = places.lat.byteLength + places.lon.byteLength + places.rank.byteLength + places.mz.byteLength + places.pop.byteLength + places.flags.byteLength;
  assert.equal(I.decodedBytes(places), typed + places.name.reduce((a, s) => a + 2 * s.length + 32, 0));
  let calls = 0;
  const doc = { createElement: (tag) => { const e = el(tag); if (tag === 'canvas') e.getContext = () => ({ font: '', measureText: (s) => { calls++; return { width: s.length * 6 }; } }); return e; } };
  const map = fakeMap(6), pl = P.create(map, { base: BASE, L: fakeL(map), document: doc, storage: storage(), fetch: fakeFetch(TIER0), whenReady: () => {} });
  pl.textWidth('first', false); const c0 = calls;
  pl.textWidth('first', false); assert.equal(calls, c0, 'cached');
  for (let i = 0; i < I.WIDTH_CACHE_MAX + 5; i++) pl.textWidth('n' + i, false);
  const c1 = calls; pl.textWidth('first', false);
  assert.equal(calls, c1 + 1, 'the cache started again: measured anew');
});

test('V2-2: Borders turned on while the names file is still loading: its file is fetched at once, beside it, and drawn and credited as it lands; nothing asked twice', async () => {
  const map = fakeMap(6), f = fakeFetch({ ...TIER0, hold: true });
  const pl = P.create(map, { base: BASE, L: fakeL(map), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: f, whenReady: (go) => go() });
  f.held.shift()(); await settle();                                     // the index; the places file now on its way
  assert.deepEqual(f.asked, [BASE + '/index.json', BASE + '/world-places.bin']);
  const loading = pl.store.loading;
  pl.set('borders', true); await settle();
  assert.deepEqual(f.asked.slice(2), [BASE + '/world-lines.bin'], 'the lines file at once (fix round 2: only once the names file had landed)');
  assert.equal(pl.store.loading, loading, 'within the load in progress');
  pl.set('borders', true); map.fire('zoomend'); await settle();
  assert.equal(f.asked.length, 3, 'asked once');
  f.held[1](); f.held.splice(1, 1); await settle();                     // the lines land first
  assert.equal(pl.store.ok('l'), true); assert.equal(pl.store.ok('p'), false);
  assert.deepEqual(map.credits, ['+Borders'], 'the borders credited while the names still load');
  assert.notEqual(pl.store.loading, null, 'the load waits for the names file too');
  f.held.shift()(); await settle();                                     // the names file lands, the load ends
  assert.equal(pl.store.ok('p'), true); assert.equal(pl.store.loading, null);
  assert.deepEqual(map.credits, ['+Borders', '+Places:']);
  assert.equal(f.asked.length, 3, 'still nothing asked twice');
});

test('V2-2: a kind asked for while the index is still loading starts its file right after the index; an index that fails resets both kinds', async () => {
  const f = fakeFetch({ ...TIER0, hold: true });
  const st = new I.PlacesStore(BASE, f);
  const p1 = st.load(['p']);
  st.load(['l']);
  assert.deepEqual(f.asked, [BASE + '/index.json'], 'nothing before the index');
  assert.equal(st.unit.l.status, 'loading'); assert.equal(st.unit.p.status, 'loading');
  f.held.shift()(); await settle();
  assert.deepEqual(f.asked.slice(1).sort(), [BASE + '/world-lines.bin', BASE + '/world-places.bin'], 'both files after the index');
  while (f.held.length) { f.held.shift()(); await settle(); }
  assert.equal(await p1, st, 'the first call resolves once both kinds are in');
  assert.equal(st.ok('l'), true); assert.equal(st.ok('p'), true);
  // an index answering 503: the load fails and both kinds go back to idle (asked again after the cooldown)
  const f2 = fakeFetch({ ...TIER0, 'index.json': 'down', hold: true });
  const st2 = new I.PlacesStore(BASE, f2);
  const q = st2.load(['p']); st2.load(['l']);
  f2.held.shift()(); await settle();
  assert.equal(await q, null);
  assert.equal(st2.status, 'failed'); assert.equal(st2.unit.l.status, 'idle'); assert.equal(st2.unit.p.status, 'idle');
  assert.equal(st2.loading, null);
  // the first file landing before the one added meanwhile: the load stays in progress until both are in
  const f3 = fakeFetch({ ...TIER0, hold: true });
  const st3 = new I.PlacesStore(BASE, f3);
  let done = false; st3.load(['p']).then(() => { done = true; });
  f3.held.shift()(); await settle();                                    // the index; the places file on its way
  st3.load(['l']); await settle();                                      // the lines file asked beside it
  assert.equal(f3.asked.length, 3);
  f3.held.shift()(); await settle();                                    // the places file lands first
  assert.equal(done, false, 'the load waits for the lines file added meanwhile'); assert.notEqual(st3.loading, null);
  f3.held.shift()(); await settle();
  assert.equal(done, true); assert.equal(st3.loading, null); assert.equal(st3.ok('l'), true);
});

// A fetch whose tier-0 files the test drives: answer() the headers, chunk(n) n bytes (all that is left without n), end();
// an abort rejects the request, or the read in progress / the next one (as browsers do).
function ctlFetch() {
  const files = {}, asked = [];
  const fetch = (url, init) => {
    const name = url.split('/static/places/v1/')[1]; asked.push(name);
    const a = TIER0[name];
    if (a.json) return Promise.resolve({ ok: true, status: 200, headers: { get: () => '100' }, json: () => Promise.resolve(a.json) });
    const u8 = new Uint8Array(a), f = files[name] = { aborted: false, sent: 0, waiting: null };
    return new Promise((resolve, reject) => {
      init.signal.addEventListener('abort', () => {
        f.aborted = true; const e = new Error('aborted');
        if (f.waiting) { const w = f.waiting; f.waiting = null; w.rej(e); } else reject(e);
      }, { once: true });
      f.answer = () => resolve({ ok: true, status: 200, headers: { get: () => String(u8.length) }, body: { getReader: () => ({
        read: () => new Promise((res, rej) => { if (f.aborted) rej(new Error('aborted')); else f.waiting = { res, rej }; }), cancel() {} }) } });
      f.chunk = (n) => {
        const w = f.waiting; f.waiting = null;
        const part = u8.subarray(f.sent, n == null ? u8.length : Math.min(u8.length, f.sent + n)); f.sent += part.length;
        w.res({ done: false, value: part });
      };
      f.end = () => { const w = f.waiting; f.waiting = null; w.res({ done: true }); };
    });
  };
  return { fetch, files, asked };
}

test('fix check F-1: a file joining a load restarts its stall timer: turned on just before the other file\'s 15-s silence runs out, it still loads; the silent file is given up STALL_MS after the late file\'s last byte', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
  const c = ctlFetch(), st = new I.PlacesStore(BASE, c.fetch);
  const loading = st.load(['l']); await settle();
  const lf = c.files['world-lines.bin']; lf.answer(); await settle(); lf.chunk(10); await settle();   // headers + 10 B, then nothing
  t.mock.timers.tick(I.STALL_MS - 200); await settle();
  assert.equal(st.load(['l', 'p']), loading, 'within the load in progress'); await settle();
  assert.deepEqual(c.asked, ['index.json', 'world-lines.bin', 'world-places.bin']);
  t.mock.timers.tick(300); await settle();                                    // past the silent file's first deadline
  const pf = c.files['world-places.bin'];
  assert.equal(pf.aborted, false, 'the late file keeps a full STALL_MS for its first byte'); assert.equal(lf.aborted, false);
  pf.answer(); await settle(); pf.chunk(); await settle(); pf.end(); await settle();
  assert.equal(st.ok('p'), true); assert.notEqual(st.loading, null, 'the silent lines file still in the load');
  t.mock.timers.tick(I.STALL_MS); await settle();
  assert.equal(lf.aborted, true); assert.equal(st.unit.l.status, 'failed');
  assert.equal(await loading, st); assert.equal(st.loading, null);
});

test('fix check F-2: a file added to a load runs under its abort and its stall timer: silent, it is given up and the load settles; moving, it keeps the load alive and lands; a kind inside its cooldown is not asked until the cooldown is over', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
  // (b) the added file goes silent after its first chunk; the lines file finishes: the places file is given up by the
  // load's timer STALL_MS after the last byte of either file, and the load settles (no load left in progress forever)
  {
    const c = ctlFetch(), st = new I.PlacesStore(BASE, c.fetch), loading = st.load(['l']); await settle();
    const lf = c.files['world-lines.bin']; lf.answer(); await settle(); lf.chunk(10); await settle();
    st.load(['l', 'p']); await settle();
    const pf = c.files['world-places.bin']; pf.answer(); await settle(); pf.chunk(10); await settle();   // then nothing
    lf.chunk(); await settle(); lf.end(); await settle();
    assert.equal(st.ok('l'), true); assert.notEqual(st.loading, null);
    t.mock.timers.tick(I.STALL_MS); await settle();
    assert.equal(pf.aborted, true, 'the added file is under the load\'s abort'); assert.equal(st.unit.p.status, 'failed');
    assert.equal(st.loading, null, 'the load settled'); assert.equal(await loading, st);
  }
  // (c) the lines file silent, the added places file moving (a chunk every 10 s for 40 s): its bytes keep the shared timer
  // alive, it lands; the silent lines file is given up STALL_MS after the places file's last byte (K-3)
  {
    const c = ctlFetch(), st = new I.PlacesStore(BASE, c.fetch), loading = st.load(['l']); await settle();
    const lf = c.files['world-lines.bin']; lf.answer(); await settle(); lf.chunk(10); await settle();
    st.load(['l', 'p']); await settle();
    const pf = c.files['world-places.bin']; pf.answer(); await settle();
    for (let i = 0; i < 4; i++) { t.mock.timers.tick(10000); await settle(); assert.equal(pf.aborted, false, 'moving: never cut (' + i + ')'); pf.chunk(10); await settle(); }
    pf.chunk(); await settle(); pf.end(); await settle();
    assert.equal(st.ok('p'), true); assert.equal(lf.aborted, false);
    t.mock.timers.tick(I.STALL_MS); await settle();
    assert.equal(lf.aborted, true); assert.equal(st.unit.l.status, 'failed'); assert.equal(await loading, st);
  }
  // (a) the places unit inside its 60-s cooldown: a load issued while the lines file loads does not ask it; one issued
  // after the cooldown (the lines file still moving, the same load) asks it once
  {
    const c = ctlFetch(), st = new I.PlacesStore(BASE, c.fetch);
    st.unit.p.status = 'failed'; st.unit.p.failedAt = Date.now();
    const loading = st.load(['l', 'p']); await settle();
    const lf = c.files['world-lines.bin']; lf.answer(); await settle(); lf.chunk(10); await settle();
    assert.deepEqual(c.asked, ['index.json', 'world-lines.bin'], 'the places file sits out its cooldown');
    st.load(['l', 'p']); await settle();
    assert.deepEqual(c.asked, ['index.json', 'world-lines.bin'], 'not asked by a load in progress either');
    for (let i = 0; i < 7; i++) { t.mock.timers.tick(10000); await settle(); lf.chunk(10); await settle(); }   // 70 s, the lines still moving
    assert.equal(st.load(['l', 'p']), loading, 'the same load'); await settle();
    assert.deepEqual(c.asked, ['index.json', 'world-lines.bin', 'world-places.bin'], 'asked once the cooldown is over');
    st.load(['l', 'p']); await settle(); assert.equal(c.asked.length, 3, 'once');
    const pf = c.files['world-places.bin']; pf.answer(); await settle(); pf.chunk(); await settle(); pf.end(); await settle();
    lf.chunk(); await settle(); lf.end(); await settle();
    assert.equal(await loading, st); assert.equal(st.ok('l') && st.ok('p'), true);
  }
});

// ---- the country names (plan section 114) ----
const COUNTRIES = JSON.parse(fs.readFileSync(path.join(__dirname, '..', '..', 'static_ui', 'countries.json'), 'utf8'));
const CS = I.decodeCountries(COUNTRIES);
const cnames = (c) => c.map((x) => x.name);
const WORLD = [-180, -80, 180, 85];

test('section 114: the countries file decodes (239 names, zooms, groups); damaged files are refused', () => {
  assert.equal(CS.n, 239); assert.equal(CS.label[0], 'Russia'); assert.equal(CS.start[0], 0); assert.equal(CS.size[0], 0);
  const usa = CS.label.indexOf('USA');
  assert.ok(usa >= 0 && CS.start[usa] === 0 && CS.end[usa] > 45 && CS.end[usa] < 56 && Math.abs(CS.lat[usa] - 39.538) < 1e-9);
  assert.ok(CS.label.includes('Central\nAfrican Rep.'), 'a long short form keeps its line break');
  const bad = (mut) => { const d = JSON.parse(JSON.stringify(COUNTRIES)); mut(d); return () => I.decodeCountries(d); };
  assert.throws(bad((d) => { d.format = 'x'; }), /countries-v1/);
  assert.throws(bad((d) => { d.count = 5; }), /countries-v1/);
  assert.throws(bad((d) => { d.countries[3] = ['X', 0, 0, 90, 60, 1]; }), /bad country/);    // more than 8 zooms after the widest view
  assert.throws(bad((d) => { d.countries[3] = ['X', 0, 0, 20, 5, 1]; }), /bad country/);     // gone before zoom 1
  assert.throws(bad((d) => { d.countries[3] = ['X', 95, 0, 20, 30, 1]; }), /bad country/);
  assert.throws(bad((d) => { d.countries[3] = ['X', 0, 0, 20, 30, 5]; }), /bad country/);
  assert.throws(bad((d) => { d.countries[3] = ['', 0, 0, 20, 30, 1]; }), /bad country/);
  assert.throws(bad((d) => { d.countries[3] = ['X', 0, 0, 20.5, 30, 1]; }), /bad country/);
  assert.throws(bad((d) => { d.countries[3] = ['X', 0, 0, 20, 251, 1]; }), /bad country/);   // an end past any zoom
  assert.throws(() => I.decodeCountries(null), /countries-v1/);
});

test('section 114: which country names a zoom shows, counted from the screen\'s widest view: the largest there, Spain 1.0 closer, the islands 1.5, Japan 1.8; all gone by 7; the fade; world copies', () => {
  const at = (world, z, box) => cnames(I.countryCandidates(CS, z, world, ...(box || WORLD), 0));
  // a laptop (widest view 2.9; the owner's 1908 px gives 2.899, rounded down to 2.8 by the page) and a phone (about 1.6-1.9)
  for (const world of [2.9, 1.85, 2.49]) {
    const w = at(world, world);
    assert.equal(w.length, 19, 'widest view ' + world + ': the 19 largest only');
    for (const n of ['RUSSIA', 'CANADA', 'USA', 'CHINA', 'BRAZIL', 'AUSTRALIA']) assert.ok(w.includes(n), n);
    assert.ok(!w.includes('SPAIN') && !w.includes('FIJI'));
  }
  assert.deepEqual(at(2.9, 2.85), [], 'nothing before the widest view');
  assert.ok(!at(2.9, 3.89).includes('SPAIN') && at(2.9, 3.9).includes('SPAIN'), 'Spain 1.0 after the widest view');
  assert.ok(!at(2.9, 4.39).includes('FIJI') && at(2.9, 4.4).includes('FIJI') && at(2.9, 4.4).includes('SAMOA') && at(2.9, 4.4).includes('MICRONESIA'), 'island nations 1.5 after');
  assert.ok(!at(2.9, 4.69).includes('JAPAN') && at(2.9, 4.7).includes('JAPAN'), 'mid-size 1.8 after');
  assert.ok(!at(2.9, 5.39).includes('PORTUGAL') && at(2.9, 5.4).includes('PORTUGAL'), 'small 2.5 after');
  assert.ok(!at(2.2, 5.39).includes('LUXEMBOURG') && at(2.2, 5.4).includes('LUXEMBOURG'), 'smallest 3.2 after (widest 2.2: from 5.4)');
  assert.ok(!at(2.9, 5.49).includes('LUXEMBOURG') && at(2.9, 5.5).includes('LUXEMBOURG'), '... but never after 5.5 (G80 A-1)');
  assert.ok(at(2.9, 6).includes('SPAIN') && at(2.9, 6).includes('PORTUGAL'), 'zoom 6: Spain and Portugal still named');
  assert.deepEqual(at(2.9, 7), [], 'zoom 7: every country name gone'); assert.ok(at(2.9, 6.9).length > 0);
  // the fade: full until the last half zoom, then falling to 0
  assert.equal(I.countryAlpha(0, 51, 4.6, 1.5), 1); assert.ok(Math.abs(I.countryAlpha(0, 51, 4.85, 1.5) - 0.5) < 1e-9); assert.equal(I.countryAlpha(0, 51, 5.1, 1.5), 0);
  assert.equal(I.countryAlpha(0, 51, 1.49, 1.5), 0); assert.equal(I.countryAlpha(0, 51, 1.5, 1.5), 1);
  // kept at least 1.5 zooms after it came: Russia (gone at 4.1 by size) stays to 4.4 on the laptop
  assert.ok(Math.abs(I.countryAlpha(0, 41, 4.2, 2.9) - 0.4) < 1e-9); assert.equal(I.countryAlpha(0, 41, 4.4, 2.9), 0);
  // ... never after zoom 7, and no group starts after 5.5 (G80 A-1): on a 3840-px screen (widest 3.9) the smallest show
  assert.equal(I.countryAlpha(32, 70, 7.0, 4.0), 0); assert.equal(I.countryAlpha(32, 70, 6.5, 4.0), 1); assert.ok(I.countryAlpha(32, 70, 6.5, 2.9) > 0);
  const rus = I.countryCandidates(CS, 3.85, 1.5, ...WORLD, 0).find((c) => c.name === 'RUSSIA');
  assert.ok(Math.abs(rus.alpha - 0.5) < 1e-9 && rus.size === 0 && rus.country === true, 'Russia (gone at 4.1) half faded at 3.85');
  // world copies: a view wider than the world names a country once per copy
  const wide = I.countryCandidates(CS, 2, 1.5, -270, -80, 270, 85, 0).filter((c) => c.name === 'USA').map((c) => c.lon).sort((a, b) => a - b);
  assert.deepEqual(wide, [-97.483, 262.517]);
  assert.deepEqual(I.countryCandidates(null, 2, 1.5, ...WORLD, 0), []);
});

test('section 114: no city name before zoom 3.5 (each city still waits for its own zoom when later)', () => {
  assert.equal(I.placeShown(17, 34), false); assert.equal(I.placeShown(17, 35), true);
  assert.equal(I.placeShown(40, 39), false); assert.equal(I.placeShown(40, 40), true);
  assert.equal(I.placeShown(80, 79), false); assert.equal(I.placeShown(80, 80), true);
  const crop = I.decodePlaces(ab(fs.readFileSync(path.join(FIX, 'world-places-crop.bin'))));
  assert.deepEqual(I.candidatesFor([crop], 34, 130, 30, 145, 40, 0), [], 'zoom 3.4: not even Tokyo');
  assert.ok(I.candidatesFor([crop], 35, 130, 30, 145, 40, 0).some((c) => c.name === 'Tokyo'), 'zoom 3.5: Tokyo');
});

test('section 114: the thinning uses an item own height (a two-line country name)', () => {
  const block = [{ left: 0, top: 112, right: 200, bottom: 130 }];
  assert.equal(I.thin([{ x: 100, y: 100, w: 50 }], block, 10, null, 14).length, 1, 'one line clears the block');
  assert.equal(I.thin([{ x: 100, y: 100, w: 50, h: 34 }], block, 10, null, 14).length, 0, 'two lines reach it');
});

const countryFetch = (extra) => fakeFetch({ ...TIER0, 'countries.json': { json: COUNTRIES }, ...(extra || {}) });
const CURL = BASE + '/countries.json';

test('section 114 create(): world view = country names only, Los Angeles joins at 3.5, the fade on the span, countries placed before cities; the file asked once at a low priority', async () => {
  const { M, flush } = loadWithFrames();
  const f = countryFetch(), seen = [];
  const ff = (u, init) => { seen.push([u, init && init.priority]); return f(u, init); };
  const map = fakeMap(2, 20, -100, 1440, 810);
  map.getMinZoom = () => 1.5;                                          // the page's widest view (one world across)
  const pl = M.create(map, { base: BASE, countriesUrl: CURL, L: fakeL(map), document: oahuDoc(), storage: storage(), fetch: ff, whenReady: (go) => go() });
  await settle(); flush();
  const spans = () => pl.labels.children.filter((s) => !s.hidden);
  const shown = () => spans().map((s) => s.textContent);
  assert.ok(shown().includes('USA') && shown().includes('CANADA'), shown().join());
  assert.ok(!shown().includes('Tokyo') && !shown().includes('Los Angeles'), 'zoom 2: no city names');
  const usa = spans().find((s) => s.textContent === 'USA');
  assert.equal(usa.className, 'place-label place-country pc-0'); assert.equal(usa.style.opacity, '');
  assert.deepEqual(seen.filter((x) => x[0] === CURL), [[CURL, 'low']], 'the countries file asked once, low priority');
  map.center = { lat: 34, lon: -118 }; map.zoom = 3.4; map.fire('zoomend'); flush();
  assert.ok(!shown().includes('Los Angeles'), 'zoom 3.4: no Los Angeles (its own zoom is 2.0)'); assert.ok(shown().includes('USA'));
  map.zoom = 3.5; map.fire('zoomend'); flush();
  assert.ok(shown().includes('Los Angeles'), 'zoom 3.5: Los Angeles');
  const order = spans().map((s) => s.textContent);
  assert.ok(order.indexOf('Los Angeles') >= 0 && order.indexOf('Los Angeles') < order.indexOf('USA'), 'a big city (zoom 2.0) placed before the country names (G80 A-2)');
  map.center = { lat: 58, lon: 45 }; map.zoom = 3.85; map.fire('zoomend'); flush();
  const rus = spans().find((s) => s.textContent === 'RUSSIA');
  assert.equal(rus.style.opacity, '0.50', 'Russia half faded');
  map.zoom = 4.2; map.fire('zoomend'); flush();
  assert.ok(!shown().includes('RUSSIA'));
  map.center = { lat: 40, lon: -4 }; map.zoom = 3; map.fire('zoomend'); flush();
  assert.equal(spans().find((s) => s.textContent === 'SPAIN').className, 'place-label place-country pc-1', 'each name in its own font group');
  assert.equal(seen.filter((x) => x[0] === CURL).length, 1, 'never asked again');
  // a two-line name's box is two lines high
  assert.equal(pl.countryBox('CENTRAL\nAFRICAN REP.', 1).h, 2 * Math.round(12.5 * 1.25));
  // a pooled span used for a city again loses the country class and the opacity
  map.center = { lat: 21.3, lon: -157.9 }; map.zoom = 6; map.fire('zoomend'); flush();
  assert.ok(spans().length > 0 && spans().every((s) => s.className.indexOf('place-country') < 0 && s.style.opacity === ''), 'Hawaii at 6: cities only');
});

test('section 114 create(): the widest view is the map\'s minimum zoom (one world across without one): the same 19 largest on a 1908-px laptop and a phone', async () => {
  const { M, flush } = loadWithFrames();
  const run = async (z, sx, sy, minZoom) => {
    const map = fakeMap(z, 20, 0, sx, sy);
    if (minZoom !== undefined) map.getMinZoom = () => minZoom;
    const pl = M.create(map, { base: BASE, countriesUrl: CURL, L: fakeL(map), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: countryFetch(), whenReady: (go) => go() });
    await settle(); flush();
    return pl.labels.children.filter((s) => !s.hidden && /place-country/.test(s.className)).map((s) => s.textContent);
  };
  const laptop = await run(2.9, 1908, 906, 2.9);
  assert.ok(laptop.includes('CHINA') && !laptop.includes('SPAIN') && !laptop.includes('FRANCE'), laptop.join());
  assert.deepEqual(await run(2.9, 1908, 906), laptop, 'no minimum zoom: one world across (log2(1908 / 256) = 2.9)');
  const phone = await run(1.85, 390, 720, 1.85);
  assert.ok(phone.length > 0 && phone.every((n) => !['SPAIN', 'FRANCE', 'FIJI'].includes(n)), phone.join());
  assert.ok((await run(3.9, 1908, 906, 2.9)).includes('SPAIN'), 'Spain 1.0 closer');
  // the widest view rounded down to the 0.1 step: a phone at 1.82 has its island nations from 3.3 (not 3.32)
  const isl = async (z) => { const m = fakeMap(z, -16, -172, 390, 720); m.getMinZoom = () => 1.82;
    const p2 = M.create(m, { base: BASE, countriesUrl: CURL, L: fakeL(m), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: countryFetch(), whenReady: (go) => go() });
    await settle(); flush(); return p2.labels.children.filter((s) => !s.hidden).map((s) => s.textContent); };
  assert.ok((await isl(3.3)).includes('FIJI') && !(await isl(3.2)).includes('FIJI'));
});

test('section 114 create(): the countries file failing keeps the city names; Places is credited with only the country names; Place names off asks for nothing and hides both', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });                         // the retry timer (G80 A-4)
  const { M, flush } = loadWithFrames();
  const f = fakeFetch({ ...TIER0 });                                   // no countries.json: a 404
  const map = fakeMap(4, 21.3, -157.9), pl = M.create(map, { base: BASE, countriesUrl: CURL, L: fakeL(map), document: oahuDoc(), storage: storage(), fetch: f, whenReady: (go) => go() });
  await settle(); flush();
  assert.equal(pl.countries().status, 'failed');
  assert.deepEqual(pl.labels.children.filter((s) => !s.hidden).map((s) => s.textContent), ['Honolulu'], 'the cities as before');
  map.zoom = 4.5; map.fire('zoomend'); await settle();
  assert.equal(f.asked.filter((u) => u === CURL).length, 1, 'not asked again inside the cooldown');
  const map2 = fakeMap(2, 20, -100), f2 = countryFetch({ 'world-places.bin': undefined });
  const pl2 = M.create(map2, { base: BASE, countriesUrl: CURL, L: fakeL(map2), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: f2, whenReady: (go) => go() });
  await settle(); flush();
  assert.equal(pl2.countries().status, 'ok'); assert.ok(map2.credits.includes('+Places:'), map2.credits.join());
  assert.ok(pl2.labels.children.some((s) => !s.hidden && s.textContent === 'USA'), 'country names without the city file');
  const map3 = fakeMap(2, 20, -100), f3 = countryFetch();
  const pl3 = M.create(map3, { base: BASE, countriesUrl: CURL, L: fakeL(map3), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0', 'allshore.places.v1': '0' }), fetch: f3, whenReady: (go) => go() });
  await settle(); flush();
  assert.deepEqual(f3.asked, []); assert.equal(pl3.labels.children.filter((s) => !s.hidden).length, 0);
  pl3.set('places', true); await settle(); flush();
  assert.ok(f3.asked.includes(CURL)); assert.ok(pl3.labels.children.some((s) => !s.hidden && s.textContent === 'USA'));
  pl3.set('places', false); assert.equal(pl3.labels.hidden, true);
  const map4 = fakeMap(3, 20, -100), f4 = countryFetch();
  M.create(map4, { base: BASE, countriesUrl: CURL, L: fakeL(map4), document: oahuDoc(), storage: storage({ 'allshore.places.v1': '0' }), fetch: f4, whenReady: (go) => go() });
  await settle();
  assert.ok(f4.asked.includes(BASE + '/world-lines.bin') && !f4.asked.includes(CURL), 'Borders alone: no country names file');
});

// ---- G80 fix round (plan section 114) ----
const spanTexts = (pl) => pl.labels.children.filter((s) => !s.hidden).map((s) => s.textContent);
const placesAt = (cities) => encodePlaces(cities.map((c, i) => ({ rank: i, pop: 1000000 - i, flags: 0, ...c })));
const SPAIN = [40.091, -3.465];

test('G80 A-1: no group starts after zoom 5.5, so even the smallest names keep 1.5 zooms on a wide screen', () => {
  assert.equal(I.COUNTRY_START_CAP10, 55);
  for (const world of [3.3, 3.4, 3.8, 3.9, 4.5]) {                       // 2560, 2880, 3566, 3840 px and wider
    assert.equal(I.countryAlpha(32, 70, 5.49, world), 0, 'not before 5.5 at ' + world);
    assert.equal(I.countryAlpha(32, 70, 5.5, world), 1, 'from 5.5 at ' + world);
    assert.equal(I.countryAlpha(32, 70, 6.5, world), 1); assert.ok(Math.abs(I.countryAlpha(32, 70, 6.75, world) - 0.5) < 1e-9);
  }
  assert.equal(I.countryAlpha(32, 70, 5.4, 2.8), 0, 'the laptop (widest 2.8): from 5.5 too (2.8 + 3.2 = 6.0 is past the cap)');
  assert.equal(I.countryAlpha(32, 70, 5.5, 2.8), 1);
  assert.equal(I.countryAlpha(25, 70, 5.0, 2.6), 0, 'below the cap a group keeps its own start: 2.6 + 2.5 = 5.1');
  assert.equal(I.countryAlpha(25, 70, 5.1, 2.6), 1);
  const at = (world, z) => cnames(I.countryCandidates(CS, z, world, ...WORLD, 0));
  assert.ok(at(3.9, 5.5).includes('LUXEMBOURG') && at(3.9, 6.4).includes('LUXEMBOURG'), 'a 3840-px screen names Luxembourg');
});

test('G80 A-2 create(): the largest cities before the country names, the country names before the other cities, a fading name after every city', async () => {
  const { M, flush } = loadWithFrames();
  const run = async (city, z) => {
    const map = fakeMap(z, SPAIN[0], SPAIN[1], 1908, 906); map.getMinZoom = () => 2.9;
    const pl = M.create(map, { base: BASE, countriesUrl: CURL, L: fakeL(map), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }),
      fetch: countryFetch({ 'world-places.bin': placesAt([{ lat: SPAIN[0], lon: SPAIN[1], ...city }]) }), whenReady: (go) => go() });
    await settle(); flush();
    return spanTexts(pl);
  };
  const big = await run({ mz10: 30, name: 'Madrid' }, 4.5);
  assert.ok(big.includes('Madrid') && !big.includes('SPAIN'), 'a big city (zoom 3.0) beats the country name on it: ' + big.join());
  const edge = await run({ mz10: 40, name: 'Edge' }, 4.5);
  assert.ok(edge.includes('Edge') && !edge.includes('SPAIN'), 'zoom 4.0 is still a big city');
  const small = await run({ mz10: 41, name: 'Smallton' }, 4.5);
  assert.ok(small.includes('SPAIN') && !small.includes('Smallton'), 'a smaller city loses to the country name: ' + small.join());
  const fading = await run({ mz10: 41, name: 'Smallton' }, 6.7);
  assert.ok(fading.includes('Smallton') && !fading.includes('SPAIN'), 'a fading country name never hides a city: ' + fading.join());
  const alone = await run({ mz10: 41, name: 'Faraway', lat: 60, lon: 100 }, 6.7);
  assert.ok(alone.includes('SPAIN'), 'with nothing under it the fading name still shows');
});

test('G80 A-3 create(): a change of the minimum zoom (zoomlevelschange) lays the names out again', async () => {
  const { M, flush } = loadWithFrames();
  const map = fakeMap(3.9, SPAIN[0], SPAIN[1], 1908, 906); let mz = 2.9; map.getMinZoom = () => mz;
  const pl = M.create(map, { base: BASE, countriesUrl: CURL, L: fakeL(map), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: countryFetch(), whenReady: (go) => go() });
  await settle(); flush();
  assert.ok(spanTexts(pl).includes('SPAIN'), 'Spain from 3.9 (widest 2.9)');
  mz = 3.0; map.fire('zoomlevelschange'); flush();
  assert.ok(!spanTexts(pl).includes('SPAIN'), 'the widest view moved to 3.0: Spain from 4.0');
});

test('G80 A-4 create(): a failed countries file is asked again by itself after the cooldown, a pan never needed', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
  const { M, flush } = loadWithFrames();
  let down = true;
  const f = countryFetch(), asked = [];
  const ff = (u, init) => { if (u === CURL) { asked.push(u); if (down) return Promise.resolve({ ok: false, status: 503 }); } return f(u, init); };
  const map = fakeMap(3, 20, -100), pl = M.create(map, { base: BASE, countriesUrl: CURL, L: fakeL(map), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: ff, whenReady: (go) => go() });
  await settle(); flush();
  assert.equal(pl.countries().status, 'failed'); assert.equal(asked.length, 1);
  t.mock.timers.tick(59000); await settle();
  assert.equal(asked.length, 1, 'not inside the cooldown');
  down = false; t.mock.timers.tick(1000); await settle(); flush();
  assert.equal(asked.length, 2, 'asked again by itself'); assert.equal(pl.countries().status, 'ok');
  assert.ok(spanTexts(pl).includes('USA'));
  // a file that keeps failing is asked by itself at most 3 more times; a 404 is not asked by itself at all
  down = true;
  const map2 = fakeMap(3, 20, -100), pl2 = M.create(map2, { base: BASE, countriesUrl: CURL, L: fakeL(map2), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: ff, whenReady: (go) => go() });
  await settle(); asked.length = 0;
  for (let i = 0; i < 6; i++) { t.mock.timers.tick(60000); await settle(); }
  assert.equal(asked.length, 3, 'three retries, then only a zoom asks'); assert.equal(pl2.countries().status, 'failed');
  const f404 = fakeFetch({ ...TIER0 }), map3 = fakeMap(3, 20, -100);
  const pl3 = M.create(map3, { base: BASE, countriesUrl: CURL, L: fakeL(map3), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: f404, whenReady: (go) => go() });
  await settle(); t.mock.timers.tick(300000); await settle();
  assert.equal(f404.asked.filter((u) => u === CURL).length, 1, 'a 404 is not asked again by itself'); assert.equal(pl3.countries().status, 'failed');
});

test('G80 A-4 create(): the stall rule: no answer for STALL_MS gives the file up (the cities stay)', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] });
  const { M, flush } = loadWithFrames();
  const f = countryFetch();
  const ff = (u, init) => (u === CURL ? new Promise((res, rej) => { init.signal.addEventListener('abort', () => rej(new Error('aborted'))); }) : f(u, init));
  const map = fakeMap(3, 20, -100), pl = M.create(map, { base: BASE, countriesUrl: CURL, L: fakeL(map), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: ff, whenReady: (go) => go() });
  await settle(); flush();
  assert.equal(pl.countries().status, 'loading');
  t.mock.timers.tick(I.STALL_MS - 1); await settle();
  assert.equal(pl.countries().status, 'loading', 'still waiting');
  t.mock.timers.tick(1); await settle();
  assert.equal(pl.countries().status, 'failed', 'given up after STALL_MS');
});

test('G80 A-7 create(): the streamed download a browser takes (a real Response body) decodes and draws; broken UTF-8 or an oversized body is refused', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { M, flush } = loadWithFrames();
  const run = async (body) => {
    const f = countryFetch(), ff = (u, init) => (u === CURL ? Promise.resolve(new Response(body)) : f(u, init));
    const map = fakeMap(3, 20, -100), pl = M.create(map, { base: BASE, countriesUrl: CURL, L: fakeL(map), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: ff, whenReady: (go) => go() });
    await settle(); flush();
    return pl;
  };
  const ok = await run(fs.readFileSync(path.join(__dirname, '..', '..', 'static_ui', 'countries.json')));
  await settle(); flush();
  assert.equal(ok.countries().status, 'ok', 'streamed'); assert.ok(spanTexts(ok).includes('USA') && spanTexts(ok).includes('MEXICO'), spanTexts(ok).join());
  const txt = fs.readFileSync(path.join(__dirname, '..', '..', 'static_ui', 'countries.json'));
  const broken = Buffer.from(txt); broken[broken.indexOf('Russia')] = 0xff;
  assert.equal((await run(broken)).countries().status, 'failed', 'broken UTF-8');
  assert.equal((await run(Buffer.alloc(I.MAX_COUNTRY_BYTES + 1, 32))).countries().status, 'failed', 'over the size cap');
});

test('G80 A-8: decodeCountries refuses non-number positions, blank or three-line labels', () => {
  const bad = (rec) => () => { const d = JSON.parse(JSON.stringify(COUNTRIES)); d.countries[3] = rec; return I.decodeCountries(d); };
  for (const rec of [['X', null, null, 0, 70, 0], ['X', true, false, 0, 70, 0], ['X', '45', 0, 0, 70, 0], ['X', [], 0, 0, 70, 0],
    ['   ', 0, 0, 0, 70, 0], ['A\nB\nC', 0, 0, 0, 70, 0], ['A\n', 0, 0, 0, 70, 0]]) assert.throws(bad(rec), /bad country/, JSON.stringify(rec));
  assert.doesNotThrow(bad(['A\nB', 0, 0, 0, 70, 0]), 'two lines are fine');
});

test('G80 A-11 create(): the countries file is not asked at a zoom where no country name can show (7 and closer); asked on zooming out', async () => {
  const { M, flush } = loadWithFrames();
  const f = countryFetch(), map = fakeMap(9, 21.3, -157.9);
  M.create(map, { base: BASE, countriesUrl: CURL, L: fakeL(map), document: oahuDoc(), storage: storage({ 'allshore.borders.v1': '0' }), fetch: f, whenReady: (go) => go() });
  await settle(); flush();
  assert.ok(!f.asked.includes(CURL), 'zoom 9: not asked');
  map.zoom = 7; map.fire('zoomend'); await settle();
  assert.ok(!f.asked.includes(CURL), 'zoom 7: not asked');
  map.zoom = 6.9; map.fire('zoomend'); await settle();
  assert.equal(f.asked.filter((u) => u === CURL).length, 1, 'zoom 6.9: asked');
});

// ---- the island names (plan section 115) ----
const ISLANDS = JSON.parse(fs.readFileSync(path.join(__dirname, '..', '..', 'static_ui', 'islands.json'), 'utf8'));
const IS = I.decodeIslands(ISLANDS);
const IURL = BASE + '/islands.json';
const OAHU = [21.525, -158.006];
const HAWAII_BOX = [-165, 18, -154, 25];             // (the group's label sits at its hull's centre, 23.4 N 162.3 W)
const islandFetch = (extra) => fakeFetch({ ...TIER0, 'countries.json': { json: COUNTRIES }, 'islands.json': { json: ISLANDS }, ...(extra || {}) });
const iopts = (map, f, st) => ({ base: BASE, countriesUrl: CURL, islandsUrl: IURL, L: fakeL(map), document: oahuDoc(), storage: st || storage({ 'allshore.borders.v1': '0' }), fetch: f, whenReady: (go) => go() });

test('section 115 / 117: the islands file decodes (5,839 names from Natural Earth and Wikidata, groups and islands, Hawaiian spellings) within the limits; damaged files are refused', () => {
  assert.equal(IS.n, 5839);
  const at = (label) => IS.label.indexOf(label);
  for (const n of ['Oʻahu', 'Maui', 'Kauaʻi', 'Molokaʻi', 'Lānaʻi', 'Niʻihau', 'Kahoʻolawe', 'Hawaiʻi']) assert.ok(at(n) >= 0, n);
  for (const n of ['Rarotonga', 'Easter Island', 'Majuro Atoll', 'Funafuti', 'Vavaʻu', 'Laysan', 'Kure Atoll', 'Wake Island']) assert.ok(at(n) >= 0, n + ' (section 117)');
  const bytes = fs.statSync(path.join(__dirname, '..', '..', 'static_ui', 'islands.json')).size;
  assert.ok(IS.n <= I.MAX_ISLANDS && IS.n * 1.3 < I.MAX_ISLANDS, 'room to grow under MAX_ISLANDS');
  assert.ok(bytes < I.MAX_ISLAND_BYTES && bytes * 3 < I.MAX_ISLAND_BYTES, 'room to grow under MAX_ISLAND_BYTES: ' + bytes);
  const many = JSON.parse(JSON.stringify(ISLANDS)); while (many.islands.length <= I.MAX_ISLANDS) many.islands.push(many.islands[0]);
  many.count = many.islands.length;
  assert.throws(() => I.decodeIslands(many), /islands-v1/, 'over MAX_ISLANDS: refused');
  assert.equal(IS.kind[at('Oʻahu')], 1); assert.equal(IS.start[at('Oʻahu')], 53); assert.equal(IS.kind[at('Hawaiian Islands')], 0);
  assert.ok(!IS.label.some((l) => /‘/.test(l)), 'the ʻokina, never a quote mark');
  assert.ok(!IS.label.includes('Japan') && !IS.label.includes('Polynesia'), 'no country repeats, no ocean-wide regions');
  const bad = (mut) => { const d = JSON.parse(JSON.stringify(ISLANDS)); mut(d); return () => I.decodeIslands(d); };
  assert.throws(bad((d) => { d.format = 'countries-v1'; }), /islands-v1/);
  assert.throws(bad((d) => { d.count = 3; }), /islands-v1/);
  for (const rec of [['X', 0, 0, 5, 70, 1], ['X', 0, 0, 125, 130, 1], ['X', 0, 0, 40, 260, 1], ['X', 0, 0, 40, 70, 2], ['X', 0, 0, 40.5, 70, 1],
    ['', 0, 0, 40, 70, 1], ['A\nB\nC', 0, 0, 40, 70, 1], ['X', '21', 0, 40, 70, 1], ['X', null, 0, 40, 70, 1], ['X', 95, 0, 40, 70, 1], ['X', 0, 0, 40, 70]]) {
    assert.throws(bad((d) => { d.islands[3] = rec; }), /bad island/, JSON.stringify(rec));
  }
  assert.throws(() => I.decodeIslands(null), /islands-v1/);
});

test('section 115: an island name from its own label zoom until about 900 px across, at least 1.5 zooms, never after zoom 12; the fade; groups in capitals', () => {
  const o = IS.label.indexOf('Oʻahu');
  assert.equal(I.islandAlpha(IS.start[o], IS.end[o], 5.29), 0); assert.equal(I.islandAlpha(IS.start[o], IS.end[o], 5.3), 1);
  assert.ok(IS.end[o] >= 110 && IS.end[o] <= 120, 'Oʻahu gone near zoom 11.7');
  assert.ok(Math.abs(I.islandAlpha(53, 116, 11.35) - 0.5) < 1e-9); assert.equal(I.islandAlpha(53, 116, 11.6), 0);
  assert.equal(I.islandAlpha(60, 200, 11.99) > 0, true); assert.equal(I.islandAlpha(60, 200, 12), 0, 'never after zoom 12');
  assert.equal(I.islandAlpha(40, 45, 4.9), 1, 'kept at least 1.5 zooms (to 5.5, fading from 5.0)'); assert.ok(I.islandAlpha(40, 45, 5.4) > 0); assert.equal(I.islandAlpha(40, 45, 5.5), 0);
  const at = (z, box) => I.islandCandidates(IS, z, ...(box || HAWAII_BOX), 0);
  const n53 = at(5.3).map((c) => c.name);
  assert.ok(n53.includes('Oʻahu') && n53.includes('Kauaʻi') && n53.includes('HAWAIIAN ISLANDS') && n53.includes('Hawaiʻi') && n53.includes('Maui'), n53.join());
  assert.ok(!at(5.29).map((c) => c.name).includes('Oʻahu'));
  assert.ok(at(5.4).map((c) => c.name).includes('Kahoʻolawe') && at(5.4).map((c) => c.name).includes('Lānaʻi'));
  const g = at(5.3).find((c) => c.name === 'HAWAIIAN ISLANDS'), oa = at(5.3).find((c) => c.name === 'Oʻahu');
  assert.equal(g.kind, 0); assert.equal(g.size, I.COUNTRY_PX.length); assert.equal(oa.kind, 1); assert.equal(oa.size, I.COUNTRY_PX.length + 1);
  assert.equal(oa.island, true); assert.equal(oa.country, undefined);
  assert.ok(!at(7.2).map((c) => c.name).includes('HAWAIIAN ISLANDS'), 'the group gone once its hull is a screen wide');
  const wide = I.islandCandidates(IS, 5.4, -270, 18, 270, 23, 0).filter((c) => c.name === 'Oʻahu').map((c) => c.lon).sort((a, b) => a - b);
  assert.equal(wide.length, 2, 'a world copy');
  assert.deepEqual(I.islandCandidates(null, 5, ...HAWAII_BOX, 0), []);
  assert.equal(I.nameClass(5), 'place-label place-island pi-0'); assert.equal(I.nameClass(6), 'place-label place-island pi-1'); assert.equal(I.nameClass(1), 'place-label place-country pc-1');
  const nf = I.nameFonts();
  assert.equal(nf.length, 7); assert.ok(/^italic 600 12px/.test(nf[5].f) && /^italic 600 12px/.test(nf[6].f));
  assert.equal(nf[5].ls, 1.44); assert.equal(nf[6].ls, 0); assert.equal(nf[6].lh, 15);
});

test('section 115 create(): island names drawn white italic (classes pi-0 / pi-1), with the fade; the file asked once, low priority', async () => {
  const { M, flush } = loadWithFrames();
  const f = islandFetch(), seen = [];
  const ff = (u, init) => { seen.push([u, init && init.priority]); return f(u, init); };
  const map = fakeMap(5.4, 20.8, -157.5, 1440, 810), pl = M.create(map, iopts(map, ff));
  await settle(); flush(); await settle(); flush();
  const spans = () => pl.labels.children.filter((s) => !s.hidden);
  const oa = spans().find((s) => s.textContent === 'Kauaʻi'), g = spans().find((s) => s.textContent === 'HAWAIIAN ISLANDS');   // (Oʻahu sits under Honolulu here)
  assert.ok(oa && g, spans().map((s) => s.textContent).join());
  assert.equal(oa.className, 'place-label place-island pi-1'); assert.equal(g.className, 'place-label place-island pi-0'); assert.equal(oa.style.opacity, '');
  assert.deepEqual(seen.filter((x) => x[0] === IURL), [[IURL, 'low']]);
  assert.equal(pl.islands().status, 'ok');
  map.zoom = 6.9; map.fire('zoomend'); flush();
  const gf = spans().find((s) => s.textContent === 'HAWAIIAN ISLANDS');
  assert.ok(gf && gf.style.opacity !== '' && +gf.style.opacity < 1, 'the group fading near zoom 7');
  map.zoom = 7.2; map.fire('zoomend'); flush();
  assert.ok(!spans().some((s) => s.textContent === 'HAWAIIAN ISLANDS'));
  assert.equal(seen.filter((x) => x[0] === IURL).length, 1, 'never asked again');
});

test('section 115 create(): an island name sits centred on its island, never moved (owner 2026-11-28: "center on the island and fade to city names at closer zooms"): a big city keeps its place, the island name wins over a town while at full strength and gives way to the towns as it fades', async () => {
  const { M, flush } = loadWithFrames();
  const run = async (z, city, cell) => {
    const extra = { 'world-places.bin': placesAt([{ lat: OAHU[0], lon: OAHU[1], ...city }]) };
    if (cell) {                                                         // the Oahu cell (zoom 8 and closer), listed with its length
      const cb = placesAt([{ lat: OAHU[0], lon: OAHU[1], ...cell }]);
      extra['c/20_-160.p.bin'] = cb;
      extra['index.json'] = { json: { ...INDEX, tier1: { ...INDEX.tier1, cells: { ...INDEX.tier1.cells, '20_-160': [0, cb.byteLength] } } } };
    }
    const map = fakeMap(z, OAHU[0], OAHU[1], 1440, 810), pl = M.create(map, iopts(map, islandFetch(extra)));
    for (let i = 0; i < 4; i++) { await settle(); flush(); }
    const lp = map.latLngToLayerPoint(OAHU), sp = pl.labels.children.find((s) => !s.hidden && s.textContent === 'Oʻahu');
    return { names: spanTexts(pl), oahu: sp ? [parseInt(sp.style.left, 10) - Math.round(lp.x), parseInt(sp.style.top, 10) - Math.round(lp.y)] : null };
  };
  const far = { mz10: 45, name: 'Far', lat: 30, lon: -140 };
  let r = await run(6, { mz10: 30, name: 'Bigcity' });
  assert.ok(r.names.includes('Bigcity') && !r.names.includes('Oʻahu'), 'zoom 6: a big city first; the island name is left out, not moved: ' + r.names.join());
  for (const [z, city, cell] of [[7.9, { mz10: 45, name: 'Smallton', rank: 3 }], [9, far, { mz10: 80, name: 'Wahiawā', flags: 2, rank: 3 }]]) {
    r = await run(z, city, cell);
    const town = cell ? cell.name : city.name;
    assert.ok(r.names.includes('Oʻahu') && !r.names.includes(town), 'zoom ' + z + ': Oʻahu (full strength) over the town: ' + r.names.join());
    assert.deepEqual(r.oahu, [0, 0], 'zoom ' + z + ': centred on its point');
  }
  r = await run(11.4, far, { mz10: 80, name: 'Wahiawā', flags: 2, rank: 3 });
  assert.ok(r.names.includes('Wahiawā') && !r.names.includes('Oʻahu'), 'zoom 11.4: Oʻahu fading: the town takes the place: ' + r.names.join());
  r = await run(11.4, far, { mz10: 80, name: 'Far2', lat: 21.45, lon: -157.9, flags: 2 });
  assert.ok(r.names.includes('Oʻahu') && r.names.includes('Far2'), 'nothing under it: the fading name still shows, centred');
  assert.deepEqual(r.oahu, [0, 0]);
});

test('section 115: thin never moves a name: one whose place is taken, or that would run off the map, is left out', () => {
  assert.equal(I.islandSpots, undefined, 'no spots any more');
  const town = { x: 200, y: 200, w: 40 }, isl = () => ({ x: 200, y: 200, w: 40, h: 15, alts: [[0, -25]] });
  let k = I.thin([town, isl()], [], 10, null, 14);
  assert.equal(k.length, 1); assert.equal(k[0], town, 'taken: left out (an alts list is ignored)');
  k = I.thin([isl(), town], [], 10, null, 14);
  assert.equal(k.length, 1); assert.equal(k[0].h, 15); assert.equal(k[0].dx, undefined, 'kept at its own point');
  assert.equal(I.thin([{ x: 5, y: 200, w: 40, h: 15 }], [], 10, { x: 400, y: 400 }, 14).length, 0, 'off the map at its point: left out');
});

test('section 115 create(): an island name never covers a country name; it is left out, not moved', async () => {
  const { M, flush } = loadWithFrames();
  // a country label put on Kauaʻi's point (no big city near): the island name must leave it the place
  const ki = IS.label.indexOf('Kauaʻi'), KAUAI = [IS.lat[ki], IS.lon[ki]];
  const c2 = JSON.parse(JSON.stringify(COUNTRIES)); c2.countries.push(['Testland', KAUAI[0], KAUAI[1], 0, 70, 0]); c2.count++;
  const map = fakeMap(6, KAUAI[0], KAUAI[1], 1440, 810);
  map.getMinZoom = () => 2.9;
  const pl = M.create(map, iopts(map, islandFetch({ 'countries.json': { json: c2 } })));
  for (let i = 0; i < 4; i++) { await settle(); flush(); }
  const names = spanTexts(pl), sp = pl.labels.children.find((s) => !s.hidden && s.textContent === 'Kauaʻi'), lp = map.latLngToLayerPoint(KAUAI);
  assert.ok(names.includes('TESTLAND'), names.join());
  assert.ok(!sp, 'Kauaʻi left out under the country name');
  assert.ok(names.includes('Oʻahu') || names.includes('Niʻihau') || names.includes('HAWAIIAN ISLANDS'), 'the other island names stay: ' + names.join() + ' ' + lp.x);
});

test('section 115 create(): the islands file is asked below zoom 12 only; failing keeps the country and city names; Place names off hides them and asks nothing; credited alone', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { M, flush } = loadWithFrames();
  const f12 = islandFetch(), m12 = fakeMap(12.5, 21.3, -157.9);
  M.create(m12, iopts(m12, f12)); await settle();
  assert.ok(!f12.asked.includes(IURL), 'zoom 12.5: not asked');
  m12.zoom = 11.9; m12.fire('zoomend'); await settle();
  assert.equal(f12.asked.filter((u) => u === IURL).length, 1, 'zoom 11.9: asked');
  assert.ok(!f12.asked.includes(CURL), 'the countries file still waits for zoom 7');
  const f9 = islandFetch({ 'islands.json': undefined }), m9 = fakeMap(3, 20, -100), p9 = M.create(m9, iopts(m9, f9));
  await settle(); flush();
  assert.equal(p9.islands().status, 'failed'); assert.equal(p9.countries().status, 'ok');
  assert.ok(spanTexts(p9).includes('USA'), 'the country names stay');
  const off = islandFetch(), mo = fakeMap(5.4, 20.8, -157.5), po = M.create(mo, iopts(mo, off, storage({ 'allshore.borders.v1': '0', 'allshore.places.v1': '0' })));
  await settle(); flush();
  assert.deepEqual(off.asked, []); assert.equal(spanTexts(po).length, 0);
  po.set('places', true); await settle(); flush(); await settle(); flush();
  assert.ok(spanTexts(po).includes('Kauaʻi'), spanTexts(po).join());
  po.set('places', false); assert.equal(po.labels.hidden, true);
  const fa = islandFetch({ 'world-places.bin': undefined, 'countries.json': undefined }), ma = fakeMap(9, 21.5, -158), pa = M.create(ma, iopts(ma, fa));
  await settle(); flush();
  assert.equal(pa.islands().status, 'ok'); assert.ok(ma.credits.includes('+Places:'), 'credited with only the island names: ' + ma.credits.join());
  assert.ok(spanTexts(pa).includes('Oʻahu'));
});

test('section 115 create(): the island fonts probed from the page (italic, letter spacing), the box two lines for a wrapped group', async () => {
  const { M, flush } = loadWithFrames();
  const map = fakeMap(5.4, 20.8, -157.5), pl = M.create(map, iopts(map, islandFetch()));
  await settle(); flush();
  assert.equal(pl.countryBox('ARKTICHESKIY\nINSTITUT ISLANDS', 5).h, 2 * 15);
  assert.ok(pl.countryBox('HAWAIIAN ISLANDS', 5).w > pl.countryBox('Hawaiian Islands', 6).w, 'letter spacing widens a group');
});

test('section 115 create(): the island kinds\' fonts are probed from the page (.pi-0 / .pi-1: italic, size, letter spacing)', async () => {
  const doc = {
    defaultView: { getComputedStyle: (sp) => (/pi-0/.test(sp.className) ? { fontSize: '15px', fontFamily: 'Georgia', fontWeight: '600', fontStyle: 'italic', lineHeight: '19px', letterSpacing: '1.8px' }
      : /pi-1/.test(sp.className) ? { fontSize: '14px', fontFamily: 'Georgia', fontWeight: '600', fontStyle: 'italic', lineHeight: '18px', letterSpacing: 'normal' }
        : { fontSize: '11px', fontFamily: 'system-ui', fontWeight: '600', fontStyle: 'normal', lineHeight: '14px', letterSpacing: 'normal' }) },
    createElement: (tag) => { const e = el(tag); e.removeChild = function (c) { this.children = this.children.filter((x) => x !== c); }; return e; }
  };
  const map = fakeMap(5.4, 20.8, -157.5), pl = P.create(map, { base: BASE, islandsUrl: IURL, L: fakeL(map), document: doc, storage: storage({ 'allshore.borders.v1': '0' }), fetch: islandFetch(), whenReady: (go) => go() });
  await settle(); pl.update();
  const c = pl.fontUsed().c;
  assert.equal(c[5].f, 'italic 600 15px Georgia'); assert.equal(c[5].lh, 19); assert.equal(c[5].ls, 1.8);
  assert.equal(c[6].f, 'italic 600 14px Georgia'); assert.equal(c[6].ls, 0);
  assert.equal(pl.countryBox('A\nB', 6).h, 36, 'the probed line height');
});

test('section 115: thin: a soft item (an island name) keeps clear of the marks, which block no other item', () => {
  const marks = [{ left: 196, top: 196, right: 204, bottom: 204 }];
  let k = I.thin([{ x: 200, y: 200, w: 40, h: 15, soft: true }], [], 10, null, 14, marks);
  assert.equal(k.length, 0, 'on a mark: left out');
  assert.equal(I.thin([{ x: 200, y: 260, w: 40, h: 15, soft: true }], [], 10, null, 14, marks).length, 1, 'clear of the mark: kept');
  k = I.thin([{ x: 200, y: 200, w: 40 }], [], 10, null, 14, marks);
  assert.equal(k.length, 1, 'a city name is not blocked by a mark');
  k = I.thin([{ x: 200, y: 200, w: 40 }, { x: 200, y: 260, w: 40, h: 15, soft: true }], [], 10, null, 14, marks);
  assert.equal(k.length, 2, 'a mark blocks no other item, and filing one never blocks a later soft item');
});

test('section 115 create(): an island name keeps clear of the forecast dots (opts.dots) and the marker icons: left out where one sits under it', async () => {
  const { M, flush } = loadWithFrames();
  const ki = IS.label.indexOf('Kauaʻi'), KAUAI = [IS.lat[ki], IS.lon[ki]];
  const run = async (extra, icon) => {
    const map = fakeMap(7, KAUAI[0], KAUAI[1], 1440, 810);
    if (icon) {
      const base = map.getContainer.bind(map);
      map.getContainer = () => { const c = base(), q = c.querySelectorAll;
        c.querySelectorAll = (sel) => (sel === I.MARKER_SELECTOR ? [{ getBoundingClientRect: () => { const p = map.latLngToContainerPoint(KAUAI); return { left: 10 + p.x - 9, top: 20 + p.y - 9, right: 10 + p.x + 9, bottom: 20 + p.y + 9 }; } },
          { getBoundingClientRect: () => ({ left: 0, top: 0, right: 900, bottom: 900 }) }] : q(sel)); return c; };   // (the second: too big to be a marker)
    }
    const pl = M.create(map, { ...iopts(map, islandFetch()), ...extra });
    for (let i = 0; i < 3; i++) { await settle(); flush(); }
    const sp = pl.labels.children.find((s) => !s.hidden && s.textContent === 'Kauaʻi'), lp = map.latLngToLayerPoint(KAUAI);
    return sp ? [parseInt(sp.style.left, 10) - Math.round(lp.x), parseInt(sp.style.top, 10) - Math.round(lp.y)] : null;
  };
  assert.deepEqual(await run({}), [0, 0], 'nothing there: at its point');
  assert.equal(await run({ dots: () => [{ lat: KAUAI[0], lng: KAUAI[1] }] }), null, 'a forecast dot on it: left out');
  assert.deepEqual(await run({ dots: () => [{ lat: KAUAI[0] + 1, lng: KAUAI[1] }] }), [0, 0], 'a dot a degree away: kept');
  assert.deepEqual(await run({ dots: () => { throw new Error('x'); } }), [0, 0], 'a failing dots() is ignored');
  assert.equal(await run({}, true), null, 'a station icon on it: left out (an element larger than a marker is not one)');
});

// ---- G81 fixes (plan section 115) ----
test('G81 A-1 create(): a marker or forecast dot coming or going lays the island names out again (the page rebuilds its markers after the names); a layer that is no point does not; nor while no island name is a candidate', async () => {
  const { M, flush } = loadWithFrames();
  const ki = IS.label.indexOf('Kauaʻi'), KAUAI = [IS.lat[ki], IS.lon[ki]];
  let dots = [];
  const map = fakeMap(7, KAUAI[0], KAUAI[1], 1440, 810), pl = M.create(map, { ...iopts(map, islandFetch()), dots: () => dots });
  for (let i = 0; i < 3; i++) { await settle(); flush(); }
  const has = () => spanTexts(pl).includes('Kauaʻi');
  assert.ok(has(), spanTexts(pl).join());
  dots = [{ lat: KAUAI[0], lng: KAUAI[1] }];                           // the page's markers arrive after the names
  map.fire('layeradd', { layer: { getTileUrl() {} } }); flush();
  assert.ok(has(), 'a layer with no position (a tile layer) relays nothing');
  map.fire('layeradd', { layer: { getLatLng: () => ({ lat: KAUAI[0], lng: KAUAI[1] }) } }); flush();
  assert.ok(!has(), 'a dot added under Kauaʻi: the name gives way');
  dots = [];
  map.fire('layerremove', { layer: { getLatLng: () => ({ lat: KAUAI[0], lng: KAUAI[1] }) } }); flush();
  assert.ok(has(), 'the dot gone: the name back');
});

test('G81 A-1 create(): no relay for a marker while no island name is a candidate (zoom 13; Place names off)', async () => {
  const q = [], M = load({ requestAnimationFrame: (fn) => { q.push(fn); return q.length; } }), flush = () => { while (q.length) q.shift()(); };
  const ki = IS.label.indexOf('Kauaʻi'), pt = { layer: { getLatLng: () => ({ lat: IS.lat[ki], lng: IS.lon[ki] }) } };
  const m13 = fakeMap(13, IS.lat[ki], IS.lon[ki], 1440, 810);
  M.create(m13, iopts(m13, islandFetch()));
  for (let i = 0; i < 3; i++) { await settle(); flush(); }
  m13.fire('layeradd', pt);
  assert.equal(q.length, 0, 'zoom 13: no frame asked');
  const m7 = fakeMap(7, IS.lat[ki], IS.lon[ki], 1440, 810), p7 = M.create(m7, iopts(m7, islandFetch()));
  for (let i = 0; i < 3; i++) { await settle(); flush(); }
  m7.fire('layeradd', pt);
  assert.equal(q.length, 1, 'zoom 7, Kauaʻi a candidate: a frame asked'); flush();
  p7.set('places', false); flush();
  m7.fire('layeradd', pt);
  assert.equal(q.length, 0, 'Place names off: no frame asked');
});

test('G81 A-2: thin: island names (soft) do not count toward the label cap, so no city loses a place an island name does not cover', () => {
  const s1 = { x: 100, y: 100, w: 40, h: 15, soft: true }, c1 = { x: 300, y: 100, w: 40 }, s2 = { x: 100, y: 300, w: 40, h: 15, soft: true }, c2 = { x: 300, y: 300, w: 40 }, c3 = { x: 500, y: 300, w: 40 };
  assert.deepEqual(I.thin([s1, c1, s2, c2, c3], [], 2, null, 14), [s1, c1, s2, c2], 'two cities (the cap) and both island names');
  assert.deepEqual(I.thin([c1, c2, c3], [], 2, null, 14), [c1, c2]);
  assert.deepEqual(I.thin([c1, c2, c3, s1, s2], [], 2, null, 14), [c1, c2, s1, s2], 'island names after the cap is reached are still placed');
});

test('G81 A-8: decodeIslands refuses an island that ends before it starts', () => {
  const d = JSON.parse(JSON.stringify(ISLANDS)); d.islands[3] = ['X', 0, 0, 60, 50, 1];
  assert.throws(() => I.decodeIslands(d), /bad island/);
  d.islands[3] = ['X', 0, 0, 60, 60, 1]; assert.doesNotThrow(() => I.decodeIslands(d));
});

test('G81 B-2 create(): an island name never takes a national capital\'s place (the capital named as on production); a town in the same spot still gives way', async () => {
  const { M, flush } = loadWithFrames();
  const run = async (city) => {
    const map = fakeMap(7.9, OAHU[0], OAHU[1], 1440, 810), pl = M.create(map, iopts(map, islandFetch({ 'world-places.bin': placesAt([{ lat: OAHU[0], lon: OAHU[1], ...city }]) })));
    for (let i = 0; i < 4; i++) { await settle(); flush(); }
    return spanTexts(pl);
  };
  let n = await run({ mz10: 45, name: 'Capitalia', flags: 1 });
  assert.ok(n.includes('Capitalia') && !n.includes('Oʻahu'), 'a capital keeps its place: ' + n.join());
  n = await run({ mz10: 45, name: 'Smallton', rank: 3 });
  assert.ok(!n.includes('Smallton') && n.includes('Oʻahu'), 'a town gives way: ' + n.join());
  n = await run({ mz10: 45, name: 'Statecap', rank: 1 });
  assert.ok(n.includes('Oʻahu') && !n.includes('Statecap'), 'a state capital on the island itself gives way to its name (G84 round 3): ' + n.join());
  n = await run({ mz10: 45, name: 'Capitalia', flags: 1, lat: 21.1, lon: -157.0 });
  assert.ok(n.includes('Capitalia') && n.includes('Oʻahu'), 'a capital elsewhere: both: ' + n.join());
});

test('G84 A-8 create(): a state capital counts from 50,000 people; a capital that is not drawn leaves the island name its place', async () => {
  const { M, flush } = loadWithFrames();
  const pxLon = (px) => OAHU[1] + px / (256 * Math.pow(2, 7.9) / 360);
  const run = async (cities) => {
    const map = fakeMap(7.9, OAHU[0], OAHU[1], 1440, 810), pl = M.create(map, iopts(map, islandFetch({ 'world-places.bin': placesAt(cities.map((c) => ({ lat: OAHU[0], lon: OAHU[1], ...c }))) })));
    for (let i = 0; i < 4; i++) { await settle(); flush(); }
    return spanTexts(pl);
  };
  let n = await run([{ mz10: 45, name: 'Villageseat', rank: 1, pop: 2000 }]);
  assert.ok(n.includes('Oʻahu') && !n.includes('Villageseat'), 'a seat of 2,000 people is a town: the island name first: ' + n.join());
  n = await run([{ mz10: 45, name: 'Statecap', rank: 1, pop: 60000 }]);
  assert.ok(n.includes('Oʻahu') && !n.includes('Statecap'), 'a state capital of 60,000 on Oʻahu itself: the island named first (G84 round 3): ' + n.join());
  // a capital east of the island, itself dropped under a big city farther east: the island name keeps its place
  n = await run([{ mz10: 30, name: 'Bigcity', lon: pxLon(90), rank: 0, pop: 2000000 }, { mz10: 45, name: 'Capitalia', flags: 1, rank: 0, pop: 500000, lon: pxLon(40) }]);
  assert.ok(n.includes('Bigcity') && !n.includes('Capitalia'), 'the capital is not drawn: ' + n.join());
  assert.ok(n.includes('Oʻahu'), 'so it leaves no gap: ' + n.join());
});

test('G84 B-2 create(): an islet (named after zoom 5.4) gives way to a town; a large island still wins over it', async () => {
  const { M, flush } = loadWithFrames();
  const P = [40.0, -30.0];                                                 // open sea, nothing of the real file near
  const run = async (isles, city) => {
    const f = JSON.parse(JSON.stringify(ISLANDS));
    f.islands = isles.concat(f.islands); f.count = f.islands.length;
    const map = fakeMap(7, P[0], P[1], 1440, 810), pl = M.create(map, iopts(map, islandFetch({ 'islands.json': { json: f }, 'world-places.bin': placesAt([{ lat: P[0], lon: P[1], ...city }]) })));
    for (let i = 0; i < 4; i++) { await settle(); flush(); }
    return spanTexts(pl);
  };
  const town = { mz10: 45, name: 'Smalltown', rank: 3, pop: 5000 };
  let n = await run([['Isletta', P[0], P[1], 60, 120, 1]], town);
  assert.ok(n.includes('Smalltown') && !n.includes('Isletta'), 'an islet yields to the town: ' + n.join());
  n = await run([['Bigisle', P[0], P[1], 54, 120, 1]], town);
  assert.ok(n.includes('Bigisle') && !n.includes('Smalltown'), 'an island from 5.4 still wins over the town: ' + n.join());
  n = await run([['Isletta', P[0], P[1], 60, 120, 1]], { mz10: 45, name: 'Far', lat: P[0] + 3, lon: P[1] });
  assert.ok(n.includes('Isletta'), 'no town there: the islet is named: ' + n.join());
});

test('G84 B-2 create(): at most one island name per 55,000 square px (at least 8), the largest (first in the file) kept', async () => {
  const { M, flush } = loadWithFrames();
  const P = [40.0, -30.0], isles = [];
  for (let k = 0; k < 60; k++) isles.push(['Isle' + String.fromCharCode(97 + (k % 26)) + String.fromCharCode(97 + Math.floor(k / 26)), P[0] - 2 + (k % 10) * 0.45, P[1] - 5 + Math.floor(k / 10) * 1.6, 54, 120, 1]);
  const f = JSON.parse(JSON.stringify(ISLANDS)); f.islands = isles.concat(f.islands); f.count = f.islands.length;
  for (const [w, h, cap] of [[1908, 906, 31], [375, 812, 8]]) {
    const map = fakeMap(7, P[0], P[1], w, h), pl = M.create(map, iopts(map, islandFetch({ 'islands.json': { json: f } })));
    for (let i = 0; i < 4; i++) { await settle(); flush(); }
    const isl = pl.labels.children.filter((s) => !s.hidden && /place-island/.test(s.className)).map((s) => s.textContent);
    assert.ok(isl.length <= cap && isl.length >= Math.min(cap, 8), w + 'x' + h + ': ' + isl.length + ' island names, cap ' + cap);
    assert.equal(Math.max(I.ISLAND_MAX_MIN, Math.round(w * h / I.ISLAND_PX2)), cap);
    if (w > 1000) assert.ok(isl.includes('Isleaa'), 'the first in the file is kept');
  }
});

test('G84 B-2: thin caps the soft items at softMax, counting them apart from the others', () => {
  const s = (x) => ({ x, y: 100, w: 20, h: 15, soft: true }), c = (x) => ({ x, y: 300, w: 20 });
  const k = I.thin([s(50), c(50), s(150), c(150), s(250), c(250)], [], 10, null, 14, null, 2);
  assert.equal(k.filter((it) => it.soft).length, 2); assert.equal(k.filter((it) => !it.soft).length, 3);
  assert.equal(I.thin([s(50), s(150), s(250)], [], 10, null, 14, null).length, 3, 'no cap given: all');
});

test('G84 round 3 create(): a state capital beside a small island keeps its place; on a large island it gives way to that island\'s name; a national capital always keeps it', async () => {
  const { M, flush } = loadWithFrames();
  const P = [40.0, -30.0];
  const run = async (isles, city) => {
    const f = JSON.parse(JSON.stringify(ISLANDS));
    f.islands = isles.concat(f.islands); f.count = f.islands.length;
    const map = fakeMap(7, P[0], P[1], 1440, 810), pl = M.create(map, iopts(map, islandFetch({ 'islands.json': { json: f }, 'world-places.bin': placesAt([{ lat: P[0], lon: P[1], mz10: 45, ...city }]) })));
    for (let i = 0; i < 4; i++) { await settle(); flush(); }
    return spanTexts(pl);
  };
  const statecap = { name: 'Statecap', rank: 1, pop: 200000 }, natcap = { name: 'Natcap', rank: 0, flags: 1, pop: 200000 };
  let n = await run([['Smallisle', P[0], P[1], 54, 120, 1]], statecap);
  assert.ok(n.includes('Statecap') && !n.includes('Smallisle'), 'a small island (size unknown): the capital keeps its place: ' + n.join());
  n = await run([['Smallisle', P[0], P[1], 54, 120, 1]], { name: 'Villageseat', rank: 1, pop: 2000 });
  assert.ok(n.includes('Smallisle') && !n.includes('Villageseat'), 'a first-order seat of 2,000 people is a town: ' + n.join());
  n = await run([['Smallisle', P[0], P[1], 54, 120, 1]], { name: 'Bigtown', rank: 3, pop: 200000 });
  assert.ok(n.includes('Smallisle') && !n.includes('Bigtown'), 'a town of 200,000 that is no capital: the island first: ' + n.join());
  n = await run([['Bigisle', P[0], P[1], 54, 100, 1]], statecap);
  assert.ok(n.includes('Bigisle') && !n.includes('Statecap'), 'a large island (gone at 10.0, ~130 km across): its name first: ' + n.join());
  n = await run([['Bigisle', P[0] + 1.2, P[1], 54, 100, 1]], statecap);
  assert.ok(n.includes('Statecap'), 'the capital 89 km from that island\'s point (over 0.6 x its size): not on it: ' + n.join());
  n = await run([['Bigisle', P[0] + 0.25, P[1], 54, 100, 1], ['Brunyisle', P[0], P[1], 54, 120, 1]], statecap);
  assert.ok(n.includes('Statecap') && !n.includes('Brunyisle'), 'on Bigisle, beside a small island: still kept from that one (Hobart, Bruny Island): ' + n.join());
  n = await run([['Testgroup Islands', P[0], P[1], 54, 90, 0]], statecap);
  assert.ok(n.includes('Statecap') && !n.includes('TESTGROUP ISLANDS'), 'a group (its size is that of its outline) does not count: ' + n.join());
  n = await run([['Bigisle', P[0], P[1], 54, 100, 1]], natcap);
  assert.ok(n.includes('Natcap') && !n.includes('Bigisle'), 'a national capital always keeps its place: ' + n.join());
});

test('G84 round 3: a state capital is "on" a large island within 1.0 x its size across of its label point (labels overlapping at zoom 4.6)', async () => {
  const { M, flush } = loadWithFrames();
  const P = [40.0, -30.0];
  const across = 900 * 156543.03 * Math.cos(P[0] * Math.PI / 180) / Math.pow(2, 10) / 1000;          // gone at 10.0: ~105 km
  const dlon = (km) => km / (6371 * Math.PI / 180 * Math.cos(P[0] * Math.PI / 180));
  const run = async (km) => {
    const f = JSON.parse(JSON.stringify(ISLANDS));
    f.islands = [['Bigisle', P[0], P[1] + dlon(km), 40, 100, 1]].concat(f.islands); f.count = f.islands.length;
    const map = fakeMap(4.6, P[0], P[1], 1440, 810), pl = M.create(map, iopts(map, islandFetch({ 'islands.json': { json: f }, 'world-places.bin': placesAt([{ lat: P[0], lon: P[1], mz10: 45, name: 'Statecap', rank: 1, pop: 200000 }]) })));
    for (let i = 0; i < 4; i++) { await settle(); flush(); }
    return spanTexts(pl);
  };
  let n = await run(0.8 * across);
  assert.ok(n.includes('Bigisle') && !n.includes('Statecap'), '0.8 x its size from the point: on it, the island first: ' + n.join());
  n = await run(1.26 * across);
  assert.ok(n.includes('Statecap') && !n.includes('Bigisle'), '1.26 x: not on it, the capital keeps its place: ' + n.join());
});
