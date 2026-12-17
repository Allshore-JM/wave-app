'use strict';
// The overlay panel itself (plan section 37): the real render() and _syncUI() against the shared fake DOM
// (tests/ui/fakedom.js): its structure, the single play button, the model line, the Run / Updated / Next Update texts,
// the legend fed by the same functions as before, and the animal speed selector (menu, keyboard, outside press, aria).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Document, Element, memStorage } = require('../ui/fakedom.js');

// The fake DOM keeps className and classList apart and has no nodeValue / remove / 2-D canvas: four shims.
Object.defineProperty(Element.prototype, 'className', {
  configurable: true,
  get() { return [...this.classList.set].join(' '); },
  set(v) { this.classList.set = new Set(String(v).split(/\s+/).filter(Boolean)); }
});
Object.defineProperty(Element.prototype, 'nodeValue', { configurable: true, get() { return this._text; }, set(v) { this._text = String(v); } });
Element.prototype.remove = function () { if (this.parentNode) this.parentNode.removeChild(this); };
Element.prototype.getContext = function () { return { createImageData: (w, h) => ({ data: new Uint8ClampedArray(w * h * 4) }), putImageData() {} }; };
// a browser keeps an element's own text when a child is appended (the fake would drop it): keep it as a text node
const append0 = Element.prototype.appendChild;
Element.prototype.appendChild = function (c) {
  if (this._text && !this.children.length && this.tagName !== '#TEXT') { const t = this.doc.createTextNode(this._text); this._text = ''; append0.call(this, t); }
  return append0.call(this, c);
};
// and removeAttribute (the fake has none)
Element.prototype.removeAttribute = function (k) { this.attrs.delete(k); };
// and insertBefore (the fake has none): before ref, or at the end without one
Element.prototype.insertBefore = function (c, ref) {
  if (!ref) return this.appendChild(c);
  this.appendChild(c); this.children.pop();
  const i = this.children.indexOf(ref); this.children.splice(i < 0 ? this.children.length : i, 0, c); return c;
};

const HS = { lo: 0, hi: 15, legend: [0, 12], units: 'm', interpolation: 'bilinear' };
const RUN_UTC = '2026-10-07T06:00:00Z', PUB = '2026-10-07T11:33:25Z';
const NOW = Date.parse('2026-10-07T12:00:00Z');                               // 2 AM HST, the morning the run went live
function manifest(extra) {
  return Object.assign({ run: '2026100706', run_utc: RUN_UTC, published_utc: PUB, fields: { hs: HS },
    model: { name: 'NOAA/NCEP GFS-Wave (WAVEWATCH III) + GFS', fields: { hs: { label: 'Wave height' } } },
    frames: [...Array(81).keys()].map((i) => ({ step: 3 * i, valid_utc: new Date(Date.parse(RUN_UTC) + 3 * i * 3.6e6).toISOString() })) }, extra || {});
}

function world(o) {
  o = o || {};
  const loc0 = global.location; if (o.search) global.location = { search: o.search };   // the module reads ?ovdebug=1 at load
  const doc = new Document(), storage = memStorage(o.session);
  const ctl = doc.createElement('div'); ctl.classList.add('ov-ctl'); doc.body.appendChild(ctl); ctl.offsetHeight = o.ctlHeight || 0;
  const panel = doc.createElement('div'); panel.id = 'ovPanel'; ctl.appendChild(panel);
  const container = doc.createElement('div'); container.style = { setProperty() {}, removeProperty() {} }; doc.body.appendChild(container);
  const win = { innerHeight: o.innerHeight || 800, addEventListener() {}, removeEventListener() {},
    matchMedia: o.reduced ? (q) => ({ matches: /reduced-motion/.test(q) }) : undefined };
  const L = { GridLayer: { prototype: { initialize(x) { this.options = x; this._tiles = {}; } },
    extend(p) { function C(x) { p.initialize.call(this, x); } C.prototype = Object.assign({ setOpacity() {}, addTo() { return this; } }, p); return C; } },
    DomEvent: { disableClickPropagation() {}, disableScrollPropagation() {} } };
  const src = fs.readFileSync(path.join(__dirname, '..', '..', 'static_overlay', 'overlay.js'), 'utf8');
  try { new Function('L', 'document', 'sessionStorage', 'window', src)(L, doc, storage, win); }
  finally { if (o.search) { if (loc0 === undefined) delete global.location; else global.location = loc0; } }
  const I = win.AllshoreOverlay._internals;
  const map = { getContainer: () => container, getPane: () => ({}), getZoom: () => 6, on() {}, off() {}, removeLayer() {} };
  const ov = win.AllshoreOverlay.create(map, { base: 'https://x/gfswave/0p25/v1', panel, tz: 'Pacific/Honolulu', getUnit: () => o.unit || 'US',
    fmtTime: () => 'Oct 7, 03:00 PM', tzAbbr: () => 'HST', pageCycle: () => o.pageCycle || null, version: '9.9.9' });
  for (const k of ['_syncLook', '_unattribute', '_unbindReadout', '_attribute']) ov[k] = function () {};
  ov._dims = () => o.dims || { w: 1200, h: 800 };
  const m = manifest(o.manifest);
  ov.manifest = m; ov.pointer = { published_utc: m.published_utc }; ov.n = m.frames.length; ov.field = 'hs';
  ov.layer = { field: 'hs', entry: m.frames[3], _clip: true, hasFrame: () => true };
  ov.frameIndex = 3;
  return { doc, panel, ctl, container, storage, I, ov, m, win };
}
function withClock(fn) {
  const now0 = Date.now, tz0 = process.env.TZ;
  Date.now = () => NOW; process.env.TZ = 'Pacific/Honolulu';
  try { return fn(); } finally { Date.now = now0; if (tz0 === undefined) delete process.env.TZ; else process.env.TZ = tz0; }
}
const text = (el) => el.textContent.replace(/\s+/g, ' ').trim();
const all = (root, sel) => root.querySelectorAll(sel);
const headPlay = (root) => { const h = root.querySelector('.ov-head'); return h ? h.querySelector('.ov-play') : null; };   // (the fake has no descendant selectors)
// layout heights by box (the fake DOM has no layout): head 30, transport row 62, overview 14, details 120; a box = its children
const BOX_H = { 'ov-row ov-head': 30, 'ov-row ov-transport': 62, 'ov-overview': 14, 'ov-details': 120 };
function sizedLayout(w) {
  const create0 = w.doc.createElement.bind(w.doc);
  w.doc.createElement = (tag) => {
    const el = create0(tag);
    Object.defineProperty(el, 'offsetHeight', { configurable: true, set(v) { this._oh = v; }, get() {
      if (this._oh) return this._oh;
      if (BOX_H[this.className] !== undefined) return BOX_H[this.className];
      let n = 0; for (const c of this.children || []) n += c.offsetHeight || 0; return n;
    } });
    return el;
  };
  return w;
}

test('desktop: head = toggle + the model name; ONE play button, then the timeline and the speed selector; no first/prev/next/last, no speed numbers', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  const head = w.panel.querySelector('.ov-head');
  assert.deepEqual(head.children.map((c) => c.className), ['ov-toggle', 'ov-title ov-model']);
  assert.equal(text(head.children[1]), 'GFS-Wave (WAVEWATCH III)', 'the manifest name up to " + " without the agency prefix (owner, 2026-10-07), never the field again');
  const tog = w.panel.querySelector('.ov-toggle');
  assert.equal(tog.getAttribute('aria-expanded'), 'true'); assert.equal(tog.getAttribute('aria-controls'), 'ovDetails');
  const wrap = w.panel.querySelector('#ovDetails');
  assert.ok(wrap.classList.contains('ov-body') && wrap.querySelector('.ov-details'), 'the transport row outside the scroll box');
  assert.equal(all(w.panel, '.ov-play').length, 1, 'exactly one play button');
  const tr = w.panel.querySelector('.ov-transport');
  assert.deepEqual(tr.children.map((c) => c.className.split(' ')[0]), ['ov-btn', 'ov-ribbon-wrap', 'ov-speed']);
  assert.ok(tr.children[0].classList.contains('ov-play'));
  const over = wrap.children[1];
  assert.equal(over.className, 'ov-overview'); assert.deepEqual(over.children.map((c) => c.className), ['ov-timeline']);
  assert.equal(over.children[0].getAttribute('aria-label'), 'Forecast overview: the whole run');
  const t = text(w.panel);
  assert.ok(!t.includes('Valid:'), 'the Valid line is gone: the ribbon label carries the time');
  assert.ok(!/-(day|hour) forecast/.test(t), 'no run-length line (owner, 2026-10-07)');
  for (const g of ['⏮', '⏭', '▶▶', '◀']) assert.ok(!t.includes(g), g);
  assert.equal(all(w.panel, 'select').length, 0, 'no speed dropdown');
  assert.ok(!/\d×/.test(t), 'no speed number on screen: ' + t);
  assert.ok(!t.includes('Model overlay'));
}));

test('meta lines: Run (UTC, with the table\'s run), Updated and Next Update in the computer zone; shortly, newer, no publish time; updated in place', () => withClock(() => {
  const w = world({ pageCycle: { run: '2026100700' } }); w.ov.render({ state: 'ready' });
  const line = (cls) => text(w.panel.querySelector('.' + cls));
  assert.equal(line('ov-run'), 'Run: 2026-10-07 06Z (UTC) — the forecast table is on run 2026100700');
  assert.match(line('ov-upd'), /^Updated: 1:33\sAM HST$/);
  assert.match(line('ov-next'), /^Next Update: about 7:35\sAM HST$/);
  const nodes = [w.ov.ui.updText, w.ov.ui.nextText];
  Date.now = () => Date.parse('2026-10-07T17:40:00Z');                        // past the expected time
  w.ov._refreshRunLine();
  assert.equal(line('ov-next'), 'Next Update: expected shortly');
  assert.deepEqual([w.ov.ui.updText, w.ov.ui.nextText], nodes, 'the same text nodes (no rebuild)');
  w.ov.newerRun = { run: '2026100712' }; w.ov._refreshRunLine();
  assert.equal(line('ov-next'), 'Next Update: a newer run is available');
  const n = world({ manifest: { published_utc: undefined } });
  n.ov.pointer = { published_utc: PUB }; n.ov.render({ state: 'ready' });
  assert.equal(n.panel.querySelector('.ov-upd').hidden, true); assert.equal(n.panel.querySelector('.ov-next').hidden, true);
  assert.equal(text(n.panel.querySelector('.ov-run')), 'Run: 2026-10-07 06Z (UTC)');
  const s = world({ pageCycle: { model: 'SWAN' } }); s.ov.render({ state: 'ready' });
  assert.equal(text(s.panel.querySelector('.ov-run')), 'Run: 2026-10-07 06Z (UTC) — the forecast table is a PacIOOS SWAN run');
  const gl = world({ pageCycle: { model: 'GLWU' } }); gl.ov.render({ state: 'ready' });   // a Great Lakes station's table (plan section 50)
  assert.equal(text(gl.panel.querySelector('.ov-run')), 'Run: 2026-10-07 06Z (UTC) — the forecast table is a NOAA GLWU (Great Lakes) run');
  const nw = world({ pageCycle: { model: 'NWPS' } }); nw.ov.render({ state: 'ready' });   // an NWPS table (plan section 59; G41 A O02)
  assert.equal(text(nw.panel.querySelector('.ov-run')), 'Run: 2026-10-07 06Z (UTC) — the forecast table is a NOAA NWPS (nearshore) run');
}));

test('legend: the bar and the ticks come from the same functions as before (positions and labels unchanged), in the site unit', () => withClock(() => {
  for (const unit of ['US', 'Metric']) {
    const w = world({ unit }); w.ov.render({ state: 'ready' });
    const cv = w.panel.querySelector('.ov-legend').querySelector('canvas'); assert.equal(cv.width, 256); assert.equal(cv.height, 1);
    const want = w.I.legendTicks('hs', HS, unit), got = w.panel.querySelector('.ov-ticks').children;
    assert.deepEqual(got.map((s) => s.textContent), want.map((t) => t.label));
    assert.deepEqual(got.map((s) => s.style.left), want.map((t) => (t.pos * 100).toFixed(2) + '%'));
  }
}));

test('collapsed: the one-line summary (weekday, "Oct." date, time, zone; no field, no hour count) with the one play button in the head; the toggle reopens', () => withClock(() => {
  const w = world(); w.ov.collapsed = true; w.ov.render({ state: 'ready' });
  assert.equal(text(w.panel.querySelector('.ov-title')), 'Wed, Oct. 7, 03:00 PM HST', 'owner, 2026-10-07');
  assert.equal(w.panel.querySelector('.ov-title').className, 'ov-title');
  w.ov.target = 9; w.ov._syncUI();                                            // a seek pending: the requested time with its state
  assert.equal(text(w.panel.querySelector('.ov-title')), 'Wed, Oct. 7, 03:00 PM HST · loading…');
  w.ov.unavailable[w.ov._key(9)] = true; w.ov._syncUI();
  assert.equal(text(w.panel.querySelector('.ov-title')), 'Wed, Oct. 7, 03:00 PM HST · unavailable');
  w.ov.target = 3; w.ov._syncUI();
  assert.equal(w.panel.querySelector('#ovDetails'), null);
  assert.equal(all(w.panel, '.ov-play').length, 1, 'playback stays in reach'); assert.equal(w.ov.ui.play, headPlay(w.panel));
  assert.deepEqual(w.panel.querySelector('.ov-head').children.map((c) => c.className.split(' ').pop()), ['ov-toggle', 'ov-play-head', 'ov-title']);
  let calls = 0; w.ov.play = function () { calls++; this.playing = true; this._syncUI(); }; w.ov.pause = function () { calls++; this.playing = false; this._syncUI(); };
  w.ov.ui.play.dispatch('click'); assert.equal(w.ov.playing, true); assert.equal(w.ov.ui.play.textContent, '❚❚');
  w.ov.ui.play.dispatch('click'); assert.equal(w.ov.playing, false); assert.equal(calls, 2);
  w.panel.querySelector('.ov-toggle').dispatch('click');
  assert.ok(w.panel.querySelector('#ovDetails')); assert.equal(text(w.panel.querySelector('.ov-title')), 'GFS-Wave (WAVEWATCH III)');
  assert.equal(all(w.panel, '.ov-play').length, 1, 'expanded: only the one beside the ribbon'); assert.equal(headPlay(w.panel), null);
}));

test('phone sheet: opens as far as 40 % of the map holds (measured); folded, the head carries the one-line summary; the toggle only where opening shows more', () => withClock(() => {
  const w = world({ dims: { w: 375, h: 700 } }); w.ov.render({ state: 'ready' });
  const sheet = w.container.querySelector('.ov-sheet');
  assert.ok(sheet && sheet.getAttribute('role') === 'region'); assert.equal(w.panel.children.length, 0, 'the control keeps only the select');
  assert.ok(sheet.querySelector('#ovDetails'), 'expanded: 40 % of 700 px = 280 px');
  assert.equal(text(sheet.querySelector('.ov-title')), 'GFS-Wave (WAVEWATCH III)', 'open: the model, as on desktops (the time is in the ribbon label)');
  assert.equal(all(sheet, '.ov-model').length, 1, 'the model is named once (no line in the details any more)');
  assert.equal(text(sheet.querySelector('.ov-ribbon-now')), 'Wed, Oct 7 · 5 AM HST', 'frame 3 = +9 h = 15Z = 5 AM HST (the summary line uses the fixed clock text of this harness)');
  assert.equal(all(sheet, '.ov-play').length, 1);
  const s = sizedLayout(world({ dims: { w: 375, h: 240 } })); s.ov.render({ state: 'ready' });  // 40 % = 96 px < head + transport + overview
  const sh = s.container.querySelector('.ov-sheet');
  assert.equal(sh.querySelector('#ovDetails'), null, 'a short map: the one-line summary');
  assert.equal(all(sh, '.ov-play').length, 1); assert.ok(headPlay(sh), 'with the play button in the head');
  assert.equal(text(sh.querySelector('.ov-title')), 'Wed, Oct. 7, 03:00 PM HST', 'folded: the same one line as the desktop panel');
  assert.equal(sh.querySelector('.ov-toggle'), null, 'no toggle: opening could show nothing more (re-check RC-3)');
  assert.equal(s.ov.collapsed, undefined, 'folded by the size, nothing saved');
  const t = sizedLayout(world({ dims: { w: 375, h: 270 } })); t.ov.render({ state: 'ready' });   // 108 px: the transport row fits
  const th = t.container.querySelector('.ov-sheet');
  assert.ok(th.querySelector('.ov-transport'), 'opens by itself as far as it fits'); assert.equal(th.querySelector('.ov-details'), null);
  th.querySelector('.ov-toggle').dispatch('click'); assert.equal(t.ov.collapsed, true);
  const tf = t.container.querySelector('.ov-sheet');
  assert.equal(tf.querySelector('#ovDetails'), null); assert.ok(tf.querySelector('.ov-toggle'), 'folded by the viewer: the toggle reopens it');
  tf.querySelector('.ov-toggle').dispatch('click');
  assert.equal(t.ov.collapsed, false); assert.ok(t.container.querySelector('.ov-sheet').querySelector('.ov-transport'));
}));

test('the speed selector: the chosen animal (decorative image + accessible name), a listbox of three, choosing saves and closes', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  const btn = w.panel.querySelector('.ov-speed-btn'), menu = w.panel.querySelector('.ov-speed-menu');
  assert.equal(btn.getAttribute('aria-haspopup'), 'listbox'); assert.equal(btn.getAttribute('aria-expanded'), 'false');
  assert.equal(btn.getAttribute('aria-label'), 'Speed: Snail, 1× speed'); assert.equal(btn.title, 'Snail: 1× speed');
  assert.equal(btn.getAttribute('data-animal'), 'snail');
  const img = btn.querySelector('img'); assert.equal(img.src, '/overlay/snail.png?v=9.9.9'); assert.equal(img.alt, '');
  assert.equal(menu.getAttribute('role'), 'listbox'); assert.equal(menu.hidden, true);
  const opts = all(menu, '[role="option"]');
  assert.deepEqual(opts.map((o) => [o.getAttribute('data-speed'), o.getAttribute('aria-selected'), o.title]),
    [['1', 'true', 'Snail: 1× speed'], ['2', 'false', 'Fish: 2× speed'], ['4', 'false', 'Shark: 4× speed']]);
  assert.deepEqual(opts.map((o) => o.querySelector('img').src), ['/overlay/snail.png?v=9.9.9', '/overlay/fish.png?v=9.9.9', '/overlay/shark.png?v=9.9.9']);
  btn.dispatch('click');
  assert.equal(menu.hidden, false); assert.equal(btn.getAttribute('aria-expanded'), 'true');
  assert.equal(w.doc.activeElement, opts[0], 'focus on the chosen animal');
  assert.equal((w.doc.listeners.pointerdown || []).length, 1, 'an outside-press listener while open');
  opts[1].dispatch('click');                                                  // the fish
  assert.equal(w.ov.speed, 2); assert.equal(w.storage.read('allshore.overlay.v1').speed, 2);
  assert.equal(menu.hidden, true); assert.equal(btn.getAttribute('aria-expanded'), 'false'); assert.equal(w.doc.activeElement, btn);
  assert.equal((w.doc.listeners.pointerdown || []).length, 0, 'the listener goes with the menu');
  assert.equal(btn.getAttribute('data-animal'), 'fish'); assert.equal(btn.querySelector('img').src, '/overlay/fish.png?v=9.9.9');
  // the picture is asked for only when it changes: sync runs on every step, and img.src reads back absolute in a browser
  { const pic = btn.querySelector('img'); let sets = 0, val = pic.src; Object.defineProperty(pic, 'src', { configurable: true, get: () => 'https://site' + val, set: (v) => { sets++; val = v; } });
    for (let i = 0; i < 5; i++) w.ov.ui.speedSel.sync();
    assert.equal(sets, 0, 'the same picture is not asked for again'); delete pic.src; pic.src = val; }
  assert.equal(btn.getAttribute('aria-label'), 'Speed: Fish, 2× speed');
  assert.deepEqual(opts.map((o) => o.getAttribute('aria-selected')), ['false', 'true', 'false']);
}));

test('the speed selector by keyboard: arrows open and wrap, Home / End, Enter chooses, Escape closes back to the button, Tab closes', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  const btn = w.panel.querySelector('.ov-speed-btn'), menu = w.panel.querySelector('.ov-speed-menu'), opts = all(menu, '[role="option"]');
  const key = (el, k) => el.dispatch('keydown', { key: k });
  let ev = key(btn, 'ArrowDown'); assert.equal(menu.hidden, false); assert.equal(ev.defaultPrevented, true); assert.equal(w.doc.activeElement, opts[0]);
  key(menu, 'ArrowDown'); assert.equal(w.doc.activeElement, opts[1]);
  key(menu, 'ArrowDown'); key(menu, 'ArrowDown'); assert.equal(w.doc.activeElement, opts[0], 'wraps');
  key(menu, 'ArrowUp'); assert.equal(w.doc.activeElement, opts[2]);
  key(menu, 'Home'); assert.equal(w.doc.activeElement, opts[0]); key(menu, 'End'); assert.equal(w.doc.activeElement, opts[2]);
  ev = key(menu, 'Enter'); assert.equal(w.ov.speed, 4); assert.equal(menu.hidden, true); assert.equal(w.doc.activeElement, btn);
  assert.equal(ev._stop, true, 'the page never sees the key');
  key(btn, 'ArrowUp'); assert.equal(w.doc.activeElement, opts[2], 'opens on the chosen one');
  ev = key(menu, 'Escape'); assert.equal(menu.hidden, true); assert.equal(w.doc.activeElement, btn); assert.equal(w.ov.speed, 4);
  assert.equal(ev._stop, true, 'Escape stays in the menu (the page would close its windows)');
  key(btn, 'ArrowDown'); ev = key(menu, 'Tab'); assert.equal(menu.hidden, true); assert.equal(ev.defaultPrevented, false, 'Tab moves on');
  ev = key(btn, 'x'); assert.equal(menu.hidden, true); assert.equal(ev.defaultPrevented, false);
  key(btn, 'ArrowDown'); key(menu, ' '); assert.equal(menu.hidden, true, 'Space chooses too');
}));

test('the speed selector closes on a press outside (not inside), on a re-render and on unmount, leaving no listener', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  let btn = w.panel.querySelector('.ov-speed-btn'), menu = w.panel.querySelector('.ov-speed-menu');
  btn.dispatch('click');
  w.doc.fire('pointerdown', { target: menu.querySelector('img') }); assert.equal(menu.hidden, false, 'a press inside keeps it');
  w.doc.fire('pointerdown', { target: w.container }); assert.equal(menu.hidden, true, 'a press on the map closes it');
  assert.notEqual(w.doc.activeElement, btn, 'an outside press does not pull focus back');
  btn.dispatch('click'); assert.equal((w.doc.listeners.pointerdown || []).length, 1);
  w.ov.render({ state: 'ready' });
  assert.equal((w.doc.listeners.pointerdown || []).length, 0, 'a re-render closes the old menu');
  btn = w.panel.querySelector('.ov-speed-btn'); btn.dispatch('click');
  w.ov.unmount();
  assert.equal((w.doc.listeners.pointerdown || []).length, 0, 'unmount closes it'); assert.equal(w.panel.children.length, 0);
  assert.equal(w.panel.classList.contains('ov-playing'), false);
}));

test('the speed menu opens upward in the sheet, and on a desktop when it would leave the window', () => withClock(() => {
  const p = world({ dims: { w: 375, h: 700 } }); p.ov.render({ state: 'ready' });
  const ps = p.container.querySelector('.ov-speed'); ps.querySelector('.ov-speed-btn').dispatch('click');
  assert.ok(ps.classList.contains('ov-up'));
  const d = world({ innerHeight: 300 }); d.ov.render({ state: 'ready' });
  const ds = d.panel.querySelector('.ov-speed'); ds.querySelector('.ov-speed-menu').rect = { left: 0, top: 250, width: 60, height: 140 };
  ds.querySelector('.ov-speed-btn').dispatch('click'); assert.ok(ds.classList.contains('ov-up'), 'bottom 390 > window 300');
  const e = world({ innerHeight: 900 }); e.ov.render({ state: 'ready' });
  const es = e.panel.querySelector('.ov-speed'); es.querySelector('.ov-speed-menu').rect = { left: 0, top: 250, width: 60, height: 140 };
  es.querySelector('.ov-speed-btn').dispatch('click'); assert.equal(es.classList.contains('ov-up'), false);
}));

test('playing: the host carries ov-playing (the chosen animal moves) and the button says Pause; paused: neither', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  const play = w.panel.querySelector('.ov-play');
  assert.equal(play.textContent, '▶'); assert.equal(play.getAttribute('aria-label'), 'Play');
  w.ov.playing = true; w.ov._syncUI();
  assert.ok(w.panel.classList.contains('ov-playing')); assert.equal(play.textContent, '❚❚'); assert.equal(play.getAttribute('aria-label'), 'Pause');
  w.ov.playing = false; w.ov._syncUI();
  assert.equal(w.panel.classList.contains('ov-playing'), false); assert.equal(play.textContent, '▶');
  w.ov.playing = true; w.ov._syncUI(); w.ov.render({ state: 'ready' });
  assert.ok(w.panel.classList.contains('ov-playing'), 'a re-render keeps the look while playing');
}));

test('no room for the details (a very short map): the one-line summary with the play button in the head; nothing left that a later sync could touch', () => withClock(() => {
  const w = world({ ctlHeight: 900 }); w.ov.render({ state: 'ready' });       // a desktop control taller than the map allows
  assert.equal(w.panel.querySelector('#ovDetails'), null); assert.equal(w.ov.ui.speedSel, null);
  assert.equal(w.ov.ui.play, headPlay(w.panel), 'the one play button, in the head');
  assert.equal(w.ov.ui.collapsed, true); assert.equal(w.panel.querySelector('.ov-toggle'), null);
  assert.notEqual(w.ov.collapsed, true, 'a fold belongs to the size: never saved as a collapse');
  assert.equal(w.panel.querySelector('.ov-title').className, 'ov-title', 'the one line, not the model look (fresh check N9)');
  assert.equal(text(w.panel.querySelector('.ov-title')), 'Wed, Oct. 7, 03:00 PM HST');
  w.ov.playing = true; w.ov._syncUI(); w.ov._refreshRunLine();               // must not throw
  assert.equal(w.ov.ui.play.textContent, '❚❚');
}));

test('a phone turned sideways (step-4 F5): no room for the details -> the transport row stays; even less -> one line with the play button in the head; a fold is never saved', () => withClock(() => {
  // layout heights by box (the fake DOM has no layout): head 30, transport row 62, overview 14, details 120; a box = its children
  const H = { 'ov-row ov-head': 30, 'ov-row ov-transport': 62, 'ov-overview': 14, 'ov-details': 120 };
  const sized = (w) => {
    const create0 = w.doc.createElement.bind(w.doc);
    w.doc.createElement = (tag) => {
      const el = create0(tag);
      Object.defineProperty(el, 'offsetHeight', { configurable: true, set(v) { this._oh = v; }, get() {
        if (this._oh) return this._oh;
        if (H[this.className] !== undefined) return H[this.className];
        let s = 0; for (const c of this.children || []) s += c.offsetHeight || 0; return s;
      } });
      return el;
    };
    return w;
  };
  // 812 x 322 map: 40 % = 128 px holds head + transport + overview (106 + 2) but not the details
  const w = sized(world({ dims: { w: 812, h: 322 } })); w.ov.render({ state: 'ready' });
  const sheet = w.container.querySelector('.ov-sheet');
  assert.ok(sheet.querySelector('.ov-transport'), 'the transport row stays'); assert.ok(sheet.querySelector('.ov-overview'));
  assert.equal(sheet.querySelector('.ov-details'), null, 'the details go');
  assert.equal(all(sheet, '.ov-play').length, 1); assert.equal(headPlay(sheet), null);
  assert.ok(w.ov.ui.ribbon && w.ov.ui.rb && w.ov.ui.speedSel && w.ov.ui.slider, 'ribbon, speed and overview live');
  assert.equal(w.ov.ui.runText, null); assert.equal(w.ov.ui.unavail, null);
  assert.ok(sheet.querySelector('.ov-toggle'), 'the toggle can still fold it to one line');
  assert.notEqual(w.ov.collapsed, true);
  w.ov.target = 5; w.ov._syncUI(); w.ov._refreshRunLine();                    // must not throw
  // 812 x 240: 40 % = 96 px cannot hold the transport row either -> one line, the play button in the head
  const s = sized(world({ dims: { w: 812, h: 240 } })); s.ov.render({ state: 'ready' });
  const sh = s.container.querySelector('.ov-sheet');
  assert.equal(sh.querySelector('#ovDetails'), null); assert.equal(all(sh, '.ov-play').length, 1);
  assert.equal(s.ov.ui.play, headPlay(sh)); assert.equal(s.ov.ui.ribbon, null);
  assert.notEqual(s.ov.collapsed, true, 'not saved');
  // the same overlay on a taller map (turned upright): everything is back
  s.ov._dims = () => ({ w: 375, h: 700 }); s.ov.render({ state: 'ready' });
  const up = s.container.querySelector('.ov-sheet');
  assert.ok(up.querySelector('.ov-details'), 'the details are back'); assert.ok(up.querySelector('.ov-transport'));
  assert.equal(headPlay(up), null); assert.equal(all(up, '.ov-play').length, 1);
  // the toggle is the viewer's choice: it stays across sizes
  up.querySelector('.ov-toggle').dispatch('click'); assert.equal(s.ov.collapsed, true);
  s.ov._dims = () => ({ w: 812, h: 322 }); s.ov.render({ state: 'ready' });
  const side = s.container.querySelector('.ov-sheet'); assert.equal(side.querySelector('#ovDetails'), null); assert.ok(headPlay(side));
  s.ov._dims = () => ({ w: 375, h: 700 }); s.ov.render({ state: 'ready' });
  assert.equal(s.container.querySelector('.ov-sheet').querySelector('#ovDetails'), null, 'still folded: the viewer chose it');
  s.container.querySelector('.ov-sheet').querySelector('.ov-toggle').dispatch('click');
  assert.equal(s.ov.collapsed, false); assert.ok(s.container.querySelector('.ov-sheet').querySelector('.ov-details'));
}));

test('a sheet built after the desktop panel measures its ribbon in place (step-4 F4): the left offset first; a late change re-measures once, never in a loop', () => withClock(() => {
  const w = world();
  const props = {}; w.container.style = { setProperty(k, v) { props[k] = v; }, removeProperty(k) { delete props[k]; } };
  // the sheet runs from --ov-sheet-left to the map's right edge: its ribbon gets that width less 166 px of row and padding
  const create0 = w.doc.createElement.bind(w.doc);
  w.doc.createElement = (tag) => {
    const el = create0(tag);
    Object.defineProperty(el, 'clientWidth', { configurable: true, get() { return this.classList.contains('ov-ribbon') ? 375 - (parseFloat(props['--ov-sheet-left']) || 0) - 166 : 0; } });
    return el;
  };
  w.ov._stackWidth = () => 45;
  w.ov.render({ state: 'ready' });                                            // the desktop panel: no sheet, no offset
  assert.equal(props['--ov-sheet-left'], undefined);
  let renders = 0; const r0 = w.ov.render; w.ov.render = function (st) { renders++; return r0.call(this, st); };
  w.ov._dims = () => ({ w: 375, h: 700 }); w.ov.render({ state: 'ready' });  // the window became a phone: the sheet
  assert.equal(renders, 1, 'measured right the first time'); assert.equal(w.ov.ui.ribbonW, 375 - 51 - 166);
  // the zoom column widens while the sheet is built (the end of the render sees another offset): one rebuild at the new width
  let calls = 0; w.ov._stackWidth = () => (++calls > 1 ? 95 : 45);
  renders = 0; w.ov.render({ state: 'ready' });
  assert.equal(renders, 2); assert.equal(w.ov.ui.ribbonW, 375 - 101 - 166);
  // a small change at the end (the column 5 px wider): no rebuild, the track re-placed at the new width
  let c2 = 0; w.ov._stackWidth = () => (++c2 > 1 ? 50 : 45);
  renders = 0; w.ov.render({ state: 'ready' });
  assert.equal(renders, 1); assert.equal(w.ov.ui.ribbonW, 375 - 56 - 166);
  assert.equal(w.ov.ui.track.style.transform, 'translateX(' + (w.ov.ui.ribbonW / 2 - w.ov.ui.rb.offset) + 'px)');
  // a layout that keeps changing: one rebuild, then it stops
  let k = 0; w.ov._stackWidth = () => (k++ % 2 ? 95 : 45);
  renders = 0; w.ov.render({ state: 'ready' });
  assert.equal(renders, 2, 'never a loop');
}));

test('a short desktop window (step-4 F5): the details scroll box takes the room above the zoom stack; too little -> the transport row stays, the details go', () => withClock(() => {
  // heights by box: head 30, transport 62, overview 14, details 120; the control = its panel + 12 px of padding
  const H = { 'ov-row ov-head': 30, 'ov-row ov-transport': 62, 'ov-overview': 14, 'ov-details': 120 };
  const sized = (w) => {
    const create0 = w.doc.createElement.bind(w.doc);
    const height = function () { if (H[this.className] !== undefined) return H[this.className]; let s = 0; for (const c of this.children || []) s += c.offsetHeight || 0; return s; };
    w.doc.createElement = (tag) => { const el = create0(tag); Object.defineProperty(el, 'offsetHeight', { configurable: true, get: height, set() {} }); return el; };
    Object.defineProperty(w.ctl, 'offsetHeight', { configurable: true, get() { return w.panel.children.reduce((s, c) => s + (c.offsetHeight || 0), 0) + 12; }, set() {} });
    w.ov._stackHeight = () => 200;
    return w;
  };
  // 1200 x 420: above the stack 420 - 200 - 20 - 8 = 192 px; the control without its details 118 -> 74 px for the details
  const w = sized(world({ dims: { w: 1200, h: 420 } })); w.ov.render({ state: 'ready' });
  const det = w.panel.querySelector('.ov-details');
  assert.ok(det, 'the details stay'); assert.equal(det.style.maxHeight, '74px');
  // 1200 x 380: 34 px would be left for the details: they go, the transport row stays (play, ribbon, speed)
  const s = sized(world({ dims: { w: 1200, h: 380 } })); s.ov.render({ state: 'ready' });
  assert.equal(s.panel.querySelector('.ov-details'), null); assert.ok(s.panel.querySelector('.ov-transport'));
  assert.equal(all(s.panel, '.ov-play').length, 1); assert.equal(headPlay(s.panel), null); assert.ok(s.ov.ui.ribbon);
}));

test('loading and error states keep their texts; Retry remounts', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'loading' });
  assert.equal(text(w.panel), 'Loading model frame…');
  let mounted = null; w.ov.mount = (f) => { mounted = f; };
  w.ov.render({ state: 'error', message: 'frames unreachable' });
  assert.equal(text(w.panel), 'Overlay unavailable: frames unreachable Retry');
  w.panel.querySelector('.ov-retry').dispatch('click'); assert.equal(mounted, 'hs');
}));

// ---- the compass ribbon (step 3) ----
const dispatch = (el, type, ev) => el.dispatch(type, Object.assign({ clientX: 0, clientY: 0, button: 0, pointerId: 1, key: '' }, ev || {}));
const wait = (ms) => new Promise((r) => setTimeout(r, ms));

test('ribbon: the DOM (label above a fixed pointer, the track laid out by the frames\' times), aria slider, the label text and the transform', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  const ui = w.ov.ui, rb = w.panel.querySelector('.ov-ribbon');
  assert.equal(rb.getAttribute('role'), 'slider'); assert.equal(rb.tabIndex, 0); assert.equal(rb.getAttribute('aria-label'), 'Forecast time');
  assert.equal(rb.getAttribute('aria-valuemin'), '0'); assert.equal(rb.getAttribute('aria-valuemax'), '80');
  assert.equal(rb.getAttribute('aria-valuenow'), '3'); assert.equal(rb.getAttribute('aria-valuetext'), 'Wednesday, Oct 7, 5 AM HST (+9 h)');
  assert.deepEqual(rb.children.map((c) => c.className), ['ov-ribbon-track', 'ov-ribbon-line', 'ov-ribbon-pointer']);
  const now = w.panel.querySelector('.ov-ribbon-now');
  assert.equal(text(now), 'Wed, Oct 7 · 5 AM HST'); assert.equal(ui.stateEl.hidden, true);
  assert.equal(ui.ribbonW, w.I.RIBBON_FALLBACK_W, 'no layout in the fake DOM: the fallback width');
  const L = w.I.ribbonLayout(w.m.frames, w.m.run_utc, 'Pacific/Honolulu', w.I.ribbonScale(ui.ribbonW));
  assert.equal(ui.track.style.width, L.width + 'px');
  const days = ui.track.children.filter((c) => c.classList.contains('ov-rb-day')), ticks = ui.track.children.filter((c) => c.classList.contains('ov-rb-tick'));
  assert.deepEqual(days.map((d) => [d.textContent, d.style.left]), L.days.map((d) => [d.text, d.x + 'px']));
  assert.ok(days.every((d) => /^[A-Z][a-z]{2} \d{1,2}$/.test(d.textContent)), 'the ribbon\'s own day labels stay "Oct 8" (no weekday)');
  assert.equal(ticks.length, L.ticks.length); assert.equal(ticks.filter((t) => t.classList.contains('ov-rb-major')).length, L.ticks.filter((t) => t.major).length);
  assert.equal(ui.rb.offset, L.xs[3]); assert.equal(ui.track.style.transform, 'translateX(' + (ui.ribbonW / 2 - L.xs[3]) + 'px)');
  assert.equal(ui.track.style.transition, 'transform 150ms ease-out');
  // a jump wider than the viewport (Home) moves without a transition; the overview thumb follows
  w.ov.target = 40; w.ov.frameIndex = 40; w.ov.layer.entry = w.m.frames[40]; w.ov._syncUI();
  assert.equal(ui.track.style.transition, 'none'); assert.equal(ui.rb.offset, L.xs[40]); assert.equal(ui.slider.value, '120');
  assert.equal(rb.getAttribute('aria-valuenow'), '40');
}));

test('ribbon: a pending frame shows the REQUESTED time with "loading…", an unavailable one says so, the drawn frame stays', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  const ui = w.ov.ui;
  w.ov.target = 5; w.ov._syncUI();                                            // requested +15 h, drawn +9 h
  assert.equal(text(w.panel.querySelector('.ov-ribbon-now')), 'Wed, Oct 7 · 11 AM HST loading…');
  assert.equal(ui.ribbon.getAttribute('aria-valuenow'), '5', 'the slider reports the requested frame (re-check U2)');
  assert.equal(ui.stateEl.hidden, false); assert.equal(ui.ribbon.getAttribute('aria-valuetext'), 'Wednesday, Oct 7, 11 AM HST (+15 h), loading');
  assert.equal(ui.rb.offset, ui.layout.xs[5], 'the pointer sits on the requested frame');
  assert.equal(w.ov.layer.entry, w.m.frames[3], 'the picture is still the drawn frame');
  w.ov.unavailable[w.ov._key(5)] = true; w.ov._syncUI();
  assert.equal(text(w.panel.querySelector('.ov-ribbon-now')), 'Wed, Oct 7 · 11 AM HST unavailable');
  assert.match(ui.ribbon.getAttribute('aria-valuetext'), /, unavailable$/);
  w.ov.target = 3; w.ov._syncUI(); assert.equal(ui.stateEl.hidden, true);
}));

test('ribbon: a drag pauses, moves the track with the pointer, seeks the frame under the pointer (once per frame crossed) and snaps on release', async () => withClock(async () => {
  const w = world(); w.ov.render({ state: 'ready' });
  const ui = w.ov.ui, rb = ui.ribbon, seeks = []; w.ov.seek = (i) => { seeks.push(i); w.ov.target = i; };
  w.ov.playing = true; w.ov.pause = function () { this.playing = false; };
  rb.rect = { left: 100, top: 0, width: ui.ribbonW, height: 40 };
  let ev = dispatch(rb, 'pointerdown', { clientX: 200 });
  assert.equal(w.ov.playing, true, 'a press alone does not pause: it may still be a swipe (re-check RC-1)');
  assert.equal(ev.defaultPrevented, true); assert.equal(ev._stop, true, 'the map never sees the press');
  assert.ok(rb.log.includes('capture:1')); assert.equal(w.doc.activeElement, rb);
  const px = ui.layout.pxPerHour, x0 = ui.rb.offset;
  dispatch(rb, 'pointermove', { clientX: 200 - 6 * px });                     // dragged left = 6 h later (past 10 px sideways: a scrub)
  assert.equal(w.ov.playing, false, 'a scrub pauses');
  assert.ok(Math.abs(ui.rb.offset - (x0 + 6 * px)) < 1e-9); assert.equal(ui.track.style.transition, 'none');
  assert.equal(ui.track.style.transform, 'translateX(' + (ui.ribbonW / 2 - ui.rb.offset) + 'px)');
  dispatch(rb, 'pointermove', { clientX: 200 - 7 * px }); dispatch(rb, 'pointermove', { clientX: 200 - 8 * px });
  const mid = ui.rb.offset; w.ov.target = 2; w.ov._syncUI();
  assert.equal(ui.rb.offset, mid, 'a sync during the drag never moves the ribbon under the finger'); w.ov.target = 3;
  await wait(40);
  assert.deepEqual(seeks, [6], 'one seek, for the frame nearest the LATEST position (+17 h -> +18 h), not one per move');
  dispatch(rb, 'pointermove', { clientX: 200 - 12.2 * px }); await wait(40);
  assert.deepEqual(seeks, [6, 7]);
  dispatch(rb, 'pointerup', { clientX: 200 - 12.2 * px });
  assert.equal(ui.rb.dragging, false); assert.equal(ui.rb.offset, ui.layout.xs[7], 'snapped to the nearest frame');
  assert.equal(ui.track.style.transition, 'transform 120ms ease-out'); assert.deepEqual(seeks, [6, 7], 'the release repeats no seek');
  // a tap picks the frame under the finger: 9 h right of the centre
  dispatch(rb, 'pointerdown', { clientX: 100 + ui.ribbonW / 2 + 9 * px }); dispatch(rb, 'pointerup', { clientX: 100 + ui.ribbonW / 2 + 9 * px });
  assert.equal(seeks[seeks.length - 1], 10, '+30 h: three frames later than +21 h');
  const r = dispatch(rb, 'pointerdown', { clientX: 300, button: 2 }); assert.equal(r.defaultPrevented, false, 'a right button is ignored');
  // a move queued on the old panel never seeks after the panel was rebuilt
  const n0 = seeks.length; dispatch(rb, 'pointerdown', { clientX: 300 }); dispatch(rb, 'pointermove', { clientX: 240 });
  w.ov.render({ state: 'ready' }); await wait(40);
  assert.equal(seeks.length, n0, 'the stale queued scrub was dropped');
}));

test('ribbon: the wheel scrolls it sideways (a vertical wheel is left alone) and snaps when it stops; keys step, jump and page', async () => withClock(async () => {
  const w = world(); w.ov.render({ state: 'ready' });
  const ui = w.ov.ui, rb = ui.ribbon, calls = [];
  w.ov.seek = (i) => { calls.push(['seek', i]); w.ov.target = i; }; w.ov.step = (d) => calls.push(['step', d]);
  let ev = dispatch(rb, 'wheel', { deltaX: 0, deltaY: 40, deltaMode: 0 });
  assert.equal(ev.defaultPrevented, false, 'vertical: the details box scrolls'); assert.equal(ui.rb.offset, ui.layout.xs[3]);
  ev = dispatch(rb, 'wheel', { deltaX: 13, deltaY: 2, deltaMode: 0 });
  assert.equal(ev.defaultPrevented, true); assert.equal(ui.rb.offset, ui.layout.xs[3] + 13);
  await wait(200);
  assert.equal(ui.rb.offset, ui.layout.xs[4], 'snapped to the nearest frame once the wheel stopped');
  assert.deepEqual(calls, [['seek', 4]]);
  ev = dispatch(rb, 'wheel', { deltaX: 0, deltaY: 13, deltaMode: 0, shiftKey: true }); assert.equal(ev.defaultPrevented, true, 'shift + wheel scrolls sideways');
  await wait(200); const o4 = ui.rb.offset;
  ev = dispatch(rb, 'wheel', { deltaX: 5, deltaY: 40, deltaMode: 0 });
  assert.equal(ev.defaultPrevented, false, 'a mostly vertical wheel is left alone'); assert.equal(ui.rb.offset, o4);
  calls.length = 0;
  ev = dispatch(rb, 'keydown', { key: 'ArrowRight' }); assert.deepEqual(calls, [['step', 1]]); assert.equal(ev.defaultPrevented, true); assert.equal(ev._stop, true);
  dispatch(rb, 'keydown', { key: 'ArrowLeft' }); dispatch(rb, 'keydown', { key: 'ArrowUp' }); dispatch(rb, 'keydown', { key: 'ArrowDown' });
  assert.deepEqual(calls.slice(1), [['step', -1], ['step', 1], ['step', -1]]);
  calls.length = 0; w.ov.target = 3;
  dispatch(rb, 'keydown', { key: 'End' }); dispatch(rb, 'keydown', { key: 'Home' }); dispatch(rb, 'keydown', { key: 'PageUp' }); dispatch(rb, 'keydown', { key: 'PageDown' });
  assert.deepEqual(calls, [['seek', 80], ['seek', 0], ['seek', 8], ['seek', 0]]);
  ev = dispatch(rb, 'keydown', { key: 'x' }); assert.equal(ev.defaultPrevented, false);
}));

test('ribbon: the overview slider beneath scrubs too (pausing), and the collapsed fold leaves no ribbon for a later sync to touch', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  const seeks = []; w.ov.seek = (i) => { seeks.push(i); w.ov.target = i; }; w.ov.playing = true; w.ov.pause = function () { this.playing = false; };
  const sl = w.ov.ui.slider; sl.value = '27'; sl.dispatch('input');
  assert.deepEqual(seeks, [9]); assert.equal(w.ov.playing, false);
  const f = world({ ctlHeight: 900 }); f.ov.render({ state: 'ready' });
  assert.equal(f.ov.ui.ribbon, null); assert.equal(f.ov.ui.rb, null); f.ov.target = 5; f.ov._syncUI();
  assert.equal(f.ov._ribbonLabel().text, 'Wed, Oct 7 · 11 AM HST', 'the label still computes without a ribbon (the sheet title, tests)');
}));

test('ribbon: a resize re-measures; a width change beyond 8 px rebuilds at the new scale', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  const ui = w.ov.ui; let renders = 0; const render0 = w.ov.render; w.ov.render = function (st) { renders++; return render0.call(this, st); };
  ui.ribbon.clientWidth = ui.ribbonW + 5; w.ov._ribbonMeasure(); assert.equal(renders, 0); assert.equal(w.ov.ui.ribbonW, ui.ribbonW);
  w.ov.ui.ribbon.clientWidth = 300; w.ov._ribbonMeasure(); assert.equal(renders, 1);
}));

test('ribbon: under reduced motion the ribbon moves without a transition (also when a step is a short one)', () => withClock(() => {
  const w = world({ reduced: true }); w.ov.render({ state: 'ready' });
  w.ov.target = 4; w.ov._syncUI();
  assert.equal(w.ov.ui.track.style.transition, 'none');
  const n = world(); n.ov.render({ state: 'ready' }); n.ov.target = 4; n.ov._syncUI();
  assert.equal(n.ov.ui.track.style.transition, 'transform 150ms ease-out', 'a short step glides otherwise');
  n.ov.playing = true; n.ov.speed = 4; n.ov.target = 5; n.ov._syncUI();
  assert.equal(n.ov.ui.track.style.transition, 'none', 'at the shark speed every step is a jump');
}));

test('resize (step-4 F4): the window and the map container are watched besides the map event; one handling per size; Off unbinds', async () => {
  // The page has Leaflet re-read the map size before invalidateSize(), so the map's own 'resize' event does not fire on a
  // window resize or a rotation: without these watchers the panel kept the sheet on a desktop-sized window.
  const w = world();
  const winL = {}; w.win.addEventListener = (ev, fn) => { (winL[ev] = winL[ev] || []).push(fn); };
  w.win.removeEventListener = (ev, fn) => { winL[ev] = (winL[ev] || []).filter((f) => f !== fn); };
  const ros = [];
  w.win.ResizeObserver = function (cb) { this.cb = cb; this.observed = []; this.disconnected = false; ros.push(this); };
  w.win.ResizeObserver.prototype.observe = function (el) { this.observed.push(el); };
  w.win.ResizeObserver.prototype.disconnect = function () { this.disconnected = true; };
  const mapL = {}; w.ov.map.on = (ev, fn) => { (mapL[ev] = mapL[ev] || []).push(fn); }; w.ov.map.off = (ev, fn) => { mapL[ev] = (mapL[ev] || []).filter((f) => f !== fn); };
  let dims = { w: 1200, h: 800 }, checks = 0, renders = 0, measures = 0;
  w.ov._dims = () => dims; w.ov._checkRes = () => { checks++; }; w.ov._sizeAttribution = () => {};
  w.ov.render({ state: 'ready' });
  w.ov._bindMap();
  assert.equal(winL.resize.length, 1); assert.equal(winL.orientationchange.length, 1);
  assert.equal(ros.length, 1); assert.deepEqual(ros[0].observed, [w.container]);
  const r0 = w.ov.render, m0 = w.ov._ribbonMeasure;
  w.ov.render = function (st) { renders++; return r0.call(this, st); };
  w.ov._ribbonMeasure = function () { measures++; return m0.call(this); };
  ros[0].cb(); await wait(150);
  assert.deepEqual([renders, checks, measures], [0, 0, 0], 'the observer\'s first report (the size it started with) does nothing');
  // the window becomes a phone: three reports, one handling, and the panel moves into the sheet
  dims = { w: 375, h: 700 };
  winL.resize[0](); ros[0].cb(); winL.orientationchange[0]();
  await wait(150);
  assert.deepEqual([renders, checks], [1, 1]); assert.ok(w.container.querySelector('.ov-sheet'), 'the sheet');
  mapL.resize.forEach((f) => f()); assert.equal(renders, 1, 'the map\'s own event for the same size: nothing more');
  // the phone's map gets shorter (a browser bar): the sheet is rebuilt, its cap follows the map height
  dims = { w: 375, h: 600 }; ros[0].cb(); await wait(150);
  assert.equal(renders, 2); assert.ok(w.container.querySelector('.ov-sheet'));
  // back to a desktop size, reported by the map event this time: the panel returns to the control
  dims = { w: 1200, h: 800 }; mapL.resize.forEach((f) => f());
  assert.equal(renders, 3); assert.equal(w.container.querySelector('.ov-sheet'), null); assert.ok(w.panel.querySelector('#ovDetails'));
  ros[0].cb(); await wait(150); assert.equal(renders, 3, 'the observer reporting a size already handled: nothing');
  // a desktop HEIGHT change re-renders (the room for the details follows the map's height: G26 B-1) ...
  dims = { w: 1200, h: 700 }; ros[0].cb(); await wait(150);
  assert.deepEqual([renders, measures], [4, 0]);
  // ... a width-only change (the panel's width is fixed) re-measures the ribbon without a rebuild
  dims = { w: 1180, h: 700 }; ros[0].cb(); await wait(150);
  assert.deepEqual([renders, measures], [4, 1]);
  // Off: every watcher removed and a pending report dropped
  dims = { w: 800, h: 600 }; winL.resize[0]();
  w.ov.unmount();
  assert.equal(winL.resize.length, 0); assert.equal(winL.orientationchange.length, 0); assert.equal(ros[0].disconnected, true);
  assert.equal((mapL.resize || []).length, 0);
  await wait(150); assert.deepEqual([renders, measures, checks], [4, 1, 5]);
});

// ---- G26 fix round (step 6) ----
test('G26 A-P2-2: a tap whose finger rolls 2 px just before lifting stays on the tapped frame (the queued rAF scrub is dropped at the release)', async () => withClock(async () => {
  const w = world(); w.ov.render({ state: 'ready' });
  const ui = w.ov.ui, rb = ui.ribbon, seeks = []; w.ov.seek = (i) => { seeks.push(i); w.ov.target = i; };
  rb.rect = { left: 100, top: 0, width: ui.ribbonW, height: 40 };
  const px = ui.layout.pxPerHour, centre = 100 + ui.ribbonW / 2;
  dispatch(rb, 'pointerdown', { clientX: centre + 9 * px });
  dispatch(rb, 'pointermove', { clientX: centre + 9 * px + 2 });
  dispatch(rb, 'pointerup', { clientX: centre + 9 * px + 2 });
  assert.equal(seeks[seeks.length - 1], 6, 'the tap picked the frame under the finger (+18 h)');
  await wait(60);                                                            // the rAF queued by the 2-px move has fired by now
  assert.deepEqual(seeks, [6], 'nothing after the release'); assert.equal(w.ov.target, 6); assert.equal(ui.rb.offset, ui.layout.xs[6]);
}));

test('G26 A-P2-3: a gesture the browser cancels (or a lost capture) is never a tap: it stays on the frame it started from', () => withClock(() => {
  for (const ev of ['pointercancel', 'lostpointercapture']) {
    const w = world(); w.ov.render({ state: 'ready' });
    const ui = w.ov.ui, rb = ui.ribbon, seeks = []; w.ov.seek = (i) => { seeks.push(i); w.ov.target = i; };
    rb.rect = { left: 100, top: 0, width: ui.ribbonW, height: 40 };
    const px = ui.layout.pxPerHour, centre = 100 + ui.ribbonW / 2;
    dispatch(rb, 'pointerdown', { clientX: centre + 9 * px, clientY: 20 });
    dispatch(rb, ev, { clientX: centre + 9 * px + 2, clientY: 60 });
    assert.deepEqual(seeks.filter((s) => s !== 3), [], ev + ': no jump to the frame under the finger (' + JSON.stringify(seeks) + ')');
    assert.equal(ui.rb.offset, ui.layout.xs[3], ev + ': the ribbon snaps back to its frame');
  }
  const css = fs.readFileSync(path.join(__dirname, '..', '..', 'static_overlay', 'overlay.css'), 'utf8');
  assert.match(css, /\.ov-ribbon \{[^}]*touch-action: none/, 'nothing scrolls under the ribbon: the browser never takes a swipe on it');
  // the pointer's navy edge (A-P3-1), the coarse targets (A-P3-4) and the hidden status node (re-check RC-7, RC-8 h)
  assert.match(css, /\.ov-ribbon-line \{[^}]*box-shadow: 0 0 0 1px #1d2b4f/);
  assert.match(css, /\.ov-ribbon-pointer \{[^}]*drop-shadow\(1px 0 0 #1d2b4f\) drop-shadow\(-1px 0 0 #1d2b4f\)/);
  assert.match(css, /@media \(pointer: coarse\)[^@]*\.ov-toggle \{ min-width: 28px; min-height: 28px; \} \.ov-timeline \{ height: 24px; \}/);
  assert.match(css, /\.ov-sr \{[^}]*position: absolute; width: 1px; height: 1px;[^}]*overflow: hidden;/);
  // G30-1: the model dropdown keeps the head line's height (18 px with a mouse, the toggle's 28 px on touch), or the panel
  // folds one size early (phone landscape and short desktop maps lost the ribbon and the time)
  assert.match(css, /\.ov-ctl select\.ov-model-sel, \.ov-sheet select\.ov-model-sel \{[^}]*padding: 0 4px; margin: -1px 0;/);
  assert.ok(!/select\.ov-model-sel \{[^}]*[^-]height: \d/.test(css), 'no fixed height: a larger minimum font grows the select unclipped (re-check R-1)');
  assert.match(css, /\.ov-head \.ov-toggle \+ select\.ov-model-sel \{ margin: -0\.5em 0; \}/, 'beside the toggle the select never sets the head line\'s height, at any minimum font size (2.17.4 / 2.17.5)');
  assert.match(css, /@media \(pointer: coarse\)[^@]*select\.ov-model-sel \{ min-height: 28px; \} \.ov-retry, \.ov-update \{ min-height: 28px; \}/);
}));

test('G26 B-1: on a desktop the room for the details is measured from where the control starts in the map (below the brand)', () => withClock(() => {
  const H = { 'ov-row ov-head': 30, 'ov-row ov-transport': 62, 'ov-overview': 14, 'ov-details': 120 };
  const sized = (w, top) => {
    const create0 = w.doc.createElement.bind(w.doc);
    const height = function () { if (H[this.className] !== undefined) return H[this.className]; let s = 0; for (const c of this.children || []) s += c.offsetHeight || 0; return s; };
    w.doc.createElement = (tag) => { const el = create0(tag); Object.defineProperty(el, 'offsetHeight', { configurable: true, get: height, set() {} }); return el; };
    Object.defineProperty(w.ctl, 'offsetHeight', { configurable: true, get() { return w.panel.children.reduce((s, c) => s + (c.offsetHeight || 0), 0) + 12; }, set() {} });
    w.ctl.rect = { left: 10, top: 50 + top, width: 340, height: 1 }; w.container.rect = { left: 0, top: 50, width: 1200, height: 900 };   // the map 50 px down the page
    w.ov._stackHeight = () => 200;
    return w;
  };
  // the control starts 80 px down (the brand above it): 470 - 200 - 10 - 80 - 8 = 172 px; the control without details 118 -> 54
  const a = sized(world({ dims: { w: 1200, h: 470 } }), 80); a.ov.render({ state: 'ready' });
  assert.equal(a.panel.querySelector('.ov-details').style.maxHeight, '54px');
  // 420 px: 4 px left for the details -> they go; the transport row fits (4 px to spare)
  const b = sized(world({ dims: { w: 1200, h: 420 } }), 80); b.ov.render({ state: 'ready' });
  assert.equal(b.panel.querySelector('.ov-details'), null); assert.ok(b.panel.querySelector('.ov-transport')); assert.equal(headPlay(b.panel), null);
  // 400 px: not even the transport row -> one line with the play button in the head
  const c = sized(world({ dims: { w: 1200, h: 400 } }), 80); c.ov.render({ state: 'ready' });
  assert.equal(c.panel.querySelector('#ovDetails'), null); assert.ok(headPlay(c.panel));
  // the old assumption (a control 10 px from the top) would have kept the details at 420 px (74 px) and 400 px (54 px)
  const d = sized(world({ dims: { w: 1200, h: 420 } }), 10); d.ov.render({ state: 'ready' });
  assert.equal(d.panel.querySelector('.ov-details').style.maxHeight, '74px', 'a control 10 px down: room as before');
}));

test('G26 B-2: folding and unfolding with the keyboard keeps the focus on the toggle; a click from elsewhere does not steal it', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  w.panel.querySelector('.ov-toggle').focus(); w.panel.querySelector('.ov-toggle').dispatch('click');
  assert.equal(w.ov.collapsed, true); assert.equal(w.doc.activeElement, w.panel.querySelector('.ov-toggle'), 'folded: focus on the new toggle');
  w.panel.querySelector('.ov-toggle').dispatch('click');
  assert.equal(w.ov.collapsed, false); assert.equal(w.doc.activeElement, w.panel.querySelector('.ov-toggle'), 'unfolded: still there');
  const other = w.doc.createElement('button'); w.doc.body.appendChild(other); other.focus();
  w.panel.querySelector('.ov-toggle').dispatch('click'); assert.equal(w.doc.activeElement, other);
}));

test('G26 A-P3-5 / re-check RC-7: nothing in the panel is live; loading, error and unavailable frames are said once by one role=status node; Off clears it', async () => withClock(async () => {
  const w = world();
  w.ov.render({ state: 'loading' }); assert.equal(w.panel.getAttribute('aria-live'), null);
  const st = w.doc.body.querySelector('.ov-sr');
  assert.ok(st, 'one status node, outside the panel'); assert.equal(st.getAttribute('role'), 'status');
  assert.equal(st.textContent, '', 'the node goes in empty (a region that appears with its text is often not read: fresh check F5)');
  await wait(150); assert.equal(st.textContent, 'Loading model frame…', 'the first text a moment later');
  w.ov.render({ state: 'ready' }); assert.equal(w.panel.getAttribute('aria-live'), null, 'the ready panel is not live'); assert.equal(st.textContent, '');
  assert.equal(w.ov.ui.unavail.getAttribute('aria-live'), null, 'nor its note');
  assert.equal(w.ov.ui.unavail.hidden, true, 'an empty note is not shown (fresh check N15)');
  let said = st.textContent, sayWrites = 0, noteWrites = 0, note = w.ov.ui.unavail, noteText = '';
  Object.defineProperty(st, 'textContent', { configurable: true, get() { return said; }, set(x) { sayWrites++; said = x; } });
  Object.defineProperty(note, 'textContent', { configurable: true, get() { return noteText; }, set(x) { noteWrites++; noteText = x; } });
  w.ov.unavailable[w.ov._key(9)] = true;
  for (let k = 0; k < 20; k++) { w.ov.target = 3 + (k % 5); w.ov._syncUI(); }                // twenty frames while playing
  assert.equal(said, 'Unavailable frames are skipped: +27 h'); assert.equal(noteText, said); assert.equal(note.hidden, false);
  assert.deepEqual([sayWrites, noteWrites], [1, 1], 'written once, not on every frame');
  for (let i = 10; i < 20; i++) w.ov.unavailable[w.ov._key(i)] = true;
  w.ov._syncUI(); assert.match(said, /^Unavailable frames are skipped: \+27 h, \+30 h, .* and 3 more$/, 'eight listed, the rest counted');
  assert.equal(said.split(', ').length, 8, 'eight listed');
  w.ov.render({ state: 'error', message: 'x' }); assert.equal(said, 'Overlay unavailable: x'); assert.equal(w.panel.getAttribute('aria-live'), null);
  assert.equal(all(w.doc.body, '.ov-sr').length, 1, 'one node however many renders');
  w.ov.unmount(); assert.equal(said, '', 'Off: nothing left to read');
}));

test('G26 A-P3-3: the speed button names its listbox (aria-controls); ArrowUp from the listbox itself goes to the last option', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  const btn = w.panel.querySelector('.ov-speed-btn'), menu = w.panel.querySelector('.ov-speed-menu');
  assert.equal(menu.id, 'ovSpeedMenu'); assert.equal(btn.getAttribute('aria-controls'), 'ovSpeedMenu');
  btn.dispatch('click'); menu.focus();
  dispatch(menu, 'keydown', { key: 'ArrowUp' });
  const opts = all(menu, '[role="option"]'); assert.equal(w.doc.activeElement, opts[opts.length - 1]);
}));

test('step 6 (seen live): a swipe up or down the ribbon is never a pick -- with touch-action none it ends as an ordinary lift-off', () => withClock(() => {
  const w = world(); w.ov.render({ state: 'ready' });
  const ui = w.ov.ui, rb = ui.ribbon, seeks = []; w.ov.seek = (i) => { seeks.push(i); w.ov.target = i; };
  rb.rect = { left: 100, top: 0, width: ui.ribbonW, height: 40 };
  const px = ui.layout.pxPerHour, centre = 100 + ui.ribbonW / 2;
  dispatch(rb, 'pointerdown', { clientX: centre - 8 * px, clientY: 20 });
  for (let k = 1; k <= 8; k++) dispatch(rb, 'pointermove', { clientX: centre - 8 * px + (k > 4 ? 2 : 1), clientY: 20 - k * 25 });
  dispatch(rb, 'pointerup', { clientX: centre - 8 * px + 2, clientY: -180 });
  assert.deepEqual(seeks.filter((x) => x !== 3), [], 'the time stays (' + JSON.stringify(seeks) + ')');
  assert.equal(ui.rb.offset, ui.layout.xs[3]);
  // a swipe that goes up and comes back down to where it started: still not a pick
  dispatch(rb, 'pointerdown', { clientX: centre - 8 * px, clientY: 20 });
  dispatch(rb, 'pointermove', { clientX: centre - 8 * px + 1, clientY: -80 }); dispatch(rb, 'pointermove', { clientX: centre - 8 * px + 2, clientY: 21 });
  dispatch(rb, 'pointerup', { clientX: centre - 8 * px + 2, clientY: 22 });
  assert.deepEqual(seeks.filter((x) => x !== 3), [], 'up and back: the time stays (' + JSON.stringify(seeks) + ')');
  // a tap with a little vertical wobble (under 10 px) is still a tap
  dispatch(rb, 'pointerdown', { clientX: centre + 9 * px, clientY: 20 });
  dispatch(rb, 'pointerup', { clientX: centre + 9 * px, clientY: 26 });
  assert.equal(seeks[seeks.length - 1], 6, 'the tap picked +18 h');
}));

// ---- G26 re-check, fix round 2 ----
function ribbonWorld(o) {
  const w = world(o); w.ov.render({ state: 'ready' }); w.ov.target = 3;
  const ui = w.ov.ui, rb = ui.ribbon, seeks = []; w.ov.seek = (i) => { seeks.push(i); w.ov.target = i; };
  let pauses = 0; w.ov.playing = !!(o && o.playing); w.ov.pause = function () { pauses++; this.playing = false; };
  rb.rect = { left: 100, top: 0, width: ui.ribbonW, height: 40 };
  return { w, ui, rb, seeks, px: ui.layout.pxPerHour, centre: 100 + ui.ribbonW / 2, pauses: () => pauses };
}

test('G26 re-check RC-1 / RC-4: the direction is decided at 10 px of travel; a swipe that drifts sideways is no pick, loads nothing and leaves playback alone', async () => withClock(async () => {
  for (const drift of [0, 4, 6, 8, 12]) {
    const r = ribbonWorld({ playing: true });
    dispatch(r.rb, 'pointerdown', { clientX: r.centre, clientY: 200 });
    assert.equal(r.w.ov.playing, true, 'a press alone does not pause');
    for (let k = 1; k <= 8; k++) dispatch(r.rb, 'pointermove', { clientX: r.centre + drift * k / 8, clientY: 200 - 15 * k });
    await wait(40);
    dispatch(r.rb, 'pointerup', { clientX: r.centre + drift, clientY: 80 }); await wait(40);
    assert.deepEqual(r.seeks, [], 'drift ' + drift + ' px: nothing loaded');
    assert.equal(r.w.ov.playing, true, 'drift ' + drift + ' px: playback carries on'); assert.equal(r.pauses(), 0);
    assert.equal(r.ui.rb.offset, r.ui.layout.xs[3]); assert.equal(r.ui.rb.dragging, false);
  }
  // at an angle: mostly up (70 and 50 degrees from the horizontal) is a swipe; mostly sideways (30 degrees) a scrub
  for (const [deg, scrub] of [[70, false], [50, false], [30, true]]) {
    const r = ribbonWorld({ playing: true }), c = Math.cos(deg * Math.PI / 180), sn = Math.sin(deg * Math.PI / 180);
    dispatch(r.rb, 'pointerdown', { clientX: r.centre, clientY: 200 });
    for (let k = 1; k <= 6; k++) dispatch(r.rb, 'pointermove', { clientX: r.centre - 10 * k * c, clientY: 200 - 10 * k * sn });
    await wait(40); dispatch(r.rb, 'pointerup', { clientX: r.centre - 60 * c, clientY: 200 - 60 * sn });
    assert.equal(r.seeks.length > 0, scrub, deg + ' degrees'); assert.equal(r.w.ov.playing, !scrub, deg + ' degrees: only a scrub pauses');
  }
  // before the decision the ribbon follows the finger but nothing is loaded; a short drag loads once, at the release
  const r = ribbonWorld();
  dispatch(r.rb, 'pointerdown', { clientX: r.centre, clientY: 20 });
  for (const dx of [2, 4, 6, 8]) dispatch(r.rb, 'pointermove', { clientX: r.centre - dx, clientY: 20 });
  assert.ok(Math.abs(r.ui.rb.offset - (r.ui.layout.xs[3] + 8)) < 1e-9, 'the ribbon followed the finger');
  await wait(40); assert.deepEqual(r.seeks, [], 'nothing loaded before the decision');
  dispatch(r.rb, 'pointerup', { clientX: r.centre - 8, clientY: 20 });
  assert.deepEqual(r.seeks, [4], 'a short drag: the nearest frame (+12 h), once'); assert.equal(r.ui.rb.offset, r.ui.layout.xs[4]);
}));

test('G26 re-check RC-2: one pointer drives the ribbon; a second one ends the gesture as no pick (back to the frame it started on)', async () => withClock(async () => {
  // a scrub, then a second finger: back to the start frame, and nothing more until the fingers lift
  const r = ribbonWorld();
  dispatch(r.rb, 'pointerdown', { clientX: r.centre, clientY: 20, pointerId: 1 });
  dispatch(r.rb, 'pointermove', { clientX: r.centre - 40, clientY: 20, pointerId: 1 }); await wait(40);
  assert.equal(r.seeks.length, 1); assert.notEqual(r.w.ov.target, 3);
  const ev = dispatch(r.rb, 'pointerdown', { clientX: r.centre + 60, clientY: 20, pointerId: 2 });
  assert.equal(ev.defaultPrevented, true);
  assert.equal(r.w.ov.target, 3, 'back to the frame it started on'); assert.equal(r.ui.rb.offset, r.ui.layout.xs[3]); assert.equal(r.ui.rb.dragging, false);
  const n = r.seeks.length;
  for (const id of [1, 2]) dispatch(r.rb, 'pointermove', { clientX: r.centre - 120, clientY: 20, pointerId: id });
  await wait(40);
  dispatch(r.rb, 'pointerup', { clientX: r.centre - 120, pointerId: 2 }); dispatch(r.rb, 'pointerup', { clientX: r.centre - 120, pointerId: 1 });
  dispatch(r.rb, 'lostpointercapture', { pointerId: 1 }); await wait(40);
  assert.equal(r.seeks.length, n, 'neither finger moves it any more'); assert.equal(r.w.ov.target, 3);
  // a pinch that starts on the ribbon (both fingers down before they move) loads nothing and keeps playback
  const p = ribbonWorld({ playing: true });
  dispatch(p.rb, 'pointerdown', { clientX: p.centre - 30, pointerId: 1 }); dispatch(p.rb, 'pointerdown', { clientX: p.centre + 30, pointerId: 2 });
  for (let k = 1; k <= 6; k++) {
    dispatch(p.rb, 'pointermove', { clientX: p.centre - 30 - 10 * k, pointerId: 1 }); dispatch(p.rb, 'pointermove', { clientX: p.centre + 30 + 10 * k, pointerId: 2 });
  }
  await wait(40);
  dispatch(p.rb, 'pointerup', { clientX: p.centre - 90, pointerId: 1 }); dispatch(p.rb, 'pointerup', { clientX: p.centre + 90, pointerId: 2 });
  assert.deepEqual(p.seeks, []); assert.equal(p.w.ov.playing, true); assert.equal(p.ui.rb.offset, p.ui.layout.xs[3]);
  // the next one-finger gesture works as usual
  dispatch(p.rb, 'pointerdown', { clientX: p.centre + 9 * p.px, clientY: 20, pointerId: 3 });
  dispatch(p.rb, 'pointerup', { clientX: p.centre + 9 * p.px, clientY: 20, pointerId: 3 });
  assert.deepEqual(p.seeks, [6]);
}));

test('G26 re-check RC-8 / RC-5: a pointerup and the lostpointercapture after it are one release; a cancel is never a tap; 9 px down is a tap, 10 px a swipe; a roll counts once', async () => withClock(async () => {
  const r = ribbonWorld();
  dispatch(r.rb, 'pointerdown', { clientX: r.centre + 9 * r.px, clientY: 20 }); dispatch(r.rb, 'pointerup', { clientX: r.centre + 9 * r.px, clientY: 20 });
  dispatch(r.rb, 'lostpointercapture', { clientX: r.centre + 9 * r.px, clientY: 20 });   // browsers send it after every pointerup
  assert.deepEqual(r.seeks, [6]); assert.equal(r.ui.rb.offset, r.ui.layout.xs[6], 'the tap stays');
  for (const ev of ['pointercancel', 'lostpointercapture']) {                  // a 2 px roll and 3 px down, then the browser ends it
    const c = ribbonWorld();
    dispatch(c.rb, 'pointerdown', { clientX: c.centre + 9 * c.px, clientY: 20 });
    dispatch(c.rb, 'pointermove', { clientX: c.centre + 9 * c.px + 2, clientY: 23 });
    dispatch(c.rb, ev, { clientX: c.centre + 9 * c.px + 2, clientY: 23 });
    assert.deepEqual(c.seeks, [], ev + ': no pick'); assert.equal(c.ui.rb.offset, c.ui.layout.xs[3]);
  }
  for (const [dy, pick] of [[9, true], [10, false]]) {
    const t = ribbonWorld();
    dispatch(t.rb, 'pointerdown', { clientX: t.centre + 9 * t.px, clientY: 20 });
    dispatch(t.rb, 'pointermove', { clientX: t.centre + 9 * t.px, clientY: 20 + dy });
    dispatch(t.rb, 'pointerup', { clientX: t.centre + 9 * t.px, clientY: 20 + dy });
    assert.deepEqual(t.seeks, pick ? [6] : [], dy + ' px down');
  }
  // the roll: the finger touches down 1 px past frame 6 and rolls 3.9 px before lifting; the ribbon followed it: still 6
  const q = ribbonWorld(), down = q.centre + (q.ui.layout.xs[6] - q.ui.layout.xs[3]) + 1;
  dispatch(q.rb, 'pointerdown', { clientX: down, clientY: 20 }); dispatch(q.rb, 'pointermove', { clientX: down + 3.9, clientY: 20 });
  dispatch(q.rb, 'pointerup', { clientX: down + 3.9, clientY: 20 });
  assert.deepEqual(q.seeks, [6]);
}));

test('G26 re-check RC-3: the toggle is offered only where opening shows more; a focused toggle that goes hands the focus to the play button', () => withClock(() => {
  for (const h of [195, 230, 264]) {                                       // 40 % = 78 / 92 / 105 px: not even the transport row
    const s = sizedLayout(world({ dims: { w: 812, h } })); s.ov.render({ state: 'ready' });
    const sh = s.container.querySelector('.ov-sheet');
    assert.equal(sh.querySelector('.ov-toggle'), null, h + ': no toggle that could open nothing'); assert.ok(headPlay(sh));
    s.ov.collapsed = true; s.ov.render({ state: 'ready' });                // a fold the viewer chose earlier
    assert.equal(s.container.querySelector('.ov-sheet').querySelector('.ov-toggle'), null, h + ': folded, still none');
  }
  const s = sizedLayout(world({ dims: { w: 375, h: 700 } })); s.ov.render({ state: 'ready' });
  let sh = s.container.querySelector('.ov-sheet');
  sh.querySelector('.ov-toggle').focus(); sh.querySelector('.ov-toggle').dispatch('click');
  sh = s.container.querySelector('.ov-sheet'); assert.equal(s.doc.activeElement, sh.querySelector('.ov-toggle'), 'folded: the focus on the new toggle');
  s.ov._dims = () => ({ w: 375, h: 230 }); s.ov.render({ state: 'ready' });   // the map shrank
  sh = s.container.querySelector('.ov-sheet');
  assert.equal(sh.querySelector('.ov-toggle'), null); assert.equal(s.doc.activeElement, headPlay(sh), 'the focus went to the play button');
  s.ov._dims = () => ({ w: 375, h: 700 }); s.ov.render({ state: 'ready' });
  sh = s.container.querySelector('.ov-sheet');
  assert.ok(sh.querySelector('.ov-toggle'), 'room again: the toggle is back'); assert.equal(sh.querySelector('#ovDetails'), null, 'still the viewer\'s fold');
}));

test('G26 re-check RC-6: keyboard focus survives a render (a desktop height change): ribbon, play, speed (from its open menu) and the overview keep it; nothing is taken from outside', () => withClock(() => {
  for (const cls of ['ov-ribbon', 'ov-play', 'ov-speed-btn', 'ov-timeline']) {
    const w = world(); w.ov.render({ state: 'ready' });
    w.panel.querySelector('.' + cls).focus();
    w.ov._dims = () => ({ w: 1200, h: 700 }); w.ov.render({ state: 'ready' });
    assert.equal(w.doc.activeElement, w.panel.querySelector('.' + cls), cls);
  }
  const w = world(); w.ov.render({ state: 'ready' });
  w.panel.querySelector('.ov-speed-btn').dispatch('click');                  // the menu opens with the focus on an option
  assert.ok(w.doc.activeElement.classList.contains('ov-speed-opt'));
  w.ov.render({ state: 'ready' });
  assert.equal(w.doc.activeElement, w.panel.querySelector('.ov-speed-btn'), 'the closed menu\'s button');
  assert.equal(w.panel.querySelector('.ov-speed-menu').hidden, true);
  const other = w.doc.createElement('button'); w.doc.body.appendChild(other); other.focus();
  w.ov.render({ state: 'ready' }); assert.equal(w.doc.activeElement, other, 'never taken from outside the panel');
}));

test('G26 re-check RC-8 e: the first desktop height change after binding re-renders', async () => {
  const w = world(); const ros = [];
  w.win.ResizeObserver = function (cb) { this.cb = cb; ros.push(this); };
  w.win.ResizeObserver.prototype.observe = function () {}; w.win.ResizeObserver.prototype.disconnect = function () {};
  let dims = { w: 1200, h: 800 }, renders = 0;
  w.ov._dims = () => dims; w.ov._checkRes = () => {}; w.ov._sizeAttribution = () => {};
  w.ov.render({ state: 'ready' }); w.ov._bindMap();
  const r0 = w.ov.render; w.ov.render = function (st) { renders++; return r0.call(this, st); };
  dims = { w: 1200, h: 700 }; ros[0].cb(); await wait(150);
  assert.equal(renders, 1);
  w.ov.unmount();
});

test('G26 re-check S8 / A5: a line-mode wheel scrolls 16 px a line; the speed listbox itself is not a tab stop', async () => withClock(async () => {
  const r = ribbonWorld();
  dispatch(r.rb, 'wheel', { deltaX: 2, deltaY: 0, deltaMode: 1 });
  assert.equal(r.ui.rb.offset, r.ui.layout.xs[3] + 32);
  await wait(200);
  assert.equal(r.w.panel.querySelector('.ov-speed-menu').tabIndex, -1);
}));

test('G26 re-check RC-2: a finger that pressed elsewhere (the map) and moves or lifts over the ribbon is not the gesture; a press from the same pointer starts over', async () => withClock(async () => {
  const r = ribbonWorld();
  dispatch(r.rb, 'pointerdown', { clientX: r.centre + 9 * r.px, clientY: 20, pointerId: 1 });
  dispatch(r.rb, 'pointermove', { clientX: r.centre - 40, clientY: 20, pointerId: 5 });       // never pressed on the ribbon
  assert.ok(Math.abs(r.ui.rb.offset - r.ui.layout.xs[3]) < 1e-9, 'its move does not drag the ribbon');
  dispatch(r.rb, 'pointerup', { clientX: r.centre - 40, clientY: 20, pointerId: 5 });
  assert.equal(r.ui.rb.dragging, true, 'its lift-off does not end the gesture');
  dispatch(r.rb, 'pointerup', { clientX: r.centre + 9 * r.px, clientY: 20, pointerId: 1 });
  assert.deepEqual(r.seeks, [6], 'the pressing finger\'s own tap');
  // a pointerdown from the pointer of an unfinished gesture (its release never arrived) is a new press, not a second finger
  const q = ribbonWorld();
  dispatch(q.rb, 'pointerdown', { clientX: q.centre - 50, clientY: 20, pointerId: 1 });
  dispatch(q.rb, 'pointerdown', { clientX: q.centre + 9 * q.px, clientY: 20, pointerId: 1 });
  dispatch(q.rb, 'pointerup', { clientX: q.centre + 9 * q.px, clientY: 20, pointerId: 1 });
  assert.deepEqual(q.seeks, [6]);
}));

// ---- the short fresh check of fix round 2 (fix round 3) ----
test('fresh check F1: at the run\'s first frame a tap whose finger rolls outward still picks the frame it touched', () => withClock(() => {
  const r = ribbonWorld(); r.w.ov.target = 0; r.w.ov._syncUI();
  assert.equal(r.ui.rb.offset, 0);
  dispatch(r.rb, 'pointerdown', { clientX: r.centre + 3, clientY: 20 });          // 3 px right of the pointer: frame 0
  dispatch(r.rb, 'pointermove', { clientX: r.centre + 6.9, clientY: 20 });        // a 3.9 px roll the clamped ribbon cannot follow
  dispatch(r.rb, 'pointerup', { clientX: r.centre + 6.9, clientY: 20 });
  assert.deepEqual(r.seeks, [], 'frame 0, not the frame under the lift-off point'); assert.equal(r.ui.rb.offset, 0);
}));

test('fresh check F3: the lift-off point decides like a move (a browser may send no move there): mostly up or down is no pick, mostly sideways a drag', () => withClock(() => {
  const r = ribbonWorld();
  dispatch(r.rb, 'pointerdown', { clientX: r.centre, clientY: 20 });
  dispatch(r.rb, 'pointermove', { clientX: r.centre - 5, clientY: 23 });
  dispatch(r.rb, 'pointerup', { clientX: r.centre - 5, clientY: 32 });            // 12 px down, 5 px sideways, no move there
  assert.deepEqual(r.seeks, [], 'a swipe'); assert.equal(r.ui.rb.offset, r.ui.layout.xs[3]);
  const q = ribbonWorld();
  dispatch(q.rb, 'pointerdown', { clientX: q.centre, clientY: 20 });
  dispatch(q.rb, 'pointerup', { clientX: q.centre - 28, clientY: 21 });           // 28 px sideways at once
  assert.deepEqual(q.seeks, [q.ui.rb.nearest(q.ui.layout.xs[3] + 28)], 'a drag to the lift-off point');
  assert.equal(q.seeks[0], 6);
}));

test('fresh check F6: a press during the step glide starts from where the ribbon is SEEN, so a tap picks the frame under the finger', () => withClock(() => {
  const r = ribbonWorld(); r.w.ov.target = 4; r.w.ov._syncUI();                  // gliding from frame 3 to 4
  const seen = r.ui.layout.xs[3];                                                 // ... and still seen at frame 3
  r.w.win.getComputedStyle = () => ({ transform: 'matrix(1, 0, 0, 1, ' + (r.ui.ribbonW / 2 - seen) + ', 0)' });
  const x = r.centre + (r.ui.layout.xs[6] - r.ui.layout.xs[3]);                   // the finger over frame 6 as seen
  dispatch(r.rb, 'pointerdown', { clientX: x, clientY: 20 });
  assert.equal(r.ui.track.style.transform, 'translateX(' + (r.ui.ribbonW / 2 - seen) + 'px)', 'stopped where it is seen');
  dispatch(r.rb, 'pointerup', { clientX: x, clientY: 20 });
  assert.deepEqual(r.seeks, [6], 'the frame under the finger, not one later');
}));

test('fresh check: a touch whose release never arrived does not block the next touch (its pointer no longer holds the capture)', () => withClock(() => {
  const r = ribbonWorld(); let held = true; r.rb.hasPointerCapture = () => held;
  dispatch(r.rb, 'pointerdown', { clientX: r.centre, clientY: 20, pointerId: 1 });     // its pointerup is lost
  dispatch(r.rb, 'pointerdown', { clientX: r.centre + 9 * r.px, clientY: 20, pointerId: 2 });
  dispatch(r.rb, 'pointerup', { clientX: r.centre + 9 * r.px, clientY: 20, pointerId: 2 });
  assert.deepEqual(r.seeks, [], 'while pointer 1 still holds the capture, pointer 2 is a second finger');
  const q = ribbonWorld(); q.rb.hasPointerCapture = () => false;
  dispatch(q.rb, 'pointerdown', { clientX: q.centre, clientY: 20, pointerId: 1 });
  dispatch(q.rb, 'pointerdown', { clientX: q.centre + 9 * q.px, clientY: 20, pointerId: 2 });
  dispatch(q.rb, 'pointerup', { clientX: q.centre + 9 * q.px, clientY: 20, pointerId: 2 });
  assert.deepEqual(q.seeks, [6], 'pointer 1 is gone: pointer 2 is a new gesture (a tap)');
}));

test('fresh check N1 / N4 / N5 / N17 / N25: an exact 45-degree start is a swipe; 4.0 px is a short drag, 3.9 a tap; a swipe hands the ribbon back to playback at once; the larger axis decides; a second finger returns to the frame SHOWN at the press', () => withClock(() => {
  const a = ribbonWorld({ playing: true });
  dispatch(a.rb, 'pointerdown', { clientX: a.centre, clientY: 20 }); dispatch(a.rb, 'pointermove', { clientX: a.centre - 10, clientY: 10 });
  dispatch(a.rb, 'pointerup', { clientX: a.centre - 10, clientY: 10 });
  assert.deepEqual(a.seeks, [], '45 degrees: a swipe'); assert.equal(a.w.ov.playing, true);
  for (const [d, want] of [[4, []], [3.9, [6]]]) {
    const b = ribbonWorld();
    dispatch(b.rb, 'pointerdown', { clientX: b.centre + 9 * b.px, clientY: 20 });
    dispatch(b.rb, 'pointermove', { clientX: b.centre + 9 * b.px + d, clientY: 20 }); dispatch(b.rb, 'pointerup', { clientX: b.centre + 9 * b.px + d, clientY: 20 });
    assert.deepEqual(b.seeks, want, d + ' px sideways');
  }
  const c = ribbonWorld({ playing: true });
  dispatch(c.rb, 'pointerdown', { clientX: c.centre, clientY: 20 });
  c.w.ov.target = 5; c.w.ov._syncUI();                                            // playback moved on during the press
  assert.equal(c.ui.rb.offset, c.ui.layout.xs[3], 'the ribbon stays under the finger while undecided');
  dispatch(c.rb, 'pointermove', { clientX: c.centre, clientY: 8 });               // up: a swipe
  assert.equal(c.ui.rb.offset, c.ui.layout.xs[5], 'back with playback at once');
  const e = ribbonWorld();
  dispatch(e.rb, 'pointerdown', { clientX: e.centre, clientY: 20 }); dispatch(e.rb, 'pointermove', { clientX: e.centre + 6, clientY: 26 });
  dispatch(e.rb, 'pointerup', { clientX: e.centre + 6, clientY: 26 });            // 6 and 6: under 10 in each direction
  assert.deepEqual(e.seeks, [2], 'undecided: a short drag of 6 px (not a swipe by the sum)');
  const f = ribbonWorld();
  dispatch(f.rb, 'pointerdown', { clientX: f.centre + 9 * f.px, clientY: 20, pointerId: 1 });   // off the pointer: frame 6 under the finger
  dispatch(f.rb, 'pointermove', { clientX: f.centre + 9 * f.px - 40, clientY: 20, pointerId: 1 });
  dispatch(f.rb, 'pointerdown', { clientX: f.centre, clientY: 20, pointerId: 2 });
  assert.equal(f.w.ov.target, 3, 'the frame shown at the press, not the one under the finger');
}));

test('fresh check F2 / F4 / N12 / N13 / N14: focus through the loading and error panels, the details box, an unlisted part, without scrolling, from an open menu', () => withClock(() => {
  const focusArgs = []; const f0 = Element.prototype.focus;
  Element.prototype.focus = function (o) { focusArgs.push(o); return f0.call(this); };
  try {
    const w = world(); w.ov.render({ state: 'ready' });
    w.panel.querySelector('.ov-ribbon').focus();
    w.ov.render({ state: 'loading' }); w.ov.render({ state: 'ready' });
    assert.equal(w.doc.activeElement, w.panel.querySelector('.ov-ribbon'), 'the ribbon again after a loading panel');
    assert.deepEqual(focusArgs[focusArgs.length - 1], { preventScroll: true }, 'never scrolls the page');
    w.ov.render({ state: 'error', message: 'x' });
    assert.equal(w.doc.activeElement, w.panel.querySelector('.ov-retry'), 'an error: on Retry');
    w.ov.mount = () => w.ov.render({ state: 'loading' });
    w.panel.querySelector('.ov-retry').dispatch('click'); w.ov.render({ state: 'ready' });
    assert.equal(w.doc.activeElement, w.panel.querySelector('.ov-play'), 'Retry by keyboard: on the play button after the load');
    // focus moved elsewhere during the load: not taken back
    w.panel.querySelector('.ov-ribbon').focus(); w.ov.render({ state: 'loading' });
    const other = w.doc.createElement('button'); w.doc.body.appendChild(other); other.focus();
    w.ov.render({ state: 'ready' }); assert.equal(w.doc.activeElement, other);
    // the details scroll box (a Tab stop when it overflows) and an unlisted part
    w.panel.querySelector('.ov-details').focus(); w.ov.render({ state: 'ready' });
    assert.equal(w.doc.activeElement, w.panel.querySelector('.ov-details'), 'the details box keeps it');
    const t = w.panel.querySelector('.ov-title'); t.tabIndex = 0; t.focus(); w.ov.render({ state: 'ready' });
    assert.equal(w.doc.activeElement, w.panel.querySelector('.ov-play'), 'an unlisted part: the play button');
    // an open menu: a browser takes the focus from an option when its menu hides; it is noted before the menu closes
    const btn = w.panel.querySelector('.ov-speed-btn'); btn.dispatch('click');
    const menu = w.panel.querySelector('.ov-speed-menu'); let hid = menu.hidden;
    Object.defineProperty(menu, 'hidden', { configurable: true, get() { return hid; }, set(v) { hid = v; if (v && menu.contains(w.doc.activeElement)) w.doc.activeElement = w.doc.body; } });
    w.ov.render({ state: 'ready' });
    assert.equal(w.doc.activeElement, w.panel.querySelector('.ov-speed-btn'), 'the speed button');
  } finally { Element.prototype.focus = f0; }
}));

test('fresh check F5 / N8 / N21: the status node goes in empty and its first text follows; an error can be the first text; the unavailable message is said with the panel folded too', async () => withClock(async () => {
  const w = world(); w.ov.render({ state: 'error', message: 'frames unreachable' });
  const st = w.doc.body.querySelector('.ov-sr'); assert.ok(st); assert.equal(st.textContent, '');
  await wait(150); assert.equal(st.textContent, 'Overlay unavailable: frames unreachable');
  const q = world(); q.ov.render({ state: 'loading' }); q.ov.render({ state: 'ready' });   // ready before the first text went out
  await wait(150); assert.equal(q.doc.body.querySelector('.ov-sr').textContent, '', 'the first text is the latest one, not the loading message');
  const f = world(); f.ov.collapsed = true; f.ov.render({ state: 'ready' });
  assert.equal(f.ov.ui.unavail, null, 'folded: no note in the panel');
  f.ov.unavailable[f.ov._key(9)] = true; f.ov._syncUI(); await wait(150);
  assert.equal(f.doc.body.querySelector('.ov-sr').textContent, 'Unavailable frames are skipped: +27 h');
}));

test('fresh check N23 / N24: a sheet too short for anything but its head line has no toggle, and a focused toggle hands the focus to the play button', () => withClock(() => {
  const s = sizedLayout(world({ dims: { w: 375, h: 700 } })); s.ov.render({ state: 'ready' });
  s.container.querySelector('.ov-sheet').querySelector('.ov-toggle').focus();
  s.ov._dims = () => ({ w: 375, h: 150 }); s.ov.render({ state: 'ready' });        // 40 % = 60 px: the head line only
  const sh = s.container.querySelector('.ov-sheet');
  assert.equal(sh.querySelector('.ov-toggle'), null); assert.ok(headPlay(sh)); assert.equal(s.doc.activeElement, headPlay(sh));
}));

test('G29 re-check R-5 / R-6 (R1, R2): with ?ovdebug=1 the error panel carries the readout, and the panel updates, a pause and Off do not throw there; the readout\'s timer stops once its element is gone', async () => {
  const w = world({ search: '?ovdebug=1' });
  try {
    withClock(() => w.ov.render({ state: 'error', message: 'frames cannot be loaded right now' }));
    const pre = w.panel.querySelector('.ov-debug');
    assert.ok(pre, 'the readout is in the error panel'); assert.ok(w.ov.debugTimer, 'and its timer runs');
    assert.match(text(w.panel), /Overlay unavailable/);
    assert.doesNotThrow(() => w.ov._syncUI(), 'a panel update (resize, seek, zoom) in the error state');
    assert.doesNotThrow(() => w.ov.pause(), 'a pause (Off pauses first)');
    pre.isConnected = false;                                                   // the page cleared the panel
    await new Promise((r) => setTimeout(r, 1100));
    assert.equal(w.ov.debugTimer, null, 'the timer stopped itself');
  } finally { if (w.ov.debugTimer) clearInterval(w.ov.debugTimer); }
});

// ------------------------------- plan section 43: the model dropdown -------------------------------
const twoModels = (w) => { w.ov.models = ['gfswave', 'ecmwf']; w.ov.model = 'gfswave'; return w; };

test('section 43: with two models the open head line is a native select (the models in the page\'s order, the one in use selected, aria-label "Overlay model"); a change switches the model; _syncUI sets its value only', () => withClock(() => {
  const w = twoModels(world()), calls = [];
  w.ov.setModel = (k) => { calls.push(k); w.ov.model = k; };
  w.ov.render({ state: 'ready' });
  const head = w.panel.querySelector('.ov-head'), sel = head.children[1];
  assert.deepEqual(head.children.map((c) => c.className), ['ov-toggle', 'ov-title ov-model ov-model-sel']);
  assert.equal(sel.tagName, 'SELECT'); assert.equal(sel.getAttribute('aria-label'), 'Overlay model', 'it changes the overlay, not the forecast table (G30-11)'); assert.equal(sel.getAttribute('autocomplete'), 'off');
  assert.deepEqual(sel.options.map((o) => [o.value, o.textContent]), [['gfswave', 'GFS-Wave (WAVEWATCH III)'], ['ecmwf', 'ECMWF IFS wave (ecWAM)']]);
  assert.equal(sel.value, 'gfswave'); assert.equal(w.ov.ui.modelSel, sel);
  assert.equal(all(w.panel, 'select').length, 1, 'the model dropdown is the only select (no speed dropdown)');
  sel.value = 'ecmwf'; sel.dispatch('change');
  assert.deepEqual(calls, ['ecmwf']);
  const before = sel.options.length;
  w.ov._syncUI();
  assert.equal(sel.value, 'ecmwf'); assert.equal(sel.options.length, before, 'the options are untouched (never textContent)');
  sel.value = 'gfswave'; w.ov._syncUI(); assert.equal(sel.value, 'ecmwf', 'the select follows the model in use');
  sel.value = 'ecmwf'; sel.dispatch('change'); assert.deepEqual(calls, ['ecmwf'], 'the same key: no switch');
}));

test('section 43: folded, the head is the summary span (no dropdown); one model: the model name span as before; the sheet gets the select too', () => withClock(() => {
  const f = twoModels(world()); f.ov.collapsed = true; f.ov.render({ state: 'ready' });
  const head = f.panel.querySelector('.ov-head'), last = head.children[head.children.length - 1];
  assert.deepEqual(head.children.map((c) => c.className), ['ov-toggle', 'ov-btn ov-play ov-play-head', 'ov-title'], 'the toggle, the head play button, the summary span');
  assert.equal(all(f.panel, 'select').length, 0); assert.match(text(last), /^Wed, Oct\. 7, 03:00 PM HST/);
  const one = world(); one.ov.render({ state: 'ready' });
  assert.equal(all(one.panel, 'select').length, 0); assert.equal(text(one.panel.querySelector('.ov-head').children[1]), 'GFS-Wave (WAVEWATCH III)');
  const s = twoModels(sizedLayout(world({ dims: { w: 375, h: 700 } }))); s.ov.render({ state: 'ready' });
  const sh = s.container.querySelector('.ov-sheet');
  assert.equal(sh.querySelector('.ov-head').children[1].tagName, 'SELECT', 'the phone sheet carries the dropdown');
}));

test('section 43: the error panel carries the dropdown before Retry (a failing model must be escapable), and only with two models', () => withClock(() => {
  const w = twoModels(world()), calls = [];
  w.ov.model = 'ecmwf'; w.ov.setModel = (k) => calls.push(k);
  w.ov.render({ state: 'error', message: 'published run is not complete' });
  const e = w.panel.querySelector('.ov-err');
  assert.deepEqual(e.children.map((c) => c.tagName), ['#TEXT', 'SELECT', 'BUTTON']);
  assert.equal(e.children[1].value, 'ecmwf', 'the failing model is the one selected');
  e.children[1].value = 'gfswave'; e.children[1].dispatch('change');
  assert.deepEqual(calls, ['gfswave']);
  const one = world(); one.ov.render({ state: 'error', message: 'x' });
  assert.equal(all(one.panel, 'select').length, 0);
}));

test('section 43: under ECMWF the run tail names the table\'s model, the stale line waits 15 h and Next Update is one 12-h cycle on; GFS unchanged', () => withClock(() => {
  const g = twoModels(world({ pageCycle: { run: '2026100700' } })); g.ov.render({ state: 'ready' });
  assert.equal(text(g.panel.querySelector('.ov-run')), 'Run: 2026-10-07 06Z (UTC) — the forecast table is on run 2026100700');
  assert.match(text(g.panel.querySelector('.ov-next')), /^Next Update: about 7:35\sAM HST$/);
  const e = twoModels(world({ pageCycle: { run: '2026100706' } })); e.ov.model = 'ecmwf'; e.ov.render({ state: 'ready' });
  assert.equal(text(e.panel.querySelector('.ov-run')), 'Run: 2026-10-07 06Z (UTC) — the forecast table is on GFS-Wave run 2026100706', 'named even when the runs coincide');
  assert.match(text(e.panel.querySelector('.ov-next')), /^Next Update: about 1:35\sPM HST$/);
  const s = twoModels(world({ pageCycle: { model: 'SWAN' } })); s.ov.model = 'ecmwf'; s.ov.render({ state: 'ready' });
  assert.match(text(s.panel.querySelector('.ov-run')), /PacIOOS SWAN run$/);
  // stale: published 12 h ago -> a GFS banner (9 h), none for ECMWF (15 h)
  for (const [model, want] of [['gfswave', true], ['ecmwf', false]]) {
    const w = twoModels(world()); w.ov.model = model; w.ov.pointer = { published_utc: new Date(NOW - 12 * 3.6e6).toISOString() };
    w.ov.render({ state: 'ready' });
    assert.equal(all(w.panel, '.ov-warn').some((el) => /stale/.test(el.textContent)), want, model);
    assert.equal(w.ov._isStale(), want);
  }
}));

test('section 43: the focused dropdown keeps the focus through a render', () => withClock(() => {
  const w = twoModels(world()); w.ov.render({ state: 'ready' });
  w.panel.querySelector('.ov-model-sel').focus();
  w.ov.render({ state: 'ready' });
  assert.equal(w.doc.activeElement, w.panel.querySelector('.ov-model-sel'));
}));

// ------------------------------- G30 fix round (asset 2.17.1) -------------------------------
test('G30-1/G30-14: every ONE-LINE head shows the summary line with the model (desktop size fold, the short sheet, the one-line sheet), never the dropdown; one model: no model name', () => withClock(() => {
  const cases = [
    ['desktop size fold', () => world({ ctlHeight: 900 }), (w) => w.panel],
    ['sheet, no room for the details', () => sizedLayout(world({ dims: { w: 375, h: 240 } })), (w) => w.container.querySelector('.ov-sheet')],
    ['one-line sheet (early return)', () => sizedLayout(world({ dims: { w: 812, h: 150 } })), (w) => w.container.querySelector('.ov-sheet')],
  ];
  for (const [name, make, host] of cases) {
    for (const [model, tag] of [['gfswave', 'GFS'], ['ecmwf', 'ECMWF']]) {
      const w = twoModels(make()); w.ov.model = model; w.ov.render({ state: 'ready' });
      const h = host(w), head = h.querySelector('.ov-head');
      assert.equal(all(h, 'select').length, 0, name + ': no dropdown in a one-line head');
      assert.equal(w.ov.ui.collapsed, true, name); assert.equal(w.ov.ui.modelSel, null, name);
      assert.equal(text(head.querySelector('.ov-title')), 'Wed, Oct. 7, 03:00 PM HST · ' + tag, name + ' / ' + model);
      assert.ok(headPlay(h), name + ': the play button in the head');
      w.ov._syncUI();
      assert.equal(text(head.querySelector('.ov-title')), 'Wed, Oct. 7, 03:00 PM HST · ' + tag, name + ': a sync keeps the summary');
    }
    const one = make(); one.ov.render({ state: 'ready' });
    assert.equal(text(host(one).querySelector('.ov-title')), 'Wed, Oct. 7, 03:00 PM HST', name + ': one model, no model name');
  }
}));

test('G30-14: the viewer\'s own fold names the model too; a pending seek keeps its state after the model', () => withClock(() => {
  const w = twoModels(world()); w.ov.model = 'ecmwf'; w.ov.collapsed = true; w.ov.render({ state: 'ready' });
  assert.equal(text(w.panel.querySelector('.ov-title')), 'Wed, Oct. 7, 03:00 PM HST · ECMWF');
  w.ov.target = 5; w.ov._syncUI();
  assert.match(text(w.panel.querySelector('.ov-title')), / · ECMWF · loading…$/);
}));

test('G30-3: with two models the loading panel keeps the dropdown (a slow model can be left); one model: the text alone; a focused dropdown keeps the focus', () => withClock(() => {
  const w = twoModels(world()), calls = [];
  w.ov.setModel = (k) => calls.push(k);
  w.ov.render({ state: 'ready' });
  w.panel.querySelector('.ov-model-sel').focus();
  w.ov.render({ state: 'loading' });
  const sel = w.panel.querySelector('.ov-model-sel');
  assert.ok(sel, 'the dropdown while loading'); assert.equal(sel.value, 'gfswave');
  assert.match(text(w.panel), /Loading model frame…/);
  assert.equal(w.doc.activeElement, sel, 'the focus stays on the dropdown');
  sel.value = 'ecmwf'; sel.dispatch('change'); assert.deepEqual(calls, ['ecmwf']);
  const one = world(); one.ov.render({ state: 'loading' });
  assert.equal(all(one.panel, 'select').length, 0); assert.equal(text(one.panel), 'Loading model frame…');
}));

// ---- section 44: the observation's panel (sea surface temperature) ----
function obsWorld(o) {
  const w = world(o);
  w.ov.models = ['gfswave', 'ecmwf'];                                        // a choice of models exists: the observation still shows none
  w.ov.mode = 'obs'; w.ov.field = 'sst'; w.ov.frameIndex = null;
  w.ov.layer = { field: 'sst', _clip: true, hasFrame: () => true };
  w.ov.sst = { status: 'ok', manifest: { day: (o && o.day) || '2026-10-06', run: '20261006' }, bytes: 0, inflight: {} };
  return w;
}
test('section 44: the observation\'s panel: the source in the head, the scale in the site unit, ONE date line; no player, no timeline, no model dropdown', () => withClock(() => {
  const w = obsWorld(); w.ov.render({ state: 'ready' });
  const head = w.panel.querySelector('.ov-head');
  assert.deepEqual(head.children.map((c) => c.className), ['ov-toggle', 'ov-title ov-model']);
  assert.equal(text(head.children[1]), w.I.SST_HEAD);
  for (const sel of ['.ov-play', '.ov-ribbon', '.ov-timeline', '.ov-speed', '.ov-transport', 'select', '.ov-run', '.ov-upd', '.ov-next']) assert.equal(all(w.panel, sel).length, 0, sel);
  const ticks = w.panel.querySelector('.ov-ticks').children.map((s) => text(s));
  assert.deepEqual(ticks, ['40', '50', '60', '70', '80', '95+ °F']);
  const day = w.panel.querySelector('.ov-day');
  assert.equal(text(day), 'Day: Tue, Oct. 6 (daily analysis)');
  assert.equal(all(w.panel, '.ov-warn').length, 0, 'a day-old analysis is not stale');
  w.ov._syncUI();                                                            // no live parts: nothing changes, nothing throws
  assert.equal(text(head.children[1]), w.I.SST_HEAD);
  const m = obsWorld({ unit: 'Metric' }); m.ov.render({ state: 'ready' });
  assert.deepEqual(m.panel.querySelector('.ov-ticks').children.map((s) => text(s)), ['0', '5', '10', '15', '20', '25', '35+ °C']);
}));

test('section 44: folded, the head reads "SST · Tue, Oct. 6" with its toggle; an old analysis and a missing coastline are said; no room: one line without a toggle', () => withClock(() => {
  const w = obsWorld(); w.ov.collapsed = true; w.ov.render({ state: 'ready' });
  const head = w.panel.querySelector('.ov-head');
  assert.deepEqual(head.children.map((c) => c.className), ['ov-toggle', 'ov-title']);
  assert.equal(text(head.children[1]), 'SST · Tue, Oct. 6');
  assert.equal(w.panel.querySelector('#ovDetails'), null);
  w.panel.querySelector('.ov-toggle').dispatch('click');
  assert.ok(w.panel.querySelector('#ovDetails'), 'the toggle opens it');
  const old = obsWorld({ day: '2026-10-01' }); old.ov.layer._clip = false; old.ov.coast = { url: 'x' };
  old.ov.render({ state: 'ready' });
  const warns = all(old.panel, '.ov-warn').map((x) => text(x));
  assert.ok(warns.some((x) => /6 days old/.test(x)), warns.join(' | ')); assert.ok(warns.some((x) => /Coastline data/.test(x)));
  const tiny = sizedLayout(obsWorld({ dims: { w: 375, h: 150 } }));                // a phone sheet with no room beyond its head
  tiny.ov.isCompact = () => true;
  tiny.ov.render({ state: 'ready' });
  const host = tiny.ov.ui.host, th = host.querySelector('.ov-head');
  assert.deepEqual(th.children.map((c) => c.className), ['ov-title']);
  assert.equal(text(th.children[0]), 'SST · Tue, Oct. 6');
  const short = sizedLayout(obsWorld({ dims: { w: 1200, h: 90 } }));             // a desktop map too short for the details: no toggle that would open nothing
  short.ov.isCompact = () => false;                                          // the top-left panel, not the sheet
  short.ov.render({ state: 'ready' });
  const sh = short.panel.querySelector('.ov-head');
  assert.deepEqual(sh.children.map((c) => c.className), ['ov-title']);
  assert.equal(short.panel.querySelector('#ovDetails'), null);
  const roomy = sizedLayout(obsWorld({ dims: { w: 1200, h: 800 } })); roomy.ov.isCompact = () => false; roomy.ov.collapsed = true; roomy.ov.render({ state: 'ready' });
  assert.deepEqual(roomy.panel.querySelector('.ov-head').children.map((c) => c.className), ['ov-toggle', 'ov-title'], "the viewer's fold keeps its toggle where opening shows the details");
}));

test('section 44: loading and error panels of the observation carry no model dropdown (two models offered); Retry remounts sst', () => withClock(() => {
  const w = obsWorld(); w.ov.render({ state: 'loading' });
  assert.equal(all(w.panel, 'select').length, 0); assert.equal(text(w.panel), 'Loading sea surface temperature…');
  const mounts = []; w.ov.mount = (f) => mounts.push(f);
  w.ov.render({ state: 'error', message: 'sea surface temperature cannot be loaded right now' });
  assert.equal(all(w.panel, 'select').length, 0);
  w.panel.querySelector('.ov-retry').dispatch('click');
  assert.deepEqual(mounts, ['sst']);
  const g = world(); g.ov.models = ['gfswave', 'ecmwf']; g.ov.render({ state: 'loading' });
  assert.equal(all(g.panel, 'select').length, 1, 'the frames\' loading panel keeps it (G30-3)');
}));

test('section 44: sstDayText / sstAgeDays: a calendar day without a zone, "Oct." with a period, anything else as given', () => {
  const I = world().I;
  assert.equal(I.sstDayText('2026-10-15'), 'Thu, Oct. 15');
  assert.equal(I.sstDayText('2026-05-01'), 'Fri, May 1');
  assert.equal(I.sstDayText('x'), 'x'); assert.equal(I.sstDayText(null), '');
  assert.equal(I.sstAgeDays('2026-10-15', Date.parse('2026-10-16T09:00:00Z')), 1);
  assert.equal(I.sstAgeDays('nope'), null);
});

// ---- G31 fix round (plan section 44 step 7) ----
test('G31-11 / G31-13: the SST panel clears the loading status; its first tick is centred on its mark, wave height keeps its 0 at the edge', () => withClock(() => {
  const w = obsWorld(); w.ov.render({ state: 'loading' });
  assert.match(w.ov._sayText, /Loading sea surface temperature/);
  w.ov.render({ state: 'ready' });
  assert.equal(w.ov._sayText, '', 'shown: the loading status goes');
  const first = w.panel.querySelector('.ov-ticks').children[0];
  assert.equal(text(first), '40'); assert.equal(first.className, '', 'not left-aligned: 40 F sits 13 % into the bar');
  const hs = w.I.buildLegend('hs', { lo: 0, hi: 22.86, legend: [0, 18.288] }, 'US');
  assert.equal(hs.querySelector('.ov-ticks').children[0].className, 'ov-first', 'wave height: 0 at the edge stays left-aligned');
}));

test('77d review P3-4: refreshRunTail follows the forecast table\'s run in place (the same panel, the same text node)', () => withClock(() => {
  const cfg = { pageCycle: { run: '2026100700' } };                              // the page's cycle, read when asked
  const w = world(cfg); w.ov.render({ state: 'ready' });
  const line = () => text(w.panel.querySelector('.ov-run'));
  assert.equal(line(), 'Run: 2026-10-07 06Z (UTC) — the forecast table is on run 2026100700');
  const node = w.ov.ui.runText, body = w.panel.querySelector('.ov-details');
  cfg.pageCycle = { run: '2026100706' }; w.ov.refreshRunTail();
  assert.equal(line(), 'Run: 2026-10-07 06Z (UTC)', 'the same run: no tail');
  assert.equal(w.ov.ui.runText, node); assert.equal(w.panel.querySelector('.ov-details'), body, 'no rebuild');
  cfg.pageCycle = { model: 'NWPS' }; w.ov.refreshRunTail();
  assert.equal(line(), 'Run: 2026-10-07 06Z (UTC) — the forecast table is a NOAA NWPS (nearshore) run');
  const e = world(); e.ov.ui = {}; e.ov.refreshRunTail();                       // no run line (loading, error, sea temperature): nothing to do
  const n = world(); n.ov.render({ state: 'ready' }); n.ov.manifest = null; n.ov.refreshRunTail();
}));

test('section 102 B1 (G69 M21): the total legend places each tick at its own amount, US ticks in inches (x 25.4 mm)', () => withClock(() => {
  const w = obsWorld(), I = w.I;
  for (const unit of ['US', 'Metric']) {
    const leg = I.buildTotalLegend(unit, 'Thu 3 PM'), spans = leg.querySelector('.ov-ticks').children, vals = I.PTOT_TICKS[unit];
    assert.equal(spans.length, vals.length);
    vals.forEach((v, k) => {
      const want = (I.ptotPos(unit === 'US' ? v * 25.4 : v) * 100).toFixed(2) + '%';
      assert.equal(spans[k].style.left, want, unit + ' ' + v);
    });
  }
}));

// ---- the SST panel's "Anomalies" box (SST_ANOMALY) ----
const ANOM_BLOCK = { units: 'degC', range: [-8, 8], baseline: { name: '1991-2020', credit: 'Baseline: NOAA OISST v2.1 1991-2020 normal (NOAA PSL)' },
  tier0: { key: 'sst/v1/20261006/B/anom/t0.png', grid: {} }, tiers: [] };
function anomWorld(o) {
  const w = obsWorld(o);
  w.ov.sst.manifest = Object.assign({ format: 'sst-v1', complete: true, units: 'degC', range: [-2, 35], tier0: { key: 'sst/v1/20261006/B/t0.png', grid: {} }, tiers: [] },
    w.ov.sst.manifest, (o && o.noAnom) ? {} : { anomaly: ANOM_BLOCK });
  if (!(o && o.notOffered)) w.ov.sstA = { status: 'ok', manifest: w.ov.sst.manifest, release() {} };
  return w;
}
test('Anomalies: a box under the Day line naming its baseline, off by default; none without the setting or without an anomaly that day', () => withClock(() => {
  const w = anomWorld(); w.ov.render({ state: 'ready' });
  let body = w.panel.querySelector('#ovDetails');
  while (body && !body.children.some((c) => c.className === 'ov-row ov-satrow ov-anomrow')) body = body.children.find((c) => c.children && c.children.length);
  const kids = body.children.map((c) => c.className);
  const at = kids.indexOf('ov-row ov-satrow ov-anomrow');
  assert.ok(at > 0 && kids[at - 1] === 'ov-meta ov-day', kids.join(' | '));
  const row = body.children[at];
  assert.equal(text(row.children[0]), 'Anomalies'); assert.equal(text(row.children[1]), 'vs. 1991-2020 average for this date');
  assert.equal(w.ov.ui.anomBox.checked, false);
  for (const o of [{ notOffered: true }, { noAnom: true }]) {
    const x = anomWorld(o); x.ov.render({ state: 'ready' });
    assert.equal(all(x.panel, '.ov-anomrow').length, 0, JSON.stringify(o)); assert.equal(x.ov.ui.anomBox, null);
  }
}));

test('Anomalies: checking it is kept for the tab; shown, the legend is the signed scale and the folded head says "SST anomaly"', () => withClock(() => {
  const w = anomWorld(); w.ov.render({ state: 'ready' });
  let asked = null; w.ov.setSstAnom = function (on) { asked = on; this.sstAnom = on; };
  w.ov.ui.anomBox.checked = true; w.ov.ui.anomBox.dispatch('change');
  assert.equal(asked, true);
  w.ov._sstShown = 'anom'; w.ov.render({ state: 'ready' });
  assert.deepEqual(w.panel.querySelector('.ov-ticks').children.map((s) => text(s)), ['-18', '-9', '-3', '0', '+3', '+9', '+18 °F']);
  assert.equal(w.ov.ui.anomBox.checked, true);
  w.ov.collapsed = true; w.ov.render({ state: 'ready' });
  assert.equal(text(w.panel.querySelector('.ov-head').children[1]), 'SST anomaly · Tue, Oct. 6');
  const m = anomWorld({ unit: 'Metric' }); m.ov._sstShown = 'anom'; m.ov.render({ state: 'ready' });
  assert.deepEqual(m.panel.querySelector('.ov-ticks').children.map((s) => text(s)), ['-10', '-5', '-2', '0', '+2', '+5', '+10 °C']);
}));

test('Anomalies: setSstAnom saves the choice per tab; an anomaly that failed to load is said under the box', () => withClock(() => {
  const w = anomWorld(); w.ov.abort = null;                        // not mounted: only the choice is kept
  w.ov.setSstAnom(true);
  assert.equal(w.ov.sstAnom, true); assert.equal(w.I.saved().sstAnom, true);
  w.ov._sstAnomFailed = true; w.ov.render({ state: 'ready' });
  assert.ok(all(w.panel, '.ov-warn').map((x) => text(x)).some((x) => /^Anomalies unavailable: showing temperature\.$/.test(x)));
}));
