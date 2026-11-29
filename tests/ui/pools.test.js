'use strict';
// static_ui/pools.js (plan section 119): the answer checked row by row, the popup as text only (the machine, "Opening
// <year>", members only / private, the address, an https website link only), the icon classes, world copies, and
// create(): nothing asked before the page is ready, below zoom 5 or with the layer off; asked once; a failure noted and
// asked again a minute later; markers redrawn only when the view's set changes; a click opens the popup unless a map tool
// is running; Enter on a focused icon opens it.   node --test tests/ui/pools.test.js
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const SRC = fs.readFileSync(path.join(__dirname, '..', '..', 'static_ui', 'pools.js'), 'utf8');
function load(win) { new Function('window', SRC)(win); return win.AllshorePools; }
const P = load({});
const I = P._internals;
const settle = async () => { for (let i = 0; i < 8; i++) await new Promise((r) => setImmediate(r)); };

const FIELDS = ['id', 'name', 'lat', 'lon', 'kind', 'tech', 'status', 'opens', 'access', 'address', 'country', 'website'];
function row(o) {
  const p = Object.assign({ id: 'pool:a', name: 'Pool A', lat: -37.7, lon: 144.9, kind: 'pool', tech: ['Wavegarden Cove'],
                            status: 'open', opens: null, access: 'public', address: '1 Main St, Tullamarine VIC',
                            country: 'Australia', website: 'https://example.com/' }, o || {});
  return FIELDS.map((f) => p[f]);
}
const DOC = { source: 's', built: '2026-11-29', fields: FIELDS,
              pools: [row(), row({ id: 'pool:b', name: 'Standing B', kind: 'standing', tech: ['Citywave'], lat: 48.1, lon: 11.6,
                                   country: 'Germany', address: 'Somewhere, Germany' }),
                      row({ id: 'pool:c', name: 'Pool C', status: 'building', opens: 2027, lat: 25.2, lon: 55.3, country: 'UAE' }),
                      row({ id: 'pool:far', name: 'Date Line', lat: -17.8, lon: 179.9 })] };

function fakeDoc() {
  return {
    readyState: 'complete',
    createElement(tag) {
      return { tag, className: '', textContent: '', style: {}, children: [], href: '', target: '', rel: '',
               appendChild(c) { this.children.push(c); return c; } };
    }
  };
}
const texts = (node) => [node.textContent].concat(...node.children.map(texts)).filter(Boolean);
const find = (node, cls) => node.className === cls ? node : node.children.map((c) => find(c, cls)).find(Boolean);

test('the answer: fields by name, odd rows left out, links https only', () => {
  assert.equal(I.takeAnswer(null), null);
  assert.equal(I.takeAnswer({ fields: FIELDS.slice(1), pools: [] }), null, 'a field missing');
  assert.equal(I.takeAnswer({ fields: FIELDS, pools: {} }), null);
  const j = JSON.parse(JSON.stringify(DOC));
  j.fields = FIELDS.slice().reverse();
  j.pools = j.pools.map((r) => r.slice().reverse());
  [row({ id: 'pool:a' }), row({ id: 'pool:x', lat: 95 }), row({ id: 'pool:y', kind: 'river' }),
   row({ id: 'pool:z', status: 'planned' }), null, row({ id: 'pool:w', website: 'javascript:alert(1)' }),
   row({ id: 'pool:v', website: 'http://example.com/' }), row({ id: 'pool:u', opens: 2030 })]
    .forEach((r) => j.pools.push(r && r.slice().reverse()));
  const got = I.takeAnswer(j);
  assert.deepEqual(got.map((p) => p.id), ['pool:a', 'pool:b', 'pool:c', 'pool:far', 'pool:w', 'pool:v', 'pool:u']);
  assert.equal(got[0].website, 'https://example.com/');
  assert.equal(got[4].website, null, 'a script link dropped');
  assert.equal(got[5].website, null, 'plain http dropped');
  assert.equal(got[6].opens, null, 'an opening year only on a pool being built');
  assert.equal(got[2].opens, 2027);
  assert.equal(I.safeLink('https://a.example/x?y=1#z'), 'https://a.example/x?y=1#z');
  for (const bad of ['https://a.example/"onmouseover', 'https:///x', 'https://x', ' https://a.example/', 'HTTPS://a.example']) {
    assert.equal(I.safeLink(bad), null, bad);
  }
});

test('the popup: text only, the machine, the status, the address once, the link in a new tab', () => {
  const doc = fakeDoc();
  const evil = '<img src=x onerror=alert(1)>';
  const [a, b, c] = I.takeAnswer(DOC);
  let box = I.buildPopup(doc, Object.assign({}, a, { name: evil }));
  assert.deepEqual(texts(box), [evil, 'Wavegarden Cove', '1 Main St, Tullamarine VIC, Australia', 'Website ↗']);
  assert.ok(!('innerHTML' in box), 'nothing set as HTML');
  const link = find(box, 'pool-pop-link');
  assert.equal(link.tag, 'a');
  assert.deepEqual([link.href, link.target, link.rel], ['https://example.com/', '_blank', 'noopener']);
  box = I.buildPopup(doc, b);
  assert.deepEqual(texts(box).slice(0, 3), ['Standing B', 'Citywave (standing wave)', 'Somewhere, Germany'], 'the country not twice');
  box = I.buildPopup(doc, Object.assign({}, c, { access: 'members', tech: ['Wavegarden Cove', 'Citywave'], website: null }));
  assert.deepEqual(texts(box), ['Pool C', 'Wavegarden Cove + Citywave', 'Opening 2027 · Members only',
                                '1 Main St, Tullamarine VIC, UAE']);
  assert.equal(find(box, 'pool-pop-link'), undefined, 'no website, no link');
  assert.equal(I.statusText(Object.assign({}, a, { access: 'private' })), 'Private, not open to the public');
  assert.equal(I.label(a), 'Wave pool Pool A');
  assert.equal(I.label(b), 'Standing wave Standing B');
  assert.equal(I.label(c), 'Wave pool Pool C (opening 2027)');
  assert.equal(I.iconClass(a), 'pool-icon');
  assert.equal(I.iconClass(b), 'pool-icon pool-icon-standing');
  assert.equal(I.iconClass(Object.assign({}, b, { status: 'building' })), 'pool-icon pool-icon-standing pool-icon-building');
});

// ---- create(): a fake Leaflet, map, clock and fetch ----
function fakeL() {
  class Marker {
    constructor(ll, o) { this.ll = ll; this.options = o; this.h = {}; }
    on(t, f) { (this.h[t] = this.h[t] || []).push(f); return this; }
    fire(t, e) { (this.h[t] || []).forEach((f) => f(e)); return this; }
    bindTooltip(t) { this.tip = t; return this; }
    getLatLng() { return { lat: this.ll[0], lng: this.ll[1] }; }
    getElement() { return this.el; }
  }
  class Popup {
    constructor(o) { this.o = o; }
    setLatLng(ll) { this.ll = ll; return this; }
    setContent(c) { this.c = c; return this; }
    openOn(m) { m.opened = this; return this; }
  }
  return { marker: (ll, o) => new Marker(ll, o), popup: (o) => new Popup(o),
           divIcon: (o) => ({ cls: o.className, size: o.iconSize }) };
}
function fakeGroup() {
  return { items: [], clears: 0, clearLayers() { this.items = []; this.clears++; },
           addLayer(x) { this.items.push(x); x.el = { h: {}, addEventListener(t, f) { this.h[t] = f; } }; x.fire('add'); } };
}
function fakeMap(layer) {
  const ev = {};
  const m = {
    zoom: 9, west: 140, east: 150, south: -40, north: -30, layers: new Set([layer]), closed: 0, opened: null, attr: [],
    attributionControl: { addAttribution(c) { this.m.attr.push('+' + c); }, removeAttribution(c) { this.m.attr.push('-' + c); } },
    hasLayer(l) { return this.layers.has(l); }, getZoom() { return this.zoom; },
    getBounds() {
      const m = this, b = { pad() { return b; }, getWest: () => m.west, getEast: () => m.east, getSouth: () => m.south,
                            getNorth: () => m.north };
      return b;
    },
    on(types, f) { types.split(' ').forEach((t) => (ev[t] = ev[t] || []).push(f)); },
    fire(t, e) { (ev[t] || []).forEach((f) => f(e)); },
    getSize() { return { x: 1280, y: 800 }; }, closePopup() { this.closed++; },
    project(ll, z) { const k = Math.pow(2, z); return { x: ll[1] * k, y: -ll[0] * k }; }   // a plain grid: enough here
  };
  m.attributionControl.m = m;
  return m;
}
function rig() {
  const L = fakeL(), layer = fakeGroup(), map = fakeMap(layer);
  const clk = { t: 0, timers: [], set(f, ms) { this.timers.push({ f, at: this.t + ms }); return this.timers.length; }, clear() {} };
  const calls = [], notes = [];
  let start = null;
  const st = { L, layer, map, clk, calls, notes, toolOn: false, reply: () => Promise.resolve({ ok: true, json: async () => DOC }),
               start: () => start(), obs: [], coarse: false };
  st.P = P.create(map, {
    L, document: fakeDoc(), layer, now: () => clk.t, timers: clk, tip: (t) => ({ tip: t }), onNote: (t) => notes.push(t),
    fetch: (u, o) => { calls.push(u); return st.reply(); }, tool: () => st.toolOn, whenReady: (s) => { start = s; },
    obstacles: (z) => st.obs.map((o) => ({ x: o.lon * Math.pow(2, z), y: -o.lat * Math.pow(2, z), h: o.h })),
    coarse: () => st.coarse
  });
  return st;
}

test('nothing is asked before the page is ready, below zoom 5 or with the layer off; then once', async () => {
  const r = rig();
  r.map.fire('moveend');
  assert.equal(r.calls.length, 0, 'before the start');
  r.map.zoom = 4.9; r.start(); await settle();
  assert.equal(r.calls.length, 0, 'below zoom 5');
  r.map.layers.clear(); r.map.zoom = 6; r.map.fire('zoomend'); await settle();
  assert.equal(r.calls.length, 0, 'the layer off');
  r.map.layers.add(r.layer); r.map.fire('overlayadd', { layer: r.layer }); await settle();
  assert.deepEqual(r.calls, ['/api/pools']);
  assert.deepEqual(r.notes, ['loading…', '']);
  assert.deepEqual(r.layer.items.map((m) => m.options.title), ['Wave pool Pool A'], 'only the venue in view');
  const m = r.layer.items[0];
  assert.equal(m.options.zIndexOffset, I.Z_OFFSET);
  assert.deepEqual(m.tip, { tip: 'Wave pool Pool A' });
  assert.equal(m.options.icon.cls, 'pool-icon');
  r.map.fire('moveend'); await settle();
  assert.equal(r.calls.length, 1, 'asked once');
  assert.equal(r.layer.clears, 1, 'the same set in view: nothing redrawn');
  assert.deepEqual(r.map.attr, ['+' + I.CREDIT], 'the OpenStreetMap credit once, while icons are drawn');
  assert.ok(I.CREDIT.includes('openstreetmap.org/copyright') && I.CREDIT.includes('rel="noopener"'));
  r.map.zoom = 4; r.map.fire('zoomend');
  assert.equal(r.layer.items.length, 0, 'below zoom 5: gone');
  assert.deepEqual(r.map.attr, ['+' + I.CREDIT, '-' + I.CREDIT], 'and its credit with them');
});

test('world copies: a venue across the date line is drawn in the copy in view', async () => {
  const r = rig();
  r.map.west = 170; r.map.east = 200; r.map.south = -30; r.map.north = -10;
  r.start(); await settle();
  assert.deepEqual(r.layer.items.map((m) => [m.options.title, m.ll[1]]), [['Wave pool Date Line', 179.9]]);
  r.map.west = 175; r.map.east = 190; r.map.fire('moveend');
  assert.equal(r.layer.items.length, 1);
  r.map.west = -185; r.map.east = -175; r.map.fire('moveend');
  assert.deepEqual(r.layer.items.map((m) => Math.round(m.ll[1] * 10) / 10), [-180.1], 'the western copy');
  assert.deepEqual(I.worldOffsets(-10, 10), [0]);
  assert.deepEqual(I.worldOffsets(170, 200), [0, 360]);
});

test('a failure is noted and asked again a minute later', async () => {
  const r = rig();
  r.reply = () => Promise.resolve({ ok: false, json: async () => ({}) });
  r.start(); await settle();
  assert.deepEqual(r.notes, ['loading…', 'unavailable']);
  r.map.fire('moveend'); await settle();
  assert.equal(r.calls.length, 1, 'not again at once');
  r.reply = () => Promise.resolve({ ok: true, json: async () => DOC });
  r.clk.t = I.FAIL_RETRY_MS;
  r.clk.timers.shift().f(); await settle();
  assert.equal(r.calls.length, 2);
  assert.equal(r.notes[r.notes.length - 1], '');
  assert.equal(r.layer.items.length, 1);
});

test('a click opens the popup unless a map tool runs; Enter opens it too; the layer off closes it', async () => {
  const r = rig();
  r.start(); await settle();
  const m = r.layer.items[0];
  r.toolOn = true;
  m.fire('click', {});
  assert.equal(r.map.opened, null, 'the tool took the click');
  r.toolOn = false;
  m.fire('click', {});
  assert.equal(r.map.opened.o.className, 'pool-popup');
  assert.equal(r.map.opened.o.maxWidth, 300);
  assert.equal(r.P.state().popupId, 'pool:a');
  r.map.opened = null;
  let prevented = false;
  m.el.h.keydown({ key: 'Enter', preventDefault() { prevented = true; } });
  assert.ok(prevented && r.map.opened, 'Enter opens it');
  m.el.h.keydown({ key: 'a', preventDefault() { throw new Error('no'); } });
  r.map.layers.clear(); r.map.fire('overlayremove', { layer: r.layer });
  assert.equal(r.layer.items.length, 0);
  assert.ok(r.map.closed >= 1 && r.P.state().popupId === null, 'the popup closed with the layer');
});

test('G87 P2-2: an icon that would cover a forecast dot waits until the map parts them; a touch screen keeps more room', async () => {
  const r = rig();
  r.start(); await settle();
  assert.equal(r.layer.items.length, 1);
  // Pool A at (-37.7, 144.9); at zoom 9 one degree is 512 px here: a dot 0.03 deg (15.4 px) away is within 9 + 8 + 5
  r.obs = [{ lat: -37.7, lon: 144.93, h: 5 }];
  r.P.draw(false);
  assert.equal(r.layer.items.length, 0, 'the dot matters more');
  r.obs = [{ lat: -37.7, lon: 144.945, h: 5 }];                 // 23 px: clear of a mouse's 22 px
  r.P.draw(false);
  assert.equal(r.layer.items.length, 1);
  r.coarse = true; r.P.draw(false);
  assert.equal(r.layer.items.length, 0, 'a finger needs 26 px');
  r.map.zoom = 10; r.map.fire('zoomend');
  assert.equal(r.layer.items.length, 1, 'closer in they part');
  r.obs = []; r.coarse = false; r.map.zoom = 9;
  r.map.fire('overlayremove', { layer: {} });                     // another layer ticked or unticked: drawn again
  assert.equal(r.layer.items.length, 1);
});

test('G87 P2-3/4/5: no pan on focus, no note for a layer that is off, a timer retry never refused by the clock', async () => {
  const r = rig();
  r.start(); await settle();
  const m = r.layer.items[0];
  assert.equal(m.options.autoPanOnFocus, false);
  assert.equal(m.options.zIndexOffset, 250, 'under the wind flags (300) and the tide icons (400)');
  let release;
  const r2 = rig();
  r2.reply = () => new Promise((res) => { release = res; });
  r2.start(); await settle();
  assert.deepEqual(r2.notes, ['loading…']);
  r2.map.layers.clear(); r2.map.fire('overlayremove', { layer: r2.layer });
  release({ ok: false, json: async () => ({}) }); await settle();
  assert.equal(r2.notes[r2.notes.length - 1], '', 'no "unavailable" for a layer that is off');
  // the retry: the clock has not moved on (a coarse or stepped clock) and the fetch still goes
  const r3 = rig();
  r3.reply = () => Promise.resolve({ ok: false, json: async () => ({}) });
  r3.start(); await settle();
  r3.reply = () => Promise.resolve({ ok: true, json: async () => DOC });
  r3.clk.timers.shift().f(); await settle();
  assert.equal(r3.calls.length, 2, 'asked again');
  assert.equal(r3.layer.items.length, 1);
});

test('the popup closes when its venue leaves the view; Space opens it too', async () => {
  const r = rig();
  r.start(); await settle();
  const m = r.layer.items[0];
  let n = 0;
  for (const key of [' ', 'Spacebar']) {
    r.map.opened = null;
    m.el.h.keydown({ key, preventDefault() { n++; } });
    assert.ok(r.map.opened, key);
  }
  assert.equal(n, 2);
  const closed = r.map.closed;
  r.map.west = 0; r.map.east = 10; r.map.fire('moveend');
  assert.equal(r.layer.items.length, 0);
  assert.equal(r.map.closed, closed + 1, 'closed with its venue');
  assert.equal(r.P.state().popupId, null);
});

test('the answer: a year already past reads "being built"; a position that is not a number is left out', () => {
  const j = JSON.parse(JSON.stringify(DOC));
  j.pools.push(row({ id: 'pool:s', name: 'Str', lat: '-37.7' }), row({ id: 'pool:n', name: 'Nul', lat: null }));
  const got = I.takeAnswer(j, 2028);
  assert.deepEqual(got.map((p) => p.id), ['pool:a', 'pool:b', 'pool:c', 'pool:far']);
  const c = got.find((p) => p.id === 'pool:c');
  assert.equal(c.opens, null);
  assert.equal(I.label(c), 'Wave pool Pool C (being built)');
  assert.equal(I.statusText(c), 'Being built');
  assert.equal(I.takeAnswer(DOC, 2027).find((p) => p.id === 'pool:c').opens, 2027, 'this year still reads its year');
  assert.equal(I.worldOffsets(-2000, 2000).length, 4, 'at most four world copies');
});
