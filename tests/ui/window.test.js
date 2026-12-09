'use strict';
// The forecast window's behaviour (static_ui/forecast.js) against the fake DOM in tests/ui/fakedom.js:
// the loader's sequencing, cache and URL sync; re-entrant graphs; drag / resize / modes; the page wiring.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { fakeWindow, buildPage, fakeChart, memStorage } = require('./fakedom');

const SRC = fs.readFileSync(path.join(__dirname, '..', '..', 'static_ui', 'forecast.js'), 'utf8');
function load(win) { new Function('window', 'URLSearchParams', SRC)(win, URLSearchParams); return win.AllshoreForecast; }
const tick = () => new Promise((r) => setImmediate(r));
const I_PHONE_QUERY = () => load(fakeWindow())._internals.PHONE_QUERY;
async function settle(n) { for (let i = 0; i < (n || 8); i++) await tick(); }

function payload(over) {
  const labels = [];
  for (let i = 0; i < 48; i++) labels.push(`Saturday, September 26, 2026 ${(i % 12) + 1}:00 ${i % 24 < 12 ? 'AM' : 'PM'}`);
  const g = (v) => ({ s1: labels.map(() => v), s2: labels.map(() => null), s3: [], s4: [], s5: [], s6: [], combined: labels.map(() => v + 1) });
  return Object.assign({
    station: '51201', error: null, table_html: '<table class="forecast-compact"><tr><td>1.0</td></tr></table>',
    graph_data: { labels, height: g(2), period: g(10), direction: g(300), units: 'ft' },
    graph_header: { cycle: '20260926 12 UTC', location: '51201 (21.67N 158.12W)', tz: 'Pacific/Honolulu' },
    model: 'GFS', swan_available: true
  }, over || {});
}
// a fetch stub whose responses are released by hand, in any order
function fetchStub() {
  const calls = [];
  const fetch = (url, o) => new Promise((res, rej) => {
    const c = { url, signal: o && o.signal, aborted: false, release: (d, status) => res({ ok: !status || status < 400, status: status || 200, json: () => Promise.resolve(d) }), fail: () => rej(new TypeError('Failed to fetch')) };
    if (c.signal) c.signal.addEventListener('abort', () => { c.aborted = true; rej(Object.assign(new Error('aborted'), { name: 'AbortError' })); });
    calls.push(c);
  });
  return { fetch, calls, last: () => calls[calls.length - 1], param: (c, k) => new URLSearchParams(c.url.split('?')[1]).get(k) };
}
// timers the test fires by hand (the quiet re-ask of section 77d): live() = the ones still set
function fakeTimers() {
  const all = [];
  return { all, set: (fn, ms) => { const t = { fn, ms, on: true }; all.push(t); return t; }, clear: (t) => { if (t) t.on = false; },
    live: () => all.filter((t) => t.on), fire: () => { const l = all.filter((t) => t.on); l.forEach((t) => { t.on = false; t.fn(); }); return l.length; } };
}
function ui() { const r = { applied: [], busy: [], errors: [] }; r.ui = { apply: (d, s) => r.applied.push([d, { ...s }]), busy: (b) => r.busy.push(b), error: (m, retry) => r.errors.push([m, retry]) }; return r; }

// ---- the loader ----
test('loader: a slow first response never overwrites a faster later one; the superseded fetch is aborted; the URL follows the state', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui(), urls = [];
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1000, replaceState: (x) => urls.push(x), swanStations: ['51201'], ui: u.ui }, st);
  const p1 = L.load({});                        // 51201
  const p2 = L.load({ station: '46001' });      // 46001, before the first answers
  await settle();
  assert.equal(fs_.calls.length, 2); assert.equal(fs_.calls[0].aborted, true, 'the first fetch is aborted');
  assert.equal(fs_.param(fs_.calls[1], 'station'), '46001'); assert.equal(fs_.param(fs_.calls[1], 'compact'), '1');
  fs_.calls[1].release(payload({ station: '46001', swan_available: false })); await p2; await settle();
  assert.equal(u.applied.length, 1); assert.equal(u.applied[0][0].station, '46001');
  assert.deepEqual(u.busy, [true, true, false]);
  assert.equal(urls[urls.length - 1], '?station=46001');
  await p1; assert.equal(u.applied.length, 1, 'the aborted first request applied nothing');
});

test('loader: the second response of two in flight is dropped when an even newer request exists; the newest wins', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui();
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1000, replaceState: () => {}, swanStations: [], ui: u.ui }, st);
  L.load({ unit: 'US' }); L.load({ unit: 'Metric' }); const p3 = L.load({ tz: 'UTC' });
  await settle();
  fs_.calls[2].release(payload()); await p3; await settle();
  assert.equal(u.applied.length, 1); assert.equal(u.applied[0][1].tz, 'UTC');
  assert.deepEqual(fs_.calls.map((c) => c.aborted), [true, true, false]);
});

test('loader: a cached forecast is applied without a fetch until its TTL passes; the cache holds 16 entries', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui(); let now = 1000;
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => now, replaceState: () => {}, swanStations: [], ui: u.ui }, st);
  const p = L.load({}); await settle(); fs_.last().release(payload()); await p;
  await L.load({}); assert.equal(fs_.calls.length, 1, 'served from the cache');
  await L.load({ view: 'Graph' }); assert.equal(fs_.calls.length, 1, 'the view is not part of the key');
  now += I.CACHE_TTL_MS + 1;
  const p2 = L.load({}); await settle(); assert.equal(fs_.calls.length, 2, 'expired: fetched again'); fs_.last().release(payload()); await p2;
  for (let i = 0; i < 20; i++) { const q = L.load({ station: '4600' + i }); await settle(); fs_.last().release(payload({ station: '4600' + i })); await q; }
  assert.equal(L.cache.size, I.CACHE_MAX);
});

test('loader: a failed fetch reports an error whose Retry re-runs the same state; a bad status too; an abort is silent', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui();
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1, replaceState: () => {}, swanStations: [], ui: u.ui }, st);
  const p = L.load({}); await settle(); fs_.last().fail(); await p;
  const errs = u.errors.filter((e) => e[0]);
  assert.equal(errs.length, 1); assert.equal(typeof errs[0][1], 'function'); assert.equal(u.busy[u.busy.length - 1], false);
  const r = errs[0][1](); await settle(); assert.equal(fs_.calls.length, 2); assert.equal(fs_.param(fs_.last(), 'station'), '51201');
  fs_.last().release({}, 503); await r; assert.equal(u.errors.filter((e) => e[0]).length, 2, 'HTTP 503 is an error');
  assert.equal(u.applied.length, 0);
});

test('loader: a busy answer waits quietly; a newer request during the wait ends it with no extra request; prefetch asks again too (fix round 7c pins)', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui(), waits = [];
  const wait = (ms) => new Promise((res) => waits.push({ ms, res }));
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1, replaceState: () => {}, swanStations: [], ui: u.ui, wait }, st);
  const BUSY = { busy: true, error: 'The server is busy right now; try again in a moment', table_html: null };
  const p = L.load({}); await settle();
  fs_.calls[0].release(BUSY); await settle();
  assert.equal(waits.length, 1); assert.equal(waits[0].ms, I.BUSY_WAIT_MS);
  assert.equal(u.errors.filter((e) => e[0]).length, 0, 'no error while it waits');
  const p2 = L.load({ station: '46001' }); await settle();
  assert.equal(fs_.calls.length, 2);
  waits[0].res(); await settle();
  assert.equal(fs_.calls.length, 2, 'the superseded wait asks nothing');
  fs_.calls[1].release(payload({ station: '46001' })); await p2; await p;
  assert.equal(u.applied.length, 1); assert.equal(u.applied[0][0].station, '46001');
  const q = L.prefetch({ station: 'pt_20000N_160000W' }); await settle();
  fs_.last().release(BUSY); await settle();
  assert.equal(waits.length, 2); waits[1].res(); await settle();
  assert.equal(fs_.calls.length, 4, 'the prefetch asked again after its wait');
  fs_.last().release(payload({ station: 'pt_20000N_160000W' }));
  assert.equal((await q).station, 'pt_20000N_160000W');
});

test('loader: SWAN is never requested off the SWAN stations; the server\'s model echo wins and the URL drops model= on the fallback', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui(), urls = [];
  const st = { station: '51201', tz: '', unit: 'US', model: 'SWAN', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1, replaceState: (x) => urls.push(x), swanStations: ['51201'], ui: u.ui }, st);
  const p = L.load({ station: '46001' }); await settle();
  assert.equal(fs_.param(fs_.last(), 'model'), 'GFS', 'normalised before the fetch'); assert.equal(urls[urls.length - 1], '?station=46001');
  fs_.last().release(payload({ station: '46001', model: 'GFS', swan_available: false })); await p;
  assert.equal(st.model, 'GFS');
  const p2 = L.load({ station: '51201', model: 'SWAN' }); await settle();
  assert.equal(fs_.param(fs_.last(), 'model'), 'SWAN');
  fs_.last().release(payload({ model: 'gfs' })); await p2;                     // a server that resolved otherwise
  assert.equal(st.model, 'GFS'); assert.equal(urls[urls.length - 1], '?station=51201');
});

test('loader: seed() shows a page-rendered forecast without a fetch and caches it', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui();
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1, replaceState: () => {}, swanStations: [], ui: u.ui }, st);
  L.seed(payload()); assert.equal(u.applied.length, 1); assert.equal(fs_.calls.length, 0);
  await L.load({}); assert.equal(fs_.calls.length, 0);
});

// ---- the graphs ----
function graphDeps(win, page, Chart, over) {
  const canvases = ['heightChart', 'periodChart', 'directionChart'].map((id) => win.document.getElementById(id));
  return Object.assign({ host: page.graphs, boxes: canvases.map((c) => c.parentNode), canvases, rangeBar: page.rangeBar,
    loadChartJs: () => Promise.resolve(), getChart: () => Chart, storage: win.sessionStorage, bodyHeight: () => 400, visible: () => !page.graphs.hidden }, over || {});
}

test('graphs: rendered twice for different data -> three fresh charts each time, the old ones destroyed, no canvas listener growth', async () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), I = F._internals, Chart = fakeChart();
  page.graphs.hidden = false;
  const G = I.createForecastGraphs(graphDeps(win, page, Chart));
  await G.setData(payload().graph_data); await settle();
  assert.equal(Chart.made.length, 3); assert.equal(G.charts().length, 3);
  const cv = win.document.getElementById('heightChart');
  const n1 = cv.listenerCount('mousemove') + cv.listenerCount('touchstart');
  assert.ok(n1 > 0, 'sync listeners wired');
  await G.setData(payload({ graph_data: Object.assign(payload().graph_data, { units: 'm' }) }).graph_data); await settle();
  assert.equal(Chart.made.length, 6); assert.ok(Chart.made.slice(0, 3).every((c) => c.destroyed)); assert.ok(Chart.made.slice(3).every((c) => !c.destroyed));
  assert.equal(cv.listenerCount('mousemove') + cv.listenerCount('touchstart'), n1, 'listeners replaced, not stacked');
  assert.equal(Chart.made[3].options.scales.y.title.text, 'Height (m)');
  assert.equal(Chart.made[3].options.plugins.title.text, 'Swell Height');
  assert.deepEqual([page.graphs.children[0].style.height, page.graphs.children[1].style.height], ['300px', '300px'], 'boxes at least 300 px (a 400 px body scrolls)');
  G.destroy(); assert.ok(Chart.made.slice(3).every((c) => c.destroyed)); assert.equal(cv.listenerCount('mousemove'), 0);
});

test('graphs: not rendered while hidden (drawn on show); the range setting is applied and remembered; Chart.js failing reports an error', async () => {
  const win = fakeWindow({ session: { chartRange: '7' } }), page = buildPage(win), F = load(win), I = F._internals, Chart = fakeChart();
  const errs = [];
  const G = I.createForecastGraphs(graphDeps(win, page, Chart, { onError: (e) => errs.push(e) }));
  await G.setData(payload().graph_data); await settle();
  assert.equal(Chart.made.length, 0, 'hidden: nothing built');
  page.graphs.hidden = false; await G.show(); await settle();
  assert.equal(Chart.made.length, 3);
  assert.deepEqual([Chart.made[0].options.scales.x.min, Chart.made[0].options.scales.x.max], [0, 47], '7 days of a 48-h series');
  const pressed = page.rangeBar.querySelectorAll('[data-days]').map((b) => b.getAttribute('aria-pressed'));
  assert.deepEqual(pressed, ['false', 'true', 'false']);
  page.rangeBar.querySelectorAll('[data-days]')[2].dispatch('click');
  assert.deepEqual([Chart.made[0].options.scales.x.max, win.sessionStorage.getItem('chartRange')], [47, '3']);
  G.setRange('full'); assert.equal(win.sessionStorage.getItem('chartRange'), 'full');
  const G2 = I.createForecastGraphs(graphDeps(win, page, Chart, { loadChartJs: () => Promise.reject(new Error('cdn')), onError: (e) => errs.push(e) }));
  await G2.setData(payload().graph_data); await settle();
  assert.equal(errs.length, 1);
});

test('graphs: parseLabel and rangeWindow (the old page\'s rules)', () => {
  const I = load(fakeWindow())._internals;
  const d = I.parseLabel('8/30/25 6:00 PM'); assert.deepEqual([d.getFullYear(), d.getMonth(), d.getDate(), d.getHours()], [2025, 7, 30, 18]);
  assert.equal(I.parseLabel('9/1/2026 12:00 AM').getHours(), 0);
  assert.equal(I.parseLabel('Saturday, September 26, 2026 2:00 PM').getHours(), 14);
  assert.ok(!isNaN(I.parseLabel('garbage').getTime()), 'unparseable -> some date, never NaN');
  assert.deepEqual(I.rangeWindow(385, 7), { min: 0, max: 167 }); assert.deepEqual(I.rangeWindow(385, 0), { min: 0, max: 384 }); assert.deepEqual(I.rangeWindow(10, 3), { min: 0, max: 9 });
});

test('shortCycle for GFS, SWAN and GLWU headers', () => {
  const I = load(fakeWindow())._internals;
  assert.equal(I.shortCycle('GLWU', { cycle: 'NOAA GLWU 20261021 19 UTC' }), 'GLWU · run 20261021 19 UTC');   // a Great Lakes station (plan section 50)
  assert.equal(I.shortCycle('GLWU', { cycle: '' }), 'GLWU');
  assert.equal(I.shortCycle('GFS', { cycle: '20260926 12 UTC' }), 'GFS · run 20260926 12 UTC');
  assert.equal(I.shortCycle('SWAN', { cycle: 'PacIOOS SWAN updated 20260925 23 UTC' }), 'SWAN · updated 20260925 23 UTC');
  assert.equal(I.shortCycle('GFS', null), 'GFS'); assert.equal(I.shortCycle('SWAN', { cycle: '' }), 'SWAN');
});

// ---- the window ----
function makeWindow(win, page, over) {
  const I = load(win)._internals, modes = [], resizes = [];
  const fw = new I.FloatingWindow(Object.assign({ el: page.w, header: page.header, handle: win.document.getElementById('fwResize'), storage: win.sessionStorage, win,
    onMode: (m) => modes.push(m), onResize: () => resizes.push(1) }, over || {}));
  return { fw, modes, resizes, I };
}
const ptr = (x, y, extra) => Object.assign({ clientX: x, clientY: y, pointerId: 1, button: 0 }, extra || {});

test('window: a new tab starts minimised; modes toggle classes and are saved; expand returns to the mode before minimising', () => {
  const win = fakeWindow(), page = buildPage(win), { fw, modes } = makeWindow(win, page);
  assert.equal(fw.mode, 'min'); assert.ok(page.w.classList.contains('fw-min'));
  fw.expand(); assert.equal(fw.mode, 'normal'); assert.ok(!page.w.classList.contains('fw-min'));
  fw.toggleMax(); assert.equal(fw.mode, 'max'); assert.ok(page.w.classList.contains('fw-max'));
  fw.minimise(); fw.expand(); assert.equal(fw.mode, 'max', 'back to maximised');
  assert.deepEqual(modes, ['min', 'normal', 'max', 'min', 'max']);
  assert.deepEqual(win.sessionStorage.read('allshore.forecastWin.v1').mode, 'max');
  const win2 = fakeWindow({ session: { 'allshore.forecastWin.v1': { mode: 'normal', prev: 'normal', x: 100, y: 100, w: 800, h: 400 } } }), page2 = buildPage(win2);
  const r2 = makeWindow(win2, page2);
  assert.equal(r2.fw.mode, 'normal', 'the same tab keeps its mode'); assert.equal(page2.w.style.left, '100px');
  const win3 = fakeWindow({ session: { 'allshore.forecastWin.v1': 'garbage' } }); assert.equal(makeWindow(win3, buildPage(win3)).fw.mode, 'min');
});

test('window: drag by the header moves it (not from a button, not when minimised or maximised); the corner handle resizes; both clamp and save', () => {
  const win = fakeWindow(), page = buildPage(win), { fw, resizes } = makeWindow(win, page);
  fw.expand();
  page.header.dispatch('pointerdown', ptr(500, 320)); page.header.dispatch('pointermove', ptr(400, 220)); page.header.dispatch('pointerup', ptr(400, 220));
  assert.deepEqual([page.w.style.left, page.w.style.top, page.w.style.width], ['8px', '200px', '1180px'], 'moved 100 px up/left, clamped to the left edge');
  assert.ok(page.header.log.includes('capture:1'));
  const saved = win.sessionStorage.read('allshore.forecastWin.v1'); assert.deepEqual([saved.x, saved.y, saved.w, saved.h], [8, 200, 1180, 480]);
  const btn = win.document.getElementById('fwMin');
  btn.dispatch('pointerdown', ptr(500, 320)); page.header.dispatch('pointermove', ptr(900, 700)); page.header.dispatch('pointerup', ptr(900, 700));
  assert.equal(page.w.style.left, '8px', 'a press on a button never drags');
  const handle = win.document.getElementById('fwResize'), before = resizes.length;                  // (expand() refits once by design)
  handle.dispatch('pointerdown', ptr(1000, 700)); handle.dispatch('pointermove', ptr(900, 600)); handle.dispatch('pointerup', ptr(900, 600));
  assert.deepEqual([page.w.style.width, page.w.style.height], ['1080px', '380px']); assert.equal(resizes.length, before + 1);
  handle.dispatch('pointerdown', ptr(900, 600)); handle.dispatch('pointermove', ptr(0, 0)); handle.dispatch('pointerup', ptr(0, 0));
  assert.deepEqual([page.w.style.width, page.w.style.height], ['360px', '220px'], 'never below the minimum');
  fw.setMode('normal'); page.header.dispatch('pointerdown', ptr(100, 300)); page.header.dispatch('pointermove', ptr(400, 400)); page.header.dispatch('pointerup', ptr(400, 400));
  const g0 = { ...fw.geom }; assert.ok(g0.x > 8 && g0.y > 64, 'moved off the edges first: ' + JSON.stringify(g0));
  fw.toggleMax();
  page.header.dispatch('pointerdown', ptr(500, 320)); page.header.dispatch('pointermove', ptr(700, 500)); page.header.dispatch('pointerup', ptr(700, 500));
  assert.deepEqual(fw.geom, g0, 'no drag while maximised');
  handle.dispatch('pointerdown', ptr(900, 600)); handle.dispatch('pointermove', ptr(1100, 700)); handle.dispatch('pointerup', ptr(1100, 700));
  assert.deepEqual(fw.geom, g0, 'no resize while maximised');
  win.innerWidth = 700; win.innerHeight = 500; fw.setMode('normal'); win.fire('resize');
  const g = fw.geom; assert.ok(g.x + g.w <= 692 && g.y + g.h <= 492 && g.y >= 64, JSON.stringify(g));
});

test('window: on a phone nothing drags or resizes and geometry is left to CSS; a double-click on the header toggles maximise on desktops', () => {
  const win = fakeWindow({ phone: true, width: 375, height: 812 }), page = buildPage(win), { fw } = makeWindow(win, page);
  assert.ok(/max-height: 500px/.test(I_PHONE_QUERY()), 'a short window counts as phone mode too');
  fw.expand(); fw._expandedAt = 0;
  page.header.dispatch('pointerdown', ptr(100, 100)); page.header.dispatch('pointermove', ptr(50, 50)); page.header.dispatch('pointerup', ptr(50, 50));
  assert.equal(page.w.style.left, undefined); assert.equal(fw.geom, null);
  page.header.dispatch('dblclick', {}); assert.equal(fw.mode, 'normal', 'no maximise by double-click on a phone');
  const win2 = fakeWindow(), page2 = buildPage(win2), r = makeWindow(win2, page2);
  r.fw.expand(); r.fw._expandedAt = Date.now() - 1000;                        // (a double-click right after expanding is ignored: G16-A P3-7)
  page2.header.dispatch('dblclick', {}); assert.equal(r.fw.mode, 'max'); page2.header.dispatch('dblclick', {}); assert.equal(r.fw.mode, 'normal');
});

// ---- init: the page wiring ----
function boot(opts) {
  const win = fakeWindow(opts), page = buildPage(win), F = load(win), fs_ = fetchStub(), Chart = fakeChart();
  win.Chart = Chart;
  if (opts && opts.beforeInit) opts.beforeInit(F);
  const closes = [], timers = fakeTimers();
  const app = F.init({ window: win, setTimer: timers.set, clearTimer: timers.clear, initial: Object.assign({ station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table', swan_available: true, swan_stations: ['51201', '51202'] }, (opts && opts.initial) || {}),
    stationLabel: (sid) => { const o = page.sel.options.find((x) => x.value === sid); return o ? o.textContent : sid; },
    loadChartJs: () => Promise.resolve(), fetch: fs_.fetch, closeLivePanel: () => { closes.push(1); page.live.style.display = 'none'; }, liveOpen: () => page.live.style.display === 'block',
    settings: opts && opts.settings, early: opts && opts.early, wait: (opts && opts.wait) || (() => Promise.resolve()) });
  return { win, page, F, fs_, Chart, app, closes, doc: win.document, timers };
}

test('init: fetches the URL\'s station into the minimised window; the first forecast replaces the loading placeholder and fills title, cycle, meta and table', async () => {
  const b = boot({ search: '?station=51201&view=Graph' });
  assert.ok(b.app); assert.equal(b.app.window.mode, 'min'); assert.equal(b.app.state.view, 'Graph');
  await settle(); assert.equal(b.fs_.calls.length, 1); assert.equal(b.fs_.param(b.fs_.last(), 'compact'), '1');
  assert.equal(b.doc.getElementById('fwBusy').hidden, false);
  b.fs_.last().release(payload()); await settle();
  assert.equal(b.doc.getElementById('stationCurrent').textContent, '51201 — Waimea Bay, HI');
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'GFS · run 20260926 12 UTC');
  assert.equal(b.doc.getElementById('forecastMeta').textContent, 'Cycle : 20260926 12 UTC  |  Location : 51201 (21.67N 158.12W)  |  Time Zone: Pacific/Honolulu');
  assert.ok(/Cycle\s*:\s*([^|\n]*)/.exec(b.doc.getElementById('forecastMeta').textContent)[1].trim() === '20260926 12 UTC', 'the overlay\'s pageCycle regex still finds the run');
  assert.equal(b.doc.getElementById('forecastLoading').parentNode, null, 'the loading placeholder is gone');
  assert.ok(b.page.table.innerHTML.includes('forecast-compact')); assert.equal(b.page.table.hidden, true, 'Graph view: the table is hidden');
  assert.equal(b.doc.getElementById('fwBusy').hidden, true); assert.equal(b.doc.getElementById('modelBar').hidden, false);
  assert.equal(b.Chart.made.length, 0, 'minimised: no charts yet');
  b.app.expand(); await settle(); assert.equal(b.Chart.made.length, 3, 'expanded in Graph view: charts built');
  assert.equal(b.win.history.urls[b.win.history.urls.length - 1], '?station=51201&view=Graph');
});

test('notes (test-site check V7-3): the page notes wait for the first forecast, then show one per line, each once; a note said before init is kept; another station clears them', async () => {
  const b = boot({ search: '?station=51201', beforeInit: (F) => { F.note('Said before init.'); F.note(''); } });
  const el = b.doc.getElementById('fwNote');
  b.F.note('First.'); b.F.note('Second.'); b.F.note('First.');
  assert.equal(el.hidden, true, 'nothing shown before a forecast has landed');
  await settle(); b.fs_.last().release(payload()); await settle();
  assert.equal(el.hidden, false); assert.equal(el.textContent, 'Said before init.\nFirst.\nSecond.', 'kept together, in order, each once');
  b.F.note('Third.', '51201'); b.F.note('Second.', null);
  assert.equal(el.textContent, 'Said before init.\nFirst.\nSecond.\nThird.', 'the station on screen adds a line; a repeat is not added');
  b.doc.fire('allshore:station', { detail: { sid: '46001', source: 'picker' } }); await settle();
  b.fs_.last().release(payload({ station: '46001', swan_available: false })); await settle();
  assert.equal(el.hidden, true, 'another station: its notes are gone'); assert.equal(el.textContent, '');
  b.F.note('Now.'); assert.equal(el.textContent, 'Now.', 'once a forecast is up, a note shows at once on the station on screen');
  b.F.note('Other.', '51201'); assert.equal(el.textContent, 'Other.', "a note for another station replaces the screen's");
});

test('init: a map pick loads the station with Buoy Local and expands; a picker pick keeps the time zone; the selects follow the state', async () => {
  const b = boot({ search: '?station=51201&tz=UTC' });
  await settle(); b.fs_.last().release(payload()); await settle();
  assert.equal(b.page.tz.value, 'UTC');
  b.doc.fire('allshore:station', { detail: { sid: '46001', source: 'map' } }); await settle();
  assert.equal(b.app.window.mode, 'normal', 'expanded'); assert.equal(b.app.state.tz, ''); assert.equal(b.page.tz.value, ''); assert.equal(b.page.sel.value, '46001');
  assert.equal(b.fs_.param(b.fs_.last(), 'tz'), '');
  b.fs_.last().release(payload({ station: '46001', swan_available: false })); await settle();
  assert.equal(b.doc.getElementById('modelBar').hidden, true, 'no SWAN here');
  assert.equal(b.doc.getElementById('stationCurrent').textContent, '46001 — Gulf of Alaska');
  b.page.tz.value = 'Pacific/Honolulu'; b.page.tz.dispatch('change'); await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'tz'), 'Pacific/Honolulu'); b.fs_.last().release(payload({ station: '46001', swan_available: false })); await settle();
  b.doc.fire('allshore:station', { detail: { sid: '51201', source: 'picker' } }); await settle();
  assert.equal(b.app.state.tz, 'Pacific/Honolulu', 'a favourites pick keeps the time zone');
  assert.equal(b.win.localStorage.read('allshore.settings.v1').tz, 'Pacific/Honolulu');
});

test('a Great Lakes station (plan section 50): the header says "GLWU · run ...", the model bar hides, and the state keeps the requested model (no model in the address)', async () => {
  const b = boot({});
  await settle(); b.fs_.last().release(payload()); await settle();
  b.doc.fire('allshore:station', { detail: { sid: '45007', source: 'picker' } }); await settle();
  b.fs_.last().release(payload({ station: '45007', model: 'GLWU', swan_available: false, graph_header: { cycle: 'NOAA GLWU 20261021 19 UTC', location: '45007 (42.67N 87.03W)', tz: 'America/New_York' } })); await settle();
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'GLWU · run 20261021 19 UTC');
  assert.equal(b.doc.getElementById('modelBar').hidden, true);
  assert.equal(b.app.state.model, 'GFS', "the request's model stays: the address never carries model=GLWU");
  assert.equal(b.fs_.param(b.fs_.last(), 'model'), 'GFS', 'the request names its own model, never GLWU (the server answers GLWU for a lake station)');
});

test('init: units and model changes refetch and are remembered; the view switches without a fetch; Escape closes the live panel first, then minimises with focus returned', async () => {
  const b = boot({});
  await settle(); b.fs_.last().release(payload()); await settle();
  b.page.unit.value = 'Metric'; b.page.unit.dispatch('change'); await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'unit'), 'Metric'); assert.deepEqual(b.win.localStorage.read('allshore.settings.v1'), { tz: '', unit: 'Metric' });
  b.fs_.last().release(payload()); await settle();
  b.doc.getElementById('modelBar').querySelectorAll('[data-model]')[1].dispatch('click'); await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'model'), 'SWAN'); b.fs_.last().release(payload({ model: 'SWAN', graph_header: { cycle: 'PacIOOS SWAN updated 20260925 23 UTC', location: 'x', tz: 'y' } })); await settle();
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'SWAN · updated 20260925 23 UTC');
  assert.equal(b.doc.getElementById('modelBar').querySelectorAll('[data-model]')[1].getAttribute('aria-pressed'), 'true');
  const n = b.fs_.calls.length;
  b.page.viewBar.querySelectorAll('[data-view]')[1].dispatch('click'); await settle();
  assert.equal(b.fs_.calls.length, n, 'no fetch for a view change'); assert.equal(b.page.graphs.hidden, false); assert.equal(b.page.table.hidden, true);
  assert.equal(b.win.history.urls[b.win.history.urls.length - 1], '?station=51201&model=SWAN&view=Graph', 'Metric is the saved setting now: not named');
  b.page.trigger.focus(); b.app.expand(); assert.equal(b.doc.activeElement, b.page.header);
  b.page.live.style.display = 'block';
  b.doc.fire('keydown', { key: 'Escape' }); assert.equal(b.closes.length, 0); assert.equal(b.app.window.mode, 'min', 'the window holding the focus first (G35 B-2)');
  assert.equal(b.doc.activeElement, b.page.trigger, 'focus back on the opener');
  b.doc.fire('keydown', { key: 'Escape' }); assert.equal(b.closes.length, 1, 'then the open live panel'); assert.equal(b.app.window.mode, 'min');
  b.doc.activeElement = b.page.gear; b.app.expand(); b.doc.activeElement = b.page.gear;   // the gear is outside the window (the select is inside it now)
  b.doc.fire('keydown', { key: 'Escape' }); assert.equal(b.app.window.mode, 'normal', 'Escape outside the window leaves it alone');
});

test('init: a page-rendered forecast (render=full) is shown without a fetch; a server error with no table shows the message; the settings panel toggles', async () => {
  const b = boot({ initial: { inline: true, graph_data: payload().graph_data, graph_header: payload().graph_header, model: 'GFS', swan_available: true } });
  b.page.table.innerHTML = '<table class="x">server</table>';
  await settle(); assert.equal(b.fs_.calls.length, 0);
  const b2 = boot({}); await settle(); b2.fs_.last().release(payload({ table_html: null, graph_data: null, error: 'No SWAN forecast available for 51201' })); await settle();
  assert.equal(b2.page.table.textContent, '', 'the error is said once, in its box (G22 K-5)');
  assert.equal(b2.doc.getElementById('fwError').hidden, false, 'a table-less error is shown in the box (G16-A P2-1)');
  assert.match(b2.doc.getElementById('fwError').textContent, /No SWAN forecast available for 51201/);
  b2.page.gear.dispatch('click'); assert.equal(b2.page.panel.hidden, false); assert.equal(b2.page.gear.getAttribute('aria-expanded'), 'true');
  b2.page.panel.dispatch('keydown', { key: 'Escape' }); assert.equal(b2.page.panel.hidden, true); assert.equal(b2.app.window.mode, 'min', 'Escape in the panel does not reach the window');
  b2.page.gear.dispatch('click'); b2.page.header.dispatch('pointerdown', ptr(1, 1)); assert.equal(b2.page.panel.hidden, true, 'outside press closes it');
});

test('section 54: the legend opens under its key, closed on load, the same toggle as the gear; one panel at a time', async () => {
  const b = boot({}); await settle();
  const { legendBtn, legendPanel, legendBox, gear, panel, header } = b.page;
  assert.equal(legendPanel.hidden, true, 'closed on every load');
  assert.equal(legendBtn.getAttribute('aria-expanded'), null);
  legendBtn.dispatch('click');
  assert.equal(legendPanel.hidden, false); assert.equal(legendBtn.getAttribute('aria-expanded'), 'true');
  assert.ok(b.doc.activeElement === legendBox, 'the focus to the first layer checkbox');
  legendBox.dispatch('pointerdown', ptr(1, 1)); legendBox.dispatch('click');
  assert.equal(legendPanel.hidden, false, 'ticking a layer keeps it open');
  gear.dispatch('pointerdown', ptr(1, 1)); gear.dispatch('click');
  assert.equal(legendPanel.hidden, true, 'another button closes it');
  assert.equal(panel.hidden, false, 'and opens its own');
  legendBtn.dispatch('pointerdown', ptr(1, 1)); legendBtn.dispatch('click');
  assert.equal(panel.hidden, true, 'one panel at a time'); assert.equal(legendPanel.hidden, false);
  b.page.live.style.display = 'block';                                      // a live window behind: a stray Escape would close it
  legendPanel.dispatch('keydown', { key: 'Escape' });
  assert.equal(legendPanel.hidden, true, 'Escape closes it'); assert.ok(b.doc.activeElement === legendBtn, 'the focus back on the key');
  assert.equal(b.closes.length, 0, 'Escape in the legend does not reach the window behind (G37 F6)');
  legendBtn.dispatch('click'); header.dispatch('pointerdown', ptr(1, 1));
  assert.equal(legendPanel.hidden, true, 'an outside press closes it');
  assert.ok(b.app.legend && typeof b.app.legend.isOpen === 'function');
});

test('G37 F2/F4: one panel at a time without a pointer (keyboard), with the map tools\' menu too; Escape on the key closes its panel only', async () => {
  const b = boot({}); await settle();
  const { legendBtn, legendPanel, gear, panel } = b.page;
  const F = b.F._internals;
  legendBtn.dispatch('click');                                               // Enter / Space on a button: a click, no pointerdown
  gear.dispatch('click');
  assert.equal(panel.hidden, false); assert.equal(legendPanel.hidden, true, 'opening the gear by keyboard closes the legend');
  assert.equal(legendBtn.getAttribute('aria-expanded'), 'false');
  legendBtn.dispatch('click');
  assert.equal(legendPanel.hidden, false); assert.equal(panel.hidden, true, 'and the other way round');
  const menu = b.doc.createElement('div');                                   // the map tools' menu says it opened (tools.js)
  b.doc.dispatchEvent(new CustomEvent(F.PANEL_OPEN, { detail: { panel: menu } }));
  assert.equal(legendPanel.hidden, true, 'the tools menu opening closes the legend');
  legendBtn.dispatch('click'); b.page.live.style.display = 'block';
  b.doc.activeElement = legendBtn;
  const ev = legendBtn.dispatch('keydown', { key: 'Escape' });
  assert.equal(legendPanel.hidden, true, 'Escape on the key closes the legend');
  assert.equal(b.closes.length, 0, 'and nothing behind it'); assert.ok(ev._stop);
  const ev2 = legendBtn.dispatch('keydown', { key: 'Escape' });
  assert.ok(!ev2._stop, 'with the legend closed the key leaves Escape to the page');
});

test('init: saved settings apply on load and win over the server (but not over the URL); a saved tz missing from the list is added to the select', async () => {
  const b = boot({ local: { 'allshore.settings.v1': { tz: 'Australia/Lord_Howe', unit: 'Metric' } } });
  assert.deepEqual([b.app.state.tz, b.app.state.unit], ['Australia/Lord_Howe', 'Metric']);
  assert.equal(b.page.tz.value, 'Australia/Lord_Howe'); assert.equal(b.page.unit.value, 'Metric');
  const c = boot({ local: { 'allshore.settings.v1': { unit: 'Metric' } }, search: '?unit=US' });
  assert.equal(c.app.state.unit, 'US');
});

test('init: the minimised bar expands on a click (not on its buttons); the maximise button from minimised opens maximised; the public API reflects the app', async () => {
  const b = boot({});
  b.page.header.dispatch('click', {}); assert.equal(b.app.window.mode, 'normal');
  b.doc.getElementById('fwMin').dispatch('click'); assert.equal(b.app.window.mode, 'min');
  b.doc.getElementById('fwMax').dispatch('click'); assert.equal(b.app.window.mode, 'max');
  b.doc.getElementById('fwMax').dispatch('click'); assert.equal(b.app.window.mode, 'normal');
  assert.equal(b.F.getMode(), 'normal'); assert.equal(b.F.getState().station, '51201');
  b.F.minimise(); assert.equal(b.F.getMode(), 'min');
});

test('loader: a fetch that ignores its abort and answers late is still dropped by the sequence guard', async () => {
  const F = load(fakeWindow()), I = F._internals, u = ui(), pend = [];
  const fetch = (url) => new Promise((res) => { pend.push((d) => res({ ok: true, status: 200, json: () => Promise.resolve(d) })); });   // no signal handling at all
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch, now: () => 1, replaceState: () => {}, swanStations: [], ui: u.ui }, st);
  const p1 = L.load({}); const p2 = L.load({ station: '46001' }); await settle();
  pend[1](payload({ station: '46001' })); await p2; await settle();
  pend[0](payload({ station: '51201' })); await p1; await settle();
  assert.equal(u.applied.length, 1); assert.equal(u.applied[0][0].station, '46001', 'the late first answer never lands');
  assert.equal(st.station, '46001');
});

test('graphs: hidden (or replaced) while Chart.js is still loading -> nothing is built for that request', async () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), I = F._internals, Chart = fakeChart();
  let release; const loadChartJs = () => new Promise((r) => { release = r; });
  page.graphs.hidden = false;
  const G = I.createForecastGraphs(graphDeps(win, page, Chart, { loadChartJs }));
  const p = G.setData(payload().graph_data); await settle();
  page.graphs.hidden = true; release(); await p; await settle();
  assert.equal(Chart.made.length, 0, 'hidden before Chart.js arrived: not built');
  page.graphs.hidden = false; const p2 = G.show(); await settle(); release(); await p2; await settle();   // show builds it (the data is still dirty)
  assert.equal(Chart.made.length, 3);
});

test('G16-B P2-4: the loader writes the address against the saved settings, so a reload comes back to the view on screen', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui(), urls = [];
  const st = { station: '46001', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1, replaceState: (x) => urls.push(x), swanStations: [], ui: u.ui, saved: () => ({ tz: 'Pacific/Honolulu', unit: 'Metric' }) }, st);
  L.load({}); await settle();
  assert.equal(urls[urls.length - 1], '?station=46001&tz=&unit=US');
  const b = boot({ local: { 'allshore.settings.v1': { tz: 'Pacific/Honolulu', unit: 'Metric' } }, search: '?station=51201' });
  await settle(); b.fs_.last().release(payload()); await settle();
  assert.equal(b.win.history.urls[b.win.history.urls.length - 1], '?station=51201&unit=Metric&tz=Pacific%2FHonolulu'.replace('&unit=Metric&tz=Pacific%2FHonolulu', ''), 'stored settings on screen: nothing to name');
  b.doc.fire('allshore:station', { detail: { sid: '46001', source: 'map' } }); await settle();
  assert.equal(b.win.history.urls[b.win.history.urls.length - 1], '?station=46001&tz=', 'a map pick back to Buoy Local is named against the saved zone');
  assert.deepEqual(b.win.localStorage.read('allshore.settings.v1'), { tz: 'Pacific/Honolulu', unit: 'Metric' }, 'the saved settings are untouched by a pick');
});

test('G16-B P2-2: a hidden opener (a favourites button whose list closed) never takes the focus back; the trigger does', async () => {
  const b = boot({});
  await settle(); b.fs_.last().release(payload()); await settle();
  const fav = b.doc.createElement('button'); b.page.header.appendChild(fav); fav.offsetParent = null;   // hidden with its list
  b.doc.activeElement = fav;
  b.app.expand(); assert.equal(b.app.window.opener, null);
  b.doc.fire('keydown', { key: 'Escape' });
  assert.equal(b.app.window.mode, 'min'); assert.equal(b.doc.activeElement, b.page.trigger);
  b.page.trigger.focus(); b.app.expand(); assert.equal(b.app.window.opener, b.page.trigger);
  b.doc.fire('keydown', { key: 'Escape' }); assert.equal(b.doc.activeElement, b.page.trigger);
});

test('G16-B P2-1: every forecast that lands is announced with the table\'s zone, station and model (the overlay follows)', async () => {
  const b = boot({}); const seen = [];
  b.doc.addEventListener('allshore:forecast', (e) => seen.push(e.detail));
  await settle(); b.fs_.last().release(payload({ tz_label: 'Pacific/Honolulu' })); await settle();
  assert.deepEqual(seen, [{ station: '51201', tz: 'Pacific/Honolulu', model: 'GFS', view: 'Table', quiet: false, ok: true, kind: 'swell', point: null, final: false, reason: null, lat: null, lon: null }]);
  b.page.tz.value = 'UTC'; b.page.tz.dispatch('change'); await settle(); b.fs_.last().release(payload({ tz_label: 'UTC', model: 'SWAN' })); await settle();
  assert.deepEqual(seen[1], { station: '51201', tz: 'UTC', model: 'SWAN', view: 'Table', quiet: false, ok: true, kind: 'swell', point: null, final: false, reason: null, lat: null, lon: null });
  assert.equal(b.doc.getElementById('fwCycle').title, 'SWAN · updated 20260926 12 UTC'.replace('updated ', 'updated ').replace('SWAN · updated 20260926 12 UTC', b.doc.getElementById('fwCycle').textContent), 'titles carry the full text');
  // the answer's position goes with the event (a removed station's sheltered note offers its live buoy: G35 B-8; re-check F12)
  b.page.tz.value = ''; b.page.tz.dispatch('change'); await settle();
  b.fs_.last().release(payload({ table_html: null, error: 'No model data', final: true, reason: 'sheltered', lat: 38.56, lon: -76.41 })); await settle();
  const last = seen[seen.length - 1];
  assert.equal(last.lat, 38.56); assert.equal(last.lon, -76.41); assert.equal(last.final, true); assert.equal(last.reason, 'sheltered'); assert.equal(last.ok, false);
  b.page.tz.value = 'UTC'; b.page.tz.dispatch('change'); await settle();
  b.fs_.last().release(payload({ lat: 'x', lon: Infinity })); await settle();
  assert.equal(seen[seen.length - 1].lat, null, 'not a number: null'); assert.equal(seen[seen.length - 1].lon, null);
});

// ---- G16 reviewer A ----
test('G16-A M5: a forecast served from the cache supersedes a fetch still in flight; the late answer never lands', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui();
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1, replaceState: () => {}, swanStations: [], ui: u.ui }, st);
  const pB = L.load({ station: '46001' }); await settle(); fs_.last().release(payload({ station: '46001' })); await pB;   // B cached
  const pA = L.load({ station: '51201' }); await settle();                                                               // A in flight
  await L.load({ station: '46001' });                                                                                    // B from the cache
  assert.equal(u.applied[u.applied.length - 1][0].station, '46001'); assert.equal(fs_.calls[1].aborted, true, 'the pending fetch is dropped');
  fs_.calls[1].release(payload({ station: '51201' })); await pA; await settle();
  assert.equal(u.applied[u.applied.length - 1][0].station, '46001', 'the late answer for A never overwrote B');
  assert.equal(st.station, '46001');
});

test('G16-A P2-1 / P2-2: a table-less error is shown in the visible box with Retry in BOTH views, is never cached, and takes the loading placeholder with it', async () => {
  const b = boot({ search: '?station=51201&view=Graph' });
  await settle(); assert.ok(b.doc.getElementById('forecastLoading').parentNode, 'placeholder present while loading');
  b.fs_.last().release(payload({ table_html: null, graph_data: null, error: 'Forecast temporarily unavailable' })); await settle();
  const box = b.doc.getElementById('fwError');
  assert.equal(box.hidden, false); assert.ok(box.textContent.startsWith('Forecast temporarily unavailable'), box.textContent);
  assert.equal(box.querySelectorAll('button').length, 1, 'a Retry button');
  assert.equal(b.doc.getElementById('forecastLoading').parentNode, null, 'the placeholder is gone');
  assert.equal(b.page.table.hidden, true, 'Graph view: the table area stays hidden'); assert.equal(b.Chart.made.length, 0);
  const n = b.fs_.calls.length;
  box.querySelector('button').dispatch('click'); await settle();
  assert.equal(b.fs_.calls.length, n + 1, 'Retry fetches again (the error was not cached)');
  b.fs_.last().release(payload()); await settle();
  assert.equal(box.hidden, true, 'a good forecast clears the error'); assert.equal(b.app.loader.cache.size, 1);
  b.page.viewBar.querySelectorAll('[data-view]')[0].dispatch('click');
  const c = boot({}); await settle(); c.fs_.last().release(payload({ table_html: null, error: 'No SWAN forecast available for 51201' })); await settle();
  assert.equal(c.doc.getElementById('fwError').hidden, false, 'Table view too'); assert.equal(c.page.table.textContent, '', 'said once (G22 K-5)');
  assert.equal(c.app.loader.cache.size, 0, 'not cached');
});

test('G16-A P2-3: data that lands while Chart.js is still loading is drawn (the latest), and data set to null while loading destroys the charts', async () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), I = F._internals, Chart = fakeChart();
  let gate = null; const loadChartJs = () => gate || Promise.resolve();      // Chart.js: pending while a gate is held, instant afterwards
  const hold = () => { let r; gate = new Promise((res) => { r = res; }); return () => { gate = null; r(); }; };
  page.graphs.hidden = false;
  const G = I.createForecastGraphs(graphDeps(win, page, Chart, { loadChartJs }));
  const gd1 = payload().graph_data, gd2 = payload({ graph_data: Object.assign(payload().graph_data, { units: 'm' }) }).graph_data;
  let release = hold();
  const p1 = G.setData(gd1); await settle();
  const p2 = G.setData(gd2); await settle();                                    // a newer forecast before Chart.js arrived
  release(); await p1; await p2; await settle();
  assert.equal(Chart.made.length, 3, 'built once, for the latest data'); assert.equal(Chart.made[0].options.scales.y.title.text, 'Height (m)');
  release = hold();
  const p3 = G.setData(gd1); await settle(); G.setData(null); release(); await p3; await settle();
  assert.equal(G.charts().length, 0, 'null data while loading: nothing left'); assert.ok(Chart.made.slice(0, 3).every((c) => c.destroyed));
});

test('G16-A M1 / M2: an error payload after a good one destroys the charts; the next load clears the error box', async () => {
  const b = boot({ search: '?view=Graph' });
  await settle(); b.fs_.last().release(payload()); await settle(); b.app.expand(); await settle();
  assert.equal(b.Chart.made.length, 3);
  b.doc.fire('allshore:station', { detail: { sid: '46001', source: 'map' } }); await settle();
  b.fs_.last().release(payload({ station: '46001', table_html: null, graph_data: null, error: 'down' })); await settle();
  assert.ok(b.Chart.made.every((c) => c.destroyed), 'stale charts never outlive their data'); assert.equal(b.doc.getElementById('fwError').hidden, false);
  b.doc.fire('allshore:station', { detail: { sid: '51202', source: 'map' } }); await settle();
  assert.equal(b.doc.getElementById('fwError').hidden, true, 'a new (fetching) load clears the previous error at once');
  assert.equal(b.doc.getElementById('fwBusy').hidden, false);
});

test('G16-A M3 / M11: a window resize refits the charts through init; expanding in Table view builds no chart and loads no Chart.js', async () => {
  const b = boot({}); b.app.graphs.destroy();
  b.app.expand(); await settle(); b.fs_.last().release(payload()); await settle();   // the forecast lands while expanded in Table view
  assert.equal(b.Chart.made.length, 0, 'Table view: no charts');
  b.page.viewBar.querySelectorAll('[data-view]')[1].dispatch('click'); await settle(); assert.equal(b.Chart.made.length, 3);
  const r0 = b.Chart.made[0].resizes; b.win.fire('resize'); assert.ok(b.Chart.made[0].resizes > r0, 'refitted on a window resize');
  const c = boot({}); c.win.Chart = undefined; c.app.graphs.destroy();
  const winC = c.win; const F2 = c.F; let chartLoads = 0;
  const app2 = F2.init({ window: winC, initial: { station: '51201', swan_stations: [] }, loadChartJs: () => { chartLoads++; return Promise.resolve(); }, fetch: c.fs_.fetch });
  await settle(); c.fs_.last().release(payload()); await settle(); app2.expand(); await settle();
  assert.equal(chartLoads, 0, 'no Chart.js download for the Table view');
});

test('G16-A M6: a saved geometry is clamped into a smaller viewport on restore', () => {
  const win = fakeWindow({ width: 1280, height: 800, session: { 'allshore.forecastWin.v1': { mode: 'normal', prev: 'normal', x: 2000, y: 1500, w: 3000, h: 2000 } } }), page = buildPage(win);
  const { fw } = makeWindow(win, page);
  assert.deepEqual(fw.geom, { x: 8, y: 8, w: 1264, h: 784 }); assert.equal(page.w.style.left, '8px');   // the map is the page: no top bar to clear
});

test('G16-A P3-5: throwing storage accessors do not stop the window; P3-6: the long label form is parsed exactly; P3-7: a double-click on the chip only expands, the top bar height follows a resize', async () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), fs_ = fetchStub();
  Object.defineProperty(win, 'sessionStorage', { get() { throw new Error('SecurityError'); } });
  Object.defineProperty(win, 'localStorage', { get() { throw new Error('SecurityError'); } });
  const app = F.init({ window: win, initial: { station: '51201', swan_stations: [] }, fetch: fs_.fetch, loadChartJs: () => Promise.resolve() });
  assert.ok(app, 'started'); await settle(); fs_.last().release(payload()); await settle();
  assert.equal(win.document.getElementById('stationCurrent').textContent, '51201');
  app.window.expand(); assert.equal(app.window.mode, 'normal');
  const I = F._internals, d = I.parseLabel('Saturday, September 26, 2026 2:00 PM');
  assert.deepEqual([d.getFullYear(), d.getMonth(), d.getDate(), d.getHours(), d.getMinutes()], [2026, 8, 26, 14, 0]);
  assert.equal(I.parseLabel('Wednesday, January 7, 2026 12:00 AM').getHours(), 0); assert.equal(I.parseLabel('Monday, December 1, 2025 12:30 PM').getHours(), 12);
  const b = boot({}); await settle(); b.fs_.last().release(payload()); await settle();
  b.page.header.dispatch('click', {}); b.page.header.dispatch('dblclick', {});
  assert.equal(b.app.window.mode, 'normal', 'a double-click on the chip expands, never maximises');
  b.app.window.setMode('normal'); b.app.window._place({ x: 100, y: 100, w: 600, h: 400 });
  b.win.innerWidth = 500; b.win.fire('resize'); assert.equal(b.app.window.geom.x, 500 - 8 - 484, 'a resize clamps the window into the viewport (no top bar to allow for)');
});

test('G16 re-review: a transport failure removes the loading placeholder and names the station of the address bar; a page-rendered error is not cached and gets Retry; settings are saved before the load (the address stays minimal)', async () => {
  const b = boot({ search: '?station=46001' });
  await settle(); assert.ok(b.doc.getElementById('forecastLoading').parentNode);
  b.fs_.last().fail(); await settle();
  assert.equal(b.doc.getElementById('forecastLoading').parentNode, null, 'placeholder gone on a transport failure');
  assert.equal(b.doc.getElementById('stationCurrent').textContent, '46001 — Gulf of Alaska', 'the header names the station the address bar shows');
  const c = boot({ initial: { inline: true, error: 'No .bull file found for 51201', model: 'GFS', swan_available: true } });
  c.page.table.innerHTML = '\n   \n';
  await settle();
  assert.equal(c.fs_.calls.length, 0); assert.equal(c.app.loader.cache.size, 0, 'a page-rendered error is not cached');
  assert.equal(c.doc.getElementById('fwError').hidden, false); assert.equal(c.doc.getElementById('fwError').querySelectorAll('button').length, 1, 'with Retry');
  const d = boot({}); await settle(); d.fs_.last().release(payload()); await settle();
  d.page.unit.value = 'Metric'; d.page.unit.dispatch('change');
  assert.equal(d.win.history.urls[d.win.history.urls.length - 1], '?station=51201', 'saved before the load: the address names nothing');
  assert.deepEqual(d.win.localStorage.read('allshore.settings.v1'), { tz: '', unit: 'Metric' });
});

test('a land point\'s render=full answer (no table, an om_url) is not seeded: scripts load it the browser\'s way (G60 A-10, J19)', async () => {
  const POINT = 'pt_21450N_158000W';
  const c = boot({ search: '?station=' + POINT + '&render=full', initial: { inline: true, station: POINT, kind: 'weather', model: 'GFS',
    om_url: 'https://api.open-meteo.com/v1/forecast?latitude=21.45', error: 'Weather needs JavaScript in this browser', swan_available: false } });
  await settle();
  assert.equal(c.fs_.calls.length, 1, 'asked the server like any first view');
  assert.equal(c.fs_.param(c.fs_.last(), 'station'), POINT);
  assert.equal(c.doc.getElementById('fwError').hidden, true, 'the no-script text is not shown');
  assert.equal(c.app.loader.cache.size, 0, 'the no-script answer is never kept');
});

test('PR C: the first load takes the <head>\'s early response when the query matches (no second request), only once', async () => {
  let release; const p = new Promise((res) => { release = res; });
  const q = 'station=51201&tz=&unit=US&model=GFS&compact=1';
  const b = boot({ search: '?station=51201', early: { forecast: { q, p } } });
  await settle();
  assert.equal(b.fs_.calls.length, 0, 'no fetch: the early request is used');
  release({ ok: true, status: 200, json: () => Promise.resolve(payload()) }); await settle();
  assert.equal(b.doc.getElementById('stationCurrent').textContent, '51201 — Waimea Bay, HI');
  b.app.loader.cache.clear(); b.app.loader.load({}); await settle();
  assert.equal(b.fs_.calls.length, 1, 'a later load fetches as usual (the early response is taken once)');
});

test('PR C: an early request for another query is ignored (the first load fetches its own); a newer pick supersedes a slow early answer', async () => {
  let release; const p = new Promise((res) => { release = res; });
  const b = boot({ search: '?station=51201&unit=Metric', early: { forecast: { q: 'station=51201&tz=&unit=US&model=GFS&compact=1', p } } });
  await settle();
  assert.equal(b.fs_.calls.length, 1); assert.equal(b.fs_.param(b.fs_.last(), 'unit'), 'Metric');
  let r2; const p2 = new Promise((res) => { r2 = res; });
  const c = boot({ search: '?station=51201', early: { forecast: { q: 'station=51201&tz=&unit=US&model=GFS&compact=1', p: p2 } } });
  await settle(); assert.equal(c.fs_.calls.length, 0);
  c.app.loader.load({ station: '46001', tz: '' }); await settle();
  c.fs_.last().release(payload({ station: '46001', swan_available: false })); await settle();
  r2({ ok: true, status: 200, json: () => Promise.resolve(payload()) }); await settle();
  assert.equal(c.app.state.station, '46001');
  assert.equal(c.doc.getElementById('stationCurrent').textContent, '46001 — Gulf of Alaska', 'the slow early answer never overwrites the newer pick');
  release({ ok: true, status: 200, json: () => Promise.resolve(payload()) });
});

test('PR C: the arrow keys on the focused resize handle resize the normal window (16 px, 64 with Shift), clamped, saved; not when maximised', async () => {
  const b = boot({}); await settle(); b.fs_.last().release(payload()); await settle();
  const fw = b.app.window; fw.setMode('normal'); fw._place({ x: 100, y: 100, w: 600, h: 400 });
  const h = b.doc.getElementById('fwResize');
  const key = (k, shift) => { let prevented = false; h.dispatch('keydown', { key: k, shiftKey: !!shift, preventDefault: () => { prevented = true; } }); return prevented; };
  assert.equal(key('ArrowRight'), true); assert.deepEqual([fw.geom.w, fw.geom.h], [616, 400]);
  key('ArrowDown', true); assert.deepEqual([fw.geom.w, fw.geom.h], [616, 464]);
  key('ArrowLeft'); key('ArrowUp'); assert.deepEqual([fw.geom.w, fw.geom.h], [600, 448]);
  for (let i = 0; i < 100; i++) key('ArrowLeft', true);
  assert.equal(fw.geom.w, 360, 'never below the minimum width');
  assert.equal(JSON.parse(b.win.sessionStorage.getItem('allshore.forecastWin.v1')).w, 360, 'saved');
  assert.equal(key('Enter'), false, 'other keys pass through');
  fw.setMode('max'); const w0 = fw.geom.w; key('ArrowRight'); assert.equal(fw.geom.w, w0, 'maximised: no resize');
});

test('G17: the keyboard resize resizes the charts too and does nothing minimised or in phone mode; an early HTTP error shows Retry, which fetches afresh', async () => {
  const b = boot({}); await settle(); b.fs_.last().release(payload()); await settle();
  const fw = b.app.window; fw.setMode('normal'); fw._place({ x: 100, y: 100, w: 600, h: 400 });
  let resized = 0; const orig = b.app.graphs.resize; b.app.graphs.resize = () => { resized++; return orig(); };
  b.app.setView('Graph'); await settle(); resized = 0;
  const h = b.doc.getElementById('fwResize'), key = (k) => h.dispatch('keydown', { key: k, preventDefault: () => {} });
  key('ArrowRight'); assert.equal(resized, 1, 'the charts follow a keyboard resize');
  fw.setMode('min'); const g = { ...fw.geom }; key('ArrowRight'); assert.deepEqual(fw.geom, g, 'minimised: nothing');
  fw.setMode('normal'); b.win.matchMedia = () => ({ matches: true }); key('ArrowRight'); assert.deepEqual(fw.geom, g, 'phone mode: nothing');
  const c = boot({ search: '?station=51201', early: { forecast: { q: 'station=51201&tz=&unit=US&model=GFS&compact=1', p: Promise.resolve({ ok: false, status: 503, json: () => Promise.resolve({}) }) } } });
  await settle(); assert.equal(c.fs_.calls.length, 0);
  const box = c.doc.getElementById('fwError'); assert.equal(box.hidden, false);
  box.querySelectorAll('button')[0].dispatch('click'); await settle();
  assert.equal(c.fs_.calls.length, 1, 'Retry fetches afresh (the early response is spent)');
});

test('plan section 26: the charts draw only the swells present (legend on top), boxes at least 300 px, the period axis from a data floor', async () => {
  const Chart = fakeChart(), page = buildPage(fakeWindow()), F = load(fakeWindow()), I = F._internals;
  const labels = ['9/26/26 1:00 AM', '9/26/26 2:00 AM', '9/26/26 3:00 AM'];
  const gd = { labels, units: 'ft', swells: ['s1', 's3'],
    height: { s1: [2, 3, 4], s2: [null, null, null], s3: [1, 1, 1], s4: [], s5: [], s6: [], combined: [3, 4, 5] },
    period: { s1: [11, 12, 13], s2: [], s3: [15, 16, 14], s4: [], s5: [], s6: [] },
    direction: { s1: [300, 310, 320], s2: [], s3: [180, 190, 200], s4: [], s5: [], s6: [] } };
  const G = I.createForecastGraphs({ host: page.graphs, boxes: page.graphs.children, canvases: page.graphs.children.map((b) => b.children[0]), rangeBar: null,
    loadChartJs: () => Promise.resolve(), getChart: () => Chart, storage: fakeWindow().sessionStorage, bodyHeight: () => 1300, visible: () => true });
  await G.setData(gd); await settle();
  const [h, p, d] = Chart.made;
  assert.deepEqual(h.data.datasets.map((x) => x.label), ['Swell 1', 'Swell 3', 'Significant Wave Height']);
  assert.deepEqual(p.data.datasets.map((x) => x.label), ['Swell 1', 'Swell 3']);
  assert.equal(h.options.plugins.legend.position, 'top');
  assert.equal(page.graphs.children[0].style.height, '420px', 'three boxes share a tall body');
  assert.equal(p.options.scales.y.min, 5, 'one step (5 s for a 16.8 s top) under the shortest period (11 s), rounded down'); assert.equal(p.options.scales.y.max, 20);
  assert.equal(I.periodFloor(3, 1), 2); assert.equal(I.periodFloor(0.5, 1), 0); assert.equal(I.periodFloor(NaN, 2), 0);
  assert.deepEqual(I.swellKeys({}), ['s1', 's2', 's3', 's4', 's5', 's6'], 'an old payload: all six');
  assert.deepEqual(I.swellKeys({ swells: ['s2', 'bogus'] }), ['s2']); assert.deepEqual(I.swellKeys({ swells: [] }).length, 6);
});

test('plan section 35: the table no longer caps the window: no inline max-width in any view or mode; the keyboard grows it to the viewport (plan section 26\'s cap is gone)', async () => {
  const b = boot({}); await settle();
  const t = { scrollWidth: 900, style: { setProperty() {} }, querySelector: () => null };
  const orig = b.page.table.querySelector.bind(b.page.table);
  b.page.table.querySelector = (sel) => (sel === 'table' ? t : orig(sel));
  b.fs_.last().release(payload()); await settle();
  const fw = b.app.window;
  assert.equal(fw.maxW, undefined, 'no cap at all'); assert.equal(b.page.w.style.maxWidth, undefined);
  fw.setMode('normal'); await settle();
  assert.equal(b.page.w.style.maxWidth, undefined, 'Table view: the viewer\'s width, however wide the table');
  fw._place({ x: 100, y: 100, w: 600, h: 400 });
  const h = b.doc.getElementById('fwResize');
  for (let i = 0; i < 20; i++) h.dispatch('keydown', { key: 'ArrowRight', shiftKey: true, preventDefault: () => {} });
  assert.equal(fw.geom.w, 1280 - 8 - 100, 'the keyboard grows it to the viewport pad, past the table');
  fw.setMode('max'); assert.equal(b.page.w.style.maxWidth, undefined, 'maximised: the full viewport width');
  fw.setMode('min'); fw.setMode('normal'); b.app.setView('Graph'); await settle();
  assert.equal(b.page.w.style.maxWidth, undefined);
  assert.ok(!('setMaxWidth' in fw), 'the cap machinery is gone');
  const cg = b.F._internals.clampGeometry({ x: 1400, y: 0, w: 1200, h: 300 }, 1500, 900, 0, null, 700);
  assert.equal(cg.w, 1200); assert.equal(cg.x, 1500 - 8 - 1200, 'x keeps the whole window on screen (a sixth argument is ignored)');
});

test('G18a: the date labels are thinned so they never overlap on a narrow chart, and follow the range in view', () => {
  const I = load(fakeWindow())._internals, parsed = [], mids = [];
  for (let i = 0; i < 385; i++) { const d = new Date(2026, 8, 26, 14 + i); parsed.push(d); if (d.getHours() === 0) mids.push(i); }
  const shown = (scale) => parsed.map((d, i) => I.dateTick(scale, parsed, mids, i)).filter(Boolean);
  assert.equal(shown({ width: 1100, min: 0, max: 384 }).length, 16, 'wide: every midnight');
  const narrow = shown({ width: 300, min: 0, max: 384 });
  assert.ok(narrow.length <= Math.floor(300 / 44) + 1 && narrow.length >= 4, String(narrow.length));
  assert.equal(shown({ width: 300, min: 0, max: 71 }).length, 3, 'the 3-day range: its three midnights fit');
  assert.equal(I.dateTick({ width: 1100, min: 0, max: 384 }, parsed, mids, 1), '', 'not midnight: no label');
});

test('G18a / plan section 35: the viewer\'s width survives a trip through the views and a station switch; a wider table never touches it', async () => {
  const b = boot({}); await settle();
  let tw = 800; const orig = b.page.table.querySelector.bind(b.page.table);
  b.page.table.querySelector = (sel) => (sel === 'table' ? { scrollWidth: tw, style: { setProperty() {} }, querySelector: () => null } : orig(sel));
  b.fs_.last().release(payload()); await settle();
  const fw = b.app.window; fw.setMode('normal'); fw._place({ x: 50, y: 100, w: 1150, h: 400 });
  b.app.setView('Table'); assert.equal(b.page.w.style.maxWidth, undefined); assert.equal(fw.geom.w, 1150);
  b.app.setView('Graph'); assert.equal(fw.geom.w, 1150);
  b.app.setView('Table'); tw = 1400; b.app.loader.load({ model: 'GFS', station: '46001' }); await settle();
  b.fs_.last().release(payload({ station: '46001', swan_available: false })); await settle();
  assert.equal(b.page.w.style.maxWidth, undefined); assert.equal(fw.geom.w, 1150, 'a table wider than the window scrolls inside it');
});

// ---- plan section 26 (D2): the picker heading, two windows, the live-buoy window ----
test('D2: the forecast title is the picker label (#stationCurrent); FloatingWindow takes its own key and default mode', async () => {
  const b = boot({ search: '?station=46001' }); await settle(); b.fs_.last().release(payload({ station: '46001', swan_available: false })); await settle();
  assert.equal(b.doc.getElementById('stationCurrent').textContent, '46001 — Gulf of Alaska');
  const win = fakeWindow(), page = buildPage(win), I = load(win)._internals;
  const a = new I.FloatingWindow({ el: page.w, header: page.header, storage: win.sessionStorage, win, key: 'k.a', defaultMode: 'normal' });
  const c = new I.FloatingWindow({ el: page.live, header: page.lwHeader, storage: win.sessionStorage, win, key: 'k.c' });
  assert.equal(a.mode, 'normal'); assert.equal(c.mode, 'min');
  a.setMode('max'); c.setMode('normal');
  assert.equal(JSON.parse(win.sessionStorage.getItem('k.a')).mode, 'max'); assert.equal(JSON.parse(win.sessionStorage.getItem('k.c')).mode, 'normal', 'separate keys');
  assert.equal(win.sessionStorage.getItem(I.WINDOW_KEY), null, 'neither touched the forecast key');
  const d = new I.FloatingWindow({ el: page.w, header: page.header, storage: win.sessionStorage, win, key: 'k.a', defaultMode: 'normal' });
  assert.equal(d.mode, 'max', 'a saved mode wins over the default');
  assert.equal(page.w.style['--topbar-h'], undefined, 'no top bar variable any more');
});

test('D2: the live-buoy window opens expanded on a pick, minimises to a chip, closes from any mode, and announces every change', async () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), closes = [], events = [];
  win.document.addEventListener('allshore:livewin', (e) => events.push([e.detail.open, e.detail.mode]));
  const lw = F.createLiveWindow({ window: win, onClose: () => closes.push(1) });
  assert.ok(lw && lw.window); assert.equal(lw.isOpen(), false); assert.equal(lw.window.mode, 'normal', 'a new tab: a window, never a chip at first');
  lw.open(); assert.equal(page.live.hidden, false); assert.equal(lw.isOpen(), true);
  assert.deepEqual(events[events.length - 1], [true, 'normal']);
  page.lwMin.dispatch('click'); assert.equal(lw.window.mode, 'min'); assert.ok(page.live.classList.contains('fw-min'));
  assert.equal(page.lwMin.getAttribute('aria-expanded'), 'false'); assert.equal(page.lwMin.getAttribute('aria-label'), 'Expand live buoy');
  assert.deepEqual(events[events.length - 1], [true, 'min']);
  page.lwHeader.dispatch('click', { target: page.lwHeader }); assert.equal(lw.window.mode, 'normal', 'a click on the chip expands it');
  page.lwMin.dispatch('click'); assert.equal(lw.window.mode, 'min'); page.lwMin.dispatch('click'); assert.equal(lw.window.mode, 'normal', 'the chip\'s own button expands it');
  page.lwMin.dispatch('click'); lw.open(); assert.equal(lw.window.mode, 'normal', 'a new pick expands a parked chip');
  assert.equal(F._internals.LIVE_WINDOW_KEY, 'allshore.liveWin.v1'); assert.equal(win.sessionStorage.getItem('allshore.forecastWin.v1'), null, 'the forecast key is never written by the live window');
  page.lwMin.dispatch('click'); page.lwClose.dispatch('click');
  assert.equal(page.live.hidden, true); assert.equal(closes.length, 1); assert.deepEqual(events[events.length - 1], [false, 'min'], 'closed from the chip');
  lw.open(); assert.equal(lw.window.mode, 'normal');
  lw.window.setMode('max'); assert.equal(lw.window.mode, 'normal', 'no maximised state (owner: no gain)');
  lw.window._expandedAt = 0; page.lwHeader.dispatch('dblclick', { target: page.lwHeader }); assert.equal(lw.window.mode, 'normal', 'a double-click does not maximise it either');
  win.sessionStorage.setItem(F._internals.LIVE_WINDOW_KEY, JSON.stringify({ mode: 'max', prev: 'max' }));
  assert.equal(F.createLiveWindow({ window: win }).window.mode, 'normal', 'a saved max (an older build) opens as a window'); lw.window._save();   // (that probe instance never saves; put the live one's state back)
  lw.close(); assert.equal(closes.length, 2);
  assert.equal(JSON.parse(win.sessionStorage.getItem(F._internals.LIVE_WINDOW_KEY)).mode, 'normal');
  assert.equal(F.createLiveWindow({ window: fakeWindow() }), null, 'no live markup: nothing');
});

test('D2: on a phone the live window neither drags nor resizes; Escape in the page closes an OPEN live window first, leaves a parked chip alone', async () => {
  const win = fakeWindow({ phone: true }), page = buildPage(win), F = load(win);
  const lw = F.createLiveWindow({ window: win }); lw.open();
  page.lwHeader.dispatch('pointerdown', ptr(10, 10)); page.lwHeader.dispatch('pointermove', ptr(80, 60)); page.lwHeader.dispatch('pointerup', ptr(80, 60));
  assert.equal(lw.window.geom, null, 'phone: no drag');
  const b = boot({}); await settle(); b.fs_.last().release(payload()); await settle();
  const live = b.F.createLiveWindow({ window: b.win });
  const liveOpen = () => live.isOpen() && live.window.mode !== 'min';
  b.app.expand(); live.open();
  assert.equal(liveOpen(), true);
  b.page.lwMin.dispatch('click'); assert.equal(liveOpen(), false, 'a parked chip does not count as open');
});

test('G18b-B P3-3: a phone-width load keeps a saved desktop geometry as it is (not cut to 360 px, not rewritten); widening clamps it', () => {
  const saved = { 'allshore.forecastWin.v1': { mode: 'normal', prev: 'normal', x: 300, y: 200, w: 1150, h: 600 } };
  const win = fakeWindow({ width: 375, height: 812, phone: true, session: saved }), page = buildPage(win);
  const { fw } = makeWindow(win, page);
  assert.deepEqual(fw.geom, { x: 300, y: 200, w: 1150, h: 600 }, 'untouched in memory');
  assert.equal(page.w.style.left, undefined, 'and not applied (CSS owns the phone layout)');
  fw.setMode('min'); fw.setMode('normal');                                    // mode changes save: still the desktop box
  assert.equal(JSON.parse(win.sessionStorage.getItem('allshore.forecastWin.v1')).w, 1150);
  win.phone = false; win.innerWidth = 1024; win.innerHeight = 768; win.fire('resize');
  assert.deepEqual([fw.geom.w, fw.geom.x], [1008, 8], 'back on a desktop: clamped into the viewport, not 360 wide');
});

test('G18b-A: a pointerdown or a double-click on the favourites list never drags or maximises the window; the chip click ignores the list', async () => {
  const b = boot({}); await settle(); b.fs_.last().release(payload()); await settle();
  const fw = b.app.window; fw.setMode('normal'); fw._place({ x: 100, y: 100, w: 600, h: 400 });
  const list = b.doc.getElementById('stationResults'); list.classList.add('station-results');
  const item = b.doc.createElement('li'); list.appendChild(item); item.closest = (sel) => (sel.split(',').some((s) => s.trim() === '.station-results') ? list : null);
  b.page.header.dispatch('pointerdown', ptr(10, 10, { target: item })); b.page.header.dispatch('pointermove', ptr(80, 60, { target: item })); b.page.header.dispatch('pointerup', ptr(80, 60, { target: item }));
  assert.deepEqual([fw.geom.x, fw.geom.y], [100, 100], 'no drag from the list');
  fw._expandedAt = 0; b.page.header.dispatch('dblclick', { target: item }); assert.equal(fw.mode, 'normal', 'no maximise from the list');
  fw.setMode('min'); b.page.header.dispatch('click', { target: item }); assert.equal(fw.mode, 'min', 'a click inside the list does not expand the chip');
});

test('plan section 27: a forecast with wind gaps is kept a minute, not ten (a transient NOAA miss heals on the next pick)', async () => {
  let now = 1000;
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui();
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => now, replaceState: () => {}, swanStations: ['51201'], ui: u.ui }, st);
  L.load({}); await settle(); fs_.last().release(payload({ wind_complete: false })); await settle();
  assert.equal(I.ttlOf({ wind_complete: false }), 60 * 1000); assert.equal(I.ttlOf({ wind_complete: true }), 10 * 60 * 1000); assert.equal(I.ttlOf({}), 10 * 60 * 1000);
  now += 30 * 1000; L.load({}); await settle(); assert.equal(fs_.calls.length, 1, 'within the minute: cached');
  now += 31 * 1000; L.load({}); await settle(); assert.equal(fs_.calls.length, 2, 'after the minute: fetched again');
  fs_.last().release(payload({ wind_complete: true })); await settle();
  now += 5 * 60 * 1000; L.load({}); await settle(); assert.equal(fs_.calls.length, 2, 'a complete forecast keeps the 10-minute cache');
});

// ---- plan section 27: stretch from every side ----
test('resizeGeometry: each edge moves only its own side; the opposite side stays put at the minimum and the viewport', () => {
  const I = load(fakeWindow())._internals, R = I.resizeGeometry;
  const r = { x: 300, y: 200, w: 800, h: 400 }, vw = 1580, vh = 900;
  assert.deepEqual(R(r, 'e', 50, 0, vw, vh), { x: 300, y: 200, w: 850, h: 400 });
  assert.deepEqual(R(r, 'w', -50, 0, vw, vh), { x: 250, y: 200, w: 850, h: 400 }, 'west: the right edge stays at 1100');
  assert.deepEqual(R(r, 's', 0, 60, vw, vh), { x: 300, y: 200, w: 800, h: 460 });
  assert.deepEqual(R(r, 'n', 0, -60, vw, vh), { x: 300, y: 140, w: 800, h: 460 }, 'north: the bottom edge stays at 600');
  assert.deepEqual(R(r, 'nw', -20, -30, vw, vh), { x: 280, y: 170, w: 820, h: 430 });
  assert.deepEqual(R(r, 'se', 10, 10, vw, vh), { x: 300, y: 200, w: 810, h: 410 });
  const tooSmall = R(r, 'w', 700, 0, vw, vh);
  assert.deepEqual([tooSmall.x + tooSmall.w, tooSmall.w], [1100, 360], 'west past the minimum: stops at 360 wide, the right edge never moves');
  const tooShort = R(r, 'n', 0, 500, vw, vh);
  assert.deepEqual([tooShort.y + tooShort.h, tooShort.h], [600, 220], 'north past the minimum: 220 tall, the bottom never moves');
  assert.deepEqual(R(r, 'w', -900, 0, vw, vh).x, 8, 'the left side stops at the 8 px pad');
  assert.equal(R(r, 'n', 0, -900, vw, vh).y, 8, 'the top stops at the 8 px pad');
  assert.equal(R(r, 'e', 2000, 0, vw, vh).w, vw - 8 - 300, 'the right side stops at the viewport');
  assert.equal(R(r, 's', 0, 2000, vw, vh).h, vh - 8 - 200, 'the bottom stops at the viewport');
  // no table cap any more (plan section 35): a ninth argument changes nothing
  const wide = { x: 300, y: 200, w: 1150, h: 400 };
  assert.deepEqual(R(wide, 'w', -300, 0, vw, vh, 0, null, 900), { x: 8, y: 200, w: 1442, h: 400 }, 'west: to the pad, the right edge (1450) stays');
  assert.equal(R(wide, 'e', 100, 0, vw, vh, 0, null, 900).w, 1250, 'east: grows past 900');
  assert.equal(R(wide, 'n', 0, -40, vw, vh, 0, null, 900).w, 1150, 'a vertical resize keeps the width');
});

test('plan section 27: every edge and corner of both windows stretches them by pointer; not when minimised, maximised or on a phone', () => {
  const win = fakeWindow({ width: 1580, height: 900 }), page = buildPage(win), { fw, resizes } = makeWindow(win, page);
  fw.setMode('normal'); fw._place({ x: 300, y: 200, w: 800, h: 400 }); resizes.length = 0;   // (setMode itself calls onResize)
  const by = (k) => page.winEdges.find((e) => e.getAttribute('data-edge') === k);
  const drag = (h, dx, dy) => { h.dispatch('pointerdown', ptr(500, 500)); h.dispatch('pointermove', ptr(500 + dx, 500 + dy)); h.dispatch('pointerup', ptr(500 + dx, 500 + dy)); };
  drag(by('w'), -100, 0); assert.deepEqual(fw.geom, { x: 200, y: 200, w: 900, h: 400 });
  drag(by('n'), 0, -50); assert.deepEqual(fw.geom, { x: 200, y: 150, w: 900, h: 450 });
  drag(by('ne'), 40, 30); assert.deepEqual(fw.geom, { x: 200, y: 180, w: 940, h: 420 });
  drag(by('sw'), 20, 20); assert.deepEqual(fw.geom, { x: 220, y: 180, w: 920, h: 440 });
  drag(by('e'), -20, 99); assert.deepEqual(fw.geom, { x: 220, y: 180, w: 900, h: 440 }, 'an edge ignores the other axis');
  drag(by('s'), 99, 10); assert.deepEqual(fw.geom, { x: 220, y: 180, w: 900, h: 450 });
  assert.equal(resizes.length, 6, 'onResize once per drag (the charts / the table width follow)');
  assert.deepEqual(JSON.parse(win.sessionStorage.getItem('allshore.forecastWin.v1')).x, 220, 'saved');
  const before = { ...fw.geom };
  by('w').dispatch('pointerdown', ptr(500, 500, { button: 2 })); by('w').dispatch('pointermove', ptr(400, 500)); by('w').dispatch('pointerup', ptr(400, 500));
  assert.deepEqual(fw.geom, before, 'not with the right button');
  fw.setMode('max'); drag(by('w'), -50, 0); fw.setMode('normal'); assert.deepEqual(fw.geom, before, 'not maximised');
  fw.setMode('min'); drag(by('w'), -50, 0); fw.setMode('normal'); assert.deepEqual(fw.geom, before, 'not minimised');
  win.phone = true; drag(by('w'), -50, 0); assert.deepEqual(fw.geom, before, 'not on a phone');
  // the live window has the same edges
  const w2 = fakeWindow({ width: 1580, height: 900 }), p2 = buildPage(w2), F2 = load(w2), lw = F2.createLiveWindow({ window: w2 });
  lw.open(); lw.window._place({ x: 600, y: 150, w: 820, h: 600 });
  const west = p2.liveEdges.find((e) => e.getAttribute('data-edge') === 'w');
  west.dispatch('pointerdown', ptr(600, 400)); west.dispatch('pointermove', ptr(500, 400)); west.dispatch('pointerup', ptr(500, 400));
  assert.deepEqual(lw.window.geom, { x: 500, y: 150, w: 920, h: 600 }, 'the live window stretches from its left side');
});

test('G19-A: the keyboard grip stops at the viewport like the pointer grip (the left edge never moves); a render=full seed keeps its wind_complete', async () => {
  const win = fakeWindow({ width: 1280, height: 800 }), page = buildPage(win), { fw } = makeWindow(win, page);
  fw.setMode('normal'); fw._place({ x: 600, y: 100, w: 600, h: 400 });
  const h = win.document.getElementById('fwResize');
  for (let i = 0; i < 10; i++) h.dispatch('keydown', { key: 'ArrowRight', shiftKey: true, preventDefault: () => {} });
  assert.deepEqual([fw.geom.x, fw.geom.x + fw.geom.w], [600, 1272], 'grows to the viewport pad, the left edge stays');
  let now = 0; const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui();
  const L = I.createLoader({ fetch: fs_.fetch, now: () => now, replaceState: () => {}, swanStations: [], ui: u.ui }, { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' });
  L.seed(payload({ wind_complete: false })); now += 61 * 1000; L.load({}); await settle();
  assert.equal(fs_.calls.length, 1, 'a gappy page-rendered forecast is fetched again after a minute');
});

// ---- forecast points (plan section 31) ----
test('a forecast point: its answer is announced with ok and point; an old run says how old; a land answer offers no Retry, a busy one does', async () => {
  const b = boot({ search: '?station=pt_21667N_158054W' }); const seen = [];
  b.doc.addEventListener('allshore:forecast', (e) => seen.push(e.detail));
  await settle();
  const pt = { id: 'pt_21667N_158054W', lat: 21.667, lon: -158.054, cell_lat: 21.6667, cell_lon: -158.1667, cell_km: 11.6, grid: 'g16', run: '2026100206', age_hours: 9.4 };
  b.fs_.last().release(payload({ station: 'pt_21667N_158054W', swan_available: false, point: pt })); await settle();
  assert.deepEqual(seen[0], { station: 'pt_21667N_158054W', tz: '', model: 'GFS', view: 'Table', quiet: false, ok: true, kind: 'swell', point: pt, final: false, reason: null, lat: null, lon: null });
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'GFS · run 20260926 12 UTC', 'a run of normal age: no note');
  assert.equal(b.doc.getElementById('modelBar').hidden, true, 'no SWAN for a point');
  b.app.loader.cache.clear(); b.app.loader.load({ unit: 'Metric' }); await settle();
  b.fs_.last().release(payload({ station: 'pt_21667N_158054W', swan_available: false, point: Object.assign({}, pt, { age_hours: 14.6 }) })); await settle();
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'GFS · run 20260926 12 UTC', 'the run text alone');
  assert.equal(b.doc.getElementById('fwOld').textContent, '· 15 h old', 'a cycle was missed: the age shows, in its own span');
  assert.equal(b.doc.getElementById('fwOld').hidden, false);
  assert.ok(!b.doc.getElementById('forecastMeta').textContent.includes('h old'), "a point's age is said once, not in the meta line (fix2check C05)");
  assert.equal(b.F._internals.STALE_H, 13);
  b.app.loader.load({ station: 'pt_39740N_104990W' }); await settle();
  b.fs_.last().release({ station: 'pt_39740N_104990W', error: 'No model data here: land, ice or outside coverage', table_html: null, graph_data: null, graph_header: null,
    model: 'GFS', swan_available: false, point: null, final: true, reason: 'land' }); await settle();
  const err = b.doc.getElementById('fwError');
  assert.deepEqual([seen[seen.length - 1].final, seen[seen.length - 1].reason], [true, 'land'], 'the page learns the answer is final');
  assert.equal(err.hidden, false); assert.equal(err.querySelectorAll('button').length, 0, 'asking again gives the same answer: no Retry');
  assert.equal(seen[seen.length - 1].ok, false, 'the page keeps nothing of it');
  assert.equal(b.app.loader.cache.has('pt_39740N_104990W||Metric|GFS'), false);
  // busy: asked again quietly BUSY_TRIES times (the spinner on, no error), then shown with Retry (G28 re-check R1-N1)
  const BUSY = { station: 'pt_20000N_160000W', error: 'The server is busy right now; try again in a moment', busy: true, table_html: null,
    graph_data: null, graph_header: null, model: 'GFS', swan_available: false, point: null };
  const n0 = b.fs_.calls.length;
  b.app.loader.load({ station: 'pt_20000N_160000W' }); await settle();
  for (let k = 0; k < b.F._internals.BUSY_TRIES; k++) {
    b.fs_.last().release(BUSY); await settle();
    assert.equal(b.doc.getElementById('fwBusy').hidden, false, 'still asking');
  }
  assert.equal(b.fs_.calls.length - n0, b.F._internals.BUSY_TRIES + 1, 'one request plus the quiet retries');
  b.fs_.last().release(BUSY); await settle();
  assert.equal(err.querySelectorAll('button').length, 1, 'still busy after the retries: Retry');
  assert.equal(b.F._internals.BUSY_TRIES, 5); assert.equal(b.F._internals.BUSY_WAIT_MS, 4000);
});

// ---- G22 re-check (fix round 2) ----
test('graphs: a point\'s hourly slots: the tooltip and the sync take the nearest ROW between 3-hourly rows (G22 R-A4)', async () => {
  const I = load(fakeWindow())._internals;
  const n = 30, rows = Array.from({ length: n }, (_, j) => (j < 10 || j % 3 === 0 ? 1 : null)), ds = [{ data: rows }];
  assert.equal(I.rowAt(ds, n, 13.4, 3), 12); assert.equal(I.rowAt(ds, n, 13.6, 3), 15); assert.equal(I.rowAt(ds, n, 4.2, 3), 4);
  assert.equal(I.rowAt([{ data: Array(9).fill(null) }], 9, 4, 3), -1); assert.equal(I.rowAt(ds, n, NaN, 3), -1);
  assert.equal(I.rowAt([{ data: [null, 1] }, { data: [2, null] }], 2, 0.2, 3), 0, 'a row is a slot with a value in ANY series');
  assert.equal(I.slotted({ labels: ['a', 'b', 'c'], height: { combined: [1, null, 2] } }), true);
  assert.equal(I.slotted({ labels: ['a', 'b'], height: { combined: [1, 2], s1: [null, null] } }), false);
  const meta = (di) => ({ data: Array.from({ length: n }, (_, j) => ({ j, di })) });
  const chart = { scales: { x: { getValueForPixel: (x) => x / 10 } }, chartArea: { left: 0, right: 1000 },
    data: { labels: Array(n).fill(''), datasets: [ds[0], { data: rows.map((v) => (v === null ? null : 5)) }, { data: Array(n).fill(null) }] },
    getDatasetMeta: meta, isDatasetVisible: () => true };
  assert.deepEqual(I.rowMode(chart, { native: {}, x: 136 }).map((i) => [i.datasetIndex, i.index]), [[0, 15], [1, 15]], 'empty series give no item');
  assert.deepEqual(I.rowMode(chart, { native: {}, x: -5 }), [], 'outside the plot');
  const boxed = Object.assign({}, chart, { canvas: { getBoundingClientRect: () => ({ left: 100 }) } });
  assert.deepEqual(I.rowMode(boxed, { clientX: 236, x: 999 }).map((i) => i.index), [15, 15], 'a native mouse event: from the canvas box');
  assert.deepEqual(I.rowMode(boxed, { touches: [{ clientX: 141 }] }).map((i) => i.index), [4, 4], 'a touch');
  // the charts of a point use it; a station's keep Chart.js's own 'index' mode
  const win = fakeWindow(), page = buildPage(win), F = load(win), Chart = fakeChart();
  page.graphs.hidden = false;
  const G = F._internals.createForecastGraphs(graphDeps(win, page, Chart));
  const gd = payload().graph_data;
  const holes = (a) => a.map((v, j) => (j > 20 && j % 3 ? null : v));
  const pt = Object.assign({}, gd, { height: Object.fromEntries(Object.entries(gd.height).map(([k, a]) => [k, holes(a)])) });
  await G.setData(pt); await settle();
  assert.equal(Chart.made[0].options.interaction.mode, 'allshoreRow'); assert.equal(Chart.made[0].options.plugins.tooltip.mode, 'allshoreRow');
  assert.equal(typeof Chart.Interaction.modes.allshoreRow, 'function');
  Chart.made[0].canvas.dispatch('mousemove', { index: 4 });
  assert.equal(Chart.made[0].lastMode, 'allshoreRow', 'the three-chart sync asks the same mode');
  await G.setData(gd); await settle();
  assert.equal(Chart.made[3].options.interaction.mode, 'index'); assert.equal(Chart.made[3].options.plugins.tooltip.mode, 'nearest');
});

test('graphs: 7 d and 3 d of a long series are 168 and 72 slots (G22 re-check R-A5: F43 / F44)', async () => {
  const win = fakeWindow({ session: { chartRange: '3' } }), page = buildPage(win), F = load(win), Chart = fakeChart();
  page.graphs.hidden = false;
  const labels = [];
  for (let i = 0; i < 200; i++) { const d = new Date(2026, 9, 1, i); labels.push(`Thursday, October ${d.getDate()}, 2026 ${(d.getHours() % 12) || 12}:00 ${d.getHours() < 12 ? 'AM' : 'PM'}`); }
  const g = (v) => ({ s1: labels.map(() => v), s2: [], s3: [], s4: [], s5: [], s6: [], combined: labels.map(() => v + 1) });
  const G = F._internals.createForecastGraphs(graphDeps(win, page, Chart));
  await G.setData({ labels, height: g(2), period: g(10), direction: g(300), units: 'ft' }); await settle();
  assert.deepEqual([Chart.made[0].options.scales.x.min, Chart.made[0].options.scales.x.max], [0, 71]);
  G.setRange('7'); assert.equal(Chart.made[0].options.scales.x.max, 167);
  G.setRange('full'); assert.equal(Chart.made[0].options.scales.x.max, 199);
});

test('graphs: the synced charts show only the swells there, and a row is a slot with a SHOWN value (G22 re-check 2: R2-4, R2-7)', async () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), Chart = fakeChart();
  page.graphs.hidden = false;
  const G = F._internals.createForecastGraphs(graphDeps(win, page, Chart));
  const gd = payload().graph_data;                        // s1 everywhere, s2 never: "Swell 2: 0" was listed
  await G.setData(gd); await settle();
  Chart.made[0].canvas.dispatch('mousemove', { index: 5 });
  const ds = (ch) => (ch.active || []).map((a) => ch.data.datasets[a.datasetIndex].label);
  assert.deepEqual(ds(Chart.made[1]), ['Swell 1'], 'period: no absent swell');
  assert.deepEqual(ds(Chart.made[2]), ['Swell 1'], 'direction: no absent swell');
  const I = F._internals, n = 10;
  const hidden = { data: [null, null, null, 7, null, null, null, null, null, null] }, shown = { data: [1, null, null, null, null, null, 2, null, null, null] };
  const meta = () => ({ data: Array.from({ length: n }, (_, j) => ({ j })) });
  const chart = { scales: { x: { getValueForPixel: (x) => x / 10 } }, chartArea: { left: 0, right: 1000 }, data: { labels: Array(n).fill(''), datasets: [hidden, shown] },
    getDatasetMeta: meta, isDatasetVisible: (di) => di === 1 };
  assert.deepEqual(I.rowMode(chart, { native: {}, x: 32 }).map((i) => [i.datasetIndex, i.index]), [[1, 6]], 'the hidden series does not make a row');
});

// ---- plan section 38: the tide-station window, a third window from the same factory ----
test('section 38: createTideWindow is a station window with its own ids, key, event and labels; both station windows open at once', () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), events = [], closes = [], resizes = [];
  win.document.addEventListener('allshore:tidewin', (e) => events.push([e.detail.open, e.detail.mode]));
  const tw = F.createTideWindow({ window: win, onClose: () => closes.push(1), onResize: () => resizes.push(1) });
  assert.ok(tw && tw.window); assert.equal(tw.el, page.tide); assert.equal(tw.window.key, 'allshore.tideWin.v1');
  assert.equal(F._internals.TIDE_WINDOW_KEY, 'allshore.tideWin.v1');
  assert.equal(tw.isOpen(), false); assert.equal(tw.window.mode, 'normal', 'a new tab: a window first');
  tw.open(); assert.equal(page.tide.hidden, false); assert.deepEqual(events[events.length - 1], [true, 'normal']);
  page.twMin.dispatch('click'); assert.equal(tw.window.mode, 'min');
  assert.equal(page.twMin.getAttribute('aria-label'), 'Expand tide station'); assert.equal(page.twMin.getAttribute('aria-expanded'), 'false');
  assert.deepEqual(events[events.length - 1], [true, 'min']);
  page.twHeader.dispatch('click', { target: page.twHeader }); assert.equal(tw.window.mode, 'normal', 'a click on the chip expands it');
  assert.equal(page.twMin.getAttribute('aria-label'), 'Minimise tide station');
  tw.window.setMode('normal'); tw.window._place({ x: 300, y: 200, w: 800, h: 400 }); resizes.length = 0;
  const e = page.tideEdges.find((x) => x.getAttribute('data-edge') === 'e');
  e.dispatch('pointerdown', ptr(500, 500)); e.dispatch('pointermove', ptr(560, 500)); e.dispatch('pointerup', ptr(560, 500));
  assert.equal(tw.window.geom.w, 860); assert.equal(resizes.length, 1, 'onResize reaches the page (the chart follows)');
  assert.equal(JSON.parse(win.sessionStorage.getItem('allshore.tideWin.v1')).w, 860, 'its own key');
  assert.equal(win.sessionStorage.getItem('allshore.liveWin.v1'), null, 'never the live window key');
  const lw = F.createLiveWindow({ window: win });
  lw.open();
  assert.equal(lw.isOpen() && tw.isOpen(), true, 'a buoy and a tide station open together');
  assert.equal(page.lwMin.getAttribute('aria-label'), 'Minimise live buoy', 'the live window keeps its words');
  page.twClose.dispatch('click');
  assert.equal(page.tide.hidden, true); assert.equal(closes.length, 1); assert.deepEqual(events[events.length - 1], [false, 'normal']);
  assert.equal(lw.isOpen(), true, 'closing one leaves the other');
  tw.window.setMode('max'); assert.equal(tw.window.mode, 'normal', 'no maximised state');
  assert.equal(F.createTideWindow({ window: fakeWindow() }), null, 'no tide markup: nothing');
  const I = F._internals;
  assert.equal(typeof I.createStationWindow, 'function');
  assert.equal(I.createStationWindow({ window: win, ids: { el: 'nope', header: 'nope' }, key: 'k', event: 'x' }), null);
});

test('section 38: Escape closes an open tide window first, then the live window, then minimises the forecast window', async () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), fs_ = fetchStub(), order = [];
  win.Chart = fakeChart();
  let tideOpen = false, liveOpen = false;
  const app = F.init({ window: win, initial: { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table', swan_available: true, swan_stations: ['51201'] },
    stationLabel: (sid) => sid, loadChartJs: () => Promise.resolve(), fetch: fs_.fetch,
    closeLivePanel: () => { order.push('live'); liveOpen = false; }, liveOpen: () => liveOpen,
    closeTidePanel: () => { order.push('tide'); tideOpen = false; }, tideOpen: () => tideOpen });
  await settle(); fs_.last().release(payload()); await settle();
  app.expand(); win.document.activeElement = null;                         // the focus on the map
  tideOpen = true; liveOpen = true;
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['tide']); assert.equal(app.window.mode, 'normal');
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['tide', 'live']); assert.equal(app.window.mode, 'normal');
  win.document.fire('keydown', { key: 'Escape' }); assert.equal(app.window.mode, 'normal', 'nothing in front, no focus in it: left alone');
  win.document.activeElement = page.header;
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['tide', 'live']); assert.equal(app.window.mode, 'min', 'the focus in it: minimised');
  const b = boot({}); await settle(); b.fs_.last().release(payload()); await settle();
  b.app.expand(); b.win.document.activeElement = null; b.page.live.style.display = 'block';
  b.win.document.fire('keydown', { key: 'Escape' }); assert.equal(b.closes.length, 1, 'without tide options the live panel still closes');
});

// ---- plan section 39: the wind-station window, a fourth window from the same factory ----
test('section 39: createWindWindow is a station window with its own ids, key, event and labels; it opens beside the others', () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), events = [], closes = [], resizes = [];
  win.document.addEventListener('allshore:windwin', (e) => events.push([e.detail.open, e.detail.mode]));
  const ww = F.createWindWindow({ window: win, onClose: () => closes.push(1), onResize: () => resizes.push(1) });
  assert.ok(ww && ww.window); assert.equal(ww.el, page.wind); assert.equal(ww.window.key, 'allshore.windWin.v1');
  assert.equal(F._internals.WIND_WINDOW_KEY, 'allshore.windWin.v1');
  assert.equal(ww.isOpen(), false); assert.equal(ww.window.mode, 'normal');
  ww.open(); assert.equal(page.wind.hidden, false); assert.deepEqual(events[events.length - 1], [true, 'normal']);
  page.wwMin.dispatch('click'); assert.equal(ww.window.mode, 'min');
  assert.equal(page.wwMin.getAttribute('aria-label'), 'Expand wind station'); assert.equal(page.wwMin.getAttribute('aria-expanded'), 'false');
  assert.deepEqual(events[events.length - 1], [true, 'min']);
  page.wwHeader.dispatch('click', { target: page.wwHeader }); assert.equal(ww.window.mode, 'normal', 'a click on the chip expands it');
  assert.equal(page.wwMin.getAttribute('aria-label'), 'Minimise wind station');
  ww.window.setMode('normal'); ww.window._place({ x: 300, y: 200, w: 700, h: 400 }); resizes.length = 0;
  const e = page.windEdges.find((x) => x.getAttribute('data-edge') === 'e');
  e.dispatch('pointerdown', ptr(500, 500)); e.dispatch('pointermove', ptr(560, 500)); e.dispatch('pointerup', ptr(560, 500));
  assert.equal(ww.window.geom.w, 760); assert.equal(resizes.length, 1, 'onResize reaches the page (the chart follows)');
  assert.equal(JSON.parse(win.sessionStorage.getItem('allshore.windWin.v1')).w, 760, 'its own key');
  assert.equal(win.sessionStorage.getItem('allshore.tideWin.v1'), null); assert.equal(win.sessionStorage.getItem('allshore.liveWin.v1'), null);
  const tw = F.createTideWindow({ window: win }), lw = F.createLiveWindow({ window: win });
  tw.open(); lw.open();
  assert.equal(ww.isOpen() && tw.isOpen() && lw.isOpen(), true, 'three station windows open at once');
  page.wwClose.dispatch('click');
  assert.equal(page.wind.hidden, true); assert.equal(closes.length, 1); assert.deepEqual(events[events.length - 1], [false, 'normal']);
  assert.equal(tw.isOpen() && lw.isOpen(), true, 'closing one leaves the others');
  ww.window.setMode('max'); assert.equal(ww.window.mode, 'normal', 'no maximised state');
  assert.equal(F.createWindWindow({ window: fakeWindow() }), null, 'no wind markup: nothing');
});

test('section 39: Escape closes an open wind window first, then the tide window, then the live window, then minimises the forecast window', async () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), fs_ = fetchStub(), order = [];
  win.Chart = fakeChart();
  let windOpen = false, tideOpen = false, liveOpen = false;
  const app = F.init({ window: win, initial: { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table', swan_available: true, swan_stations: ['51201'] },
    stationLabel: (sid) => sid, loadChartJs: () => Promise.resolve(), fetch: fs_.fetch,
    closeLivePanel: () => { order.push('live'); liveOpen = false; }, liveOpen: () => liveOpen,
    closeTidePanel: () => { order.push('tide'); tideOpen = false; }, tideOpen: () => tideOpen,
    closeWindPanel: () => { order.push('wind'); windOpen = false; }, windOpen: () => windOpen });
  await settle(); fs_.last().release(payload()); await settle();
  app.expand(); win.document.activeElement = null;                         // the focus on the map
  windOpen = true; tideOpen = true; liveOpen = true;
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['wind']); assert.equal(app.window.mode, 'normal');
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['wind', 'tide']);
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['wind', 'tide', 'live']); assert.equal(app.window.mode, 'normal');
  win.document.activeElement = page.header;
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['wind', 'tide', 'live']); assert.equal(app.window.mode, 'min', 'then the forecast window');
  windOpen = true;
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['wind', 'tide', 'live', 'wind'], 'a parked forecast window: the wind window still first');
});

test('G35 B-2: Escape acts on the window holding the focus, else the one in front (.fw-front), else the fixed order', async () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), fs_ = fetchStub(), order = [];
  win.Chart = fakeChart();
  const open = { wind: true, tide: true, live: true };
  const app = F.init({ window: win, initial: { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table', swan_available: true, swan_stations: ['51201'] },
    stationLabel: (sid) => sid, loadChartJs: () => Promise.resolve(), fetch: fs_.fetch,
    closeLivePanel: () => { order.push('live'); open.live = false; }, liveOpen: () => open.live,
    closeTidePanel: () => { order.push('tide'); open.tide = false; }, tideOpen: () => open.tide,
    closeWindPanel: () => { order.push('wind'); open.wind = false; }, windOpen: () => open.wind });
  await settle(); fs_.last().release(payload()); await settle();
  app.expand();
  const inside = (w) => { const x = win.document.createElement('button'); w.appendChild(x); return x; };
  win.document.activeElement = inside(page.live);
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['live'], 'the focus in the live window: it closes, not the wind window');
  win.document.activeElement = null; page.tide.classList.add('fw-front');
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['live', 'tide'], 'nothing focused: the one in front');
  page.tide.classList.remove('fw-front'); page.w.classList.add('fw-front');
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['live', 'tide']); assert.equal(app.window.mode, 'min', 'the forecast window in front (a link): minimised first');
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['live', 'tide', 'wind'], 'then the fixed order');
  win.document.fire('keydown', { key: 'Escape' }); assert.deepEqual(order, ['live', 'tide', 'wind'], 'nothing open: nothing');
  // re-check F10: the forecast window in front (a link opened it) but no station window open and the focus elsewhere:
  // Escape leaves it alone (only the window holding the focus is minimised)
  app.expand(); win.document.activeElement = null; page.w.classList.add('fw-front');
  win.document.fire('keydown', { key: 'Escape' }); assert.equal(app.window.mode, 'normal', 'in front, alone, not focused: left alone');
  win.document.activeElement = inside(page.w);
  win.document.fire('keydown', { key: 'Escape' }); assert.equal(app.window.mode, 'min', 'the focus in it: minimised');
});

// ---- plan section 46: the default station and the first load deferred behind the geo race ----
test('section 46: resolveInitialState takes the default station after the address and before the server; a bad default is ignored; three-argument callers unchanged', () => {
  const F = load(fakeWindow()), I = F._internals, sv = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  assert.equal(I.resolveInitialState('', {}, sv, { id: 'HNL01', lat: 21.25, lon: -157.8 }).station, 'HNL01');
  assert.equal(I.resolveInitialState('?station=46001', {}, sv, { id: 'HNL01' }).station, '46001', 'the address wins');
  assert.equal(I.resolveInitialState('?station=%20', {}, sv, { id: ' HNL01 ' }).station, 'HNL01', 'white space trimmed');
  for (const bad of [null, undefined, {}, { id: '' }, { id: 7 }, 'HNL01', { id: '   ' }]) assert.equal(I.resolveInitialState('', {}, sv, bad).station, '51201', JSON.stringify(bad));
  assert.deepEqual(I.resolveInitialState('?station=51201&unit=Metric', { tz: 'UTC' }, sv), { station: '51201', tz: 'UTC', unit: 'Metric', model: 'GFS', view: 'Table' });
  assert.equal(I.DEFAULT_KEY, 'allshore.defaultStation.v1');
});

test('section 46: init with a saved default station loads it at once (no deferral even with a station promise); the address still wins', async () => {
  let resolveSid; const race = new Promise((r) => { resolveSid = r; });
  const b = boot({ search: '', local: { 'allshore.defaultStation.v1': { id: 'HNL01', lat: 21.25, lon: -157.8, name: 'Diamond Head', at: 1 } }, early: { station: race } });
  assert.equal(b.fs_.calls.length, 1, 'loaded at once'); assert.equal(b.fs_.param(b.fs_.last(), 'station'), 'HNL01'); assert.equal(b.app.state.station, 'HNL01');
  resolveSid('46001'); await settle();
  assert.equal(b.fs_.calls.length, 1, 'the race is ignored'); assert.equal(b.app.state.station, 'HNL01');
  const c = boot({ search: '?station=46001', local: { 'allshore.defaultStation.v1': { id: 'HNL01' } } });
  assert.equal(c.fs_.param(c.fs_.last(), 'station'), '46001');
  const d = boot({ search: '', local: { 'allshore.defaultStation.v1': { id: '' } }, early: {} });      // an empty default: the server's station
  assert.equal(d.fs_.param(d.fs_.last(), 'station'), '51201');
});

test('section 46: without a station or default, the first load waits for the head\'s station promise, then loads that station once (taking the head\'s own request); a rejected or senseless race loads 51201', async () => {
  let resolveSid; const race = new Promise((r) => { resolveSid = r; });
  const b = boot({ search: '', early: { station: race } });
  await settle();
  assert.equal(b.fs_.calls.length, 0, 'nothing fetched before the race'); assert.equal(b.win.history.urls.length, 0, 'the address untouched');
  b.app.setView('Graph'); b.app.setView('Table'); await settle();
  assert.equal(b.win.history.urls.length, 0, 'a view switch writes no address while the race runs');
  resolveSid('46001'); await settle();
  assert.equal(b.app.state.station, '46001'); assert.equal(b.fs_.calls.length, 1, 'one load'); assert.equal(b.fs_.param(b.fs_.last(), 'station'), '46001');
  assert.equal(b.doc.getElementById('station').value, '46001', 'the select follows (a station the page lists)');
  b.fs_.last().release(payload({ station: '46001', swan_available: false })); await settle();
  assert.ok(b.win.history.urls[b.win.history.urls.length - 1].includes('station=46001'), 'the address names the station after the load');
  // the head starts the chosen station's request on the SAME early object before it resolves the promise: the load takes it
  let r2; const race2 = new Promise((r) => { r2 = r; });
  const early2 = { station: race2 };
  const c = boot({ search: '', early: early2 });
  await settle(); assert.equal(c.fs_.calls.length, 0);
  early2.forecast = { q: 'station=46001&tz=&unit=US&model=GFS&compact=1', p: Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve(payload({ station: '46001', swan_available: false })) }) };
  r2('46001'); await settle();
  assert.equal(c.fs_.calls.length, 0, 'the head\'s request is used'); assert.equal(c.app.state.station, '46001');
  assert.equal(c.doc.getElementById('stationCurrent').textContent, '46001 — Gulf of Alaska');
  const d = boot({ search: '', early: { station: Promise.reject(new Error('no geo')) } });
  await settle(); assert.equal(d.fs_.calls.length, 1); assert.equal(d.fs_.param(d.fs_.last(), 'station'), '51201');
  const e = boot({ search: '', early: { station: Promise.resolve(42) } });
  await settle(); assert.equal(e.fs_.param(e.fs_.last(), 'station'), '51201');
  const f = boot({ search: '', early: { station: Promise.resolve('  ') } });
  await settle(); assert.equal(f.fs_.param(f.fs_.last(), 'station'), '51201');
});

test('section 46: a pick (or any load) before the race answers wins and the answer is dropped; no promise at all = the synchronous load as before', async () => {
  let resolveSid; const race = new Promise((r) => { resolveSid = r; });
  const b = boot({ search: '', early: { station: race } });
  await settle(); assert.equal(b.fs_.calls.length, 0);
  b.doc.fire('allshore:station', { detail: { sid: '46001', source: 'picker' } }); await settle();
  assert.equal(b.fs_.calls.length, 1); assert.equal(b.fs_.param(b.fs_.last(), 'station'), '46001');
  resolveSid('HNL01'); await settle();
  assert.equal(b.fs_.calls.length, 1, 'the race\'s answer loads nothing'); assert.equal(b.app.state.station, '46001');
  b.fs_.last().release(payload({ station: '46001', swan_available: false })); await settle();
  assert.ok(b.win.history.urls.length >= 1 && b.win.history.urls[b.win.history.urls.length - 1].includes('station=46001'), 'the pick reaches the address once its forecast lands');
  let r2; const race2 = new Promise((r) => { r2 = r; });
  const u = boot({ search: '', early: { station: race2 } });
  await settle(); u.page.unit.value = 'Metric'; u.page.unit.dispatch('change'); await settle();   // a setting change before the answer: a load too
  assert.equal(u.fs_.calls.length, 1); r2('HNL01'); await settle(); assert.equal(u.fs_.calls.length, 1); assert.equal(u.app.state.station, '51201');
  const c = boot({ search: '', early: {} });
  assert.equal(c.fs_.calls.length, 1); assert.equal(c.fs_.param(c.fs_.last(), 'station'), '51201');
  const d = boot({ search: '', early: { station: 'HNL01' } });                 // not a promise: ignored
  assert.equal(d.fs_.calls.length, 1); assert.equal(d.fs_.param(d.fs_.last(), 'station'), '51201');
});

// ---- G32 fix round: one id rule for the default (A-P3-2), Promise.resolve on the race (A-P3-4), the chip at once (B-12) ----
test('G32: the default station follows the one id rule (trimmed, 1-32 letters / digits / _ / -), a point id included', () => {
  const F = load(fakeWindow()), I = F._internals, sv = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  assert.equal(String(I.DEFAULT_ID), String(/^[A-Za-z0-9_-]{1,32}$/));
  for (const bad of [{ id: 'HNL 01' }, { id: 'a'.repeat(33) }, { id: 'x<y' }, { id: '51201;' }]) assert.equal(I.resolveInitialState('', {}, sv, bad).station, '51201', JSON.stringify(bad));
  assert.equal(I.resolveInitialState('', {}, sv, { id: ' pt_21667N_158054W ' }).station, 'pt_21667N_158054W');
  assert.equal(I.resolveInitialState('', {}, sv, { id: 'NW-HFO51' }).station, 'NW-HFO51');
  let resolveSid; const race = new Promise((r) => { resolveSid = r; });
  const b = boot({ search: '', local: { 'allshore.defaultStation.v1': { id: 'HNL 01' } }, early: { station: race } });
  assert.equal(b.fs_.calls.length, 0, 'a default the rule refuses does not count: the race decides');
  resolveSid('46001');
});

test('G32: the race\'s station is named at once (allshore:stationshown before its load), and a bare thenable race works (Promise.resolve)', async () => {
  let resolveSid; const race = new Promise((r) => { resolveSid = r; });
  const b = boot({ search: '', early: { station: race } });
  const seen = [];
  b.doc.addEventListener('allshore:stationshown', (e) => { seen.push([e.detail.station, b.fs_.calls.length, b.doc.getElementById('station').value]); });
  await settle(); assert.deepEqual(seen, []);
  resolveSid('46001'); await settle();
  assert.deepEqual(seen, [['46001', 0, '46001']], 'once, with the select already on it and before the load started');
  assert.equal(b.fs_.calls.length, 1);
  const thenable = { then(ok) { setTimeout(() => ok('46001'), 0); } };
  const c = boot({ search: '', early: { station: thenable } });
  await settle(); await new Promise((r) => setTimeout(r, 5)); await settle();
  assert.equal(c.fs_.calls.length, 1); assert.equal(c.fs_.param(c.fs_.last(), 'station'), '46001');
  const late = boot({ search: '', early: { station: race } });               // an already-settled race: the same path
  await settle(); assert.equal(late.fs_.param(late.fs_.last(), 'station'), '46001');
});


// ------------------------------------------------------------------ the refresh button (plan section 56)
function deferredP() { let res, rej; const p = new Promise((a, b) => { res = a; rej = b; }); return { p, res, rej }; }
function refreshWin(make, opts) {
  opts = opts || {};
  const win = fakeWindow(), page = buildPage(win), F = load(win);
  let t = 1000000;
  const asks = [];
  const sw = F[make](Object.assign({ window: win, now: () => t,
    onRefresh: () => { const d = deferredP(); asks.push(d); return d.p; } }, opts));
  return { win, page, F, sw, asks, doc: win.document, tick(ms) { t += ms; } };
}

test('section 56: the refresh button: busy while it runs, one at a time, a failure titled, a success clears it', async () => {
  const r = refreshWin('createLiveWindow'), btn = r.page.lwRefresh, say = r.doc.getElementById('lwRefreshStatus');
  assert.equal(btn.getAttribute('title'), 'Refresh'); assert.equal(btn.getAttribute('aria-busy'), 'false');
  btn.dispatch('click'); assert.equal(r.asks.length, 0, 'a closed window asks nothing');
  r.sw.open(); btn.dispatch('click');
  assert.equal(r.asks.length, 1); assert.equal(btn.getAttribute('aria-busy'), 'true'); assert.equal(r.sw.refreshing(), true);
  btn.dispatch('click'); assert.equal(r.asks.length, 1, 'a second click while one runs is ignored');
  r.asks[0].res(false); await settle();
  assert.equal(btn.getAttribute('aria-busy'), 'false'); assert.equal(btn.getAttribute('title'), 'Could not refresh. Try again.');
  assert.ok(btn.classList.contains('fw-refresh-failed')); assert.equal(say.textContent, 'Could not refresh. Try again.');
  btn.dispatch('click'); assert.equal(btn.getAttribute('aria-busy'), 'true', 'tried again: busy (the failure is gone while it runs)');
  assert.ok(!btn.classList.contains('fw-refresh-failed'));
  r.asks[1].res(true); await settle();
  assert.equal(btn.getAttribute('title'), 'Refresh'); assert.ok(!btn.classList.contains('fw-refresh-failed'));
  assert.equal(btn.getAttribute('aria-busy'), 'false', 'the arrow stops'); assert.equal(say.textContent, 'Refreshed.');
  btn.dispatch('click'); r.asks[2].rej(new Error('x')); await settle();
  assert.equal(btn.getAttribute('title'), 'Could not refresh. Try again.', 'a rejected refresh is a failure');
  btn.dispatch('click'); r.asks[3].res(null); await settle();
  assert.equal(btn.getAttribute('title'), 'Refresh', 'no verdict: the plain button'); assert.equal(btn.getAttribute('aria-busy'), 'false');
});

test('section 56: a new station or a close forgets the running refresh; markLoaded clears a failure', async () => {
  const r = refreshWin('createTideWindow'), btn = r.page.twRefresh;
  r.sw.open(); btn.dispatch('click');
  r.sw.open();                                                               // another station picked meanwhile
  assert.equal(btn.getAttribute('aria-busy'), 'false'); assert.equal(r.sw.refreshing(), false);
  r.asks[0].res(false); await settle();
  assert.equal(btn.getAttribute('title'), 'Refresh', 'the old verdict never lands on the new station');
  btn.dispatch('click'); assert.equal(r.asks.length, 2, 'the new station can refresh at once');
  r.asks[1].res(false); await settle(); assert.equal(btn.getAttribute('title'), 'Could not refresh. Try again.');
  r.sw.markLoaded(); assert.equal(btn.getAttribute('title'), 'Refresh', 'a good load clears it');
  btn.dispatch('click'); r.page.twClose.dispatch('click'); r.asks[2].res(false); await settle();
  assert.equal(btn.getAttribute('title'), 'Refresh'); assert.equal(btn.getAttribute('aria-busy'), 'false');
});

test('section 56: an open window whose data is 15 minutes old refreshes once when its tab is shown or it is expanded', async () => {
  const r = refreshWin('createLiveWindow'), F = r.F;
  assert.equal(F._internals.STATION_STALE_MS, 15 * 60000);
  r.sw.open(); r.sw.markLoaded();
  r.tick(15 * 60000 - 1); r.doc.fire('visibilitychange'); assert.equal(r.asks.length, 0, 'not yet');
  r.tick(1); r.doc.hidden = true; r.doc.fire('visibilitychange'); assert.equal(r.asks.length, 0, 'not while hidden');
  r.doc.hidden = false; r.doc.fire('visibilitychange'); assert.equal(r.asks.length, 1, 'shown again: refreshed');
  r.doc.fire('visibilitychange'); assert.equal(r.asks.length, 1, 'one at a time');
  r.asks[0].res(true); await settle();
  r.doc.fire('visibilitychange'); assert.equal(r.asks.length, 1, 'fresh again');
  r.tick(15 * 60000); r.sw.window.minimise(); r.doc.fire('visibilitychange'); assert.equal(r.asks.length, 1, 'a chip does not ask');
  r.page.lwMin.dispatch('click'); assert.equal(r.sw.window.mode, 'normal'); assert.equal(r.asks.length, 2, 'expanded after a while: refreshed');
  r.asks[1].res(false); await settle();
  r.sw.open(); r.tick(16 * 60000); r.doc.fire('visibilitychange'); assert.equal(r.asks.length, 2, 'a new station not loaded yet: nothing');
  r.page.lwClose.dispatch('click'); r.doc.fire('visibilitychange'); assert.equal(r.asks.length, 2, 'a closed window: nothing');
});

test('section 56: the wind window never refreshes by itself (its view asks every 5 minutes); its button does', async () => {
  const r = refreshWin('createWindWindow'), btn = r.page.wwRefresh;
  r.sw.open(); r.sw.markLoaded(); r.tick(60 * 60000); r.doc.fire('visibilitychange');
  assert.equal(r.asks.length, 0);
  btn.dispatch('click'); assert.equal(r.asks.length, 1);
  assert.equal(r.page.lwRefresh.getAttribute('aria-busy'), null, 'each window its own button (the live one is untouched)');
  const r2 = refreshWin('createWindWindow', { staleMs: 1000 }); r2.sw.open(); r2.sw.markLoaded(); r2.tick(1000); r2.doc.fire('visibilitychange');
  assert.equal(r2.asks.length, 1, 'the page can still set a clock');
});

test('section 56: a window without a refresh hook or button still works', () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win);
  const lw = F.createLiveWindow({ window: win }); lw.open();
  page.lwRefresh.dispatch('click'); assert.equal(page.lwRefresh.getAttribute('aria-busy'), 'false');
  return lw.refresh().then((v) => assert.equal(v, null));
});

test('G39-4 C2 / C4: the status line is emptied when a refresh starts, on a new station and on a close', async () => {
  const r = refreshWin('createLiveWindow'), btn = r.page.lwRefresh, say = r.doc.getElementById('lwRefreshStatus');
  r.sw.open(); btn.dispatch('click'); r.asks[0].res(true); await settle();
  assert.equal(say.textContent, 'Refreshed.');
  btn.dispatch('click');
  assert.equal(say.textContent, '', 'emptied at the start: a second "Refreshed." is a change and is announced');
  r.asks[1].res(true); await settle(); assert.equal(say.textContent, 'Refreshed.');
  r.sw.open(); assert.equal(say.textContent, '', 'a new station: the old verdict gone');
  btn.dispatch('click'); r.asks[2].res(false); await settle(); assert.equal(say.textContent, 'Could not refresh. Try again.');
  r.sw.close(); assert.equal(say.textContent, '', 'a close: gone');
});


// ---- the NWPS model (plan section 59) ----
test('NWPS: modelOf, the loader never asks NWPS off its stations, the echo is authoritative, the header names the office', async () => {
  const F = load(fakeWindow()), I = F._internals;
  assert.deepEqual(['NWPS', 'nwps', ' Nwps ', 'SWAN', 'GLWU', 'x', null, undefined].map(I.modelOf), ['NWPS', 'NWPS', 'NWPS', 'SWAN', 'GFS', 'GFS', 'GFS', 'GFS']);
  assert.equal(I.resolveInitialState('?station=51003&model=nwps', {}, {}).model, 'NWPS');
  assert.equal(I.shortCycle('NWPS', { cycle: 'NOAA NWPS 20261028 06 UTC (NWS HFO)' }), 'NWPS · run 20261028 06 UTC (NWS HFO)');
  const fs_ = fetchStub(), u = ui(), urls = [];
  const st = { station: '51201', tz: '', unit: 'US', model: 'NWPS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1, replaceState: (x) => urls.push(x), swanStations: ['51201'], nwpsStations: ['51003'], ui: u.ui }, st);
  L.load({});
  assert.equal(fs_.param(fs_.last(), 'model'), 'GFS', 'NWPS off its stations is never asked');
  fs_.last().release(payload({ station: '51201' })); await settle();
  L.load({ station: '51003', model: 'NWPS' });
  assert.equal(fs_.param(fs_.last(), 'model'), 'NWPS');
  fs_.last().release(payload({ station: '51003', model: 'NWPS', swan_available: false, nwps_available: true })); await settle();
  assert.equal(st.model, 'NWPS'); assert.equal(urls[urls.length - 1], '?station=51003&model=NWPS');
  L.load({ station: '46001' });
  assert.equal(fs_.param(fs_.last(), 'model'), 'GFS', 'the next station without NWPS goes back to GFS');
});

test('NWPS: the model bar shows GFS with the station\'s other model only; a click asks for it', async () => {
  const b = boot({ initial: { station: '51003', swan_stations: ['51201'], nwps_stations: ['51003'] } });
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  b.fs_.last().release(payload({ station: '51003', model: 'GFS', swan_available: false, nwps_available: true })); await settle();
  assert.equal(bar.hidden, false); assert.equal(btn('NWPS').hidden, false); assert.equal(btn('SWAN').hidden, true); assert.equal(btn('GFS').hidden, false);
  btn('NWPS').dispatch('click'); await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'model'), 'NWPS');
  b.fs_.last().release(payload({ station: '51003', model: 'NWPS', swan_available: false, nwps_available: true, graph_header: { cycle: 'NOAA NWPS 20261028 06 UTC (NWS HFO)', location: '51003', tz: 'Pacific/Honolulu' } })); await settle();
  assert.equal(btn('NWPS').getAttribute('aria-pressed'), 'true'); assert.equal(btn('GFS').getAttribute('aria-pressed'), 'false');
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'NWPS · run 20261028 06 UTC (NWS HFO)');
  b.app.loader.load({ station: '51201' });
  b.fs_.last().release(payload({ station: '51201', model: 'GFS', swan_available: true, nwps_available: false })); await settle();
  assert.equal(btn('SWAN').hidden, false); assert.equal(btn('NWPS').hidden, true);
  b.app.loader.load({ station: '46001' });
  b.fs_.last().release(payload({ station: '46001', model: 'GFS', swan_available: false, nwps_available: false })); await settle();
  assert.equal(bar.hidden, true);
});


// ---- the GFS spectral table (plan section 77): NOAA's split as the "GFS (Bulletin)" button ----
test('GFSB: modelOf, the loader asks it only where the page says the spectral split is the GFS table (never for a point), the header names it', async () => {
  const F = load(fakeWindow()), I = F._internals;
  assert.deepEqual(['GFSB', 'gfsb', ' Gfsb ', 'GFS', 'x'].map(I.modelOf), ['GFSB', 'GFSB', 'GFSB', 'GFS', 'GFS']);
  assert.equal(I.resolveInitialState('?station=51201&model=gfsb', {}, {}).model, 'GFSB');
  assert.equal(I.shortCycle('GFSB', { cycle: '20261101 12 UTC' }), 'GFS (Bulletin) · run 20261101 12 UTC');
  assert.equal(I.shortCycle('GFS', { cycle: '20261101 12 UTC' }), 'GFS · run 20261101 12 UTC', 'the default table keeps its name');
  const fs_ = fetchStub(), u = ui(), urls = [];
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFSB', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1, replaceState: (x) => urls.push(x), swanStations: ['51201'], nwpsStations: [], ui: u.ui }, st);
  L.load({});
  assert.equal(fs_.param(fs_.last(), 'model'), 'GFS', 'a page without the spectral split never asks GFSB');
  fs_.last().release(payload({ station: '51201' })); await settle();
  let now = 1;
  const st2 = { station: '51201', tz: '', unit: 'US', model: 'GFSB', view: 'Table' };
  const L2 = I.createLoader({ fetch: fs_.fetch, now: () => now, replaceState: (x) => urls.push(x), swanStations: ['51201'], nwpsStations: [], gfsbOn: true, ui: u.ui }, st2);
  L2.load({});
  assert.equal(fs_.param(fs_.last(), 'model'), 'GFSB');
  fs_.last().release(payload({ station: '51201', model: 'GFSB', gfsb_available: true, split: 'noaa' })); await settle();
  assert.equal(st2.model, 'GFSB'); assert.equal(urls[urls.length - 1], '?station=51201&model=GFSB');
  L2.load({ station: 'pt_21667N_158054W' });
  assert.equal(fs_.param(fs_.last(), 'model'), 'GFS', 'a forecast point has no spectra: GFS');
  fs_.last().release(payload({ station: 'pt_21667N_158054W', model: 'GFS', gfsb_available: false, swan_available: false })); await settle();
  L2.load({ station: '45007', model: 'GFSB' });
  assert.equal(fs_.param(fs_.last(), 'model'), 'GFSB', 'asked; the server answers GLWU for a lake station');
  fs_.last().release(payload({ station: '45007', model: 'GLWU', gfsb_available: false, swan_available: false })); await settle();
  assert.equal(st2.model, 'GFS', 'the echo is authoritative (GLWU reads as GFS in the state, as before)');
  // a GFS answer carrying NOAA's split meanwhile is kept a minute only (ours shows within a minute of landing)
  L2.load({ station: '51201', model: 'GFS' });
  fs_.last().release(payload({ station: '51201', model: 'GFS', gfsb_available: true, split: 'noaa', split_note: "Swell split: NOAA's (ours arrives shortly)" })); await settle();
  const n = fs_.calls.length; now += 59000;
  L2.load({ station: '51201', model: 'GFS' }); await settle(); assert.equal(fs_.calls.length, n, 'within the minute: the cached answer');
  now += 2000;
  L2.load({ station: '51201', model: 'GFS' }); await settle(); assert.equal(fs_.calls.length, n + 1, 'after a minute: asked again');
  fs_.last().release(payload({ station: '51201', model: 'GFS', gfsb_available: true, split: 'spectral' })); await settle();
  now += 120000;
  L2.load({ station: '51201', model: 'GFS' }); await settle(); assert.equal(fs_.calls.length, n + 1, 'our split: kept the usual 10 minutes');
});

test('GFSB: the bar shows the button where the answer offers it, a click asks for it, the split note shows under GFS only, a failed load keeps the button', async () => {
  const b = boot({ initial: { station: '51201', swan_stations: ['51201'], nwps_stations: [], gfsb_on: true, gfsb_available: true } });
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  const old = b.doc.getElementById('fwOld');
  await settle();
  b.fs_.last().release(payload({ station: '51201', model: 'GFS', swan_available: true, nwps_available: false, gfsb_available: true, split: 'noaa', split_note: "Swell split: NOAA's (ours arrives shortly)" })); await settle();
  assert.equal(bar.hidden, false); assert.equal(btn('GFSB').hidden, false); assert.equal(btn('SWAN').hidden, false); assert.equal(btn('NWPS').hidden, true);
  assert.equal(btn('GFS').getAttribute('aria-pressed'), 'true');
  assert.equal(old.hidden, false); assert.equal(old.textContent, "· Swell split: NOAA's (ours arrives shortly)");
  assert.ok(old.classList.contains('fw-split'), 'a split note: on phones it gives way to the station name (§77c review)');
  assert.ok(b.doc.getElementById('fwCycle').title.includes("Swell split: NOAA's"), 'the tooltip carries the note too');
  const meta = () => b.doc.getElementById('forecastMeta').textContent;
  assert.equal(meta().split('|')[0].trim(), "Cycle : 20260926 12 UTC · Swell split: NOAA's (ours arrives shortly)", 'the note whole on the meta line (§77c)');
  assert.equal(/(\d{8})\s+(\d{1,2})\s+UTC/.exec(/Cycle\s*:\s*([^|\n]*)/.exec(meta())[1])[0], '20260926 12 UTC', "the overlay's pageCycle still reads the run shown");
  btn('GFSB').dispatch('click'); await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'model'), 'GFSB');
  b.fs_.last().release(payload({ station: '51201', model: 'GFSB', swan_available: true, nwps_available: false, gfsb_available: true, split: 'noaa', graph_header: { cycle: '20261101 12 UTC', location: '51201 (21.67N 158.12W)', tz: 'Pacific/Honolulu' } })); await settle();
  assert.equal(btn('GFSB').getAttribute('aria-pressed'), 'true'); assert.equal(btn('GFS').getAttribute('aria-pressed'), 'false');
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'GFS (Bulletin) · run 20261101 12 UTC');
  assert.equal(old.hidden, true, "NOAA's split asked for: no note"); assert.ok(!old.classList.contains('fw-split'));
  b.app.loader.load({ station: '41113' }); await settle();                      // (51201's GFS answer is in the page cache)
  b.fs_.last().release(payload({ station: '41113', model: 'GFS', swan_available: false, nwps_available: false, gfsb_available: true, split: 'spectral' })); await settle();
  assert.equal(old.hidden, true, 'our split: no note'); assert.equal(b.doc.getElementById('fwCycle').textContent, 'GFS · run 20260926 12 UTC');
  assert.equal(meta().split('|')[0].trim(), 'Cycle : 20260926 12 UTC', 'no note on the meta line either');
  assert.equal(btn('GFSB').hidden, false); assert.equal(btn('SWAN').hidden, true);
  b.app.loader.load({ station: '41001' }); await settle();
  b.fs_.last().release(payload({ station: '41001', model: 'GFS', swan_available: false, nwps_available: false, gfsb_available: true, split: 'spectral', split_note: '18 UTC run spectral analysis in progress' })); await settle();
  assert.equal(old.textContent, '· 18 UTC run spectral analysis in progress'); assert.ok(old.classList.contains('fw-split'), "the prior run's table: its note gives way on phones");
  b.app.loader.load({ station: '46001' }); await settle();
  b.fs_.last().fail(); await settle();
  assert.ok(old.hidden && !old.classList.contains('fw-split'), 'a failed load clears the note and its class');
  assert.equal(bar.hidden, false, 'a failed load: the page\'s flag says the station has the button'); assert.equal(btn('GFSB').hidden, false);
  b.app.loader.load({ station: 'pt_21667N_158054W' }); await settle();
  b.fs_.last().fail(); await settle();
  assert.equal(btn('GFSB').hidden, true, 'never for a point');
});

test('GFSB: a page without the spectral split shows no button and asks nothing new (the flag off = today)', async () => {
  const b = boot({ initial: { station: '51201', swan_stations: ['51201'], nwps_stations: [] } });
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  b.fs_.last().release(payload({ station: '51201', model: 'GFS', swan_available: true, nwps_available: false })); await settle();
  assert.equal(btn('GFSB').hidden, true); assert.equal(btn('SWAN').hidden, false);
  b.app.loader.load({ model: 'GFSB' }); await settle();
  assert.equal(b.fs_.calls.length, 1, 'GFSB normalised to GFS = the cached answer');
});

// ---- G41 fixes (plan section 59, step 8) ----
test('a failed load keeps the model bar with the station models, so GFS stays one press away (G41 B-4)', async () => {
  const b = boot({ initial: { station: '51003', swan_stations: ['51201'], nwps_stations: ['51003'] } });
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  b.fs_.last().release(payload({ station: '51003', model: 'GFS', swan_available: false, nwps_available: true })); await settle();
  btn('NWPS').dispatch('click'); await settle();
  b.fs_.last().fail(); await settle();
  assert.equal(bar.hidden, false, 'the bar stays'); assert.equal(btn('GFS').hidden, false); assert.equal(btn('NWPS').hidden, false);
  assert.equal(btn('SWAN').hidden, true);
  const before = b.fs_.calls.length;
  btn('GFS').dispatch('click'); await settle();
  assert.equal(b.fs_.calls.length, before, 'GFS from the page cache: no request');
  assert.equal(btn('GFS').getAttribute('aria-pressed'), 'true');
  b.app.loader.load({ station: '46001' }); await settle(); b.fs_.last().fail(); await settle();
  assert.equal(bar.hidden, true, 'a station with GFS only: no bar');
});

test('an NWPS run past 36 h says how old it is, in the header and the line above the table (G41 K-7)', async () => {
  const b = boot({ initial: { station: '51003', swan_stations: ['51201'], nwps_stations: ['51003'], model: 'NWPS' } });
  const I = b.F._internals;
  assert.equal(I.NWPS_STALE_H, 36);
  await settle();
  const h = { cycle: 'NOAA NWPS 20261028 06 UTC (NWS HFO)', location: '51003 (19.29N 160.57W)', tz: 'Pacific/Honolulu' };
  b.fs_.last().release(payload({ station: '51003', model: 'NWPS', nwps_available: true, nwps_age_hours: 35.9, graph_header: h })); await settle();
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'NWPS · run 20261028 06 UTC (NWS HFO)', 'under 36 h: no note');
  assert.equal(b.doc.getElementById('fwOld').hidden, true);
  b.app.loader.load({ unit: 'Metric' }); await settle();
  b.fs_.last().release(payload({ station: '51003', model: 'NWPS', nwps_available: true, nwps_age_hours: 40.4, graph_header: h })); await settle();
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'NWPS · run 20261028 06 UTC (NWS HFO)');
  assert.equal(b.doc.getElementById('fwOld').textContent, '· 40 h old', 'the note in its own span: phones cut the run text first (G41 re-check)');
  assert.equal(b.doc.getElementById('fwOld').classList.contains('fw-split'), false, 'an age note stays whole on phones (G41; the 77c review)');
  assert.equal(b.doc.getElementById('fwOld').hidden, false);
  assert.equal(b.doc.getElementById('fwCycle').title, 'NWPS · run 20261028 06 UTC (NWS HFO) · 40 h old', 'the tooltip says it all');
  const meta = b.doc.getElementById('forecastMeta').textContent;
  assert.ok(meta.replace(/\u00a0/g, ' ').startsWith('Cycle : NOAA NWPS 20261028 06 UTC (NWS HFO) · 40 h old  |  Location : 51003 (19.29N 160.57W)'), meta);   // the separators are no-break spaces
  assert.equal(/Cycle\s*:\s*([^|\n]*)/.exec(meta)[1].includes('NWPS'), true, 'the overlay still reads an NWPS table');
  b.app.loader.load({ model: 'GFS', unit: 'US' }); await settle();
  b.fs_.last().release(payload({ station: '51003', model: 'GFS', nwps_available: true, nwps_age_hours: 50 })); await settle();
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'GFS · run 20260926 12 UTC', 'a GFS table never carries it');
  assert.equal(b.doc.getElementById('fwOld').hidden, true);
});

test('a failed load keeps the last word of the server on the bar: a withdrawn NWPS stays away, SWAN stays (G41 re-check F-4, C05)', async () => {
  const b = boot({ initial: { station: '51003', swan_stations: ['51201'], nwps_stations: ['51003'] } });
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  b.fs_.last().release(payload({ station: '51003', model: 'GFS', swan_available: false, nwps_available: false })); await settle();
  assert.equal(bar.hidden, true, 'the office passed 72 h: no NWPS');
  b.app.loader.load({ unit: 'Metric' }); await settle(); b.fs_.last().fail(); await settle();
  assert.equal(bar.hidden, true, 'a failed load does not bring NWPS back');
  assert.equal(btn('NWPS').hidden, true);
  b.app.loader.load({ station: '51201', unit: 'US' }); await settle();
  b.fs_.last().release(payload({ station: '51201', model: 'GFS', swan_available: true, nwps_available: false })); await settle();
  b.app.loader.load({ unit: 'Metric' }); await settle(); b.fs_.last().fail(); await settle();
  assert.equal(bar.hidden, false, 'SWAN stays after a failed load'); assert.equal(btn('SWAN').hidden, false);
  assert.equal(btn('NWPS').hidden, true);
  b.app.loader.load({ station: '51003', unit: 'Metric' }); await settle(); b.fs_.last().fail(); await settle();   // not in the page cache
  assert.equal(btn('NWPS').hidden, true, 'its last answer withdrew NWPS: the page list follows the answers (fix2check F2C-1)');
});

test('an office back while the page is open: the answer offers NWPS and a press asks for it (G41 fix2check F2C-1)', async () => {
  const b = boot({ initial: { station: '51003', swan_stations: ['51201'], nwps_stations: [] } });   // the page loaded during the silence
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  b.fs_.last().release(payload({ station: '51003', model: 'GFS', swan_available: false, nwps_available: false })); await settle();
  assert.equal(bar.hidden, true);
  b.app.loader.load({ unit: 'Metric' }); await settle();
  b.fs_.last().release(payload({ station: '51003', model: 'GFS', swan_available: false, nwps_available: true })); await settle();
  assert.equal(btn('NWPS').hidden, false, 'the office is back');
  btn('NWPS').dispatch('click'); await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'model'), 'NWPS', 'the press asks for NWPS, not GFS again');
  b.fs_.last().release(payload({ station: '51003', model: 'NWPS', swan_available: false, nwps_available: true, graph_header: { cycle: 'NOAA NWPS 20261029 12 UTC (NWS HFO)', location: '51003', tz: 'Pacific/Honolulu' } })); await settle();
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'NWPS · run 20261029 12 UTC (NWS HFO)');
  b.app.loader.load({ tz: 'UTC', model: 'GFS' }); await settle();
  b.fs_.last().release(payload({ station: '51003', model: 'GFS', swan_available: false, nwps_available: false })); await settle();
  assert.equal(bar.hidden, true, 'withdrawn again');
  b.app.loader.load({ model: 'NWPS' }); await settle();
  assert.equal(b.fs_.calls.filter((c) => b.fs_.param(c, 'model') === 'NWPS').length, 1, 'withdrawn again: NWPS is not asked');
});

test('the age note: from 36.0 h, rounded to the hour; a render=full page carries it from the seed (G41 re-check C07, C10, F-2)', async () => {
  const h = { cycle: 'NOAA NWPS 20261028 06 UTC (NWS HFO)', location: '51003 (19.29N 160.57W)', tz: 'Pacific/Honolulu' };
  const b = boot({ initial: { station: '51003', nwps_stations: ['51003'], model: 'NWPS' } });
  await settle();
  b.fs_.last().release(payload({ station: '51003', model: 'NWPS', nwps_available: true, nwps_age_hours: 36.0, graph_header: h })); await settle();
  assert.equal(b.doc.getElementById('fwOld').textContent, '· 36 h old', 'exactly 36 h: said');
  b.app.loader.load({ unit: 'Metric' }); await settle();
  b.fs_.last().release(payload({ station: '51003', model: 'NWPS', nwps_available: true, nwps_age_hours: 40.6, graph_header: h })); await settle();
  assert.equal(b.doc.getElementById('fwOld').textContent, '· 41 h old', 'rounded, not cut');
  b.app.loader.load({ unit: 'US', tz: 'UTC' }); await settle(); b.fs_.last().fail(); await settle();
  assert.equal(b.doc.getElementById('fwOld').hidden, true, 'a failed load leaves no note behind');
  assert.equal(b.doc.getElementById('fwOld').textContent, '');
  const c = boot({ initial: { inline: true, station: '51003', nwps_stations: ['51003'], nwps_available: true, model: 'NWPS',
    graph_data: payload().graph_data, graph_header: h, nwps_age_hours: 40.4 } });
  await settle();
  assert.equal(c.fs_.calls.length, 0, 'render=full: no request');
  assert.equal(c.doc.getElementById('fwOld').textContent, '· 40 h old', 'the seed carries the age');
});

test('section 64: the SWAN list follows the answers like the NWPS one, and a stale PacIOOS table carries the same age note', async () => {
  const I = load(fakeWindow())._internals;
  assert.equal(I.OLD_RUN_H, 36); assert.equal(I.NWPS_STALE_H, I.OLD_RUN_H);
  const h = { cycle: 'PacIOOS SWAN updated 20261029 23 UTC', location: '52202 (13.68N 144.81E)', tz: 'Pacific/Guam' };
  const b = boot({ initial: { station: '52202', swan_stations: ['51201', '52202'], nwps_stations: ['52202'], model: 'SWAN' } });
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'model'), 'SWAN');
  b.fs_.last().release(payload({ station: '52202', model: 'SWAN', swan_available: true, nwps_available: true, swan_age_hours: 20.0, graph_header: h })); await settle();
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'SWAN · updated 20261029 23 UTC');
  assert.equal(b.doc.getElementById('fwOld').hidden, true, 'a day-old table: no note');
  assert.equal(btn('SWAN').hidden, false); assert.equal(btn('NWPS').hidden, false, 'three buttons at Guam');
  b.app.loader.load({ unit: 'Metric' }); await settle();
  b.fs_.last().release(payload({ station: '52202', model: 'SWAN', swan_available: true, nwps_available: true, swan_age_hours: 40.4, graph_header: h })); await settle();
  assert.equal(b.doc.getElementById('fwOld').textContent, '· 40 h old', 'past 36 h the SWAN table says its age');
  assert.equal(b.doc.getElementById('fwCycle').title, 'SWAN · updated 20261029 23 UTC · 40 h old');
  const meta = b.doc.getElementById('forecastMeta').textContent.replace(/ /g, ' ');
  assert.ok(meta.startsWith('Cycle : PacIOOS SWAN updated 20261029 23 UTC · 40 h old  |  Location : 52202'), meta);
  // PacIOOS past 72 h: the answer is the GFS table without SWAN; the page list drops the station and a press asks nothing
  b.app.loader.load({ tz: 'UTC' }); await settle();
  b.fs_.last().release(payload({ station: '52202', model: 'GFS', swan_available: false, nwps_available: true })); await settle();
  assert.equal(btn('SWAN').hidden, true); assert.equal(btn('NWPS').hidden, false);
  assert.equal(b.doc.getElementById('fwOld').hidden, true, 'a GFS answer carries no SWAN age');
  const swanAsked = b.fs_.calls.filter((c) => b.fs_.param(c, 'model') === 'SWAN').length, nAsked = b.fs_.calls.length;
  b.app.loader.load({ model: 'SWAN' }); await settle();
  assert.equal(b.fs_.calls.filter((c) => b.fs_.param(c, 'model') === 'SWAN').length, swanAsked, 'withdrawn: SWAN is not asked');
  // the GFS answer to the SWAN request is kept under GFS too (G60 re-check F-2): the press is served from it
  assert.equal(b.fs_.calls.length, nAsked, 'no request: the GFS answer is in hand');
  assert.equal(btn('GFS').getAttribute('aria-pressed'), 'true');
  b.app.loader.load({ unit: 'US' }); await settle();                                  // a new request (the GFS answer was cached)
  b.fs_.last().release(payload({ station: '52202', model: 'GFS', swan_available: true, nwps_available: true })); await settle();
  assert.equal(btn('SWAN').hidden, false, 'PacIOOS is back: the list follows the answer');
  b.app.loader.load({ model: 'SWAN' }); await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'model'), 'SWAN', 'and a press asks for SWAN again');
  // a render=full page carries a SWAN age from the seed; the NWPS age never shows under SWAN and the other way round
  const c = boot({ initial: { inline: true, station: '52212', swan_stations: ['52212'], swan_available: true, model: 'SWAN',
    graph_data: payload().graph_data, graph_header: { cycle: 'PacIOOS SWAN updated 20261029 23 UTC', location: '52212', tz: 'Pacific/Palau' }, swan_age_hours: 50.4, nwps_age_hours: 90 } });
  await settle();
  assert.equal(c.fs_.calls.length, 0);
  assert.equal(c.doc.getElementById('fwOld').textContent, '· 50 h old', "the seed's SWAN age; the NWPS one is not this model's");
});

test('init hands the page NWPS list to the loader: NWPS is never asked at a station off it (G41 A C12)', async () => {
  const b = boot({ search: '?station=46026&model=NWPS', initial: { station: '46026', model: 'NWPS', nwps_stations: ['51003'] } });
  await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'model'), 'GFS');
  const c = boot({ search: '?station=51003&model=NWPS', initial: { station: '51003', model: 'NWPS', nwps_stations: ['51003'] } });
  await settle();
  assert.equal(c.fs_.param(c.fs_.last(), 'model'), 'NWPS');
});

test('G48: the bar follows the answer\'s gfsb_available (not the page\'s flag) and remembers it through a failed load; the first judgement is the server\'s; ttlOf keeps NOAA\'s split asked for the usual time', async () => {
  const F = load(fakeWindow()), I = F._internals;
  assert.equal(I.ttlOf({ split: 'noaa' }), I.ttlOf({ split: 'spectral' }), 'the GFSB table (NOAA\'s split asked for, no note): the usual 10 minutes');
  assert.equal(I.ttlOf({ split: 'noaa', split_note: "Swell split: NOAA's" }), 60 * 1000, 'a substituted split: a minute');
  assert.ok(I.ttlOf({ split: 'noaa' }) > 60 * 1000);
  assert.equal(I.ttlOf({ split: 'spectral', split_note: '12 UTC run spectral analysis in progress' }), 60 * 1000, "the prior run's table while the new run's analysis runs: a minute (§77c)");
  assert.ok(I.ttlOf({ split: 'spectral', split_note: '' }) > 60 * 1000, 'ours with no note: the usual time');
  // an answer at a listed station whose gfsb_available is false hides the button; a failed load at the same station keeps it hidden
  const b = boot({ initial: { station: '46001', swan_available: false, nwps_available: true, swan_stations: [], nwps_stations: ['46001'], gfsb_on: true, gfsb_available: true } });
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  b.fs_.last().release(payload({ station: '46001', model: 'GFS', swan_available: false, nwps_available: true, gfsb_available: false })); await settle();
  assert.equal(bar.hidden, false); assert.equal(btn('NWPS').hidden, false); assert.equal(btn('GFSB').hidden, true, 'the answer says no');
  b.app.loader.load({ unit: 'Metric' }); await settle(); b.fs_.last().fail(); await settle();
  assert.equal(btn('GFSB').hidden, true, 'the failed load: the last answer for the station decides, not the flag');
  assert.equal(btn('NWPS').hidden, false);
  // the page\'s first judgement is the server\'s: a lake station whose FIRST load fails keeps the bar hidden (G48 A P4-2, B P2-1)
  const c = boot({ initial: { station: '45007', model: 'GLWU', swan_available: false, nwps_available: false, swan_stations: [], nwps_stations: [], gfsb_on: true, gfsb_available: false } });
  const cbar = c.doc.getElementById('modelBar');
  await settle(); c.fs_.last().fail(); await settle();
  assert.equal(cbar.hidden, true, 'no answer yet: the server\'s own state says the station has no button');
});

test('G48 B P2-1 / P2-2: a render=full page seeds the bar and the split note from the server\'s inline answer', async () => {
  const gd = payload().graph_data, gh = payload().graph_header;
  const b = boot({ initial: { inline: true, station: '45007', model: 'GLWU', graph_data: gd, graph_header: gh, swan_available: false, nwps_available: false, swan_stations: [], nwps_stations: [], gfsb_on: true, gfsb_available: false } });
  await settle();
  assert.equal(b.fs_.calls.length, 0, 'inline: no fetch');
  assert.equal(b.doc.getElementById('modelBar').hidden, true, 'a lake station: no model bar, as the server rendered it');
  const c = boot({ initial: { inline: true, station: '51201', model: 'GFS', graph_data: gd, graph_header: gh, swan_available: true, nwps_available: false, swan_stations: ['51201'], nwps_stations: [], gfsb_on: true, gfsb_available: true, split: 'noaa', split_note: "Swell split: NOAA's (ours arrives shortly)" } });
  await settle();
  const old = c.doc.getElementById('fwOld'), cbar = c.doc.getElementById('modelBar'), cbtn = (m) => cbar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  assert.equal(old.hidden, false); assert.equal(old.textContent, "· Swell split: NOAA's (ours arrives shortly)", 'the substituted split is labelled on the inline path too');
  assert.equal(cbar.hidden, false); assert.equal(cbtn('GFSB').hidden, false); assert.equal(cbtn('SWAN').hidden, false);
  // and the seed of a substituted split lives a minute, like a fetched one
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), u = ui(); let now = 1000;
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => now, replaceState: () => {}, swanStations: ['51201'], nwpsStations: [], gfsbOn: true, ui: u.ui }, st);
  L.seed(payload({ split: 'noaa', split_note: "Swell split: NOAA's (ours arrives shortly)", gfsb_available: true }));
  now += 59 * 1000; L.load({}); await settle(); assert.equal(fs_.calls.length, 0, 'within the minute: the seed');
  now += 2 * 1000; L.load({}); await settle(); assert.equal(fs_.calls.length, 1, 'after a minute: asked again (ours may have landed)');
});

// ---- section 77d: the open GFS table follows the new run by itself ----
const NOTE_SOON = '18 UTC run spectral analysis in progress';
function noted(over) { return payload(Object.assign({ station: '51201', model: 'GFS', split: 'spectral', split_note: NOTE_SOON, graph_header: { cycle: '20261102 12 UTC', location: '51201 (21.67N 158.12W)', tz: 'Pacific/Honolulu' } }, over || {})); }
function fresh(over) { return payload(Object.assign({ station: '51201', model: 'GFS', split: 'spectral', graph_header: { cycle: '20261102 18 UTC', location: '51201 (21.67N 158.12W)', tz: 'Pacific/Honolulu' } }, over || {})); }

test('77d loader: a noted GFS answer is asked again quietly (60 s due, 5 min late); the same answer changes nothing; failures, busy and error answers retry; the new run applies quietly and ends it', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), t = fakeTimers(), applied = [], busy = [], errors = [];
  let hidden = false;
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1000, swanStations: [], setTimer: t.set, clearTimer: t.clear, hidden: () => hidden,
    ui: { apply: (d, s, r, quiet) => applied.push([d, quiet]), busy: (b) => busy.push(b), error: (m) => errors.push(m) } }, st);
  L.load({}); await settle(); fs_.last().release(noted()); await settle();
  assert.equal(applied.length, 1); assert.equal(applied[0][1], false, 'a load is not quiet');
  assert.deepEqual(t.live().map((x) => x.ms), [I.RECHECK_SOON_MS]); assert.equal(I.RECHECK_SOON_MS, 60000); assert.equal(I.RECHECK_LATE_MS, 300000);
  const busyBefore = busy.length;
  t.fire(); await settle();
  assert.equal(fs_.calls.length, 2, 'asked again'); assert.equal(fs_.last().url, fs_.calls[0].url, 'the same question');
  fs_.last().release(noted()); await settle();
  assert.equal(applied.length, 1, 'the same answer: nothing on screen changes'); assert.equal(t.live().length, 1, 'asked again later');
  t.fire(); await settle(); fs_.last().fail(); await settle();
  assert.equal(applied.length, 1); assert.deepEqual(errors.filter(Boolean), [], 'a failure is quiet'); assert.equal(t.live().length, 1, 'and retried');
  t.fire(); await settle(); fs_.last().release({ busy: true, error: 'busy' }); await settle();
  t.fire(); await settle(); fs_.last().release({ busy: true }); await settle();
  assert.equal(applied.length, 1); assert.equal(t.live().length, 1, 'a bare busy answer: retried');
  assert.equal(applied.length, 1); assert.equal(t.live().length, 1, 'busy: retried');
  t.fire(); await settle(); fs_.last().release({ error: 'No .bull' }); await settle();
  assert.equal(applied.length, 1); assert.equal(t.live().length, 1, 'an error answer: retried, the table stays');
  t.fire(); await settle(); fs_.last().release(noted({}), 503); await settle();
  assert.equal(applied.length, 1); assert.equal(t.live().length, 1, 'an HTTP error: retried');
  assert.equal(busy.length, busyBefore, 'no spinner at any point');
  t.fire(); await settle(); fs_.last().release(fresh()); await settle();
  assert.equal(applied.length, 2); assert.equal(applied[1][0].graph_header.cycle, '20261102 18 UTC'); assert.equal(applied[1][1], true, 'applied quietly');
  assert.equal(t.live().length, 0, 'no note: nothing more to wait for');
  const n = fs_.calls.length; L.load({}); await settle();
  assert.equal(fs_.calls.length, n, 'the new run is in the page cache'); assert.equal(applied[2][0].graph_header.cycle, '20261102 18 UTC');
  assert.equal(I.recheckMs(noted({ split_note: '18 UTC run spectral analysis delayed' })), 300000);
  assert.equal(I.recheckMs(noted({ split: 'noaa', split_note: "Swell split: NOAA's" })), 300000);
  assert.equal(I.recheckMs(noted({ split: 'noaa', split_note: "Swell split: NOAA's (ours arrives shortly)" })), 60000);
  assert.equal(I.recheckMs(noted({ model: 'GFSB' })), 0); assert.equal(I.recheckMs(noted({ model: 'SWAN' })), 0);
  assert.equal(I.recheckMs(fresh()), 0); assert.equal(I.recheckMs(noted({ split_note: '' })), 0); assert.equal(I.recheckMs(null), 0);
  L.load({ station: '41001' }); await settle(); fs_.last().release(noted({ station: '41001' })); await settle();
  hidden = true; const c0 = fs_.calls.length; t.fire(); await settle();
  assert.equal(fs_.calls.length, c0, 'nothing asked while hidden'); assert.equal(t.live().length, 0);
  hidden = false; L.wake(); await settle();
  assert.equal(fs_.calls.length, c0 + 1, 'asked when the tab is shown'); L.wake(); await settle(); assert.equal(fs_.calls.length, c0 + 1, 'once');
});

test('77d loader: any other load cancels the re-ask, also one in flight; it never writes another station table', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), t = fakeTimers(), applied = [];
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1000, swanStations: [], setTimer: t.set, clearTimer: t.clear,
    ui: { apply: (d, s, r, quiet) => applied.push([d.station, quiet]), busy: () => {}, error: () => {} } }, st);
  L.load({}); await settle(); fs_.last().release(noted()); await settle();
  const timer = t.live()[0];
  L.load({ station: '46001' }); await settle();
  assert.equal(timer.on, false, 'the timer is cleared by another load');
  timer.fn(); await settle();
  assert.equal(fs_.calls.length, 2, 'a stale timer that fires anyway asks nothing');
  fs_.last().release(noted({ station: '46001' })); await settle();
  t.fire(); await settle(); const quiet = fs_.last();
  assert.equal(fs_.param(quiet, 'station'), '46001');
  L.load({ unit: 'Metric' }); await settle();
  assert.equal(quiet.aborted, true, 'the re-ask in flight is aborted');
  fs_.calls[fs_.calls.length - 1].release(noted({ station: '46001' })); await settle();
  assert.deepEqual(applied.map((a) => a[0]), ['51201', '46001', '46001']);
  assert.ok(applied.every((a) => a[1] === false), 'no quiet write after another load');
  const live = t.live(); assert.equal(live.length, 1);
  L.load({ unit: 'US' }); await settle();
  assert.equal(live[0].on, false, 'a load from the page cache cancels it too');
  // an answer already on its way when another load starts (the abort comes too late for it) writes nothing
  t.fire(); await settle(); const late = fs_.last();
  late.release(noted({ station: '46001', graph_header: { cycle: '20261102 18 UTC', location: 'x', tz: 'UTC' }, split_note: '' }));
  L.load({ station: '41001' });
  await settle();
  assert.equal(applied.filter((a) => a[1] === true).length, 0, 'the late answer is not applied');
  assert.equal(st.station, '41001');
});

test('77d page: the open table switches to the new run in place, the note goes, the overlay hears of it; a hidden tab asks on return', async () => {
  const b = boot({ initial: { station: '51201', gfsb_on: true, gfsb_available: true } });
  const events = []; b.doc.addEventListener('allshore:forecast', (e) => events.push(e.detail));
  await settle(); b.fs_.last().release(noted({ gfsb_available: true })); await settle();
  const old = b.doc.getElementById('fwOld');
  assert.equal(old.textContent, '· ' + NOTE_SOON); assert.equal(b.doc.getElementById('fwCycle').textContent, 'GFS · run 20261102 12 UTC');
  assert.equal(b.timers.live().length, 1);
  b.doc.hidden = true; b.timers.fire(); await settle();
  const n = b.fs_.calls.length;
  b.doc.hidden = false; b.doc.fire('visibilitychange'); await settle();
  assert.equal(b.fs_.calls.length, n + 1, 'asked the moment the tab is shown');
  assert.equal(b.doc.getElementById('fwBusy').hidden, true, 'no spinner');
  b.fs_.last().release(fresh({ gfsb_available: true })); await settle();
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'GFS · run 20261102 18 UTC');
  assert.equal(old.hidden, true, 'the note goes');
  assert.ok(b.doc.getElementById('forecastMeta').textContent.startsWith('Cycle : 20261102 18 UTC'));
  assert.equal(events[events.length - 1].ok, true); assert.equal(b.timers.live().length, 0);
  assert.equal(events[events.length - 1].quiet, true, 'the overlay hears that the switch was quiet (its run line only)');
  assert.equal(events[0].quiet, false, 'a load is not quiet');
});

// ---- section 77d review fixes ----
test('77d review P2-1: failed re-asks wait twice as long each time (up to 10 min) and an answer gets the interval back; an error answer never waits, even with a note', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), t = fakeTimers(), applied = [];
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1000, swanStations: [], setTimer: t.set, clearTimer: t.clear,
    ui: { apply: (d, s, r, quiet) => applied.push([d, quiet]), busy: () => {}, error: () => {} } }, st);
  L.load({}); await settle(); fs_.last().release(noted()); await settle();
  const seen = [t.live()[0].ms];
  for (const kind of ['fail', 'busy', 'null', 'error', 'http', 'fail']) {
    t.fire(); await settle(); const c = fs_.last();
    if (kind === 'fail') c.fail(); else if (kind === 'busy') c.release({ busy: true }); else if (kind === 'null') c.release(null);
    else if (kind === 'error') c.release({ station: '51201', model: 'GFS', error: 'No .bull', split_note: NOTE_SOON }); else c.release(noted(), 503);
    await settle(); assert.equal(t.live().length, 1, kind + ': asked again later'); seen.push(t.live()[0].ms);
  }
  assert.deepEqual(seen, [60000, 120000, 240000, 480000, 600000, 600000, 600000]);
  assert.equal(I.RECHECK_MAX_MS, 600000);
  t.fire(); await settle(); fs_.last().release(noted()); await settle();
  assert.deepEqual(t.live().map((x) => x.ms), [60000], 'an answer: the interval back'); assert.equal(applied.length, 1);
  const late = noted({ split_note: '18 UTC run spectral analysis delayed' });
  assert.deepEqual([0, 1, 2, 5].map((n) => I.recheckAfter(late, n)), [300000, 600000, 600000, 600000]);
  assert.equal(I.recheckAfter(fresh(), 3), 0);
  // an error answer that carries a split note is shown with Retry and never asked again by itself (each re-ask was a NOAA fetch)
  L.load({ station: '41001' }); await settle();
  fs_.last().release({ station: '41001', model: 'GFS', error: 'No .bull file found for 41001', split: 'noaa', split_note: "Swell split: NOAA's" }); await settle();
  assert.equal(t.live().length, 0, 'no timer for an error answer');
  assert.equal(I.recheckMs({ model: 'GFS', error: 'x', split_note: NOTE_SOON }), 0);
  assert.equal(I.recheckMs({ model: 'GFS', error: 'x', table_html: '<table></table>', split_note: NOTE_SOON }), 60000, 'an error beside a table still waits');
});

test('77d review P3-2: another note at the same cycle, another cycle with the same note, or another split is applied quietly', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), t = fakeTimers(), applied = [];
  const st = { station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1000, swanStations: [], setTimer: t.set, clearTimer: t.clear,
    ui: { apply: (d, s, r, quiet) => applied.push([d, quiet]), busy: () => {}, error: () => {} } }, st);
  L.load({}); await settle(); fs_.last().release(noted()); await settle();
  const DELAYED = '18 UTC run spectral analysis delayed';
  t.fire(); await settle(); fs_.last().release(noted({ split_note: DELAYED })); await settle();
  assert.equal(applied.length, 2, 'the note changed at the same cycle'); assert.equal(applied[1][1], true); assert.equal(applied[1][0].split_note, DELAYED);
  assert.deepEqual(t.live().map((x) => x.ms), [300000], 'late: every 5 minutes');
  const gh18 = { cycle: '20261102 18 UTC', location: '51201 (21.67N 158.12W)', tz: 'Pacific/Honolulu' };
  t.fire(); await settle(); fs_.last().release(noted({ split_note: DELAYED, graph_header: gh18 })); await settle();
  assert.equal(applied.length, 3, 'the cycle changed with the same note'); assert.equal(applied[2][0].graph_header.cycle, '20261102 18 UTC');
  t.fire(); await settle(); fs_.last().release(noted({ split_note: DELAYED, graph_header: gh18, split: 'noaa' })); await settle();
  assert.equal(applied.length, 4, 'the split changed'); assert.ok(applied.slice(1).every((a) => a[1] === true));
  t.fire(); await settle(); fs_.last().release(noted({ split_note: DELAYED, graph_header: gh18, split: 'noaa' })); await settle();
  assert.equal(applied.length, 4, 'all three the same: nothing on screen changes');
});

test('77d review P3-3: a table the server rendered into the page (render=full) with a split note waits for its run too', async () => {
  const gd = payload().graph_data, gh = { cycle: '20261102 12 UTC', location: '51201 (21.67N 158.12W)', tz: 'Pacific/Honolulu' };
  const b = boot({ initial: { inline: true, station: '51201', model: 'GFS', graph_data: gd, graph_header: gh, gfsb_on: true, gfsb_available: true, split: 'spectral', split_note: NOTE_SOON } });
  await settle();
  assert.equal(b.fs_.calls.length, 0, 'inline: no fetch');
  assert.deepEqual(b.timers.live().map((x) => x.ms), [60000], 'the inline answer is waited on');
  b.timers.fire(); await settle();
  assert.equal(b.fs_.calls.length, 1); assert.equal(b.fs_.param(b.fs_.last(), 'station'), '51201');
  b.fs_.last().release(fresh({ gfsb_available: true })); await settle();
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'GFS · run 20261102 18 UTC'); assert.equal(b.timers.live().length, 0);
});

test('77d review P3-6: a load from the page cache ends a busy retry that is waiting (it asks nothing more, writes nothing)', async () => {
  const F = load(fakeWindow()), I = F._internals, fs_ = fetchStub(), waits = [], applied = [];
  const st = { station: '46001', tz: '', unit: 'US', model: 'GFS', view: 'Table' };
  const L = I.createLoader({ fetch: fs_.fetch, now: () => 1000, swanStations: [], wait: () => new Promise((res) => waits.push(res)),
    ui: { apply: (d) => applied.push(d.station), busy: () => {}, error: () => {} } }, st);
  L.load({}); await settle(); fs_.last().release(payload({ station: '46001', swan_available: false })); await settle();
  L.load({ station: '51201' }); await settle(); fs_.last().release({ busy: true }); await settle();
  assert.equal(waits.length, 1, 'the busy retry waits');
  L.load({ station: '46001' }); await settle();
  assert.deepEqual(applied, ['46001', '46001'], 'the page cache');
  const n = fs_.calls.length; waits[0](); await settle();
  assert.equal(fs_.calls.length, n, 'the waiting retry asks nothing after the other load'); assert.deepEqual(applied, ['46001', '46001']);
});

// ---- weather at land forecast points (plan section 91) ----
const WX_PT = 'pt_21450N_158000W';
function wxPayload(over) {
  const labels = [];
  for (let i = 0; i < 48; i++) labels.push(`Saturday, September 26, 2026 ${(i % 12) + 1}:00 ${i % 24 < 12 ? 'AM' : 'PM'}`);
  const v = (x) => labels.map((_, i) => (i % 3 === 0 ? x : null));
  return Object.assign({
    station: WX_PT, kind: 'weather', model: 'GFS', weather_models: ['GFS', 'ECMWF', 'ICON', 'AIFS'], error: null,
    table_html: '<table class="table forecast-compact wx-table"><tbody><tr data-t="2026-09-26T01:00"><td>80</td></tr></tbody></table>',
    summary_html: '<table class="forecast-summary wx-summary"></table>',
    graph_data: { kind: 'weather', labels, temp: v(80), dew: v(68), precip: v(0.01), p24: v(0.2), wind: v(12), gust: v(18), dir: v(60),
      units: { temp: '°F', precip: 'in', wind: 'mph' }, tz: 'Pacific/Honolulu', sky: null },
    graph_header: { cycle: 'Weather · GFS run 2026-11-09 06 UTC', location: WX_PT + ' (21.450N 158.000W, 679 ft)', tz: 'Pacific/Honolulu' },
    weather: { model: 'GFS', label: 'GFS', total: '1.23', total_unit: 'in', credit: 'Weather: <a href="https://open-meteo.com/">Open-Meteo.com</a> (CC BY 4.0)' },
    swan_available: false, nwps_available: false, gfsb_available: false, tz_label: 'Pacific/Honolulu',
    point: { id: WX_PT, lat: 21.45, lon: -158.0, land: true }
  }, over || {});
}
function wxBoot(search, initial) {
  return boot({ search: search || '?station=' + WX_PT, initial: Object.assign({ station: WX_PT, swan_stations: ['51201'], land_weather: true, swan_available: false, nwps_available: false }, initial || {}) });
}

test('weather (section 91): a land point\'s answer shows GFS with the offered weather tabs only, the server\'s cycle as the header, the total and credit on the meta line, kind weather in the event', async () => {
  const b = wxBoot(), seen = [];
  b.doc.addEventListener('allshore:forecast', (e) => seen.push(e.detail));
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  b.fs_.last().release(wxPayload()); await settle();
  assert.equal(bar.hidden, false, 'the weather tabs show');
  ['GFS', 'ECMWF', 'ICON', 'AIFS'].forEach((m) => assert.equal(btn(m).hidden, false, m + ' offered'));
  ['SWAN', 'NWPS', 'GFSB', 'NWS'].forEach((m) => assert.equal(btn(m).hidden, true, m + ' not offered'));
  assert.equal(btn('GFS').getAttribute('aria-pressed'), 'true');
  assert.equal(b.doc.getElementById('fwCycle').textContent, 'Weather · GFS run 2026-11-09 06 UTC', 'the weather cycle as the server wrote it');
  const meta = b.doc.getElementById('forecastMeta');
  assert.ok(meta.textContent.includes('Total precipitation: 1.23 in (whole forecast)'), meta.textContent);
  const credit = meta.children.find((c) => c.className === 'wx-credit');
  assert.ok(credit && /open-meteo\.com/.test(credit.innerHTML), 'the source\'s credit with its link');
  assert.equal(/Cycle\s*:\s*([^|\n]*)/.exec(meta.textContent)[1].trim().indexOf('Weather'), 0, 'the overlay\'s pageCycle sees a weather table');
  assert.equal(seen[0].kind, 'weather'); assert.equal(seen[0].ok, true, 'a land point\'s weather is a forecast on screen (the page keeps the point)');
  assert.ok(!meta.children.find((c) => c.className === 'wind-source'), 'a weather table has no wind source line');
});

test('RRFS (section 99): a table with RRFS wind says where its wind comes from on the meta line, as text', async () => {
  const b = boot({ search: '?station=51201' });
  await settle();
  b.fs_.last().release(payload({ station: '51201', model: 'GFS', wind_source: 'Wind: RRFS 21Z to Wed 11/18 3:00 AM · then <b>GFS</b>' })); await settle();
  const meta = b.doc.getElementById('forecastMeta');
  const line = meta.children.find((c) => c.className === 'wind-source');
  assert.ok(line, 'the line is shown');
  assert.equal(line.textContent, 'Wind: RRFS 21Z to Wed 11/18 3:00 AM · then <b>GFS</b>', 'text, never markup');
  b.fs_.last().release && b.app.loader.load({ station: '13130' }); await settle();
  b.fs_.last().release(payload({ station: '13130', model: 'GFS' })); await settle();
  assert.ok(!b.doc.getElementById('forecastMeta').children.find((c) => c.className === 'wind-source'), 'no RRFS: no line');
});

test('weather (section 91): one offered model is no choice: the bar stays hidden; a weather answer never shows the swell buttons', async () => {
  const b = wxBoot();
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  b.fs_.last().release(wxPayload({ weather_models: ['GFS'] })); await settle();
  assert.equal(bar.hidden, true, 'GFS alone: nothing to choose');
  b.app.loader.load({ unit: 'Metric' }); await settle();
  b.fs_.last().release(wxPayload({ swan_available: true, nwps_available: true, gfsb_available: true })); await settle();
  assert.equal(bar.hidden, false);
  ['SWAN', 'NWPS', 'GFSB'].forEach((m) => assert.equal(btn(m).hidden, true, m + ' never beside a weather table'));
});

test('weather (section 91): a tab asks for its model at the point; the echo presses it; NWS shows where the answer offers it', async () => {
  const b = wxBoot();
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  b.fs_.last().release(wxPayload({ weather_models: ['GFS', 'ECMWF', 'ICON', 'AIFS', 'NWS'] })); await settle();
  assert.equal(btn('NWS').hidden, false, 'a US point: NWS offered');
  btn('ECMWF').dispatch('click'); await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'model'), 'ECMWF'); assert.equal(b.fs_.param(b.fs_.last(), 'station'), WX_PT);
  b.fs_.last().release(wxPayload({ model: 'ECMWF', weather_models: ['GFS', 'ECMWF', 'ICON', 'AIFS', 'NWS'], graph_header: { cycle: 'Weather · ECMWF IFS run 2026-11-09 00 UTC', location: WX_PT, tz: 'Pacific/Honolulu' } })); await settle();
  assert.equal(btn('ECMWF').getAttribute('aria-pressed'), 'true'); assert.equal(btn('GFS').getAttribute('aria-pressed'), 'false');
  assert.equal(b.app.state.model, 'ECMWF');
  assert.ok(/model=ECMWF/.test(b.win.history.urls[b.win.history.urls.length - 1]), 'the address keeps the tab');
});

test('weather (section 91): the weather tabs are asked for only at points, and only with land weather on', async () => {
  const on = wxBoot('?station=' + WX_PT + '&model=AIFS'); await settle();
  assert.equal(on.fs_.param(on.fs_.last(), 'model'), 'AIFS', 'a point with land weather on');
  const st = wxBoot('?station=51201&model=ECMWF', { station: '51201' }); await settle();
  assert.equal(st.fs_.param(st.fs_.last(), 'model'), 'GFS', 'a station never asks a weather tab');
  const off = wxBoot('?station=' + WX_PT + '&model=ICON', { land_weather: false }); await settle();
  assert.equal(off.fs_.param(off.fs_.last(), 'model'), 'GFS', 'land weather off: GFS');
  const junk = wxBoot('?station=' + WX_PT + '&model=HRRR'); await settle();
  assert.equal(junk.fs_.param(junk.fs_.last(), 'model'), 'GFS', 'an unknown model: GFS');
});

test('weather (section 91): a failed load at the same point keeps the weather tabs; a station or a sea point hides them', async () => {
  const b = wxBoot();
  const bar = b.doc.getElementById('modelBar'), btn = (m) => bar.querySelectorAll('[data-model]').find((x) => x.getAttribute('data-model') === m);
  await settle();
  b.fs_.last().release(wxPayload()); await settle();
  b.app.loader.load({ unit: 'Metric' }); await settle();
  b.fs_.last().fail(); await settle();
  assert.equal(bar.hidden, false, 'the tabs stay (a way to another model)'); assert.equal(btn('ECMWF').hidden, false);
  b.app.loader.load({ station: '51201' });
  b.fs_.last().release(payload({ station: '51201', swan_available: true })); await settle();
  assert.equal(btn('ECMWF').hidden, true, 'a station: no weather tabs'); assert.equal(btn('SWAN').hidden, false);
  b.app.loader.load({ station: 'pt_21700N_158200W' });
  b.fs_.last().release(payload({ station: 'pt_21700N_158200W', swan_available: false, nwps_available: false, gfsb_available: false })); await settle();
  assert.equal(bar.hidden, true, 'a sea point: its swell table, no bar');
});

test('weather (section 91): the Graph view draws temperature, precipitation and wind; no gust series without gusts; direction on its own compass axis', async () => {
  const b = wxBoot('?station=' + WX_PT + '&view=Graph');
  await settle();
  b.fs_.last().release(wxPayload()); await settle();
  b.app.expand(); await settle();
  assert.equal(b.Chart.made.length, 3);
  const [t, p, w] = b.Chart.made;
  assert.deepEqual(t.data.datasets.map((d) => d.label), ['Temperature', 'Dew point']);
  assert.deepEqual(p.data.datasets.map((d) => d.label), ['Precipitation (row step)', '24-h total']);
  assert.equal(p.data.datasets[0].type, 'bar'); assert.equal(p.options.scales.y.min, 0);
  assert.deepEqual(w.data.datasets.map((d) => d.label), ['Wind', 'Gust', 'Direction (from)']);
  assert.equal(w.data.datasets[2].yAxisID, 'yDir'); assert.equal(w.options.scales.yDir.max, 360);
  assert.ok(t.options.scales.y.title.text.includes('°F')); assert.ok(w.options.scales.y.title.text.includes('mph'));
  assert.equal(t.options.interaction.mode, 'allshoreRow', 'rows every third slot: the row tooltip mode');
  assert.equal(t.data.datasets[0].spanGaps, true, 'the line joins the model\'s own rows');
  const I = b.F._internals;
  const noGust = I.weatherSpecs(Object.assign({}, wxPayload().graph_data, { gust: null }));
  assert.deepEqual(noGust[2][1].map((d) => d.label), ['Wind', 'Direction (from)'], 'AIFS: no gust series');
  const met = I.weatherSpecs(Object.assign({}, wxPayload().graph_data, { units: { temp: '°C', precip: 'mm', wind: 'km/h' } }));
  assert.ok(met[1][2].title.text.includes('mm')); assert.equal(met[1][2].suggestedMax, 2);
});

test('weather (section 91): tooltip lines carry the unit; a direction carries its compass point', () => {
  const b = wxBoot(), I = b.F._internals;
  assert.equal(I.compass16(0), 'N'); assert.equal(I.compass16(359), 'N'); assert.equal(I.compass16(60), 'ENE'); assert.equal(I.compass16(225), 'SW');
  assert.equal(I.weatherLabel({ dataset: { label: 'Direction (from)', isDir: true }, raw: 60 }), 'Direction (from): 60° ENE');
  assert.equal(I.weatherLabel({ dataset: { label: 'Wind', unit: 'mph' }, raw: 12, formattedValue: '12' }), 'Wind: 12 mph');
  assert.equal(I.weatherLabel({ dataset: { label: 'Wind', unit: 'mph' }, raw: null }), '', 'an empty slot says nothing');
});

test('weather (section 91): shortCycle passes a weather cycle through for any tab; the swell models keep their own forms', () => {
  const b = wxBoot(), I = b.F._internals;
  assert.equal(I.shortCycle('ECMWF', { cycle: 'Weather · ECMWF IFS run 2026-11-09 00 UTC' }), 'Weather · ECMWF IFS run 2026-11-09 00 UTC');
  assert.equal(I.shortCycle('NWS', { cycle: 'Weather · NWS grid forecast updated 2026-11-09 16 UTC' }), 'Weather · NWS grid forecast updated 2026-11-09 16 UTC');
  assert.equal(I.shortCycle('GFS', { cycle: '20261109 06 UTC' }), 'GFS · run 20261109 06 UTC');
});

// ---- the Calibration checkbox (owner, 2026-12-08) ----
const CAL = (on, over) => payload(Object.assign({ split: 'spectral', calib_available: true, calib_on: on }, over || {}));
const calBox = (b) => { const l = b.doc.getElementById('forecastMeta').children.find((c) => c.className === 'fw-calib'); return l ? l.children.find((c) => c.type === 'checkbox') : null; };
const SAVED = (b) => b.win.localStorage.read('allshore.settings.v1');

test('Calibration: off on a first visit, after "Time Zone"; checking it asks for the calibrated table and is saved; unchecking brings the raw one back from the cache; the focus stays', async () => {
  const b = boot({});
  await settle(); assert.equal(b.fs_.param(b.fs_.last(), 'calib'), null);
  b.fs_.last().release(CAL(false)); await settle();
  const c = calBox(b); assert.ok(c); assert.equal(c.checked, false);
  const kids = b.doc.getElementById('forecastMeta').children; assert.equal(kids[kids.length - 1].className, 'fw-calib');
  c.focus(); c.checked = true; c.dispatch('change'); await settle();
  assert.equal(b.fs_.param(b.fs_.last(), 'calib'), '1'); assert.deepEqual(SAVED(b), { calib: true });
  assert.equal(b.win.history.urls[b.win.history.urls.length - 1], '?station=51201', 'never in the address');
  b.doc.activeElement = c; const foc = () => c.log.filter((x) => x === 'focus').length, f0 = foc();
  b.fs_.last().release(CAL(true)); await settle();
  assert.equal(calBox(b), c); assert.equal(c.checked, true); assert.equal(foc(), f0 + 1, 'focused again after the line was rebuilt');
  const n = b.fs_.calls.length;
  c.checked = false; c.dispatch('change'); await settle();
  assert.equal(b.fs_.calls.length, n, 'the raw table is in the page cache'); assert.equal(c.checked, false); assert.deepEqual(SAVED(b), { calib: false });
});

test('Calibration: a saved choice opens calibrated, survives other stations, models and settings, and draws no box where the answer offers none', async () => {
  const b = boot({ local: { 'allshore.settings.v1': { tz: 'UTC', unit: 'US', calib: true } } });
  await settle(); assert.equal(b.fs_.param(b.fs_.last(), 'calib'), '1');
  b.fs_.last().release(CAL(true)); await settle(); assert.equal(calBox(b).checked, true);
  b.doc.fire('allshore:station', { detail: { sid: '46001', source: 'map' } }); await settle();
  b.fs_.last().release(payload({ station: '46001', swan_available: false, calib_available: false, calib_on: false })); await settle();
  assert.equal(calBox(b), null, 'no factors: no box');
  b.doc.fire('allshore:station', { detail: { sid: '51201', source: 'picker' } }); await settle();
  b.fs_.last().release(CAL(true)); await settle(); assert.equal(calBox(b).checked, true, 'back at a station with factors');
  b.doc.getElementById('modelBar').querySelectorAll('[data-model]')[1].dispatch('click'); await settle();
  b.fs_.last().release(payload({ model: 'SWAN', calib_available: false, calib_on: false })); await settle(); assert.equal(calBox(b), null, 'not for SWAN');
  b.page.unit.value = 'Metric'; b.page.unit.dispatch('change'); await settle();
  assert.deepEqual(SAVED(b), { tz: '', unit: 'Metric', calib: true }, 'a units change keeps the checkbox');
});

test('Calibration: the checkbox saves itself alone (a zone from a link is not saved with it); it works with storage blocked; an old answer without the keys draws no box', async () => {
  const b = boot({ search: '?station=51201&tz=UTC', local: { 'allshore.settings.v1': { tz: 'Pacific/Honolulu', unit: 'US' } } });
  await settle(); b.fs_.last().release(CAL(false)); await settle();
  const c = calBox(b); c.checked = true; c.dispatch('change'); await settle();
  assert.deepEqual(SAVED(b), { tz: 'Pacific/Honolulu', unit: 'US', calib: true });
  const s = boot({ settings: { getItem: () => { throw new Error('blocked'); }, setItem: () => { throw new Error('blocked'); } } });
  await settle(); s.fs_.last().release(CAL(false)); await settle();
  const d = calBox(s); d.checked = true; d.dispatch('change'); await settle();
  assert.equal(s.fs_.param(s.fs_.last(), 'calib'), '1'); s.fs_.last().release(payload()); await settle();
  assert.equal(calBox(s), null);
});

test('Calibration: a page the server rendered (never calibrated) asks for the calibrated table when the choice is on', async () => {
  const initial = { station: '51201', inline: true, model: 'GFS', calib_available: true, graph_header: payload().graph_header, graph_data: payload().graph_data };
  const on = boot({ initial, local: { 'allshore.settings.v1': { calib: true } } }); await settle();
  assert.equal(on.fs_.calls.length, 1); assert.equal(on.fs_.param(on.fs_.last(), 'calib'), '1');
  const off = boot({ initial }); await settle(); assert.equal(off.fs_.calls.length, 0); assert.equal(calBox(off).checked, false);
});

test('Calibration: the box shows what the numbers are, not what was asked; unchecking never goes back to an older run from the cache', async () => {
  const b = boot({ local: { 'allshore.settings.v1': { calib: true } } });
  await settle(); b.fs_.last().release(CAL(false)); await settle();
  assert.equal(calBox(b).checked, false, 'asked for, not given');
  const r = boot({}); await settle(); r.fs_.last().release(CAL(false)); await settle();
  const c = calBox(r); c.checked = true; c.dispatch('change'); await settle();
  r.fs_.last().release(CAL(true, { graph_header: { cycle: '20260926 18 UTC', location: 'x', tz: 'UTC' } })); await settle();
  const n = r.fs_.calls.length;
  c.checked = false; c.dispatch('change'); await settle();
  assert.equal(r.fs_.calls.length, n + 1, 'the kept raw table is the 12 UTC run: asked again'); assert.equal(r.fs_.param(r.fs_.last(), 'calib'), null);
});

test('Calibration: the live buoys in use are named after the box; an open calibrated table is asked for again every 30 min and changes quietly', async () => {
  const b = boot({ local: { 'allshore.settings.v1': { calib: true } } }); await settle();
  const note = () => { const n = b.doc.getElementById('forecastMeta').children.find((c) => c.className === 'fw-calib-live'); return n ? n.textContent : null; };
  b.fs_.last().release(CAL(true, { calib_live: 'Live buoys 51101, 51201 to 2:20 PM' })); await settle();
  assert.equal(note(), ' (Live buoys 51101, 51201 to 2:20 PM)');
  assert.deepEqual(b.timers.live().map((x) => x.ms), [1800000]);
  b.timers.fire(); await settle(); assert.equal(b.fs_.param(b.fs_.last(), 'calib'), '1');
  b.fs_.last().release(CAL(true, { calib_live: 'Live buoys 51101, 51201 to 2:50 PM' })); await settle();
  assert.equal(note(), ' (Live buoys 51101, 51201 to 2:50 PM)'); assert.equal(calBox(b).checked, true);
  b.timers.fire(); await settle(); b.fs_.last().release(CAL(true, { calib_live: '' })); await settle();
  assert.equal(note(), null, 'no buoy in use: no note'); assert.deepEqual(b.timers.live().map((x) => x.ms), [600000]);
  const c = calBox(b); c.checked = false; c.dispatch('change'); await settle();
  b.fs_.last().release(CAL(false)); await settle(); assert.equal(b.timers.live().length, 0, 'the raw table is not asked for again');
  const w = boot({ local: { 'allshore.settings.v1': { calib: true } } }); await settle(); w.fs_.last().release(CAL(true, { calib_live: '' })); await settle();
  w.timers.fire(); await settle(); w.fs_.last().release(CAL(false, { calib_available: false })); await settle(); assert.equal(calBox(w), null, 'calibration withdrawn while no buoy was in use');
  const I = load(fakeWindow())._internals;
  assert.equal(I.recheckMs(CAL(true)), 0, 'a calibrated table without the live part'); assert.equal(I.recheckMs(CAL(true, { calib_live: 'x', model: 'GFS', split_note: NOTE_SOON })), 60000);
  assert.deepEqual([0, 3].map((n) => I.recheckAfter(CAL(true, { calib_live: 'x' }), n)), [1800000, 1800000]);
});
