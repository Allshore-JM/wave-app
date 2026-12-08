'use strict';
// Plan section 35, the client: the real sky on the charts (the night bands; daylight runs first light to last light), the compass direction axis,
// the 'Significant Wave Height' series, the Detailed | Summary table mode, the now-row reveal and the sticky Date / Time
// measure, and the older payloads that carry none of it. (The sky strip and the 'now' line were tried and removed:
// owner, 2026-10-03, "not very useful and only create clutter".)
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { fakeWindow, buildPage, fakeChart, fakeCtx } = require('./fakedom');

const SRC = fs.readFileSync(path.join(__dirname, '..', '..', 'static_ui', 'forecast.js'), 'utf8');
function load(win) { new Function('window', 'URLSearchParams', SRC)(win, URLSearchParams); return win.AllshoreForecast; }
const tick = () => new Promise((r) => setImmediate(r));
async function settle(n) { for (let i = 0; i < (n || 8); i++) await tick(); }
const I = () => load(fakeWindow())._internals;

function labels(n, startHour) {
  const out = [];
  for (let i = 0; i < n; i++) { const h = ((startHour || 0) + i) % 24; out.push(`Saturday, September 26, 2026 ${(h % 12) || 12}:00 ${h < 12 ? 'AM' : 'PM'}`); }
  return out;
}
function payload(over) {
  const lb = labels(48);
  const g = (v) => ({ s1: lb.map(() => v), s2: lb.map(() => null), s3: [], s4: [], s5: [], s6: [], combined: lb.map(() => v + 1) });
  return Object.assign({
    station: '51201', error: null, table_html: '<table class="forecast-compact"><tr class="now-row"><td class="col-date">Sat</td></tr></table>',
    graph_data: { labels: lb, height: g(2), period: g(10), direction: g(300), units: 'ft', tz: 'Pacific/Honolulu' },
    graph_header: { cycle: '20260926 12 UTC', location: '51201 (21.67N 158.12W)', tz: 'Pacific/Honolulu' },
    model: 'GFS', swan_available: false
  }, over || {});
}
// a 48-slot sky: night to 5, day 6-18, night from 19 (both days); slot 18 says 'twilight' the way an older payload
// could (it counts as day: owner, no twilight look)
function sky48() { return labels(48).map((_, i) => { const h = i % 24; return h < 6 || h > 18 ? 'night' : h === 18 ? 'twilight' : 'day'; }); }
function skyPayload(over) {
  const p = payload(over);
  p.graph_data.sky = sky48();
  p.summary_html = '<table class="forecast-summary"><tr class="sum-day"><td class="col-date">Sat 9/26</td></tr></table>';
  return p;
}
function stubChart(over) {
  return Object.assign({ ctx: fakeCtx(), chartArea: { left: 0, right: 1000, top: 40, bottom: 300 }, scales: { x: { min: undefined, max: undefined, getPixelForValue: (i) => i * 10 } } }, over || {});
}
function fetchStub() {
  const calls = [];
  const fetch = (url, o) => new Promise((res, rej) => {
    const c = { url, release: (d, status) => res({ ok: !status || status < 400, status: status || 200, json: () => Promise.resolve(d) }), fail: () => rej(new TypeError('Failed to fetch')) };
    if (o && o.signal) o.signal.addEventListener('abort', () => rej(Object.assign(new Error('aborted'), { name: 'AbortError' })));
    calls.push(c);
  });
  return { fetch, calls, last: () => calls[calls.length - 1] };
}
function boot(opts) {
  opts = opts || {};
  const win = fakeWindow(opts), page = buildPage(win), F = load(win), fs_ = fetchStub(), Chart = fakeChart();
  if (opts.ResizeObserver) win.ResizeObserver = opts.ResizeObserver;
  const all = [], timers = { all, set: (fn, ms) => { const t = { fn, ms, on: true }; all.push(t); return t; }, clear: (t) => { if (t) t.on = false; } };
  win.Chart = Chart;
  const app = F.init({ window: win, initial: Object.assign({ station: '51201', tz: '', unit: 'US', model: 'GFS', view: 'Table', swan_available: false, swan_stations: ['51201'] }, opts.initial || {}),
    stationLabel: (sid) => sid, loadChartJs: () => Promise.resolve(), fetch: fs_.fetch, setTimer: timers.set, clearTimer: timers.clear });
  return { win, page, F, fs_, Chart, app, doc: win.document, timers };
}

// ---- the sky, pure ----
test('skyOf takes the server\'s per-slot sky when it covers every slot (an older payload\'s twilight counts as day), else the 6 PM - 6 AM rule on the labels; skyBands merges the night runs inside the view', () => {
  const i = I(), parsed = labels(48).map(i.parseLabel);
  assert.deepEqual(i.skyOf({ sky: sky48() }, parsed).slice(4, 9), ['night', 'night', 'day', 'day', 'day']);
  assert.deepEqual(i.skyOf({ sky: sky48() }, parsed).slice(17, 20), ['day', 'day', 'night'], 'twilight reads as day');
  assert.deepEqual(i.skyOf({ sky: ['day', 'bogus'] }, parsed.slice(0, 2)), ['day', null], 'an unknown word is no state');
  const rule = i.skyOf({ sky: ['day'] }, parsed);                              // the wrong length: ignored
  assert.deepEqual([rule[0], rule[5], rule[6], rule[17], rule[18]], ['night', 'night', 'day', 'day', 'night']);
  assert.deepEqual(i.skyOf({}, parsed)[23], 'night'); assert.equal(i.hasSky({ sky: sky48() }, 48), true); assert.equal(i.hasSky({ sky: sky48() }, 47), false);
  assert.deepEqual(i.skyBands(['day', 'day', 'day', 'night', 'night', 'day'], 0, 6), [{ from: 3, to: 5, kind: 'night' }]);
  assert.deepEqual(i.skyBands(['day', 'twilight', 'night'], 0, 3), [{ from: 2, to: 3, kind: 'night' }], 'no band but night');
  assert.deepEqual(i.skyBands(['night', 'night', 'night'], 1, 3), [{ from: 1, to: 3, kind: 'night' }], 'clipped to the view');
  assert.deepEqual(i.skyBands([null, 'day'], 0, 2), []);
});

test('makeNightShade fills the night bands of the view (beforeDraw), nothing else; older payloads keep the hour rule', () => {
  const i = I(), parsed = labels(48).map(i.parseLabel), kinds = i.skyOf({ sky: sky48() }, parsed);
  const ch = stubChart(); i.makeNightShade(parsed, kinds).beforeDraw(ch);
  const rects = ch.ctx.ops.filter((o) => o.op === 'rect');
  assert.deepEqual(rects.map((r) => [r.x, r.w]), [[0, 60], [190, 110], [430, 40]]);   // (the last slot has no right edge: unshaded, as before)
  assert.ok(rects.every((r) => r.fill.indexOf('30,60,110') >= 0), 'night blue only');
  assert.ok(rects.every((r) => r.y === 40 && r.h === 260), 'the whole plot height');
  const win = stubChart({ scales: { x: { min: 10, max: 20, getPixelForValue: (k) => k * 10 } } }); i.makeNightShade(parsed, kinds).beforeDraw(win);
  assert.deepEqual(win.ctx.ops.filter((o) => o.op === 'rect').map((r) => [r.x, r.w]), [[190, 10]], 'only the bands in view');
  const old = stubChart(); i.makeNightShade(parsed, i.skyOf({}, parsed)).beforeDraw(old);
  assert.deepEqual(old.ctx.ops.filter((o) => o.op === 'rect').map((r) => [r.x, r.w]), [[0, 60], [180, 120], [420, 50]], '6 PM - 6 AM');
});

test('build: one plugin (the shade), the small padding, the compass direction axis, the Significant Wave Height series; no strip, no now line, no timer', async () => {
  const win = fakeWindow(), page = buildPage(win), F = load(win), Chart = fakeChart();
  page.graphs.hidden = false;
  const canvases = ['heightChart', 'periodChart', 'directionChart'].map((id) => win.document.getElementById(id));
  const G = F._internals.createForecastGraphs({ host: page.graphs, boxes: canvases.map((c) => c.parentNode), canvases, rangeBar: page.rangeBar, loadChartJs: () => Promise.resolve(),
    getChart: () => Chart, storage: win.sessionStorage, bodyHeight: () => 400, visible: () => true });
  await G.setData(skyPayload().graph_data); await settle();
  const c = Chart.made;
  assert.ok(c.every((x) => x.config.plugins.map((p) => p.id).join() === 'nightShade'));
  assert.ok(c.every((x) => x.options.layout.padding.top === 8));
  assert.deepEqual(c[0].data.datasets.map((d) => d.label), ['Swell 1', 'Swell 2', 'Swell 3', 'Swell 4', 'Swell 5', 'Swell 6', 'Significant Wave Height']);
  const y = c[2].options.scales.y;
  assert.deepEqual([y.min, y.max, y.ticks.stepSize, y.title.text], [0, 360, 45, 'Direction (from)']);
  assert.deepEqual([0, 45, 90, 180, 270, 360, 100].map((v) => y.ticks.callback(v)), ['N', 'NE', 'E', 'S', 'W', 'N', '']);
  for (const k of ['makeSkyStrip', 'makeNowLine', 'zoneWallClock', 'nowIndex', 'STRIP_H']) assert.ok(!(k in F._internals), k + ' is gone');
  G.destroy();
});

// ---- the Detailed | Summary mode ----
test('the mode buttons show with a summary in Table view only; Summary swaps the tables; the choice lives in the tab, not the address or the state', async () => {
  const b = boot({}); await settle();
  b.fs_.last().release(skyPayload()); await settle();
  assert.equal(b.page.modeBar.hidden, false); assert.equal(b.page.summary.hidden, true); assert.equal(b.page.table.hidden, false);
  assert.ok(b.page.summary.innerHTML.indexOf('forecast-summary') >= 0);
  b.page.modeBar.querySelectorAll('[data-mode]')[1].dispatch('click');
  assert.equal(b.page.summary.hidden, false); assert.equal(b.page.table.hidden, true); assert.equal(b.app.tableMode(), 'summary');
  assert.equal(b.win.sessionStorage.getItem('allshore.tableMode.v1'), 'summary');
  assert.deepEqual(b.page.modeBar.querySelectorAll('[data-mode]').map((x) => x.getAttribute('aria-pressed')), ['false', 'true']);
  assert.equal(b.win.history.urls[b.win.history.urls.length - 1], '?station=51201', 'not in the address bar');
  assert.ok(!('tableMode' in b.F.getState()), 'not in the state');
  b.app.setView('Graph'); assert.equal(b.page.modeBar.hidden, true); assert.equal(b.page.summary.hidden, true); assert.equal(b.page.graphs.hidden, false);
  b.app.setView('Table'); assert.equal(b.page.modeBar.hidden, false); assert.equal(b.page.summary.hidden, false, 'Summary again');
  b.page.modeBar.querySelectorAll('[data-mode]')[0].dispatch('click');
  assert.equal(b.page.table.hidden, false); assert.equal(b.page.summary.hidden, true); assert.equal(b.win.sessionStorage.getItem('allshore.tableMode.v1'), 'detailed');
});

test('a tab that chose Summary starts in it; a forecast without a summary shows the detailed table and hides the buttons, keeping the preference; a failed load empties the summary', async () => {
  const b = boot({ session: { 'allshore.tableMode.v1': 'summary' } }); await settle();
  assert.deepEqual(b.page.modeBar.querySelectorAll('[data-mode]').map((x) => x.getAttribute('aria-pressed')), ['false', 'true'], 'the buttons show the preference before any forecast');
  b.fs_.last().release(skyPayload()); await settle();
  assert.equal(b.page.summary.hidden, false); assert.equal(b.page.table.hidden, true);
  b.app.loader.load({ station: '46001' }); await settle(); b.fs_.last().release(payload({ station: '46001' })); await settle();
  assert.equal(b.page.modeBar.hidden, true); assert.equal(b.page.summary.hidden, true); assert.equal(b.page.table.hidden, false, 'no summary: the detailed table');
  assert.equal(b.app.tableMode(), 'summary', 'the preference survives'); assert.equal(b.page.summary.textContent, '');
  b.app.loader.load({ station: '51201' }); await settle(); b.fs_.last().release(skyPayload()); await settle();
  assert.equal(b.page.summary.hidden, false, 'back with a summary');
  b.app.loader.load({ station: '46001' }); await settle(); b.fs_.last().fail(); await settle();
  assert.equal(b.page.summary.textContent, ''); assert.equal(b.page.modeBar.hidden, true);
});

// ---- the now row and the sticky columns ----
function wireTable(b, over) {
  const row = Object.assign({ getBoundingClientRect: () => ({ top: 500 }), offsetHeight: 20 }, (over && over.row) || {});
  const dateCell = { offsetWidth: 72 };
  const tableEl = { scrollWidth: 900, style: { setProperty(k, v) { this[k] = v; } }, querySelector: (s) => (s === 'td.col-date' ? dateCell : null) };
  const orig = b.page.table.querySelector.bind(b.page.table);
  b.page.table.querySelector = (sel) => (sel === 'table' ? tableEl : sel === 'tr.now-row' ? row : sel === 'thead' ? { offsetHeight: 40 } : orig(sel));
  b.page.body.rect = { left: 0, top: 100, width: 1000, height: 500 }; b.page.body.scrollTop = 0;
  return { row, dateCell, tableEl };
}

test('the now row is scrolled under the frozen header once per station (not on a unit change), only with the window open, in Table view and Detailed mode', async () => {
  const b = boot({}); await settle(); const t = wireTable(b);
  b.fs_.last().release(skyPayload()); await settle();
  assert.equal(b.page.body.scrollTop, 0, 'minimised: deferred');
  b.app.window.setMode('normal');
  assert.equal(b.page.body.scrollTop, 500 - 100 - 40 - 20, 'one row of context under the header');
  b.page.body.scrollTop = 0;
  b.app.loader.load({ unit: 'Metric' }); await settle(); b.fs_.last().release(skyPayload()); await settle();
  assert.equal(b.page.body.scrollTop, 0, 'the same station again: left where the visitor scrolled');
  b.app.loader.load({ station: '46001' }); await settle(); b.fs_.last().release(skyPayload({ station: '46001' })); await settle();
  assert.equal(b.page.body.scrollTop, 340, 'another station: revealed');
  assert.equal(t.tableEl.style['--date-w'], '72px', 'the Time column\'s offset is the Date column\'s width');
  t.dateCell.offsetWidth = 80; b.win.fire('resize'); assert.equal(t.tableEl.style['--date-w'], '80px', 're-measured on a resize');
  // the rendered (fractional) width, rounded down: a whole-pixel width left a sliver between the two frozen columns
  t.dateCell.getBoundingClientRect = () => ({ width: 74.921875 });
  b.win.fire('resize'); assert.equal(t.tableEl.style['--date-w'], '74.92px');
  t.dateCell.getBoundingClientRect = () => ({ width: 0 });
  b.win.fire('resize'); assert.equal(t.tableEl.style['--date-w'], '80px', 'no layout box: the whole-pixel width');
});

test('the reveal waits for Table view and Detailed mode', async () => {
  const g = boot({ search: '?view=Graph' }); await settle(); wireTable(g); g.app.window.setMode('normal');
  g.fs_.last().release(skyPayload()); await settle();
  assert.equal(g.page.body.scrollTop, 0, 'Graph view: deferred');
  g.app.setView('Table'); assert.equal(g.page.body.scrollTop, 340);
  const s = boot({ session: { 'allshore.tableMode.v1': 'summary' } }); await settle(); wireTable(s); s.app.window.setMode('normal');
  s.fs_.last().release(skyPayload()); await settle();
  assert.equal(s.page.body.scrollTop, 0, 'Summary mode: deferred');
  s.app.setTableMode('detailed'); assert.equal(s.page.body.scrollTop, 340);
  s.page.body.scrollTop = 7; s.app.setTableMode('summary'); s.app.setTableMode('detailed'); assert.equal(s.page.body.scrollTop, 7, 'once only');
});

test('an older payload (no sky, no summary) renders as before: the hour-rule shade, the small padding, no mode buttons', async () => {
  const b = boot({}); await settle();
  b.fs_.last().release(payload()); await settle();
  assert.equal(b.page.modeBar.hidden, true); assert.equal(b.page.summary.hidden, true); assert.equal(b.page.table.hidden, false);
  b.app.window.setMode('normal'); b.app.setView('Graph'); await settle();
  const c = b.Chart.made;
  assert.equal(c.length, 3); assert.deepEqual(c[0].config.plugins.map((p) => p.id), ['nightShade']); assert.equal(c[0].options.layout.padding.top, 8);
  assert.deepEqual([c[2].options.scales.y.min, c[2].options.scales.y.max], [0, 360]);
});

test('each mode keeps its own scroll: the summary opens at its top, the detailed table returns where it was; another station starts afresh', async () => {
  const b = boot({}); await settle();
  b.fs_.last().release(skyPayload()); await settle();
  b.app.window.setMode('normal');
  b.page.body.scrollTop = 300;                                       // the visitor scrolled the detailed table
  b.app.setTableMode('summary'); assert.equal(b.page.body.scrollTop, 0, 'the summary from its top');
  b.page.body.scrollTop = 40;
  b.app.setTableMode('detailed'); assert.equal(b.page.body.scrollTop, 300, 'back where the detailed table was');
  b.app.setTableMode('summary'); assert.equal(b.page.body.scrollTop, 40, 'and the summary where it was');
  b.app.setTableMode('summary'); assert.equal(b.page.body.scrollTop, 40, 'the same mode again: nothing moves');
  b.app.loader.load({ station: '46001' }); await settle(); b.fs_.last().release(skyPayload({ station: '46001' })); await settle();
  b.page.body.scrollTop = 120; b.app.setTableMode('detailed');
  assert.equal(b.page.body.scrollTop, 0, 'another station: no remembered place (the now row is revealed when there is one)');
});

test('each panel keeps its place sideways too, and the graphs open at their top (not at the detailed table\'s now row)', async () => {
  const b = boot({}); await settle();
  b.fs_.last().release(skyPayload()); await settle();
  b.app.window.setMode('normal');
  const at = () => [b.page.body.scrollTop, b.page.body.scrollLeft];
  b.page.body.scrollTop = 300; b.page.body.scrollLeft = 650;                // the detailed table at the Sun/Moon column
  b.app.setTableMode('summary'); assert.deepEqual(at(), [0, 0], 'the summary from its top left (found at 1:1: it opened cut off on the left)');
  b.page.body.scrollTop = 40; b.page.body.scrollLeft = 30;
  b.app.setView('Graph'); assert.deepEqual(at(), [0, 0], 'the graphs from their top (found at 1:1: the first chart opened cut off)');
  b.page.body.scrollTop = 250;
  b.app.setView('Table'); assert.deepEqual(at(), [40, 30], 'back to the summary where it was');
  b.app.setTableMode('detailed'); assert.deepEqual(at(), [300, 650], 'and the detailed table where it was, down and sideways');
  b.app.setView('Graph'); assert.deepEqual(at(), [250, 0], 'the graphs where they were');
  b.app.setView('Graph'); assert.deepEqual(at(), [250, 0], 'the same view again: nothing moves');
});

test('another station that lands in Summary mode shows its summary from the first day', async () => {
  const b = boot({ session: { 'allshore.tableMode.v1': 'summary' } }); await settle();
  b.fs_.last().release(skyPayload()); await settle(); b.app.window.setMode('normal');
  b.page.body.scrollTop = 200; b.page.body.scrollLeft = 90;
  b.app.loader.load({ unit: 'Metric' }); await settle(); b.fs_.last().release(skyPayload()); await settle();
  assert.deepEqual([b.page.body.scrollTop, b.page.body.scrollLeft], [200, 90], 'the same station (a unit change): left where it was');
  b.app.loader.load({ station: '46001' }); await settle(); b.fs_.last().release(skyPayload({ station: '46001' })); await settle();
  assert.deepEqual([b.page.body.scrollTop, b.page.body.scrollLeft], [0, 0], 'another station: from its first day');
});

test('another station keeps the detailed table\'s sideways place (only the now row moves it down) and the graphs\' place', async () => {
  const b = boot({}); await settle();
  b.fs_.last().release(skyPayload()); await settle(); b.app.window.setMode('normal');
  b.page.body.scrollTop = 300; b.page.body.scrollLeft = 650;
  b.app.loader.load({ station: '46001' }); await settle(); b.fs_.last().release(skyPayload({ station: '46001' })); await settle();
  assert.equal(b.page.body.scrollLeft, 650, 'the same columns in view (e.g. Wind, Sun/Moon) when comparing stations');
  b.app.setView('Graph'); b.page.body.scrollTop = 500;
  b.app.loader.load({ station: '51201' }); await settle(); b.fs_.last().release(skyPayload()); await settle();
  assert.equal(b.page.body.scrollTop, 500, 'the same chart in view');
});

test('the place is the panel on screen: a detailed table shown for want of a summary is not the summary\'s place', async () => {
  const b = boot({ session: { 'allshore.tableMode.v1': 'summary' } }); await settle();
  b.fs_.last().release(payload()); await settle(); b.app.window.setMode('normal');   // no summary: the detailed table
  b.page.body.scrollTop = 300;
  b.app.setView('Graph');
  b.app.loader.load({ unit: 'Metric' }); await settle(); b.fs_.last().release(skyPayload()); await settle();   // the same station, now with a summary
  b.app.setView('Table');
  assert.equal(b.page.summary.hidden, false); assert.equal(b.page.body.scrollTop, 0, 'the summary from its top, not the detailed table\'s 300');
});


// ---- G24 fix round ----
test('a forecast that lands while the detailed table is hidden gets its --date-w when the table shows (G24 B-1)', async () => {
  const b = boot({ session: { 'allshore.tableMode.v1': 'summary' } }); await settle(); const t = wireTable(b);
  // a hidden table measures nothing: width 0 while hidden, the real width once shown
  t.dateCell.getBoundingClientRect = () => ({ width: b.page.table.hidden ? 0 : 74.921875 });
  Object.defineProperty(t.dateCell, 'offsetWidth', { get: () => (b.page.table.hidden ? 0 : 75), configurable: true });
  b.app.window.setMode('normal');
  t.tableEl.style['--date-w'] = undefined;           // (a real page has no table yet here: nothing to measure)
  b.fs_.last().release(skyPayload()); await settle();
  assert.equal(b.page.table.hidden, true, 'Summary on screen');
  assert.equal(t.tableEl.style['--date-w'], undefined, 'nothing measured while hidden');
  b.app.setTableMode('detailed');
  assert.equal(t.tableEl.style['--date-w'], '74.92px', 'measured when the detailed table shows');
  // the same from the Graph view
  t.tableEl.style['--date-w'] = undefined;
  b.app.setView('Graph'); b.app.setView('Table');
  assert.equal(t.tableEl.style['--date-w'], '74.92px');
});

test('the frozen Time column follows the Date column when the table\'s box changes size with no resize of the window (section 91)', async () => {
  // a reload with the window open: the table is measured, then the window's box settles narrower (the corner controls
  // measured later) and a table narrower than the window shrinks with it, the Date column too
  const obs = [];
  function RO(cb) { this.cb = cb; this.els = []; obs.push(this); }
  RO.prototype.observe = function (el) { this.els.push(el); };
  const b = boot({ ResizeObserver: RO }); await settle(); const t = wireTable(b);
  assert.equal(obs.length, 1); assert.deepEqual(obs[0].els, [b.page.table], 'the table\'s box is watched');
  b.app.window.setMode('normal');
  t.dateCell.getBoundingClientRect = () => ({ width: 94.32 });
  b.fs_.last().release(skyPayload()); await settle();
  assert.equal(t.tableEl.style['--date-w'], '94.32px', 'measured as the table lands');
  t.dateCell.getBoundingClientRect = () => ({ width: 78.68 });
  obs[0].cb([]);                                                             // the box changed size: no window resize
  assert.equal(t.tableEl.style['--date-w'], '78.68px', 'measured again: the Time column next to the Date column');
  b.app.setTableMode('summary'); t.dateCell.getBoundingClientRect = () => ({ width: 0 });
  obs[0].cb([]);
  assert.equal(t.tableEl.style['--date-w'], '78.68px', 'a hidden table measures nothing (its 0 is never kept)');
  // without ResizeObserver (an old browser) the page still starts
  const c = boot({}); await settle(); assert.ok(c.app.window);
});

test('an error answer clears the revealed station: back to it, the now row is revealed again (G24 B-8)', async () => {
  const b = boot({}); await settle(); wireTable(b); b.app.window.setMode('normal');
  b.fs_.last().release(skyPayload()); await settle();
  assert.equal(b.page.body.scrollTop, 340, 'revealed');
  b.app.loader.load({ station: '99999' }); await settle();
  b.fs_.last().release(payload({ station: '99999', table_html: null, error: 'No .bull file found for 99999' })); await settle();
  b.page.body.scrollTop = 0;
  b.app.loader.load({ station: '51201' }); await settle();
  const last = b.fs_.last(); if (last && !last.done) { last.release(skyPayload()); await settle(); }
  assert.equal(b.page.body.scrollTop, 340, 'revealed again');
  b.page.body.scrollTop = 0;
  b.app.loader.load({ station: '46001' }); await settle(); b.fs_.last().fail(); await settle();          // a failed fetch
  b.app.loader.load({ station: '51201' }); await settle();
  const again = b.fs_.last(); if (again && !again.done) { again.release(skyPayload()); await settle(); }
  assert.equal(b.page.body.scrollTop, 340, 'and after a failed fetch');
});

test('the tab\'s table mode is stored when it is chosen, not on every page load (G24 B-10)', async () => {
  const b = boot({}); await settle();
  assert.equal(b.win.sessionStorage.getItem('allshore.tableMode.v1'), null, 'nothing written by the start');
  b.fs_.last().release(skyPayload()); await settle();
  b.app.setTableMode('summary'); assert.equal(b.win.sessionStorage.getItem('allshore.tableMode.v1'), 'summary');
  b.app.setTableMode('detailed'); assert.equal(b.win.sessionStorage.getItem('allshore.tableMode.v1'), 'detailed');
});

test('viewRange widens a fractional x range to whole slots and clamps it (G24 B-10: m18)', () => {
  const i = I();
  assert.deepEqual(i.viewRange({ scales: { x: { min: 10.4, max: 19.6 } } }, 48), [10, 20]);
  assert.deepEqual(i.viewRange({ scales: { x: { min: -3, max: 99 } } }, 48), [0, 47]);
  assert.deepEqual(i.viewRange({ scales: {} }, 48), [0, 47]);
});

test('choosing a table mode in Graph view moves nothing (G24 B-10: m20)', async () => {
  const b = boot({}); await settle();
  b.fs_.last().release(skyPayload()); await settle(); b.app.window.setMode('normal');
  b.app.setView('Graph'); b.page.body.scrollTop = 250;
  b.app.setTableMode('summary');
  assert.equal(b.page.body.scrollTop, 250, 'the graphs keep their place');
  b.app.setView('Table');
  assert.equal(b.page.summary.hidden, false); assert.equal(b.page.body.scrollTop, 0, 'the summary from its top');
});


// ---- G24 re-check fix round ----
test('an error answer that still carries a table keeps the reveal: no jump on a unit change (re-check RC-7)', async () => {
  const b = boot({}); await settle(); wireTable(b); b.app.window.setMode('normal');
  b.fs_.last().release(skyPayload()); await settle();
  assert.equal(b.page.body.scrollTop, 340);
  b.page.body.scrollTop = 77;
  b.app.loader.load({ unit: 'Metric' }); await settle();
  b.fs_.last().release(skyPayload({ error: 'Wind could not be read for part of the run' })); await settle();
  assert.equal(b.page.body.scrollTop, 77, 'the same station with a table: left where the visitor scrolled');
});

test('the context row above the now row is the row above it, at its own height (re-check RC-10)', async () => {
  const b = boot({}); await settle();
  wireTable(b, { row: { previousElementSibling: { offsetHeight: 33 } } }); b.app.window.setMode('normal');
  b.fs_.last().release(skyPayload()); await settle();
  assert.equal(b.page.body.scrollTop, 500 - 100 - 40 - 33, 'a two-line row above stays whole under the header');
});


// ---- G41 B-1 (plan section 59, step 8): another model's table starts at another hour ----
// (without stamped rows to keep the place by: the fallback; the keep rule has its own test below)
test('a model change reveals the now row of the new table (G41 B-1); a unit change still leaves the place', async () => {
  const b = boot({ initial: { nwps_stations: ['51201'] } }); await settle(); wireTable(b);
  b.app.window.setMode('normal');
  b.fs_.last().release(skyPayload({ nwps_available: true })); await settle();
  assert.equal(b.page.body.scrollTop, 340, 'the GFS table: revealed');
  b.page.body.scrollTop = 0;
  b.app.loader.load({ model: 'NWPS' }); await settle();
  b.fs_.last().release(skyPayload({ model: 'NWPS', nwps_available: true })); await settle();
  assert.equal(b.page.body.scrollTop, 340, 'the NWPS table: its own now row');
  b.page.body.scrollTop = 0;
  b.app.loader.load({ unit: 'Metric' }); await settle();
  b.fs_.last().release(skyPayload({ model: 'NWPS', nwps_available: true })); await settle();
  assert.equal(b.page.body.scrollTop, 0, 'a unit change: left where the visitor scrolled');
  b.app.loader.load({ model: 'GFS', unit: 'US' }); await settle();
  assert.equal(b.page.body.scrollTop, 340, 'back to GFS (from the page cache): revealed again');
  b.page.body.scrollTop = 0;
  b.app.loader.load({ model: 'NWPS', tz: 'UTC' }); await settle();     // the server answers GFS (an office that stopped)
  b.fs_.last().release(skyPayload({ model: 'GFS', nwps_available: false })); await settle();
  assert.equal(b.page.body.scrollTop, 0, 'the same GFS table again: the echo decides, nothing moves');
});


// ---- a model switch at the same station keeps the table's time position (plan section 77, the owner's comment) ----
function stampedRows(times, tops) {
  return times.map((t, i) => ({ getAttribute: (k) => (k === 'data-t' ? t : null), getBoundingClientRect: () => ({ top: tops[i], bottom: tops[i] + 20 }), offsetHeight: 20 }));
}
test('switching the model at one station keeps the first row in view by its time; another station is revealed', async () => {
  const b = boot({ initial: { nwps_stations: ['51201'] } }); await settle(); wireTable(b);
  b.app.window.setMode('normal');
  // the GFS table: hourly rows from 12:00; the body scrolled so that the 14:00 row shows first, 5 px under the header
  let rows = stampedRows(['2026-09-26T12:00', '2026-09-26T13:00', '2026-09-26T14:00', '2026-09-26T15:00'], [95, 115, 135, 155]), next = null;
  b.page.table.querySelectorAll = (sel) => (sel === 'tr[data-t]' ? rows : []);
  // the new table's rows replace the old ones when the server's HTML is assigned, as in a browser
  Object.defineProperty(b.page.table, 'innerHTML', { set(v) { if (next) { rows = next; next = null; } }, get() { return ''; } });
  b.fs_.last().release(skyPayload({ nwps_available: true })); await settle();
  assert.equal(b.page.body.scrollTop, 340, 'the first GFS table: revealed');
  b.page.body.scrollTop = 200; b.page.body.scrollLeft = 60;
  // the NWPS table: rows from 13:00, laid out differently (its 14:00 row sits at 300 before any scroll)
  const nwps = stampedRows(['2026-09-26T13:00', '2026-09-26T14:00', '2026-09-26T15:00'], [280, 300, 320]);
  next = nwps; b.app.loader.load({ model: 'NWPS' }); await settle();
  b.fs_.last().release(skyPayload({ model: 'NWPS', nwps_available: true })); await settle();
  // the 14:00 row back 5 px under the header: 200 + (300 - 100) - 40 - (-5)
  assert.equal(b.page.body.scrollTop, 365, 'the same hour stays in view');
  assert.equal(b.page.body.scrollLeft, 60, 'the sideways scroll kept');
  // a time the other table lacks: the next row stands in; none later: the last row
  b.page.body.scrollTop = 0; b.page.body.scrollLeft = 0;
  rows = stampedRows(['2026-09-26T13:00', '2026-09-26T14:30', '2026-09-26T16:00'], [120, 140, 160]);   // 14:30 shows first, 0 px under the header
  const gfs2 = stampedRows(['2026-09-26T12:00', '2026-09-26T15:00'], [500, 700]);
  next = gfs2; b.app.loader.load({ model: 'GFS' }); await settle();                 // from the page cache
  assert.equal(b.page.body.scrollTop, 700 - 100 - 40, 'the next row (15:00) under the header');
  b.page.body.scrollTop = 0;
  rows = stampedRows(['2026-09-26T18:00'], [125]);                                       // 15 px under the header
  const nwps2 = stampedRows(['2026-09-26T13:00', '2026-09-26T14:00'], [500, 520]);
  next = nwps2; b.app.loader.load({ model: 'NWPS', tz: 'UTC' }); await settle();
  b.fs_.last().release(skyPayload({ model: 'NWPS', nwps_available: true })); await settle();
  assert.equal(b.page.body.scrollTop, 520 - 100 - 40 + 15, 'no later row: the last row, partly under the header as before');
  // another station: the now row, as before
  b.page.body.scrollTop = 0;
  b.app.loader.load({ station: '46001' }); await settle();
  b.fs_.last().release(skyPayload({ station: '46001' })); await settle();
  assert.equal(b.page.body.scrollTop, 340, 'another station: revealed');
});

test('77d: the quiet switch to a new run keeps the first row in view by its time (the new run starts later)', async () => {
  const b = boot({}); await settle(); wireTable(b);
  b.app.window.setMode('normal');
  let rows = stampedRows(['2026-11-02T02:00', '2026-11-02T03:00', '2026-11-02T14:00', '2026-11-02T15:00'], [95, 115, 135, 155]), next = null;
  b.page.table.querySelectorAll = (sel) => (sel === 'tr[data-t]' ? rows : []);
  Object.defineProperty(b.page.table, 'innerHTML', { set(v) { if (next) { rows = next; next = null; } }, get() { return ''; } });
  b.fs_.last().release(skyPayload({ model: 'GFS', split: 'spectral', split_note: '18 UTC run spectral analysis in progress' })); await settle();
  b.page.body.scrollTop = 200; b.page.body.scrollLeft = 60;
  const live = b.timers.all.filter((t) => t.on); assert.equal(live.length, 1);
  live[0].on = false; live[0].fn(); await settle();
  next = stampedRows(['2026-11-02T08:00', '2026-11-02T14:00', '2026-11-02T15:00'], [180, 300, 320]);
  b.fs_.last().release(skyPayload({ model: 'GFS', split: 'spectral', graph_header: Object.assign({}, skyPayload().graph_header, { cycle: '20261102 18 UTC' }) })); await settle();
  assert.equal(b.page.body.scrollTop, 365, 'the same hour stays in view: 200 + (300 - 100) - 40 - (-5)');
  assert.equal(b.page.body.scrollLeft, 60, 'the sideways scroll kept');
});

// rows laid out in the scrolling body: row k sits at y[k] in the body's content, so its rect follows the body's scroll
function laidRows(b, times, ys) {
  return times.map((t, i) => ({ getAttribute: (k) => (k === 'data-t' ? t : null), offsetHeight: 20,
    getBoundingClientRect: () => { const top = 100 + ys[i] - (b.page.body.scrollTop || 0); return { top, bottom: top + 20 }; } }));
}
test('77d review P3-1: a quiet switch while the detailed table is out of view (Graph view, Summary, a parked window) brings its hour back when the table shows, never the old pixel offset', async () => {
  const NOTE = '18 UTC run spectral analysis in progress';
  const newRun = () => skyPayload({ model: 'GFS', split: 'spectral', graph_header: Object.assign({}, skyPayload().graph_header, { cycle: '20261102 18 UTC' }) });
  async function setup() {
    const b = boot({}); await settle(); const w = wireTable(b);
    w.row.getBoundingClientRect = () => ({ top: 100 + 400 - (b.page.body.scrollTop || 0) });   // the now row laid out at 400 too
    b.app.window.setMode('normal');
    const box = { rows: null, next: null };
    box.rows = laidRows(b, ['2026-11-02T02:00', '2026-11-02T03:00', '2026-11-02T14:00', '2026-11-02T15:00'], [260, 280, 300, 320]);
    b.page.table.querySelectorAll = (sel) => (sel === 'tr[data-t]' ? box.rows : []);
    Object.defineProperty(b.page.table, 'innerHTML', { set(v) { if (box.next) { box.rows = box.next; box.next = null; } }, get() { return ''; } });
    b.fs_.last().release(skyPayload({ model: 'GFS', split: 'spectral', split_note: NOTE })); await settle();
    b.page.body.scrollTop = 265; b.page.body.scrollLeft = 60;            // 14:00 shows first, 5 px under the frozen header
    return { b, box };
  }
  async function quietSwap(b, box) {
    const live = b.timers.all.filter((t) => t.on); assert.equal(live.length, 1, 'the re-ask is waiting');
    live[0].on = false; live[0].fn(); await settle();
    box.next = laidRows(b, ['2026-11-02T08:00', '2026-11-02T14:00', '2026-11-02T15:00'], [200, 520, 540]);
    b.fs_.last().release(newRun()); await settle();
  }
  // the same hour back: 14:00 at 520 in the new table, 5 px under the 40-px header -> scrollTop 485
  const g = await setup();
  g.b.app.setView('Graph'); await settle();
  await quietSwap(g.b, g.box);
  g.b.app.setView('Table');
  assert.equal(g.b.page.body.scrollTop, 485, 'Graph view: the same hour when the table shows again (the old offset 265 would show 14:00 215 px down)');
  assert.equal(g.b.page.body.scrollLeft, 60);
  g.b.page.body.scrollTop = 7; g.b.app.setView('Graph'); g.b.app.setView('Table');
  assert.equal(g.b.page.body.scrollTop, 7, 'once: afterwards the table is where the visitor left it');
  const s = await setup();
  s.b.app.setTableMode('summary');
  await quietSwap(s.b, s.box);
  s.b.app.setTableMode('detailed');
  assert.equal(s.b.page.body.scrollTop, 485, 'Summary: the same hour when Detailed shows again');
  const m = await setup();
  m.b.app.window.setMode('min');
  await quietSwap(m.b, m.box);
  assert.equal(m.b.page.body.scrollTop, 265, 'parked: nothing moves while it is parked');
  m.b.app.window.setMode('normal');
  assert.equal(m.b.page.body.scrollTop, 485, 'parked: the same hour when the window opens again');
  assert.equal(m.b.page.body.scrollLeft, 60);
  // another station meanwhile: its own now row, not the old hour
  const o = await setup();
  o.b.app.setView('Graph'); await settle();
  await quietSwap(o.b, o.box);
  o.b.app.loader.load({ station: '46001' }); await settle(); o.b.fs_.last().release(skyPayload({ station: '46001' })); await settle();
  o.b.app.setView('Table');
  assert.equal(o.b.page.body.scrollTop, 340, 'another station: revealed at its now row');
  const q = await setup();                                                     // the same, parked: the window opens on the new station's now row
  q.b.app.window.setMode('min');
  await quietSwap(q.b, q.box);
  q.b.app.loader.load({ station: '46001' }); await settle(); q.b.fs_.last().release(skyPayload({ station: '46001' })); await settle();
  q.b.app.window.setMode('normal');
  assert.equal(q.b.page.body.scrollTop, 340, 'parked, then another station: its now row');
  const u = await setup();                                                     // no place to keep (the table had no stamped rows when it was left)
  const stamped = u.box.rows; u.box.rows = [];
  u.b.app.setView('Graph'); await settle();
  u.box.rows = stamped;
  await quietSwap(u.b, u.box);
  u.b.app.setView('Table');
  assert.equal(u.b.page.body.scrollTop, 340, 'no place known: the new run opens at its now row, not at the top');
});

test('Calibration: checking the box keeps the hour in view though a new run lands with it, also from Graph view', async () => {
  for (const graph of [false, true]) {
    const b = boot({}); await settle(); const w = wireTable(b);
    w.row.getBoundingClientRect = () => ({ top: 100 + 400 - (b.page.body.scrollTop || 0) });
    b.app.window.setMode('normal');
    let next = null, rows = laidRows(b, ['2026-11-02T02:00', '2026-11-02T03:00', '2026-11-02T14:00', '2026-11-02T15:00'], [260, 280, 300, 320]);
    b.page.table.querySelectorAll = (sel) => (sel === 'tr[data-t]' ? rows : []);
    Object.defineProperty(b.page.table, 'innerHTML', { set(v) { if (next) { rows = next; next = null; } }, get() { return ''; } });
    b.fs_.last().release(skyPayload({ model: 'GFS', calib_available: true, calib_on: false })); await settle();
    b.page.body.scrollTop = 265;                                          // 14:00 shows first, 5 px under the frozen header
    if (graph) { b.app.setView('Graph'); await settle(); }
    b.app.loader.load({ calib: true }); await settle();
    next = laidRows(b, ['2026-11-02T08:00', '2026-11-02T14:00', '2026-11-02T15:00'], [200, 520, 540]);
    b.fs_.last().release(skyPayload({ model: 'GFS', calib_available: true, calib_on: true })); await settle();
    if (graph) b.app.setView('Table');
    assert.equal(b.page.body.scrollTop, 485, graph ? 'from Graph view' : 'in Table view');
  }
});
