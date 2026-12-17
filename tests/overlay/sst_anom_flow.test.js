'use strict';
// The SST "Anomalies" box through the real controller (the playback suite's stubbed world, sst_anom_world.js): the
// regressions of the client review G100 (docs/reviews/sst-anomaly-G100-client.md; "G100-n" = its finding n) and what
// that review confirmed (C1-C7).
const test = require('node:test');
const assert = require('node:assert/strict');
const { world, mounted, A, settle, memStore, sstDay, fakeBucket } = require('./sst_anom_world');

async function mk(extra, saved, netInit) {
  const w = world({ storage: memStore() });
  if (saved) w.g.sessionStorage.setItem(w.I.SESSION_KEY, JSON.stringify(saved));
  const o = await mounted(w, A, Object.assign({ sst: true, sstAnomaly: true, coast: false }, extra || {}));
  const net = fakeBucket(o, Object.assign({ m: sstDay('20261215') }, netInit || {}));
  const frames = []; const sf = o.layer.setFrame.bind(o.layer); o.layer.setFrame = function (fr, g, field) { frames.push(field); return sf.apply(null, arguments); };
  return { w, o, net, frames };
}
const drain = async (net) => { net.hold = false; while (net.held.length) { net.held.shift()(); await settle(5); } await settle(10); };

test('G100-1: the page holds day D, the bucket moves to D+1, the reader ticks Anomalies: day D\'s anomaly (still published, named by the manifest in hand) is shown, not "cannot be loaded"', async () => {
  const { o, net } = await mk();
  o.mount('sst'); await settle(10);
  assert.equal(o.sst.manifest.run, '20261215'); assert.equal(o.layer.field, 'sst');
  net.byRun = { 20261215: sstDay('20261215') };            // day D's manifest and tiles stay in the bucket
  net.m = sstDay('20261216');                               // the daily publish: latest.json now names D+1
  o.setSstAnom(true); await settle(10);
  assert.equal(o.sst.manifest.run, '20261215', 'the temperature (and the Day line) stay on D until the next mount');
  assert.equal(o._sstAnomFailed, false, 'nothing failed: the anomaly of the day on screen is in the bucket');
  assert.equal(o.layer.field, 'ssta', 'the anomaly of day D is drawn');
});

test('G100-1b: ... and unticking / ticking again does not help; only a re-mount after the 30-min check does', async () => {
  const { o, net } = await mk();
  o.mount('sst'); await settle(10);
  net.byRun = { 20261215: sstDay('20261215') }; net.m = sstDay('20261216');
  o.setSstAnom(true); await settle(10); o.setSstAnom(false); await settle(10); o.setSstAnom(true); await settle(10);
  const afterToggle = [o._sstAnomFailed, o.layer.field];
  o.mount('sst'); await settle(10);                         // a re-mount within POINTER_RECHECK_MS, the 30-min check not yet run
  assert.deepEqual([afterToggle, [o._sstAnomFailed, o.layer.field]], [[false, 'ssta'], [false, 'ssta']]);
});

test('G100-3: the credit: no text of the manifest\'s baseline.credit can change the markup (String.replace patterns: $` $\' $&)', async () => {
  const { w } = await mk();
  const I = w.I, quotes = (s) => (s.match(/"/g) || []).length, base = quotes(I.SST_ATTRIBUTION);
  for (const credit of ['NOAA $` normal', "NOAA $' normal", 'NOAA $& normal']) {
    const c = I.sstAnomAttribution({ credit });
    assert.equal(quotes(c), base, JSON.stringify(credit) + ': quotes in the markup ' + quotes(c) + ' vs ' + base);
    assert.equal((c.match(/<a /g) || []).length, 1, JSON.stringify(credit) + ': one link');
    assert.ok(c.indexOf(credit.replace(/["<>&]/g, '')) > 0, JSON.stringify(credit) + ': the text as written');
  }
});

test('G100-4: tick, untick, tick while the first load is still on its way: one draw of the anomaly when it lands, not two', async () => {
  const { o, net, frames } = await mk();
  o.mount('sst'); await settle(10); frames.length = 0;
  net.hold = true;
  o.setSstAnom(true); await settle(5); o.setSstAnom(false); await settle(5); o.setSstAnom(true); await settle(5);
  await drain(net);
  assert.deepEqual(frames, ['ssta'], 'the untick does not redraw the temperature already on the map (G101-5)');
});

test('G100-6: the readout on screen goes when the product under it changes (as refresh() and a mount do)', async () => {
  const { o } = await mk();
  o.mount('sst'); await settle(10);
  o.readout = { hidden: false, textContent: '72.3 °F' };   // a cursor resting over the water; the box toggled from the keyboard
  o.setSstAnom(true); await settle(10);
  assert.equal(o.layer.field, 'ssta');
  assert.equal(o.readout.hidden, true, 'the temperature\'s "72.3 °F" is still shown over the anomaly map');
});

test('G100-5: the box saved on and the anomaly silent (a hung request): the temperature is on the map meanwhile, not a "Loading" panel for the whole timeout', async () => {
  const { o, net } = await mk({}, { sstAnom: true }, { hold: true, holdOnly: 'anom' });
  o._sstAnomWaitMs = 30;                                    // SST_ANOM_WAIT_MS (3 s) shortened for the test
  o.mount('sst'); await settle(10); await new Promise((r) => setTimeout(r, 60)); await settle(10);
  assert.equal(o._sstAnomLoading, true, 'the box says "loading…" meanwhile');
  const during = [o.last && o.last.state, o.layer.hasFrame()];
  await drain(net);
  assert.equal(o.layer.field, 'ssta', '(the anomaly lands when its answers come)');
  assert.deepEqual(during, ['ready', true], 'while the anomaly was on its way: ' + during);
});

// ---- what the review confirmed ----
test('C1: the flag off with sstAnom saved true: no anomaly store, three requests (pointer, manifest, frame), the temperature', async () => {
  const { o, net } = await mk({ sstAnomaly: false }, { sstAnom: true });
  o.mount('sst'); await settle(10);
  assert.equal(o.sstA, null); assert.equal(o.sstAnom, false); assert.equal(o.layer.field, 'sst'); assert.equal(net.log.length, 3);
  assert.equal(o._attribution().indexOf('Anomaly'), -1);
  o.setSstAnom(true); await settle(5); assert.equal(o.sstAnom, false, 'setSstAnom is inert without the setting');
});
test('C2: the box off: no request for the anomaly; on: one more (its frame: the pointer and manifest are the temperature\'s, G100-1); the choice saved; a reload (a new mount with it saved) draws the anomaly', async () => {
  const { o, net, w } = await mk();
  o.mount('sst'); await settle(10);
  assert.equal(net.log.filter((l) => /^anom /.test(l)).length, 0);
  o.setSstAnom(true); await settle(10);
  assert.deepEqual(net.log.filter((l) => /^anom /.test(l)), ['anom https://x/sst/v1/20261215/B/anom/t0.png']); assert.equal(w.I.saved().sstAnom, true);
  assert.ok(o.layer.field === 'ssta' && o.layer._src === o.sstA && o.layer._lo === -12 && o.layer._hi === 12 && o.layer._legend[0] === -10);
  assert.deepEqual(o.sstA.range, [-8, 8], 'this world\'s day is an older one (-8..8 C): read, its tier 0 re-coded');
  const r = await mk({}, { sstAnom: true }); r.o.mount('sst'); await settle(10);
  assert.equal(r.o.layer.field, 'ssta'); assert.equal(r.o._sstShown, 'anom');
  assert.ok(/Anomaly: departure from the average for the date\. Baseline: NOAA OISST v2\.1 1991-2020 normal \(NOAA PSL\)\.">NASA MUR SST<\/a>$/.test(r.o._attribution()));
});
test('C3: untick while the anomaly is on its way: the temperature stays, the late anomaly is not drawn; Off meanwhile: nothing lands', async () => {
  const a = await mk(); a.o.mount('sst'); await settle(10); a.frames.length = 0;
  a.net.hold = true; a.o.setSstAnom(true); await settle(5); a.o.setSstAnom(false); await settle(5);
  await drain(a.net);
  assert.deepEqual(a.frames, [], 'the temperature already on the map is not drawn again (G101-5)'); assert.equal(a.o._sstShown, 'sst'); assert.equal(a.o._sstAnomFailed, false);
  const b = await mk(); b.o.mount('sst'); await settle(10); b.frames.length = 0;
  b.net.hold = true; b.o.setSstAnom(true); await settle(5); b.o.unmount(); await settle(5);
  await drain(b.net);
  assert.deepEqual(b.frames, []); assert.equal(b.o.sstA.status, 'idle');
});
test('C4: a failing anomaly: the temperature with the flag set; untick clears it; a re-tick retries at once (no cooldown) and recovers', async () => {
  const { o, net } = await mk({}, { sstAnom: true }, { failAnomFrame: true });
  o.mount('sst'); await settle(10);
  assert.deepEqual([o.layer.field, o._sstShown, o._sstAnomFailed, o.last.state], ['sst', 'sst', true, 'ready']);
  net.failAnomFrame = false;
  o.setSstAnom(false); await settle(5); assert.equal(o._sstAnomFailed, false);
  o.setSstAnom(true); await settle(10);
  assert.deepEqual([o.layer.field, o._sstShown, o._sstAnomFailed], ['ssta', 'anom', false]);
});
test('C5: a day without the block (or a malformed one) with the box saved on: the temperature, no anomaly request, no failure flag; the choice stays saved', async () => {
  for (const m of [sstDay('20261215', false), Object.assign(sstDay('20261215', false), { anomaly: 'yes' }), sstDay('20261215', true, { range: [-2, 35] }), sstDay('20261215', true, { baseline: { name: 'x' } }), Object.assign(sstDay('20261215', false), { anomaly: [] })]) {
    const { o, net, w } = await mk({}, { sstAnom: true }, { m });
    o.mount('sst'); await settle(10);
    assert.deepEqual([o.layer.field, o._sstAnomFailed, o._sstAnomOffered(), net.log.filter((l) => /^anom /.test(l)).length, w.I.saved().sstAnom], ['sst', false, false, 0, true]);
  }
});
test('C6: the anomaly shown, a newer day noted by the 30-min check: nothing moves until a mount; the mount brings both products to the new day', async () => {
  const { o, net } = await mk({}, { sstAnom: true });
  o.mount('sst'); await settle(10);
  net.m = sstDay('20261216');
  o._checkRun(); await settle(10);
  assert.ok(o.sst.newer && o.sst.manifest.run === '20261215' && o.sstA.manifest.run === '20261215' && o.layer.field === 'ssta');
  o.mount('sst'); await settle(10);
  assert.deepEqual([o.sst.manifest.run, o.sstA.manifest.run, o.layer.field, o._sstAnomFailed], ['20261216', '20261216', 'ssta', false]);
});
test('C7: leaving for a model field or Off releases the anomaly\'s cells; the contour settings and the credit are the model\'s again', async () => {
  const { o } = await mk({}, { sstAnom: true });
  o.mount('sst'); await settle(10);
  let rel = 0; const r = o.sstA.release.bind(o.sstA); o.sstA.release = () => { rel++; r(); };
  o.contours = true; assert.deepEqual(o._contourCfg(), { step: 2, per: 1.8, off: 0, coarseBelow: 7, zero: true });
  o.opts.getUnit = () => 'Metric'; assert.deepEqual(o._contourCfg(), { step: 1, per: 1, off: 0, coarseBelow: 7, zero: true });
  o.opts.getUnit = () => 'US';
  o.mount('hs'); await settle(10);
  assert.ok(rel >= 1); assert.deepEqual(o._contourCfg(), { step: 2, per: 3.28084, off: 0 }); assert.equal(o._attribution().indexOf('MUR'), -1);
});

// ---- G100-2: the claims the first suites left unproved (mutants M2, M6, M8, M20, M26) ----
function readoutOn(w, o) {                                // the readout bound for real, its DOM parts faked (playback.test.js)
  const cont = { clientWidth: 1200, clientHeight: 800, classList: { add() {}, remove() {} }, style: { setProperty() {}, removeProperty() {} }, appendChild() {}, addEventListener() {}, removeEventListener() {} };
  w.map.getContainer = () => cont;
  const ce = w.doc.createElement; w.doc.createElement = (t) => { const e = ce(t); e.style = {}; e.classList = { toggle() {} }; e.remove = () => {}; return e; };
  w.orig._bindReadout.call(o);
  const fn = (ev) => o._listeners.filter((l) => l[0] === ev).map((l) => l[1]).pop();
  return (lat, lng) => { fn('mousemove')({ latlng: { lat, lng }, containerPoint: { x: 400, y: 300 }, originalEvent: { pointerType: 'mouse', target: null } }); return o.readout; };
}
test('G100-2: the hover over the anomaly reads signed against the average in the site unit (the real handler and unit), the temperature as before', async () => {
  const { w, o } = await mk({}, { sstAnom: true });
  o.mount('sst'); await settle(10);
  assert.equal(o.layer.field, 'ssta');
  const move = readoutOn(w, o);
  o.layer.readoutAt = () => 1.3;
  assert.equal(move(21, -158).textContent, '+2.3 °F vs. average', '1.3 C of anomaly is 2.3 F (no 32 added), signed');
  o.layer.readoutAt = () => -0.5;
  o.opts.getUnit = () => 'Metric';
  assert.equal(move(21, -158).textContent, '-0.5 °C vs. average');
  o.opts.getUnit = () => 'US';
  o.setSstAnom(false); await settle(10);
  assert.equal(o.layer.field, 'sst');
  o.layer.readoutAt = () => 22.4;
  assert.equal(move(21, -158).textContent, '72.3 °F', 'the temperature readout is unchanged');
});

test('G100-2: the anomaly is drawn with its own colours (zero near white) and clipped at the coast like the temperature', async () => {
  const { w, o } = await mk({}, { sstAnom: true });
  const luts = []; const sf = o.layer.setFrame.bind(o.layer); o.layer.setFrame = function (fr, g, field, fdef, lut) { luts.push([field, lut]); return sf.apply(null, arguments); };
  o.mount('sst'); await settle(10);
  const [field, lut] = luts[luts.length - 1];
  assert.equal(field, 'ssta');
  assert.deepEqual(Array.from(lut), Array.from(w.I.buildLut('ssta', w.I.ANOM_FDEF.legend)), 'the diverging LUT, not the thermal one');
  assert.notDeepEqual(Array.from(lut), Array.from(w.I.buildLut('sst', w.I.SST_FDEF.legend)));
  assert.equal(w.I.CLIP_FIELDS.ssta, true, 'the anomaly is clipped at the GSHHG coastline as the temperature is');
});

test('G100-2: an anomaly store left on an older day (its re-read failed) is never drawn under the newer Day line', async () => {
  const { o, net } = await mk({}, { sstAnom: true });
  o.mount('sst'); await settle(10);
  assert.deepEqual([o.layer.field, o.sstA.manifest.run], ['ssta', '20261215']);
  net.m = sstDay('20261216'); net.failAnomFrame = true;
  o._checkRun(); await settle(10);
  o.mount('sst'); await settle(10);
  assert.equal(o.sst.manifest.run, '20261216');
  assert.equal(o.layer.field, 'sst', 'the temperature of the new day, not the old day\'s anomaly');
  assert.equal(o._sstAnomFailed, true);
});

test('G100-2: leaving SST for another observation releases the anomaly\'s cells too (one cap for both products)', async () => {
  const { o } = await mk({ sat: true }, { sstAnom: true });
  o.mount('sst'); await settle(10);
  assert.equal(o.layer.field, 'ssta');
  let rel = 0; const r = o.sstA.release.bind(o.sstA); o.sstA.release = () => { rel++; r(); };
  o.mount('sat'); await settle(10);
  assert.ok(rel >= 1, 'the anomaly\'s cells go when the Satellite waves entry is picked');
});
