# G100: the SST layer's "Anomalies" box, the client (page side) — adversarial code review record

Reviewer: one fresh agent (Fable 5.2, reviewer G100: the page side), 2026-12-17, on `claude/project-thread-prswg4` @ 8f58c17
against production `origin/Live-Buoy-Update`: `static_overlay/overlay.js` (`ssta`, `ANOM_FDEF`, `validSstAnomaly` /
`validSstTiers`, `SstStore(root, product)`, `_sstPick` / `_sstDraw` / `setSstAnom`, `sstAnomReadout`, `sstAnomAttribution`,
the `ov-anomrow` row in `_renderObs`), `app.py` (`_sst_anomaly_enabled`, `OVERLAY_ASSET_VERSION` 2.35.0),
`templates/index.html` (`var SSTA`, `sstAnomaly: SSTA`), `tests/overlay/sst_anom.test.js`, the three new tests of
`tests/overlay/panel.test.js`, `tests/overlay/bootstrap.test.js`, `tests/test_overlay_flag.py`. Nothing was fixed.

Method: the diff and the code around it read end to end (the store's `load` / `recheck` / `release` / `abortAll`, the
layer's `setSource` / `setFrame` / `_contours` / `composeTile`, `_mountObs`, `_checkRun`, `refresh`, the readout's
`show()`, `_obsShell`); the suites run (`node --test tests/overlay/{sst_anom,panel,sst,sst_timers,bootstrap}.test.js`:
153 pass; `pytest tests/test_overlay_flag.py -k "not module_unit"`: 28 pass); the real `Overlay` driven through mounts,
ticks, races, Off / On and a daily publish in the playback suite's world (`helpers.js` = its sandbox sliced out, plus a
fake bucket serving both stores): 6 defect proofs (each FAILS while its defect is present) and 7 confirmations (pass) in
`proofs.test.js`; the real layer drawing an anomaly frame (`tile.js`: colours, lines); the JOB's own synthetic day
(`tests/model_frames/test_sst_anomaly._build`, anomaly = 0.5 + lat / 30 + c) written to disk and read back through the
client's validators, store and sampler at all three tiers (`jobbuild.py`, `e2e.js`); a fuzz of 23 malformed anomaly
blocks; the real `render()` and `setSstAnom()` in headless Chromium with the real `overlay.css` (Leaflet stubbed: the CDN
is not reachable here, so the full page was not run) at 360 x 355, 320 x 300 and 1200 x 600 (`web/run.js`, `web/focus.js`,
ten screenshots); 19 hand mutants of `overlay.js` on a scratch copy against the feature's suites (`mutants.js`).
Scratch root: `/tmp/g100/`.

| # | Sev | Finding | What I did, saw, expected | Evidence | Likely cause and fix |
|---|---|---|---|---|---|
| 1 | P2 | **After the daily publish, a page that already holds the day says "Anomalies cannot be loaded right now" although the anomaly of the day on screen is in the bucket; unticking and ticking does not help.** | Mounted SST on day D (box off), moved the bucket's `latest.json` to D+1 (D's manifest and tiles still served), ticked the box. Saw: the anomaly store reads the pointer itself, loads D+1, `_sstPick` finds `a.manifest.run !== sst.manifest.run`, sets `_sstAnomFailed`, the temperature stays with the warning. Tick / untick / tick: the same (the store now holds D+1 for good). A re-mount within 30 min of the temperature's load and before the 30-min check has noted the new day: still the same. Expected: the anomaly of day D (the Day line's day), whose block and keys are in the manifest already in hand. Who meets it: any tab that showed SST before the day's publish and ticks the box after it (first tick, or any tick more than 30 min after the anomaly store's last read); it lasts until a re-mount after the 30-min check. No wrong data: only a false failure, and the feature refused. | `proofs.test.js` F1, F1b (fail: `_sstAnomFailed === true`, field `sst`); `explore.js` steps 4-6 | `_sstPick` (overlay.js:7996-8008) loads the anomaly through `SstStore.load` (1489-1534), which re-reads `latest.json` and the manifest on its own: two stores, two pointers. Fix: give the anomaly store the temperature's pointer and manifest (an `adopt(ptr, manifest)` that only decodes `manifest.anomaly.tier0`), so the two can never be on different days; this also drops the second pointer and manifest read on every first tick (three requests become one) |
| 2 | P3 | **The tests do not prove several of the feature's claims: 15 of 19 hand mutants pass the suites.** | Survivors: M2 the readout hook removed (the hover reads "2.3 °F", no sign, no "vs. average"); M3 the credit never names the baseline; M4 `setSstAnom` without its `sstAnom !== on` guard; M6 another day's anomaly accepted by `_sstPick`; M8 `ssta` out of `CLIP_FIELDS` (the anomaly drawn over land); M9a / M9b / M9c the anomaly's cells not released on leaving for another observation / a model, its load not stopped on Off; M17 the saved choice never restored; M20 the anomaly drawn with the temperature's LUT; M22 a mount never draws the anomaly (`_loadSst` skips `_sstPick`); M23 `setSstAnom` never redraws; M25 `_contourCfg` ignoring the product shown (the anomaly's lines with the temperature's 32 °F offset: the test's US assertion is made only for the temperature, its Metric one is the same for both, and the draw test's tuple leaves `off` out although its message says "no offset"); M26 a `+ 32` in the anomaly unit's `f` (the readout test passes its own stand-in units, not `unitOf('ssta')`); M27 the anomaly cells sampled over the temperature's range (only tier 0 is sampled). M29 is equivalent (`validateGrid` reads only the range's sanity). Killed: M24 (legend), M28 (failure flag), M30 (block required). No test mounts the layer or calls the real `setSstAnom` while mounted (the panel test replaces it; the other sets `abort = null`). | `mutants.js` output (run with `--test-concurrency=1`) | `sst_anom.test.js`: a mounted world (the playback suite's, as `proofs.test.js` C1-C7 use) for the mount with the box saved on, the tick / untick in place, the pending-load races, Off, the leave; the real `unitOf('ssta', …)` in the readout test; `off` in the contour tuple and a US assertion for the anomaly; a cell-tier sample; `CLIP_FIELDS.ssta`; `_attribution()` with the anomaly shown |
| 3 | P3 | **`sstAnomAttribution` builds markup with `String.replace` and a replacement STRING: `$\``, `$'` and `$&` in the manifest's `baseline.credit` are expanded.** | `sstAnomAttribution({ credit: 'NOAA $\` normal' })` returned markup with 15 double quotes and two `<a ` (the template has 8 and one): the text before the match, with its own `"` and `<a href=`, is pasted inside the `title` attribute, which then closes early. The strip of `" < > &` runs before the replace, so it does not help; the test's title "quotes and brackets never reach the markup" is not true for these inputs. Not a script injection (only the module's own text is inserted) and the job's credit has no `$` today; a robustness hole on text from the bucket. | `proofs.test.js` F2 | overlay.js:185-188: pass a function (`.replace('">NASA MUR SST</a>', function () { return … })`) or concatenate; also cap the credit's length |
| 4 | P3 | **With the box saved on, the temperature is not shown until the anomaly has loaded or failed.** | Mounted with `sstAnom` saved and the anomaly's requests silent: the panel stays "Loading Sea surface temperature…" and the map empty although the temperature's frame and the coastline are in hand; the fallback ("showing the temperature") comes only when the anomaly's watchdog fires (15 s per silent step). Expected (README: "falls back to the temperature"): either is defensible, but before this feature SST appeared in about a second, and a slow or blackholed anomaly now costs the reader the whole layer for that time. | `proofs.test.js` F5 (state `loading`, `hasFrame() === false` while the anomaly is on its way) | `_loadSst` (7975-7992) awaits `_sstPick` before the first draw. Options: draw the temperature at once and switch in place when the anomaly lands (as a tick does), or give the anomaly's first load a shorter budget on a mount |
| 5 | P3 | **Tick, untick, tick while the first load is on its way: the anomaly is drawn twice when it lands.** | Both pending picks share the one `A.load` promise; both pass `self.sstAnom !== on` (on is true again), so `_sstDraw` (a full `setFrame` redraw), `_attribute` and `render` run twice. Harmless but wasteful on a phone. | `proofs.test.js` F3 (frames `sst, ssta, ssta`) | `setSstAnom` (8020-8034): a pick counter (`var n = ++this._sstPickN` … `if (n !== self._sstPickN) return`) instead of comparing `on` |
| 6 | P3 | **The readout on screen survives the switch.** | A readout showing (the pointer resting over water, the box toggled from the keyboard; or within the touch readout's linger): after the switch it still says "72.3 °F" over the anomaly map (or "+2.3 °F vs. average" over the temperature) until the next move. `refresh()` and `_mountObs` hide it in the same situation (G54 #4 was the same miss for the gridded map). | `proofs.test.js` F4 | `_sstDraw` (8010-8018): `if (this.readout) this.readout.hidden = true;` |
| 7 | P3 | **Phones narrower than about 345 px: the row wraps and its note is cut.** | Chromium, 320 x 300 map, coarse pointer: "Anomalies" and "vs. 1991-2020 average for this date" need 80 + 6 + 183 px, the sheet's body is 251 px, so the note drops to a second line; the details then need 84 px of the 77 px cap and the note's lower half is hidden behind a scroll. At 360 px the row fits on one line (291 px), but with the failure warning the details need 104 px of 99 (the warning's second line is cut), and with the stale-day warning too 126 of 99. Scrollable, so nothing is lost, only clipped at rest. | `web/shot6.png` (320), `web/shot2.png`, `web/shot3.png` (360, warnings); `web/run.js` output | overlay.css:158-161: a shorter note in the sheet ("vs. 1991-2020 average"), and / or a one-line warning in the sheet ("Anomalies unavailable; showing temperature.") |
| N | nit | (a) README says a day without an anomaly block "falls back to the temperature with 'Anomalies cannot be loaded right now…'": the code shows no row and no note on such a day (the choice stays saved and silently returns with the next day that has one; the suite's own test asserts "nothing failed"). The README is the one to correct, or the folded-away choice deserves a line. (b) Between a tick and the anomaly landing nothing says it is loading (the box is checked, the legend and map are still the temperature's; up to the watchdog on a dead link). (c) `fold()` (overlay.js:10871) clears `ui.gridBox` and the other parts but not `ui.anomBox`: a folded panel keeps a detached checkbox there (`setSstAnom` then sets `.checked` on it; no effect). (d) The legend's ends read "-9" and "+9 °F" while the colours saturate there and the readout goes to ±14.4 °F: no "≤" / "+" mark at either end (the owner's ticks; said here only because the temperature's top reads "95+ °F"). (e) The debug block (`ovdebug`, overlay.js:9146) lists the temperature store only. (f) A failed anomaly is not retried by the 30-min check or a unit change, only by a tick or a mount (acceptable; the note says "right now"). | — | wording / small changes |

No P0 and no P1: the anomaly is never drawn under the temperature's legend or the reverse (the layer's field, the legend,
the lines, the credit and the readout all follow one switch made in one synchronous block), never another day's under the
Day line, never with the temperature's 32.

## Fix round (2026-12-17, Opus 5.5; overlay asset 2.35.0, not yet served anywhere)

| # | Fix |
|---|---|
| 1 | The anomaly store follows the temperature's day: `SstStore.load(force, given)` takes the temperature's pointer and manifest (`_sstPick` passes `{ptr, m}` of the store on screen), so a day published in the meantime never makes the anomaly another day than the Day line; only the anomaly's frame and cells are fetched. A load for another day waits for the one in flight, then loads. |
| 2 | New tests: `tests/overlay/sst_anom_flow.test.js` (the real controller in the playback suite's stubbed world, `tests/overlay/sst_anom_world.js`, from this review's proofs): the G100 regressions, C1-C7, the hover through the real readout handler and `unitOf('ssta')`, the LUT and the coast clip, an older-day anomaly never drawn under a newer Day line, the release on leaving for another observation; `sst_anom.test.js`: the 0.05-degree cells sampled over the anomaly's range. Both files are now in coast-build's Node list (`sst_anom.test.js` had been left out of CI). Mutants (`/tmp/g100/mutants2.js`, 23 incl. 4 new for the fixes): all killed except M29 (equivalent, as found). |
| 3 | `sstAnomAttribution` replaces with a function: no `$` patterns from the manifest's text. |
| 4 | Only the newest pick draws (`_sstPickTok` / `_sstPickIs`): tick, untick, tick while loading draws once. |
| 5 | A mount with the box saved on waits up to `SST_ANOM_WAIT_MS` (3 s) for the anomaly, then shows the temperature meanwhile and swaps when the anomaly lands (only if it is still the newest pick). |
| 6 | `_sstDraw` hides the readout when the product changes. |
| 7 | The failure line is shorter ("Anomalies unavailable: showing temperature.", one line at 360 px). The note keeps the owner's approved wording; under ~345 px it still wraps (the site's smallest checked phone is 360 px). |
| N | (a) README corrected (no row on a day without the block). (b) The note reads "loading…" while the anomaly loads. (c) `fold()` clears `ui.anomBox`. (d) Legend ends: left as the owner's approved ticks. (e) `?ovdebug=1` lists the anomaly store. (f) Unchanged (a tick or a mount retries). |

Reviewer's proofs after the fixes: F1, F1b, F2, F3, F4, F5 pass (as regression tests in `sst_anom_flow.test.js`); C2's
request count changed with fix 1 (one anomaly request, its frame). Suites: sst_anom 12, sst_anom_flow 17, panel, sst,
sst_timers, bootstrap pass.

## Held up

- **Scale and colours through the real layer** (`tile.js`): a frame linear in latitude drawn with `setFrame(…, 'ssta',
  ANOM_FDEF, …)`: 0 is (247, 242, 240) / (241, 244, 246) either side of the white knot; +5 C = #67001f, -5 C = #053061;
  ±8 C the same (saturated); +2.5 / -2.5 the mid reds / blues. `_lo` / `_hi` = -8 / 8, `_legend` = -5 / 5, clipped at the
  coast (`CLIP_FIELDS.ssta`; `setFrame` recomputes `_clip`).
- **Units as a difference**: `unitOf('ssta', 'US')`: f(1) = 1.8, inv(9) = 5, offset 0; ticks -9 -6 -3 0 +3 +6 "+9 °F" at
  0, 1/6, … 1 and -5 -3 0 +3 "+5 °C"; `_contourCfg` with the anomaly shown: `{ step 2, per 1.8, off 0, zero }` in US, `{ 1,
  1, 0, zero }` in Metric, and the temperature keeps `off 32`; the real `_contours`: lines at 0, ±4, ±8, ±12 °F and 0, ±2,
  ±4, ±6 °C at tile zoom 2 (the coarse interval), the zero line present in both; a plateau at the clamp is not inked.
  Leaving for a model field gives the model's settings again (C7). `refresh()` (the Metric / US switch) re-renders and
  resets the lines from `_contourCfg()` with the product shown.
- **Readout text**: "+2.3 °F vs. average", "-1.0 °C", "0.0" for ±0.03 C in Metric and never "-0.0"; "≥ +14.4 °F" from
  8 - 1e-9, "≤ -14.4 °F" at -8; cell values beyond ±8 are clamped to codes 1..255 by the sampler and read "≥" / "≤"; a
  missing value (code 0) or land gives no readout (the layer's own `readoutAt`).
- **The job's day through the client** (`e2e.js`): the manifest of `S.build` (with and without a shift, without an
  anomaly) passes `validSstManifest`; `validSstAnomaly` is true with the block (also the dry run's "2003-2014" baseline),
  false without; the anomaly store loads `anom/t0.png` and its two tiers; 45 points at tiers 0, 1 and 2 read within
  0.03 C of 0.5 + lat / 30 + c; the readout at 21.2 N: "+2.2 °F" (c = 0) and "+3.5 °F" (c = 0.75) at every tier.
- **Validation**: 23 malformed blocks (null, a number, a string, an array; baseline a string, name an array or with a
  newline; range as strings or 8.0001; tiers null or five; tier0 missing, its grid null, an absolute or `//` key; `..` in
  a dir; a NaN cell; units missing): `validSstAnomaly` false and `validSstManifest` still true every time, so a bad block
  only hides the row. A non-string credit gives the plain credit. An old manifest (no block): no row, no request (C5).
- **State machine** (`proofs.test.js` C1-C7): the box off costs no request; a tick makes three (see #1) and saves
  `sstAnom`; a new mount with it saved draws the anomaly with its credit; untick while the load is on its way keeps the
  temperature and the late anomaly is not drawn; Off meanwhile lands nothing and leaves the store idle; a failing
  anomaly frame gives the temperature with the flag, untick clears the flag, a re-tick retries at once and recovers
  (`_sstAnomFailed` does not stick); a newer day noted by the 30-min check moves nothing, and the next mount brings
  both stores to it; leaving for a model field releases the anomaly's cells.
- **Flag off** (C1, Chromium "flag off"): with `sstAnomaly` false and `sstAnom` saved true: no anomaly store, three
  requests as before, the temperature, the plain credit, no row; `setSstAnom(true)` is inert. `SST_ANOMALY` needs
  `SST_OVERLAY` and exactly "1" (pytest); the page differs from the flag-off page by `var SSTA = true;` alone.
- **Panel in Chromium** (real `render`, real CSS): the row sits directly under the Day line at 360 px (one line, 20 px
  box on a coarse pointer) and on the desktop; folded: "SST anomaly · Tue, Dec. 15"; the legend swaps with the product;
  Space on the focused box: checked at once, the legend follows when the load lands, the focus is on the new box after
  the re-render (class `ov-sat-box` in `FOCUS_PARTS`), Space again returns to the temperature with the focus kept; a
  click on the label text toggles; `aria-describedby` names the one `#ovAnomNote`; no page error.
- **Memory**: `_sstDraw` releases the other product's cells before attaching the new source; leaving SST and Off
  release / abort both stores. (A store still `loading` is not released, but a store can only be loading while it holds
  no cells: every path that starts its load has released it first.)
- No wall-clock dependence in the new tests (the panel tests pin the clock; the store tests use no dates).

## Defect proofs and scratch files

- `/tmp/g100/proofs.test.js` (F1, F1b, F2, F3, F4, F5 fail on the branch; C1-C7 pass), with `/tmp/g100/helpers.js`
- `/tmp/g100/mutants.js` (finding 2), `/tmp/g100/tile.js`, `/tmp/g100/e2e.js` + `/tmp/g100/jobbuild.py`,
  `/tmp/g100/explore.js`, `/tmp/g100/explore2.js`
- `/tmp/g100/web/page.html`, `run.js`, `focus.js`, `shot0.png` … `shot9.png` (finding 7)
