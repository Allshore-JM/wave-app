# G101: the SST layer's "Anomalies" box on the LIVE test site — adversarial review record

Reviewer: one fresh agent (Opus 5.5, reviewer G101: the live test site), 2026-12-17, against
https://wave-app-clean.onrender.com (Render, branch `test` @ 0719351, `overlay.js?v=2.35.0`, `SST_ANOMALY` set by
`wsgi.py` for the test site only) and the bucket's day 2026-12-15 (`sst/v1/latest.json` -> `manifest-20261217T052549Z.json`,
build `20261217T052248Z`). Read-only: nothing pushed, merged or changed on Render or GitHub; no code fixed.

Method: the served `overlay.js` was fetched and compared byte for byte with `origin/test` (equal), and the anomaly code of
`origin/test` with the page branch's `e931520` / `claude/project-thread-prswg4` (the only anomaly-related differences are
the template / `app.py` lines that add the test branch's other flags; see #3 for the one credit difference). The site was
driven in the desktop app's Chromium pane at 1280 x 800, 360 x 780 and 320 x 640 (emulated phone): the real select, the
real checkbox (click and Space from the keyboard), the real hover readout, the Settings unit select (US / Metric), map
moves to zoom 4-11 (Hawaii, Peru, the Gulf Stream, the SE US shelf, the Canadian Arctic, the antimeridian), Wind / Wave
height / Satellite / Radar / Bathymetry / Off and back, GFS -> ECMWF -> GFS, reload with the box on, `?ovdebug=1`, the
folded panel. Faults were injected from the page with a `fetch` wrapper: anomaly cells refused, every anomaly file refused,
every anomaly request hanging until aborted, anomaly requests delayed 2 s (for tick / untick races); the anomaly store's
day was dropped (`abortAll`, `_dropDay`) to stand in for a fresh page. Readouts were checked through the layer's own
`readoutAt` and `sstAnomReadout` / `unitOf` (from `_internals`) and against the real hover element. Data: `latest.json`,
the manifest's `anomaly` block, `stats-…json`, `t0.png` and `anom/t0.png` decoded in Python (code -> deg C by the
manifest's encoding), the shift object `sst/shift-v1/oisst-1991-2020.npz` (meta read; no pickle), NDBC realtime files of
four buoys, and one MUR point from CoastWatch ERDDAP (`jplMURSST41`). Scratch: the session scratchpad's `g101/`.

| # | Sev | Finding | What I did, saw, expected | Evidence | Likely cause and fix |
|---|---|---|---|---|---|
| 1 | P3 | **The day's most striking anomaly, a saturated "≥ +14.4 °F" band along the whole SE US shelf (NE Florida to Cape Hatteras), is a MUR error of about +7 C, not a warm sea.** Not a page or job bug: the site draws MUR faithfully; the anomaly view turns a source error that is easy to miss in the temperature colours into the loudest feature on the map. | Hovered / sampled at zoom 9 (tier 2) at the buoys: 41112 Fernandina (30.71 N 81.29 W) temperature 24.56 C, anomaly +6.74 C ("+12.1 °F vs. average"); 41033 Fripp nearshore (32.28 N 80.41 W) 23.95 C / +6.78 C; 31.25 N 81.2 W +7.95 C; the t0 frame clamps at +8 C over 31-32.75 N, 81-81.75 W. The buoys' own water temperature for the same morning (NDBC realtime, 2026-12-15 06-12Z): 41112 17.7-17.9 C, 41033 16.2-16.3 C; 41004 offshore 23.0 C vs MUR 25.2 C. MUR itself (ERDDAP `jplMURSST41`, 2026-12-15T09Z, 32.28 N 80.41 W): 23.936 C, mask 1. Implied normal (temperature minus anomaly) ~17 C, plausible, so the anomaly arithmetic is right; the temperature is wrong. Expected: none from the code; worth the owner knowing before he reads the map as news. The SST credit's "near the coast it can be about 1 C (2 F) off" understates a day like this. | screenshot of the shelf at zoom 7 (`tool-results/mcp-Claude_Browser-blob-1797486975012-4hfr8i.jpg`); readouts in this record; NDBC `realtime2/41112.txt`, `41033.txt`, `41004.txt` | Source data. Optional, job side: a QC line in the run summary (not a mask) where MUR departs from OISST-day or from NDBC by more than a few degrees over a large coastal area (`tools/model_frames/sst.py` near the anomaly build, ~559-562); or nothing and a sentence in the sheet ("a red band hugging one coast for one day is more often a MUR error than a heat wave; check the buoys") |
| 2 | P3 | **Positive anomalies over water at the freezing point: the implied normal is below seawater's freezing point.** | Canadian Arctic, 77.75 N 84.5 W, zoom 8 (tier 2): temperature readout "28.8 °F" (-1.80 C), anomaly "+2.1 °F vs. average" (+1.18 C), i.e. a normal of -2.98 C, which open sea water cannot have. On the t0 frame: of 24 177 water nodes at or below -1.6 C, 519 have an anomaly above +0.3 C, 113 above +0.5 C (max +1.26 C); 217 nodes give an implied normal under -2.2 C (min -3.11 C): north of Greenland (80 N 50 W), the Archipelago (75 N 90 W), Hudson Bay / Foxe Basin. The shift is 0 there (no OISST cell: `fill` zeroes it), so the values are MUR's own `sst_anomaly` under / at the ice edge. Expected: no positive anomaly where the water is at the freezing point (the readout's "vs. average" is not meaningful there). Small areas, but it is exactly the "sea-ice edge" a careful reader will probe. | `anom/t0.png` + `t0.png` decoded (`g101/` scratch); live readouts above | Job: after `apply_shift` (`tools/model_frames/sst.py:562`), cap the anomaly so the implied normal is not below -1.9 C (anomaly <= T + 1.9 C), or blank the anomaly where T <= -1.7 C (MUR's ice-covered value); count it in the stats like the clamps |
| 3 | nit | **The test site's `overlay.js` is not the page branch's: its SST credit says "via NOAA CoastWatch ERDDAP"** although the data comes via NASA PO.DAAC (manifest `source.via`), and production and the page branch already say PO.DAAC (49c95ec5). The anomaly code is the same on both (diffed), so nothing reviewed here is affected; the test branch is an older base plus other features (nearshore, bathy limits). | Hovered the credit on the test site: "… via NOAA CoastWatch ERDDAP; tiled and rendered by Allshore Surf …" (also with the anomaly's baseline sentence appended). `git diff e931520 origin/test -- static_overlay/overlay.js`: the credit line, `SST_STALE_DAYS`' comment, `BATHY_MAX_REGIONS`, the nearshore layer. | served file == `origin/test:static_overlay/overlay.js` (cmp); line 182 there | Never promote the test branch's `overlay.js` wholesale; ship the anomaly from `claude/project-thread-prswg4` (as planned). Optionally bring the test branch's credit up to date |
| 4 | nit | **A failed anomaly load is not announced to a screen reader.** | Ticked with the keyboard (focus stays on the box, as designed) while every anomaly file was refused: the line "Anomalies unavailable: showing temperature." appears under the box, but it is neither in the box's `aria-describedby` (that is `#ovAnomNote`) nor spoken through the overlay's `role="status"` (`_say` is not called), so a keyboard / screen-reader user hears nothing and the box reads as checked. (The other panel warnings behave the same; "loading…" is in the description but descriptions are not re-read when they change.) | live run (the `ov-warn` line present); code read: no `_say` on the pick / render path (overlay.js:8017-8063, 10876) | `_renderObs` (overlay.js:10876): also `self._say('Anomalies unavailable: showing temperature.')` when the warning is added after a pick (once per failure), or give the warning an id and add it to the box's `aria-describedby` |
| 5 | nit | **Unticking while the anomaly's first load is on its way redraws the temperature that is already on the map.** | Anomaly requests delayed 2 s, store emptied, five clicks 150 ms apart (on, off, on, off, on): `_sstDraw` ran `sst, sst, anom` — the two "sst" draws are full `setSource` + `setFrame` redraws of the product already shown. The end state was right (one anomaly draw, box checked, legend / credit / layer `ssta`). Harmless; a little work on a phone. | `_sstDraw` wrapped in the page, timestamps 496865 / 497198 / 498737 ms | `setSstAnom` (overlay.js:8060): skip `_sstDraw(st)` when `st` is already the layer's source and `_sstShown` matches (still `_attribute` / `render`) |
| N | nit | (a) The baseline's credit ("Baseline: NOAA OISST v2.1 1991-2020 normal (NOAA PSL)") lives only in the link's `title`: on a phone it cannot be seen; the visible note names the period only. Same pattern as MUR's own details, so acceptable; noted because the brief asked. (b) The credit says "Baseline: NOAA OISST … normal" while the fine structure of the baseline is MUR's 2003-2014 climatology shifted to 1991-2020 (the manifest's `baseline.source` says so; the client shows `credit`). Accurate enough for a tooltip. (c) G100-7 predicted the note wraps under ~345 px; in Chromium at 320 x 640 (coarse pointer) the row and note fit on one line (label 77 px + note 170 px in a 252 px row). Safari not tried. | — | wording only |

No P0, P1 or P2. Nothing in the page puts the wrong product under the wrong legend, the wrong day under the Day line, or a
stale readout on screen; every fault I could inject degraded to the temperature with the stated line.

## Held up (checked live on the test site)

- **Tick / untick**: map, legend (-9 -6 -3 0 +3 +6 "+9 °F"; Metric -5 -3 0 +3 "+5 °C"), isolines (`_contourCfg` US
  `{step 2, per 1.8, off 0, zero}`, Metric `{1, 1, 0, zero}`), credit title and folded label ("SST anomaly · Tue, Dec. 15"
  / "SST · Tue, Dec. 15") switch together; `sstAnom` saved in the tab's session state; untick gives back 40 … 95+ °F.
- **Keyboard**: Space on the focused box toggles; focus stays on the (re-rendered) box; 7 Spaces in a row end consistent
  (box, `sstAnom`, layer field, legend, credit all agree); the label is "Anomalies", `aria-describedby="ovAnomNote"`, one id.
- **Readout**: hover over sea "-0.4 °C vs. average", over Oahu's interior nothing; readout values match the decoded t0
  frame within the bilinear distance (e.g. 41 N 52 W -3.55 C vs node -3.46; -8 S 80.5 W +7.53 vs +7.50); "≥ +14.4 °F" /
  "≥ +8.0 °C" off Peru at tiers 0 and 2 (21 of 49 points in a zoom-9 view), where t1 / t2 cells go to +9.7 C; the
  formatter swept over -9..+9 C in 1e-5 C steps in both units: never "-0.0", "+0.0" or NaN; ends "≤ -14.4 °F", "≥ +14.4 °F";
  continuous across the antimeridian (179.97 / 180.01 E). G100-6 fix: a readout showing when the box is toggled from the
  keyboard is hidden by the switch.
- **Metric**: the unit change re-renders the legend and the readout ("-3.5 °C vs. average") with the anomaly shown.
- **Zoom 8-11 at coasts** (Oahu, Peru, Georgia): tier 2 cells load (`?ovdebug=1`: "sst anomaly: ok 20261215, cells 0.6 MB …,
  shown anom"), land stays clear (the temperature's GSHHG clip), the temperature's cells are released while the anomaly is
  shown and vice versa (one cap).
- **Overlay / model switches**: Wind, Wave height, Satellite, Radar, Bathymetry, Off and back to SST: the anomaly's cells
  are released (0 bytes) on every leave, its credit leaves with it, the tick is kept and the anomaly returns on SST;
  GFS -> ECMWF -> GFS on Wave height and back: the same.
- **Reload with the box on** (desktop and 320 px): the anomaly is drawn after load; `ss` keeps `sstAnom: true`.
- **Network faults**: refused anomaly cells: the map falls back to the anomaly's t0 frame (no warning, same as the
  temperature); every anomaly file refused: "Anomalies unavailable: showing temperature.", temperature legend and plain
  credit, folded label "SST · …"; untick / tick after the network returns: recovers at once. Hanging anomaly requests on a
  mount with the box saved on: "Loading" ≤ 3 s, then the temperature with "loading…" beside the box, then at ~15 s
  (watchdog) the warning (G100-5 fix). Cold load + five clicks in 600 ms: one anomaly draw (G100-4 fix; see #5).
- **Phones**: 360 x 780 with both warnings forced (failure + "data is 6 days old"): the details fit, no overflow; 320 x 640:
  row on one line, legend ticks readable, no horizontal scroll (scrollWidth 320). Folded panel at 320: one line, no
  detached box (`ui.anomBox` null; G100 N-c fix).
- **Console**: no errors during the whole session.
- **Data**: `latest.json` -> day 2026-12-15, run 20261215, `complete: true`; the `anomaly` block: range [-8, 8], t0 key in
  the same build folder as the temperature's, the same two tiers (1854 / 151 cells; filled counts equal to the
  temperature's, 1 583 100 / 121 028), t0 valid nodes identical to the temperature's (602 473, no node in one and not the
  other); baseline `{name "1991-2020", years [1991, 2020], credit "Baseline: NOAA OISST v2.1 1991-2020 normal (NOAA PSL)"}`,
  the same text in the shift object's meta. Stats: t0 anomaly -7.65 .. +9.68 C, 231 nodes clamped high (Peru / Ecuador
  coast, the SE US shelf of #1, a Gulf Stream ring at 40 N 67.7 W), none low; shift applied -2.05 .. +1.40 C. Global mean
  anomaly +0.62 C; Niño 3.4 box +3.4 C, Niño 1+2 +6.1 C (a strong El Niño pattern, consistent across the whole
  equatorial band; the implied normals there are plausible: 20.8 C off central Peru, 25.5 C off Oahu, 17.3 C at 41 N 52 W).
  Cache headers: pointer `max-age=300`, manifest and frames `immutable`; CORS for the test origin.

## Not done

- Safari / iOS and a real phone (the long-press readout was passed by the owner's sheet in Chromium only).
- A day rollover live (the bucket held one day during the review); the G100-1 fix is covered by its suite.
- ERDDAP answered only one of six MUR point queries (timeouts); #1 rests on that point, three NDBC buoys and the
  manifest's own values.

## Fix round (2026-12-17, Opus 5.5; overlay asset 2.35.1)

- G101-4 (nit, a11y): the failure warning has an id (`ovAnomWarn`) and joins the box's `aria-describedby`; it is also
  said once through the status region per failure (`_sstAnomFailSaid`).
- G101-5 (nit): `setSstAnom` skips `_sstDraw` when the picked product is already the one shown. The two flow tests that
  pinned the old redraw (`G100-4`, `C3`) now expect no redraw of the temperature.
- G101-1 and G101-2 (P3, job side): not changed here. They are data-quality items for the daily job (MUR's coastal warm
  bias on the SE US shelf; positive anomalies at the freezing point). Proposed as a follow-up job change, with its own
  review and the owner's go-ahead for production.
- G101-3 (nit): the page ships from `claude/project-thread-prswg4` (PR 9), never from `test`'s `overlay.js`.
- G101-6 (nits): left as is (the approved mock and wording).

Suites: `node --test tests/overlay/` 824 pass; `pytest tests/test_overlay_flag.py` 29 pass.
