# G102: the SST anomaly's wider scale (-12..12 C codes, -10..10 C legend) and cmocean "balance" — adversarial review record

Reviewer: one fresh agent (Opus 5.5, reviewer G102: the scale), 2026-12-17. Page: `claude/project-thread-prswg4` @ 140e168d
(9efd2fc8 + 140e168d, diffed against ea88245): `static_overlay/overlay.js` (`RAMPS.ssta`, `KNOTS.ssta`, `TICKS` ssta,
`ANOM_FDEF`, `ANOM_RANGES`, `recode`, `validSstTiers`, `SstStore` `load` / `_dropDay` / `range`, the readout's `show()`),
`tests/overlay/sst_anom*.test.js`, `tests/overlay/panel.test.js`, `README.md`, `app.py` (2.37.0). Job:
`claude/sst-anomaly-range-12` @ 0700a0fe on production `origin/Live-Buoy-Update` @ 956c8b95 (`sst_tiles.py` `ANOM_RANGE`,
`test_sst_anomaly.py`). Also read: production's and `origin/test`'s (6a538b6a) `overlay.js` / `app.py`. Nothing was fixed.

Method: the diffs and the code around them read end to end (`decodeFrame`, `validateGrid`, `sampleGrid` at tier 0 and
the cell tiers, `buildLut` / `legendPos` / `legendTicks`, `_sstLut`, `_contourCfg`; the job's `_cut`, `cell_range`,
`quantize`); every consumer of `ANOM_RANGE` grepped on the job branch (tools, tests, workflows, README); the suites run:
`node --test tests/overlay/` (825 pass), `python -m pytest -q tests/model_frames -k sst` on the job branch in a scratch
worktree (94 pass); 10 hand mutants of `overlay.js` against `sst_anom.test.js`, `sst_anom_flow.test.js`,
`panel.test.js` (scratch `mut.js`); the colours measured against the 256-entry balance table (`g102_colour.py`,
`g102_alt.py`: stop and ramp error, CIELAB L* and dE76 (Euclidean CIELAB) of each anomaly from the zero colour, raw and
composited at the layer's 75 % over a deep-ocean satellite tone #0a1e3c, old ramp vs new); the live test site
(wave-app-clean.onrender.com, asset 2.37.0, day Tue Dec 15 = an older -8..8 C day, so the recode path) in the built-in
browser at 1280 x 800, 360 x 740 and 320 x 640, US and Metric, with readout sweeps (synthetic `mousemove` over a grid)
off Peru at zoom 3 (tier 0) and 5 (cells) and around Hawaii at zoom 6. Viewport reset to desktop, unit left on US.
Scratch root: `C:\Users\joshm\AppData\Local\Temp\claude\s\470455022851\scratchpad\`.

| # | Sev | Finding | What I did, saw, expected | Evidence | Likely cause and fix |
|---|---|---|---|---|---|
| 1 | P2 | **The near-zero range is washed out: the +-1-3 F patterns that are most of the ocean on most days are about a third as visible as on the previous scale.** | Two changes stack: the legend doubled (+-5 C to +-10 C, with +-5 C now at 20 % / 80 %, so +3 F sits at 60 % of the bar instead of 67 %), and balance's centre is a broad, gentle near white (L* 94 at 0, 74 at +-2 C) where RdBu went to saturated #f4a582 / #92c5de by +-1 C. Around Hawaii at zoom 6 (1,431 readout samples: p10 -1.0 F, p50 -0.1, p90 +1.0, range -2.4..+2.7 F) the map is a near-uniform blue-grey with faint pink; the isolines carry all the information. Expected: the owner's "see warm and cold water" to hold for the everyday +-1-3 F, not only for Peru. | dE76 from the zero colour, composited at 75 % over #0a1e3c (old RdBu -> balance as shipped): +1 F 18.3 -> 5.6, -1 F 12.7 -> 4.8, +2 F 36.2 -> 12.2, -2 F 24.1 -> 10.2, +3 F 45.9 -> 19.0, -3 F 32.5 -> 15.6; +9 F 71.4 -> 61.1. Raw (no basemap): +1 F 23.8 -> 7.2. Also, zero (#f1ecec) over the dark ocean composites to a faintly cool grey (183,185,192), nudging "no departure" toward "cold". Screenshots: Hawaii z6 at 1280 and 320 px. | A design trade, so the owner's call; balance itself can stay. Give the centre more of the bar: `KNOTS.ssta` (overlay.js:143), e.g. `[[-10,0],[-5,0.15],[-2,0.3],[0,0.5],[2,0.7],[5,0.85],[10,1]]` roughly doubles the near-zero contrast (+1 F 9.9, +2 F 21.2, +3 F 33.1, -3 F 26.9) and keeps the ends; ticks then sit at 0 / 15 / 33 / 50 / 67 / 85 % (US) — re-measure the +9 / "+18 °F" gap at 320 px (13 px today). Update the tick-position and legendPos tests (sst_anom.test.js:125, 132). Show the owner a side-by-side before choosing. |
| 2 | P3 | **On an older (-8..8 C) day the readout puts "≥" in front of exact cell values, and the same spot reads different caps at different zooms.** | Live test site, Dec 15 (old range), off northern Peru: zoom 5 (cells) readouts "≥ +15.5 °F", "≥ +17.2 °F vs. average" (71 of the swept points carry a "≥", all above the old cap); zoom 3 (tier 0, re-coded) the maximum is "≥ +14.5 °F". Expected: a cell value (never clamped: the job's cells carry their own `cell_range`, and the client only clamps at +-12) printed plainly ("+17.2 °F vs. average"), and "≥" only where the value really is the day's clamp; the cap itself printed as +14.4 °F (8 C), not 14.5 / -14.6. | `sstAnomReadout(v, {lo:-8, hi:8}, us)` for v = 9.56 C gives "≥ +17.2 °F"; the recode maps old code 255 (8.000 C) to 213 = 8.031 C ("≥ +14.5 °F") and old 1 (-8.000) to 42 = -8.126 C ("≤ -14.6 °F"). Colour: tier 0 shows 8 C (bar 92 %) where the cells show the real 9.5 C (98 %), a small step in the darkest maroon on zoom change. Transient: only days published before the job's range-12 lands. | overlay.js:10150 applies the day's range to every tier. Apply it only where it clamped: e.g. `ar && v >= ar[1] - 1e-9 && v <= ar[1] + 24/254` (within one code step of the day's top; mirrored at the bottom), else `ANOM_FDEF`; when it does apply, print the day's end (`Math.min(v, ar[1])` / `Math.max(v, ar[0])`) so the cap reads 14.4 F. Cleaner: have the readout know the tier it sampled (`tierFor` is already called by the sampler) and use the day's range at tier 0 only. |
| 3 | P3 | **The tests do not prove the readout uses the day's range, nor the balance stops.** | Mutants (10) against the three feature suites: M1 (readout back to `sstAnomReadout(v, f, u)`, ignoring `sstA.range`) **survives**; M3 (`_dropDay` keeps `range`) survives (harmless today: `load` overwrites it in the same tick); M10 (one stop, 0.75, moved by 16/255 in R and G) survives. Killed: no recode, floor instead of round, `ANOM_RANGES` without -8..8, range not stored, old knots, recode onto -8..8, the centre stop swapped for #ffffff. | `mut.js` output: "M1_readout_ignores_day_range SURVIVED", "M3_dropDay_keeps_range SURVIVED", "M10_stop_shift SURVIVED". The readout test (sst_anom.test.js ~136-147) calls the pure function only. | Add a flow test: an older-day store, hover at tier 0 on the cap (expect "≥ +14.4 °F" once finding 2 is fixed) and at a tier-1 cell past 8 C (expect no "≥"), then a new-day switch (expect +-12). Check the 256-entry balance table in as a fixture and assert `buildRamp(RAMPS.ssta)` is within 6/255 of it at every entry (the comment's own promise, overlay.js:78). |
| 4 | nit | README states superseded ranges. | Page branch README.md:1098 still gives the owner's decision as "blue-white-red, -9..+9 deg F (-5..+5 deg C)"; README.md:1120 (both branches) "t0 has the fixed code range -8..+8 deg C". The job commit changes `sst_tiles.py:39` and its test but not README:1120. | `grep -n "8\.\.+8\|-9\.\.+9" README.md` on both branches. | Job branch: README:1120 -> "-12..+12 deg C (days before 2026-12-17: -8..+8)". Page branch: add "(widened 2026-12-17 to -18..+18 F, cmocean balance)" at 1098. |
| 5 | nit | The legend's top does not say it saturates. | Values of 10-12 C (18-21.6 F) exist (the codes go to +-12; Peru's cells reach +17 F today and the El Niño may grow) and take the end colour, but the top label is "+18 °F" / "+10 °C" while the temperature's reads "95+ °F". The readout does say "≥ +21.6 °F" at +-12. | `legendTicks('ssta', ...)` top label from `unitOf('ssta').top` (overlay.js:706-707). | Optional: "+18+ °F" reads badly; leave it, or put "≥" on the end colours' readout only (already done at +-12). No action needed unless the owner asks. |

Verdict: the change is sound in its mechanics and safe to ship in either merge order. The recode is exact in its algebra
(k = (from1-from0)/(to1-to0), b = (from0-to0)/(to1-to0)*254: old 128 -> 128 = 0 C, error at most half a new step,
0.047 C = 0.085 F), runs once per decode (`decodeFrame` never caches; a same-run re-read returns before decoding), and the
day's range is set and cleared atomically with the frame; the cells need no recode (own ranges, re-expressed on
`ANOM_FDEF` by the sampler, clamped only at +-12). Job: `ANOM_RANGE` has exactly two consumers (`sst.py:581`, the t0 cut,
and `sst.py:589`, the manifest's `range`); t1 / t2 are untouched; t0's step grows from 0.063 to 0.094 C (0.17 F), well
under the 2 F isolines. Interplay: production's page (asset 2.33.1) has no anomaly reader at all, so the job publishing
+-12 changes nothing there; the test page (`origin/test` @ 6a538b6a, its ssta code identical to the branch) reads both
ranges; a tab still open on 2.35.x when the job lands would fail `validSstAnomaly` and fall back to the temperature with
the "cannot be loaded" note (test site only; the flag is off in production). Colours: the 33 stops are within 0.5/255 of
the table at their positions and the linear ramp within 5.2/255 of all 256 entries (worst at entry 44, the blue's hue
turn); lightness falls monotonically from 0 on both sides (L* 12 / 46 / 94 / 42 / 11 at -10 / -5 / 0 / +5 / +10 C);
blue-red stays readable for the common colour-vision deficiencies. Ticks: no collision anywhere I measured: 1280 px
bar 322 px, smallest gap 25 px; 360 px bar 292 px, smallest gap 15 px; 320 px bar 252 px, smallest gap 13 px (US) / 11 px
("+5" to "+10 °C"). Contours: unchanged (2 F / 1 C, coarse below z7, zero line), not crowded at Peru at z5. What I would
fix before calling it done: finding 1 is the one that matters to visitors and is the owner's call (a knots change, not a
palette change); finding 2 is small and goes away with the first +-12 day, but the fix is a line; finding 3 keeps both
honest.

## Results and scratch files

- `node --test tests/overlay/`: 825 pass, 0 fail (68 s).
- `python -m pytest -q tests/model_frames -k sst` on `claude/sst-anomaly-range-12` (scratch worktree `wt-job`, since removed): 94 passed, 960 deselected (5 min 27 s).
- Live readout sweeps: off Peru, z5: max "≥ +17.2 °F", 71 "≥" readings all above 14.4 F; z3: max "≥ +14.5 °F" (30 "≥"
  readings, all 14.4 / 14.5). Hawaii z6: 1,431 readings, -2.4..+2.7 F.
- Scratchpad: `mut.js` (mutants), `g102_colour.py` / `g102_alt.py` (colour metrics; table `cmo\balance-rgb.txt`).
