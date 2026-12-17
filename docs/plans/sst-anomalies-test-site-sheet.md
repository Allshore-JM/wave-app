# SST "Anomalies" box on the test site (owner's sheet)

Branch `test` @ 0719351 carries the page (overlay asset 2.35.0; copied from `claude/project-thread-prswg4` @ e931520).
`wsgi.py` turns `SST_ANOMALY` on for the test site only (`os.environ.setdefault`, so a Render setting still wins).
The job side is on production since PR #10 (956c8b9, 2026-12-17 05:10Z; rollback branch `prod-pre-ssta-job`).
Production's page is unchanged: there `SST_ANOMALY` is unset and the page is byte-identical to before.

## What the data looks like (so a thin picture is not a bug)

- The anomaly is MUR's own 1-km anomaly (against MUR's 2003-2014 average) moved onto NOAA's 1991-2020 average for the
  date by a 0.25-degree correction built once from NOAA OISST (`sst/shift-v1/oisst-1991-2020.npz` on the bucket).
  The correction is small: about +0.03 C on average, mostly -0.16..+0.23 C, at most about -2.5 / +3.1 C on a few
  days near sea ice and in the Gulf Stream and Kuroshio.
- One analysis day, the same as the temperature's ("Day: ..."); MUR lands about a day and a half behind the clock.
- Colours saturate at -9 / +9 F (-5 / +5 C); the readout goes to -14 / +14 F (-8 / +8 C), with "≥" / "≤" past that.
- A day published before the correction existed has no anomaly: the box is not shown on that day.

## Desktop checks (1280 x 800)

- Map overlay -> "Sea surface temperature": under "Day: <weekday>, <month>. <d> (daily analysis)" the row
  "☐ Anomalies   vs. 1991-2020 average for this date".
- Tick it: the map turns blue / white / red; the legend becomes -9 -6 -3 0 +3 +6 "+9 °F" (Metric: -5 -3 0 +3 "+5 °C");
  isolines every 2 F (1 C), the zero line among them. Untick: the temperature and its scale come back as before.
- Hover the sea: "+2.3 °F vs. average" (never "-0.0"); land stays clear (the coast clip is the temperature's).
- Zoom in to a coast (zoom 8+): the 1-km detail sharpens as with the temperature.
- Fold the panel: "SST anomaly · <day>". The map credit's title names the baseline.
- Reload: the tick is kept for the tab; a page opened with it on shows the anomaly (or the temperature for up to 3 s,
  then the anomaly when it lands).
- Switch to another overlay and back: the choice is kept; nothing of the anomaly stays on the map.

## Phone checks (375 and 360 px, Safari and Chrome)

- The row fits on one line with the box; the note may wrap to a second line under ~345 px (kept: the approved wording).
- Long press the sea: the anomaly readout. No horizontal scroll.

## When something is wrong

- "Anomalies unavailable: showing temperature." under the box: the anomaly's files did not load (check
  `https://models.allshoresurf.com/sst/v1/latest.json`, then the manifest's `anomaly` block).
- No row at all: the day on the bucket has no anomaly block (the job's run summary says why), or `SST_ANOMALY` /
  `SST_OVERLAY` is off on the service.
- Write down: the browser, the day shown, the place, what the readout said. The live-site review goes into
  `docs/reviews/sst-anomaly-G101-test-site.md`.

## Results of Claude's pass (2026-12-17 ~05:45Z, test site @ 0719351, day Tue, Dec. 15)

Chromium (the desktop app's browser pane), emulated sizes. Safari on a real phone is still Josh's to try.

| Check | Result |
|---|---|
| 1280 x 800: row and note under "Day:" | Pass: "Anomalies  vs. 1991-2020 average for this date" |
| Tick: map colours over the sea | Pass: blue / white / red; Hawaii zoom shows patches of about -2 to +2 F; the world view shows the warm equatorial Pacific band and cool patches, land clear |
| Legend | Pass: -9 -6 -3 0 +3 +6 +9 °F; untick gives back 40 50 60 70 80 95+ °F |
| Hover the sea | Pass: "-2.0 °F vs. average", "+0.7 °F vs. average"; nothing over land |
| Fold the panel | Pass: "SST anomaly · Tue, Dec. 15" |
| Switch to Wind and back | Pass: wind legend shows, no anomaly left on the map; back on SST the tick and the anomaly return |
| Reload | Pass: the tick is kept for the tab (`sstAnom: true`) and the anomaly shows |
| 375 x 812 | Pass: row and note on one line, no horizontal scroll (scrollWidth 375) |
| 360 x 780 | Pass: row and note still on one line, no horizontal scroll (scrollWidth 360) |
| Long press the sea (touch, 360 px) | Pass: "+1.5 °F vs. average" after the 450 ms press |
| Console | No errors |
