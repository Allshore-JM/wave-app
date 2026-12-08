# NOAA GFS Wave Table View Web App

This repository contains a Flask web application that fetches the latest NOAA GFS wave `.bull` file for any available buoy station, parses the data, and displays it in the same format as the **Table View** worksheet from an Excel file provided by the user. The output includes a metadata row, two header rows (parameter names and units), a blank row, and the data rows.

## Features

- **Buoy Dropdown**: The home page includes a dropdown menu preloaded with all NOAA GFS stations available in the `.bull` directory. You can select any buoy station to view the latest model data.
- **Automatic Run Detection**: The application automatically determines the most recent model run (18z, 12z, 06z, or 00z) by probing the NOAA directory structure for the selected date and hour. If the latest run isn't available, it falls back to earlier runs.
- **Excel-Style Table**: The data is formatted to mimic the two-level header structure found in the provided Excel **Table View** sheet, including a metadata row for cycle information and units row for each parameter. A blank separator row is also included for clarity.
- **Download as Excel**: You can download the displayed table as an Excel file. The download preserves the two-level headers and units row.
- **Deployment-Ready**: The repository includes a `requirements.txt` file and a `README.md` with instructions for deploying the web app on [Render](https://render.com) or running locally.

## Getting Started

### Local Development

To run the app locally, first install the dependencies and then run the Flask server:

```bash
pip install -r requirements.txt
python app.py
```

The app will be available at `http://127.0.0.1:5000` in your browser. From there, select a buoy station to load the latest wave forecast and view it in table format or download as Excel.

### Deploy to Render

Follow these steps to deploy the web application on [Render](https://render.com):

1. Create a new account or log in to your Render account.
2. Fork this repository or push the files in this directory to your own GitHub repository.
3. In Render, create a **New Web Service** and connect it to your GitHub repository.
4. Set the following options:
   - **Environment**: Python 3.x
   - **Build Command**: *(leave blank)*
   - **Start Command**: `gunicorn app:app`
5. Click **Create Web Service** and wait for deployment to complete. Render will build your app and provide a public URL.

Once deployed, navigate to the provided URL to access the app. The site will allow you to choose from the list of available buoys and view the latest data.

## File Structure

- `app.py` — The main Flask application. It includes the routes for the home page and Excel download, the logic to detect the latest model run, fetch `.bull` files, parse them, and format the output.
- `requirements.txt` — Lists the Python dependencies needed to run the app (`Flask`, `pandas`, `requests`, `openpyxl`, `gunicorn`, `pytz`).
- `templates/index.html` — Jinja2 template containing the HTML structure for the home page: the map (the page), the Leaflet map and the forecast window (see below); Bootstrap for styling.
- `static_ui/forecast.js` — the forecast window's client module (see below); `static_overlay/` — the optional model overlays.
- `README.md` — This file. Provides setup instructions and describes the features of the project.

## Contributing

Contributions are welcome! If you want to add new features, improve the parsing logic, or update the UI, please submit a pull request. For major changes, please open an issue first to discuss what you would like to change.

## Forecast window client (static_ui)

`static_ui/forecast.js` is the page's own client module for the forecast window (plan section 25). It is served at
`/ui/<name>?v=UI_ASSET_VERSION` (app.py), always (not behind the overlay flag, never under `/overlay/`), immutable for a year
like the overlay assets: any other `?v` is a 404 with `no-store`. Bump `UI_ASSET_VERSION` on every change to `static_ui/*`
and update `tests/fixtures/ui_assets.json` (version + sha256); `tests/test_ui_module.py` checks the route, the pin, and runs
the Node tests in `tests/ui/`. `/api/forecast` also reports `model` (the model actually used: SWAN falls back to GFS off the
12 SWAN stations) and `swan_available`; `?compact=1` asks for the window's table.

The page (2026-09-26, plan sections 25 and 26): the map is the page — the brand sits on it top-left above the
model-overlay selector, the settings gear (Time Zone, Units, lat/long gridlines; with the model overlays also "Pressure
isobars (wind)" and a "Particles" slider, plan section 46: see below) top-right under the layer legend, the
credits behind an (i) beside the Home button; the forecast window's heading is the station picker with favourites
(expanded and minimised); the live-buoy panel is a second floating window (`#liveBuoyPanel`, `createLiveWindow` in the
module: dragged, resized, minimised to a chip at the bottom-right or a bar above the forecast bar on phones, closed
from any mode; `sessionStorage 'allshore.liveWin.v1'`). The forecast is a floating window (`#forecastWin`) that starts minimised in
a new tab (a chip at the bottom-left on desktops, a bar along the bottom edge in phone mode = a viewport 500 px or
less wide OR tall; expanded it is a window on desktops and full-screen in phone mode), holds the View (Table / Graph) and Model (GFS / SWAN, only on SWAN stations) controls
in its toolbar, and is dragged by its header, resized from any edge or corner (the bottom-right grip also takes the arrow keys), maximised below the map's top-right controls and minimised;
Escape closes the live-buoy panel first, then minimises the window. Every change (a marker or favourites pick, model, view,
time zone, units) applies in place: the module fetches `/api/forecast?compact=1` (one request per change, older responses
dropped, a 10-minute client cache of 16 forecasts; a failed build is never cached) and rewrites the address bar with
`?station=` (tz and unit whenever they differ from the viewer's saved settings, so the address always reloads to the view on
screen; model / view when not the default), so links and bookmarks keep working and the page never reloads (the map, the
overlay and the live panel stay as they are; every landed forecast is announced as `allshore:forecast`, which the overlay
uses to follow the table's zone and run). A marker pick goes back to Buoy Local, a favourites pick keeps the zone, as before. State
precedence on load: the URL, then the viewer's saved settings (`localStorage 'allshore.settings.v1'` {tz, unit}), then the
server's defaults; the window's geometry and mode live in `sessionStorage 'allshore.forecastWin.v1'`; the charts' range in
`sessionStorage 'chartRange'` as before. The table is the compact form (short dates with the full date on hover, no info
rows: the window shows Cycle / Location / Time Zone in one line above it), about 1,000 px wide for its 23 columns. The
page is a shell on every JS load (the window fetches the forecast; the `#forecastLoading` placeholder stays until it
lands, which the overlay's restore waits for); `?render=full`, reached by the `<noscript>` meta refresh, renders the
forecast inline in the window's compact form and the module shows it without a fetch; without JS the window is a plain
card in the page flow with a Go button in the window's toolbar. The map fills the viewport (on phones less the
minimised bar) and re-applies its stored view only when the width changes (a phone keyboard must not snap it back). The
page golden (`tests/fixtures/index_golden.json`) was re-baselined at this restructure (see `tests/test_overlay_flag.py`).

## Where the site opens (plan section 46, UI asset 1.23.0)

A fresh tab opens at the visitor's own area: the head asks the geo Worker (`tools/geo`, `GET https://geo.allshoresurf.com/`,
Cloudflare's `request.cf` position for the IP address: the ISP's city; nothing is stored anywhere) and the station list, picks
the station nearest that position (haversine, so the date line is no seam) and starts its forecast request (a visitor on Oahu,
inside a box around the island, 21.2-21.76 N and 158.32-157.6 W with no other island in it, gets Waimea Bay 51201, the
forecast most Oahu surfers want, though another station may be nearer: owner, 2026-10-18; `PREFER` in the head); the map opens
centred on the visitor at zoom 6, zoomed out until that station is in view (15 % padding; never below the map's minimum
zoom), and the forecast window loads the station. The Worker's answer and the list are raced against a 2-s cap; while it runs
the map pane is hidden (no Hawaii tiles paint; the navy background shows under the controls) and a visitor who moves the map
or picks a station meanwhile keeps what they did. Every failure (no Worker, a slow or refused answer, a VPN exit on land far
from the sea) lands on today's behaviour: Hawaii and 51201. Precedence: a station in the address (`?station=`: every reload,
since the address is written after the first load, and every link) > the viewer's default station (the shaka in the
favourites picker, localStorage `allshore.defaultStation.v1`: its position at zoom 6) > the IP's nearest station > 51201.
The default and the favorites (owner, 2026-10-18/19): the top of the forecast window and every saved row of the dropdown
(Favorites and My points) carry the same toggles, hollow and grey when off: the shaka ("Default: site opens here"; the
owner's own drawing, skin toned when on; one default at a time, listed first at the next opening) and the star
("Favorite", gold when on; for a point: kept in My points); each row also has a ✕ ("Remove") that clears both. The two
are independent: a default need not be a favorite (it stays listed). A row stays in its place until the list closes,
also once both are off, so a slip is one click back. On phones a row's buttons sit on a line of their own under the
name, so a point's coordinates are never cut, and the window's own pair moves from the name's box to the open window's
toolbar (owner, fix round 5): the bar and the full-screen header show the name whole; one state for both pairs. A point's
pair waits for its forecast on the page (a linked point still loading cannot become the default); a write the browser
refuses (storage switched off) is said and changes nothing; a point let go with either star comes back with its name;
for the map: the tab's own view (sessionStorage) > the default station's position > the IP position > Hawaii. The head and
the module ask for one and the same query (tests/ui/early.test.js); the module's first load waits for the head's answer
(`window.__early.station`) and a load the viewer causes meanwhile wins. Env `GEO_BASE` (e.g. `https://geo.allshoresurf.com`)
turns it on; unset, the page opens as before. The Home view button is gone (its saved view is no longer read).
G32 fix round (UI asset 1.23.1): while the race runs nothing is kept as the tab's view (a reload then asks again); a
pointer, wheel, key or touch on a control over the map (the overlay panel, the gear, the legend, the overlay's sheet) is not
"moving the map", and moving the map shows it at once; the default station's id follows one rule everywhere (trimmed, 1-32
letters, digits, `_` or `-`: a NOAA id or a point's `pt_` id); a default the station list no longer has (and not a point) is
forgotten once the list is in, and the window says so once (a `pt_` default is judged only once forecast.js has run: the
list often lands first, and a default point was erased that way until 2026-10-18); the chip names the race's station as soon as the race answers.
While a map tool's bar is open, the wide forecast window narrows to leave it free (owner) instead of being minimised.

## Map tools (static_ui/tools.js)

A ruler button left of the settings gear (plan section 29) opens three tools. While one is active, map clicks, and clicks
on forecast points and live buoys, go to the tool, and double-click zoom is off. Escape clears, then closes (only when
nothing else has focus, or focus is on the tools button, the gear with its panel closed, or a marker). A tool bar under
the gear shows the result, with Undo / Finish / Clear under its title; it never runs past the map's bottom edge (its text
scrolls). An expanded window that the bar covers is minimised when a tool starts and whenever the bar grows taller than
it has been since then (keyboard focus stays where it was). A press that
begins on a control or a window and is released over the map is not a map click. On touch, two taps within 16 px are one
double-tap.

- **Measure distance / area:** great-circle geometry on a sphere (R = 6371.0088 km), in the gear's units plus nautical
  miles. An outline that crosses itself is flagged.
- **Swell exposure:** click the water. A fan of 72 five-degree wedges shows which directions swell can arrive FROM.
  - **Clear with a cyan rim:** open.
  - **Light grey:** partly shadowed, for example a distant island (Kauai seen from the North Shore, ~150 km).
  - **Dark grey:** heavily shadowed, for example the spot's own coast.

  How it works:
  - Each wedge is sampled by ten great-circle rays running to the first coastline crossing or 3,000 km.
  - The coastline is the GSHHG data the overlay publishes (`static/coast/v1`). Tier 1 is used for the first 50 km,
    tier 0 beyond. The builder's cell-clip edges cancel by direction along each cell line.
  - A ray's land shadows fully within 15 km and fades with the log of distance, to nothing at the spot's reference
    distance. Land beyond 600 km reads open by itself (at most 0.18) and fades to nothing at 1,000 km (owner: New England
    no longer greys Cape Hatteras's NNE). The reference is the 90th
    percentile of the rays that leave the spot's own coast (100 km minimum, so small bays and sounds read sheltered),
    so enclosed seas adapt; it is the full 3,000 km when 15 or more rays reach open ocean, blended in between from 5.
  - Windows are named by the compass point of their centre, or of both ends when 45 degrees or wider ("NNE–SW
    (015°–230°)"); a spot open on 300 degrees or more reads "Open except …".
  - Clicks on land, or within 150 m of the shore, are evaluated 150 m off the shore (the shoreline data is good to
    ~50-100 m). A land click walks to the nearest coast (giving up just past it when it only grazes the tip of a cove)
    and then straight out to sea along it; a water click moves away from the nearest coast. Unless that first walk
    reached a point 150 m out that looks well out (8 of 16 directions run 2 km without meeting land), 24 directions are
    also searched, up to 2 km on land and 300 m on water. The nearest point 150 m out that looks out well wins (6 of 16
    directions: a bay beats a pond or an inner sound), else the nearest that looks out at all (3 of 16), else the
    nearest point 150 m out; else, of the water found, the nearest that looks out, else the nearest at least 80 % as
    clear as the clearest. A walk in the water stops at its far shore (a walk on land steps over water narrower
    than its 20 m step). A point on the coastline itself is never used, a land click never settles within 5 m of a
    coast, and with no such water within 2 km it is refused. Coast edges are kept in 100 m buckets (an edge only in
    the buckets it crosses), so placement stays around 10-30 ms in the densest estuaries.
  - The fan keeps a fixed size on screen and is panned clear of the map's controls and the windows, preferring a
    smaller fan to a pan of more than a third of the map. When nothing is clear it takes the least-covered spot, never
    centred under the tool bar; the overlay's phone sheet counts as a control. On a map shorter than 550 px the overlay
    panel's details fold when the exposure tool starts. After a resize or a rotation, a fan that was on screen before it
    is placed again; one the user panned away from is only resized. Zoomed out (below zoom 5.75) the fan is a 44 px
    compass, not moved into view; it grows back from zoom 6.25 (the band between keeps either size).
  - **The window on the map** (plan section 30). Each ray also runs on past 3,000 km to the first coast however far
    (tier 0 worldwide, built once a session in slices), to the map's limits (84 N / 79 S) or just short of the
    antipode. Drawn above the wave colours and particles, below the gridlines and stations, in three world copies round
    the spot's copy nearest the view (the fan follows the view across worlds, as the stations do):
    a ray every 5 degrees that runs over 300 km, a 55 % veil over the water the spot cannot see, and a lighter 25 %
    veil behind small islands (a shadow at most 2.5 degrees wide, with farther rays on both sides, from land more
    than 50 km away). Dashed range rings are drawn only inside the window, as arcs that end on its edges, with their
    labels on the arcs (the widest arc, and any other 15 degrees or wider); every 1,000 nm (2,000 km in Metric) when
    two fit, else every 500 / 250 / 100 nm (1,000 / 500 / 200 km), out to the farthest the window reaches, ten at most.
    The window has its own canvas with up to half a map of margin, so a drag does not run past it before it is
    redrawn; the canvas is kept under 12 million pixels (Leaflet doubles it on a retina screen; iOS Safari draws nothing
    on a canvas over 16.7 million), and it is freed when the tool closes.
    The world tier (~1 km) leaves out the smallest islets, and reefs and atoll rims are in no tier, so the shadows of
    atoll chains such as the Tuamotus and the Marshalls read more open than they are.
  - **Readout:** pointing at the map (off the fan) shows the bearing and distance from the spot, whether that water's
    swell can reach the spot ("In the window", with "(partly / mostly shadowed direction)" for a grey wedge; "Behind
    a small island N out" in a lighter strip; "Blocked by land N from the spot: no swell from here"; "Not in the
    window: its path to the spot crosses the map's polar limit"), and deep-water travel times at 14
    and 18 s (in hours under a day), with a dashed line on a dark casing along the great circle to the cursor. A
    keyboard pan or zoom reads the point under the pointer again. Over the map's controls nothing changes. On a touch
    screen, Lock and tap: the tapped readout stays until the next tap (also when a window opens over the map), and a
    tap's compatibility mouse events never start or move it. A tap on a wedge, on the full fan or the compass, shows
    that wedge; a tap on the compass's centre does nothing.
  - **Lock** keeps the window on the map and gives the map back to the page: forecast points, live buoys and
    double-click zoom work again, and a click only moves the readout. Escape then acts only with focus in the bar, and
    there it only unlocks; Unlock also ends a tapped readout. Clear, closing or another tool unlock too.
  - **The tool bar** folds to its title row with its ▴ button; under it still show a readout, the tool's messages
    (a refused click, the coast data unavailable, a window that could not be drawn), "Computing…" while busy and
    "· locked" while locked. On a phone (a map narrower than 576 px, or shorter than 400 px on a touch screen), once a
    result shows, the bar leaves out its explanation line; the status lines ("Moved … off the shore", "lower detail")
    stay. Every readout fits the details line's three lines at the default text size (the sentences are pinned to 79
    characters); at larger text sizes the line grows rather than clipping, and that growth never moves or minimises the
    windows. Only the line that changed is rewritten, and a readout that follows the pointer is not announced by
    screen readers (a tapped one is, and so is Lock).

  Limits (also said in the tool bar):
  - It is geometry only: swell wraps headlands and islands, so point breaks can show their main swell as shadowed.
  - Reefs and shallow banks are not in the data.
  - Lakes count as land.
  - Clicks near a marker land on the marker's position (Leaflet).
- **Coast data address:** env `COAST_BASE`, else derived inside the overlay's gated block from `MODEL_FRAMES_BASE` when it
  ends in `/gfswave/0p25/v1`. With neither (for example the overlay flag off and no `COAST_BASE`), the exposure item is
  hidden and the measuring tools still work. Nothing is fetched before the first exposure click. `index.json`,
  `world-i.bin` and 1-4 tier-1 cells follow, cached in memory (8 cells, LRU).
- **Tests:** `tests/ui/tools.test.js` (pure functions, synthetic coasts and the Hawaii crop in `tests/fixtures/coast`, with
  the owner's examples pinned) and `tests/ui/tools-ui.test.js` (the tool state machine on a fake Leaflet map).

## Model overlays (optional)

Animated NOAA GFS-Wave / GFS frames drawn under the forecast and live-buoy points. Off unless BOTH
environment variables are set on the web service:

- `MODEL_OVERLAYS=1` - renders the selector control. With it unset (the production default) the page is
  byte-identical to the pre-feature page (`tests/test_overlay_flag.py` replays a golden capture).
- `MODEL_FRAMES_BASE` - public URL of the frame bucket prefix, e.g. `https://<host>/gfswave/0p25/v1`.

The browser talks to the bucket directly; the Flask worker only serves two immutable assets
(`/overlay/overlay.js?v=...` and `/overlay/overlay.css?v=...`). Bump `OVERLAY_ASSET_VERSION` in `app.py`
on every change under `static_overlay/` (any other `?v` is a 404 that is never cached).

Frames come from `tools/model_frames` (GitHub Actions `model-frames.yml`, cron every 10 minutes, plus manual
dispatch with `steps` / `dry_run` / `force`): NOAA open S3 byte-range GRIB records -> eccodes -> 8-bit PNG
(`u8-linear-v2`) -> Cloudflare R2. Bucket layout `gfswave/0p25/v1/<RUN>/{half/}<field>/fNNN.png`,
`manifest-<ts>.json`, `stats-<ts>.json`, `latest.json` (written last, only for a complete run) and
`failed/<RUN>.json`. The 0.25 degree grid (~28 km) is sampled per map pixel; smoothing between grid points
is not extra detail.

Runbook: rotate the R2 token in the repository secrets; roll back by unsetting `MODEL_OVERLAYS` (env only,
no deploy), by re-pushing the `prod-pre-overlays` tag, or by disabling BOTH workflows (`model-frames.yml`
and `model-frames-keepalive.yml`, which would otherwise re-enable the job on the 1st and 15th; the last
complete run stays live and the panel shows a stale banner after 9 h). Integrate site changes into
`Live-Buoy-Update` by MERGE, never by pushing a feature branch over it: the job-only merges live on the
production branch alone. The workflow step summary states how long after the cycle each publish happened;
`failed/<RUN>.json` and `notready/<RUN>.json` in the bucket record build failures and listed-but-missing
objects. Data policy in the browser: the 0.5 degree frames are used below zoom 3.5 on desktops, below zoom 7
on narrow (phone) maps and for wind everywhere, so an 81-frame loop is about 4-13 MB (32 MB only for wind
zoomed past 7.5); frames are immutable, so a second loop costs nothing. Frames are decoded without a canvas
where the browser has DecompressionStream.
Overlay state (asset 2.7.6): the chosen layer, its valid time and whether it was playing are kept in the tab's
sessionStorage (`allshore.overlay.v1`, with opacity, speed and the contours setting), so picking another forecast
point (a page reload) brings the overlay back where it was. The time and play state come only from a save under 30
minutes old, counted from when the page was left (hiding or leaving the page refreshes the save, paused or not), never
under the viewer's reduced-motion setting, and a hidden tab resumes when shown. The restore starts after the load
event (5 s at most), a deferred forecast table (3 s at most) and an idle moment, with "Loading" in the panel
meanwhile. Off, a new tab, or a layer picked from Off starts without a saved time; switching layers while the saved
one waits to be restored keeps the time; a page shown again from the back/forward cache writes its own state back to
the tab.
The model dropdown (asset 2.17.0, plan section 43): with `MODEL_OVERLAY_MODELS` set to a comma list of the models that have
frames in the bucket (`gfswave`, `ecmwf`; the first is the default; unset = the GFS frames alone and no dropdown), the
open panel's head line is a dropdown of the models and the ECMWF frames (job: the section below) can be chosen. Each model
has its own prefix under the bucket root, its own pointer, run cadence ("Next Update" one cycle on: 6 h for GFS, 12 h for
ECMWF), stale line (9 h / 15 h) and map credit ("Overlay: ECMWF CC BY 4.0"; "ECMWF" opens the site's notice
`/notice/ecmwf`: copyright, source, the CC BY 4.0 licence and link, ECMWF's disclaimer and what Allshore Surf changed); the
table note under ECMWF reads "the forecast table is on GFS-Wave run X". A switch keeps the requested time and the play
state (also under reduced motion: it is the viewer's own playback): the run in hand goes first (downloads aborted, caches
and the picture dropped, never one model's picture under another's name; under wind the relief stays), the new model loads
through the one mount path, and the time and play state are carried to the first frame that lands (a failed load keeps
them for Retry, a field switch meanwhile or a switch back). The time is the one the viewer chose: consecutive switches
return to it until the viewer moves the time (seek, step, play, Update). Cache keys carry the model and the run. The choice
is saved for the tab (`model` in the session key beside the field and the speed) when the new model's first frame lands,
so a load that never ends cannot trap a reload on it; a new tab starts on the first offered model; a saved model that is
no longer offered falls back to it. The loading and error panels carry the dropdown too, and every pointer or manifest
request (a switch, the first load, a field switch's re-read, Update) not complete within 15 s, headers and body
(`LOAD_STALL_MS`), ends in the error panel, so a slow or failing model can always be left. Every one-line
head (the viewer's fold, a short map, a phone held sideways) shows the summary line with the model ("Thu, Oct. 15, 11:00
AM HST · ECMWF"), never the dropdown; the dropdown keeps the head line's height. Frames, scales, legends, contours and
particles are the same code for both models (assets 2.17.1-2.17.5: the G30 fix rounds and their checks,
docs/reviews/overlays-G30-adversarial.md). A load that fails leaves nothing of an earlier run drawn and gives the page's
imagery back (also after a failed switch on wind); an Update drops the pending step at once, so a frame of the run it
replaces can never land over its loading panel.
The settings gear's overlay rows (asset 2.19.2, plan section 46): "Pressure isobars (wind)" turns the isobars over the
wind overlay on or off (on by default; localStorage `allshore.isobars.v1`, "0" = off), and the "Particles" slider
(0-100, localStorage `allshore.particles.v1`) fades the particles: 100 is the look before it, lower values fade the
whole particle layer by one CSS opacity, 0 turns them off (nothing animates and no direction frames are fetched).
Both are remembered in this browser and apply to every field and model; the rows are built by the overlay script, so
they exist exactly when the overlays do. The gear's panel keeps its 260-px width and, on a short map, scrolls inside.
Lake outlines (asset 2.22.0, plan section 51): under the wind overlay the shores of every lake of 100 km² or more
(and of the islands of 100 km² or more in them) are drawn as the same thin line as the coastline, from tile zoom 4. They
come from `static/coast/lakeoutlines-v1/` (built by `tools/coast/build_coast.py --set lakeoutlines`, see tools/coast/README.md;
overview file `lakeoutlines-i.bin`, full-resolution 5° cells from tile zoom 7), loaded the first time wind is shown at zoom 4
or more and never holding a draw. The gear row "Lake outlines (wind)" turns them off (on by default; localStorage
`allshore.lakeOutlines.v1`, "0" = off). Wind is never clipped, so the readout is unchanged; wave height, period and SST are
untouched. River-lakes (wide river reaches GSHHG marks as lakes) are not outlined.
The isobars' look (asset 2.19.3, the G32 fix round; the owner asked for Windy's look): the pressure field under the view is
averaged into blocks at least 7 px apart on screen and smoothed twice by a [1, 2, 1] kernel, so the lines are smooth and the
small rings of mountain pressure reductions and 8-bit terraces go (on a real GFS frame the large systems' lines stay within
55 km of the true isobars for 95 % of their points and within 110 km for 98.6 %; deep lows read a little shallower in the
lines, the readout's "· 1004 hPa" stays the exact value at the cursor). Spacing: every 8 hPa while the whole world is in
view (any screen width) or to zoom 2.9, every 4 hPa to zoom 5.9, every 2 hPa beyond. Each isobar has at most one small
pill (9-px text), rotated along the line, from zoom 4 and never while the whole world is in view; highs and lows are marked
H and L with their pressure, found on the frame's own values (not the smoothed lines) and chosen by PROMINENCE (asset
2.20.0, the G32 re-check; owner's calls 2026-10-18): a node that nothing within ~110 px on screen undercuts (L) or overtops
(H), whose patch of equal values is marked once at its middle (also when the patch runs out of the view at zoom 8-9: asset
2.20.1; no mark for a patch that runs down to a lower value, holds
more than 4,096 nodes or spans half the world), and whose basin must rise (L) / fall (H) at least 1.1 hPa (two codes)
before a stronger centre is reached (the merge tree of the frame's codes over the view and a margin, on the lines' node
spacing at wide views, coarsened so that a window holds at most 16,000 blocks; the strongest centre of a region always
counts); one mark per ~110 px among the marks in view, the most prominent first (a twin beyond the view's edge hides
nothing). No mark on high ground: `terrain_half.png` (NOAA GFS's model terrain on the half grid, the highest 0.25-degree
node of each half node's footprint, built once by `tools/model_frames/make_terrain_mask.py`, 20 m per code) at or above
400 m at the patch's first node or its middle — the sea-level pressure both models reduce from the surface leaves a fixed
bump on every mountain node (an "H" on
the Big Island at every step before; on 22 live frames 400 m leaves no persistent mountain mark on either model, 500 m
left Guadalcanal, Socotra and New Britain). One exception (asset 2.20.2, the owner's call): a LOW at least 15 hPa prominent
over ground below 2,000 m at both nodes keeps its L, so a typhoon crossing Taiwan or Luzon stays marked; the mountain bumps
were at most 11-14 hPa, all highs. Its strength is judged over the WHOLE grid (asset 2.20.3, `strongLowSearch`: a minimax
search from the low's patch up to 15 hPa, cached per frame and patch; more than 20,000 nodes counts weak), never by the
view: before, a weak low alone in a zoomed-in window counted as strong (about 1,100 weak marks at zooms 5-10 over 294
live frames, none now). On the GFS 2026101900 and ECMWF 2026101812 runs (294 frames) the exception brings back 52 GFS and
26 ECMWF lows (77 on the GFS 18Z run before it), none persistent, no high. A high over high ground (a Mongolian winter
high) and a weaker low there have no mark, at any zoom. A typhoon below the stored range (920 hPa) marks "L ≤920" when its clamped patch is
compact and within 70° of the equator (a high above 1,060 "H ≥1060"; the polar plateaus never), and the hover reads
"≤ 920 hPa" there. The lines are cleared under each mark's box, so an L stays legible inside packed rings. So a compact
typhoon keeps its real centre and central pressure (asset 2.19.4: on the smoothed field a 956-hPa typhoon read "L 1000" at
the world view), a second low along a trough keeps its L (2.19.5), broad highs keep their H at every zoom and one-code
dimples mark nothing (2.20.0; before, a depth against a ring 110 px out lost the Tasman high's H from zoom 6 and marked
dimples 0.55 hPa deep). Lines are thin and faint (a 1.2-px white line at 72 %). A step waits at most 1 s for its pressure
frame (owner, G32), counted per step (a goto of the same step issued again, as a zoom across the half / full threshold
does, waits only the rest): a slower one lands without lines, which appear when the frame arrives. One frame (at most
~16 ms) of the previous step's lines can show under the new picture when the browser paints between a landing and the
next animation frame (G32 A-P3-5, accepted).
Late frames (asset 2.14.12): the 5-s watchdog (or 4 playback intervals) times a frame's download only; a download that
stalls is asked again at once, three attempts in all, and only then is the frame left out for a minute and listed as
"Unavailable frames are skipped". A frame that is merely slow (a busy page at fast speeds) is waited for, never listed.
Fast playback (assets 2.15.0-2.16.6, plan section 42): the fish and the shark reach their rates (4 and 8 frames/s) on screens up
to 1920x1080 because (1) the ring of decoded frames follows the speed: paused and at 1x the G3/G4 budgets stand (the
frame on the map, 2 ahead, 2 behind, at most 2 downloads at once, at most 5 decoded frames per kind); at 2x the ring is
4 ahead / 1 behind with 3 downloads and 7 decoded, at 4x 6 ahead / 1 behind with 4 downloads and 9 decoded (the downloads
are one budget for field and direction frames together; the decoded cap is per kind; with the isobars on under wind
a third kind, the step's half-resolution pressure frame, rides beside them through the same scheduler and the download
budget grows by one while it is wanted, 3 paused and at 1x up to 5 at 4x, so the target's three downloads start together
rather than the pressure waiting for a landing: asset 2.19.1, plan section 46), so a step never waits for its own
download and a ring frame is never evicted before it is drawn (at 4x
the old 5-frame cache fetched every frame about 1.8 times); every landing refills the ring, not only the target's;
a pause or a slower speed shrinks the caches and the downloads back to the budget at once, never dropping the target's
own field or direction download; a step whose frame is decoded already keeps every ring download ahead of it, and when a
new target leaves too little room the farthest ring downloads go, never the nearest (2.15.1: the old rule reserved a slot
for a decoded target and dropped the oldest download, usually the next frame needed); with a pending target far from the
frame on the map (a seek into a cooldown) the ring is filled only up to the budget, so nothing is ever fetched back and
forth; the frame on the map (and the animator's direction) is kept by value as well as by key, so after a zoom across a
resolution threshold the old-resolution frame still drawn is never evicted (2.16.4); (2) the cadence is drift-free: each
frame is due one interval after the last one was DUE, not after it landed (timer latency and the particles' frames no
longer add up: the snail showed 1.92 of 2 frames/s with everything cached); a frame that lands late is followed by its
successor as soon as the browser has rendered it, one back-to-back frame, never a skipped one: the PAINT GATE (2.16.4, G29):
the tick after a landing runs from a task scheduled by the first animation frame after it, never before (a landing is put on
screen by the rendering update that follows the animation-frame callbacks; a successor landed in the very next task replaced
a late frame unseen, 3-12 % of the frames at 1080p where the GPU renders only ~8 times a second with particles), and without
an animation frame for 250 ms it runs anyway; (3) a new frame draws the tiles in view first and the
buffer tiles Leaflet keeps around the view in idle time (requestIdleCallback, else one task), and a drag that brings
a buffer tile into view draws it at once; the readout samples the frame itself and the particles read only the land
masks, so a buffer tile a frame behind is never read.
Step 3 (asset 2.16.0): (4) the frames could be DECODED OFF THE MAIN THREAD; since 2.16.5 (owner, 2026-10-14) the main thread
decodes by default and the worker runs only with `?ovdecode=worker` in the address (a diagnostic): with the fix round's
leaner decoder (the zlib pieces straight to the inflater, one output buffer, rows unfiltered in place) the main thread reaches
the 1080p rate as well (7.9-8.0 frames/s at shark, idle and under a 25 % CPU load), and the worker's thread and isolate cost
a fixed ~17-20 MB of the tab's memory, paused or not, for only 6-15 ms of main-thread time per frame. The worker, when asked
for: a Web Worker built from the module's own decode functions (one asset, one version) inflates and unfilters each
downloaded body (transferred, not copied) and hands the code array back; the main thread keeps the download, its watchdog
and the late-frame rules. The worker keeps nothing per
frame (2.16.4, G29): the zlib pieces go to the inflater as they are, its output is read into one buffer of the expected size,
the rows are unfiltered in place, and every buffer the decode held (the body, the inflater's chunks) goes back to the main
thread with the code array, where that garbage was always collected before the worker (left in the worker's own heap it was
collected only at V8's ~64 MB trigger, which broke the memory rule once the worker was counted). A worker that dies ends its
pending decodes, which are downloaded once more (edge-cached) for the main-thread path, and stays off for the session
(one console warning); without Worker / Blob / URL.createObjectURL / DecompressionStream the main thread decodes. (5) The particle lattice is rebuilt from the model nodes around the view
plus a screen on every side, not the whole grid (the same vectors on screen; a pan beyond the margin recomputes).
(6) Particles: their pace follows the playback speed (x2 at fish, x4 at shark; x1 paused or at snail), so at the fast
speeds they keep up with the time-lapse instead of drifting behind the storms (on the hourly frames to +120 h; the 3-hourly
frames after that move three times as far per step), while their tails span the same flow time at every speed and frame
rate (a tail point older than 11 sampling intervals of flow is left out: a slow particle loop at the fast speeds drew tails
up to twice as long, 2.16.4; owner: the same length everywhere) and their lifetimes stay in real time; their look is the
owner's pick of 2026-10-13 from four measured candidates:
the density of before (one particle per 30x30 px: a denser look cost the 1080p frame rate), 2-px cores over 4-px halos
(wind 1.6 / 3.4) and brighter tails (55 % instead of 40 %). (7) A
2-second watchdog restarts the animation when it should be running and is not (its data and canvas present, the page
visible, nothing in progress on the map, yet no frame drawn or a pause that never ended; a map "busy" for 10 s with no
map event in between counts as a flag stuck true), shows the canvas again (a zoom whose zoomend never came left it hidden) and, on WebKit (Safari,
and every browser on iOS / iPadOS, which are all WebKit), replaces the animation canvas by a fresh element, as after every
zoom there, since the iPad lost its particles after a pinch zoom until a reload (not reproducible in Chromium); a browser
that refuses the new canvas a drawing context (Safari with its canvas memory used up) keeps the old canvas, and without any
context the animator draws nothing and the watchdog asks again, never an exception into the map's events or the playback
(2.16.4, G29); `?ovdebug=1` writes the animator's and the scheduler's state into the panel once a second, in the error
panel too. (2.16.1: these address parameters are read from the navigation entry's original URL as well,
because the forecast loader rewrites the address to the station query before the overlay module loads.)
Wave-height colours and contours (asset 2.7.6): wave height uses value knots so 0-3 m fills about half of the
legend (owner-picked spectral palette; the knots stretch to whatever legend the manifest carries; a run whose legend is exactly 0-60 ft = 0-18.288 m uses the wider scale in `SCALES`: 0-30 ft unchanged, 40 ft pale pink, 50 ft rose, 60 ft deep purple, plan section 27); tp and wind keep
linear scales. Contours (wave height and period, always on since asset 2.12.0; no checkbox) are light
anti-aliased lines every 2 ft / 0.5 m and every 2 s (doubled below zoom 4), about 1.8 px wide at zoom 8 and closer,
thinning to about 1 px at zoom 3 and below where they are densest. The lines are traced on a lightly
smoothed copy of the frame ([1,2,1] over the model nodes, each node held within half an 8-bit step of its own value), so
they do not follow the 8-bit terraces of flat seas and still sit where the colours and the hover readout put their
level (next to islands as in open water); the colours, transparency, the coast clip and the readout keep the raw
values. No line beside missing data,
where lines would crowd under 3 px apart, along the flat foot of a steep ramp, or in a model cell where the peak
period jumps more than 2 s between neighbouring nodes (the smoothing never blends two swell regimes).
Animation (asset 2.9.5): an Animation checkbox on the Opacity row (off by default, remembered for the tab) draws
particles with fading trails that flow along the dominant swell direction under wave height and peak period, and along
the wind under wind speed, on a canvas of their own under the forecast points (no pointer events; markers keep their
taps). The directions come from the `pdir` / `wdir` frames of the same step, loaded through the frame scheduler
beside the field frame (the target's field frame first, then its direction, then the ring of frames around it, never more
downloads at once than the speed's budget, two when paused or at 1x; `pdir` at the 0.5 degree frames at the default zoom 6 and wider and the 0.25 degree ones as
soon as the map is zoomed in, from 6.5 (back below 6.25), so near coasts the direction comes from the finer grid; `wdir`
at 0.5 degrees only). Data per 81-frame loop with Animation on (run 2026092518): wave height or period + direction about
20.5 MB on desktops at the default zoom, 32.8 MB zoomed in; 11.6 MB on phones at the default zoom, 24.0 MB zoomed in to
7.5 and 32.8 MB beyond; wind + wind direction 22.9 MB (46 MB past zoom 7.5). On phones the Opacity / Contours / Animation
row sits right under the timeline, and the sheet's header line leads with the forecast hour, then the valid time, and
shows a pending seek ("+213 h → +9 h loading…"). A direction is shown only for the step on the map: a step change clears the animation until that step's
direction frame has landed, so an older direction is never drawn under a newer time. The flow is built as vectors on
the model's nodes (the field value under the node times its FROM direction; the direction is the spectral peak's, NOAA
DIRPW: the partition carrying the peak period, which is not always the forecast table's first swell) and interpolated
between nodes as vectors, so a cyclone turns smoothly and slows to nothing at its eye; the particles read the flow
bilinearly and advance with a midpoint step. Particles run only where the field is drawn (data, not land: the tile land
masks, the readout's own rule; nothing under 0.1 m of wave height on the wave-height layer or a 3 s period on the period
layer, the model's no-wave floor along the ice margins). Speeds in screen px/s times the Mercator stretch (capped at 3):
wind 3 per m/s; wave height 8 + 3 per metre; period 1.5 per second (the group speed grows with the period). About one
particle per 900 screen pixels squared (150-3,000, fewer when a frame runs past 4 ms on desktops / 8 ms on phones), each
a bright head with a dim tail of its last ~0.6 s of positions, a dark halo under a light core so they read over the dark
ocean and the light desert or ice imagery alike, drawn fresh over a cleared canvas every frame (no compositing fade, so
nothing accumulates); wind particles live 1-2.5 s, swell particles 2-4.5 s. Under the viewer's reduced-motion setting
nothing animates and no direction frames are fetched (the checkbox is disabled and says so). The animation stops on Off, when
unticked, in a hidden tab, and while the map moves or zooms (rebuilt at the end). Runs published before the direction
fields existed disable the checkbox
("This run has no direction data").
Wind look (asset 2.11.1): under the wind overlay only, the page's satellite imagery gives way to Esri's World_Hillshade
relief map (a flat light sea, grey terrain). The wind colours (blue at the calm end, a hue change about every 2 m/s) are
multiplied into it, so the sea shows the colour itself and land the colour shaded by the terrain, and the GSHHG coastlines
are drawn into the wind tiles as thin dark lines (from the same per-tile land masks that clip wave height and period; the
wind is never clipped). The imagery is back for wave height, peak period, a field still loading and Off; the new basemap is
added on top and the old one removed once the new one's tiles have faded in (the blend is on only while the relief is the
sole basemap), and a relief that loads no tile is retried after 10 minutes. Wind opens at 90 % opacity, the waves at 65 %; each slider value is remembered for the tab (`opacityWind`,
`opacity`). The page hands its imagery layer to the module (`baseLayer`, found by its World_Imagery URL inside the gated
block); without it the basemap is left alone.
Coastline clip (asset 2.7.6): wave height and peak period are clipped to the ocean in the browser, so the field
stops exactly at the coastline; wind is never clipped. Every map tile's land alpha is rasterised once per tile per
zoom from GSHHG polygons served beside the frames under `static/coast/v1/` (tier 0 `world-i.bin`, ~1 km, for
tile zoom <= 6; tier 1 `f/<lat>_<lon>.bin`, full resolution, one 5-degree cell per file, fetched for the cells in
view at zoom >= 7, <= 32 MB of decoded chunks kept). The hover/long-press readout consults the same mask and shows
nothing over land. If the coast data cannot be loaded the field is drawn unclipped with a warning in the panel.
See tools/coast/README.md for the builder, the publish workflow and the LGPL notice. Review records: `docs/reviews/overlays-G*-adversarial.md`. Attribution on the map: "Overlay: NOAA GFS-Wave/GFS"; the panel carries the full
sentence ("Source: NOAA/NCEP GFS-Wave (WAVEWATCH III) and GFS via NOAA Open Data Dissemination; rendered by
Allshore Surf. Not an official NWS product.").

<<<<<<< HEAD
=======
### ECMWF frames (plan section 43, the job)

A second model for the overlays: `tools/model_frames/ecmwf.py` (GitHub Actions `model-ecmwf.yml`, its own concurrency
group, cron every 10 minutes and dispatched by the trigger Worker with the others; re-enabled by the keepalive) renders
ECMWF's free real-time open data (IFS, 0.25 degree, CC BY 4.0) through the SAME pipeline as the GFS job: `run.main` with
another `Source` (discovery, one step's records, their decode, steps, manifest model block, bucket prefix). Encoding,
encode ranges, legends, coastal fill (the same `fill_allow.png`: the grids are identical), guards, failure records and
retention are shared, so the browser draws both models with the same code.

- **Data**: the AWS Open Data mirror `ecmwf-forecasts` (anonymous listing + ranged GETs; data.ecmwf.int/forecasts serves
  the same paths and is the second host for the reads). Per step the `wave` stream's `swh` (-> `hs`), `pp1d` (-> `tp`,
  the PEAK period 1/fp, comparable with GFS-Wave's PERPW) and `mwd` (-> `pdir`: the MEAN wave direction, degrees true,
  FROM; the free data has no peak direction and no swell partitions), and the `oper` stream's `10u`/`10v` (-> `wind`,
  `wdir`) and `msl` (-> `pres`, Pa -> hPa; plan section 46). The `.index` (JSON lines) gives each record's exact byte span; every record's identity (param, surface level
  0, step, cycle) and grid are checked after decoding (CCSDS packing: eccodes 2.48 in the pinned environment). A step's
  records are read at once (`READ_WORKERS`: the mirror is in Frankfurt; a run builds in ~2 min on GitHub's runner).
  The mirror gets two quick tries per read for an outage-type error before data.ecmwf.int; after such a failure it is
  skipped for 10 minutes (`AWS_COOLDOWN_S`). Run discovery lists the mirror only. THROTTLING is normal on both hosts
  (the mirror's "503 Slow Down", data.ecmwf.int's 429; worst right after a cycle is released) and never counted as an
  outage. A throttled MIRROR read goes to data.ecmwf.int at once and the mirror rests 5 minutes
  (`AWS_THROTTLE_COOLDOWN_S`); on data.ecmwf.int (two reads at a time) a throttled read is retried after 5, 10, 20, 30,
  45, 60 s (or the server's Retry-After, at most 60 s). A read or a listing still throttled after that ends the tick
  quietly (exit 3, `notready/` count, no failure record, no email); the next tick tries again. A build still fetching 45
  minutes after the job started (`BUILD_BUDGET_S`) also ends the tick quietly, before the job's 60-minute limit would
  stop it. A real build failure backs off 1 h, up to 6 times (GFS: 3 h, 3 times). The first live 00Z build
  (2026-10-15 07:36 UTC) failed on 429s before these rules and went live 3 h late; the 12Z build that day waited out
  the throttle ladder on the mirror (~3 min a step) and was stopped at 60 minutes.
- **Calm water and sea ice** (G30a F1): ecWAM keeps the sea-ice pack as wave points with a near-zero height and a
  meaningless "peak period" (up to its 29-s ceiling), where GFS-Wave leaves ice empty. The job leaves `hs`, `tp` and
  `pdir` empty wherever `swh` is below 0.1 m (`ecmwf.mask_calm`; the GFS job's calm line for directions): ~80k cells a
  step, 99 % poleward of 55 degrees, where GFS's frame is empty on 89 % of them; the waves ecWAM carries into the marginal
  ice zone stay (GFS draws most of the under-ice cells with 0.5 m or more). Wind is never masked. Two limits, both like GFS's:
  waves of 0.1-0.4 m that ecWAM keeps under the pack can still carry a long period (f072 of run 2026101412: ~900 such
  cells at 22 s or more, GFS 79), and the coastal fill (one cell from GSHHG land) can paint emptied coastal pack ice
  from those neighbours (~3-4k cells a step poleward of 60 degrees).
- **Runs**: the 00Z and 12Z cycles only (owner, 2026-10-14), each to +360 h: every 3 h to +144 h, every 6 h to +360 h
  (85 frames; the manifest's `frame_schedule` `[[0, 144, 3], [150, 360, 6]]`). ECMWF publishes every step of a cycle at
  once about 7 h 34 min after it (00Z at ~07:34 UTC, 12Z at ~19:34 UTC); a run counts as complete only when every
  `.grib2` and `.index` of both streams is listed.
- **Grid**: ECMWF's columns start at 180 E (= -180 E), the site's column order, so there is no roll (central Oahu's
  land cell sits at the GFS frames' row 274, column 88). ECMWF has said its open data moves to 0.1 degree; a 0.1-degree
  message is regridded to the site grid (bilinear over present neighbours, nearest for `mwd`) so the frames and the
  client never change (`decode.to_site_grid_ecmwf`). Finer frames would be a client redesign of their own. The object
  paths carry the resolution (`ifs/0p25/`; ECMWF used a new segment per resolution before), so a switch needs the path
  changed in `ecmwf_fetch._prefix` as well. Until then the job finds no NEW run. Once the live ECMWF run was published
  30 h ago or more (`stale_fail_h`; runs land every 12 h), whether the job then finds no complete run or only the live
  one again, the run FAILS (exit 1, the workflow fails, GitHub mails) with a summary WARNING, at most once every 6 h
  (`STALE_ALARM_EVERY_H`, record `ecmwf/0p25/v1/stale-alarm.json`); between alarms it exits as usual (G30a F2, R3).
  An unreadable pointer while no run is found is a failure too.
- **Bucket**: `ecmwf/0p25/v1/` with the GFS layout (`<RUN>/{half/}<field>/fNNN.png`, manifests, stats, `latest.json`,
  `failed/`, `notready/`); the job never reads or writes the GFS prefix and prunes only its own runs (4 kept, ~125 MB
  each). The manifest's `model` block carries ECMWF's notice block (G30a F4): "(c) <year> European Centre for
  Medium-Range Weather Forecasts (ECMWF). Source: www.ecmwf.int. Licence: CC BY 4.0 (link)", what was modified
  (quantised, calm water and sea ice left empty, coast-filled, rendered), ECMWF's liability disclaimer and that ECMWF
  does not endorse the product. Stop it by disabling `model-ecmwf.yml` (and removing it from the keepalive
  and the Worker's `GH_WORKFLOW`); the client shows ECMWF only where `MODEL_OVERLAY_MODELS` names it.
- **Fixtures**: `tests/capture_ecmwf_fixtures.py` (network + eccodes) writes `tests/fixtures/ecmwf/` (the real index
  files and each record's metadata and a few cell values, incl. three sea-ice cells) for `tests/model_frames/test_ecmwf.py`.
  Review record: `docs/reviews/overlays-G30a-adversarial.md`.

### Great Lakes frames (plan section 50, the job)

The GFS-Wave frames have no Great Lakes data. `tools/model_frames/glwu.py` (GitHub Actions `model-glwu.yml`, its own
concurrency group, cron every 10 minutes and dispatched by the trigger Worker with the others; re-enabled by the
keepalive) renders NOAA's Great Lakes Wave Unstructured run (GLWU: WAVEWATCH III on an unstructured mesh, written on the
NDFD 2.5-km Lambert grid) through the same pipeline (`run.main` with a third `Source`). The browser draws it over the
lakes under the GFS model selection (plan section 50's client steps).

- **Data**: NCEP's operational long run on NOMADS (no AWS mirror exists): `glwu.YYYYMMDD/glwu.grlc_2p5km.tCCz.grib2`,
  cycles 01/07/13/19Z, hourly to +149 h (150 frames; `frame_schedule` `[[0, 149, 1]]`), posted ~26 minutes after the
  cycle hour. A run counts as complete when its `.idx` lists every needed record of every step. Each step's records
  WIND, WDIR, UGRD, VGRD, HTSGW, PERPW, DIRPW are adjacent: ONE ranged read a step (~300 KB). Fields: `hs` = HTSGW,
  `tp` = PERPW (1/fp, the GFS-Wave encoding: a true peak period), `pdir` = DIRPW (peak direction, FROM). The waves are
  driven by the NWS forecasters' NDFD winds, not GFS: on the lakes they can disagree with the GFS wind animation.
- **NOMADS politeness**: every request goes through one pacer (one at a time, 0.6 s apart: under NOMADS' ~120 a minute);
  429/503 are retried after 5-60 s (or Retry-After, at most 60 s). GLWU has no second host, so throttling, an outage
  (timeouts, 5xx) and a file still being written (a short read, HTTP 416) all end the tick quietly: exit 3, a
  `notready/` count, no failure record and no mail (G33a P2-2). A long outage is reported by the stale alarm: a live run
  18 h old or more (three missed cycles) fails the workflow once every 6 h (`stale-alarm.json`). A build still running
  after 20 minutes (`BUILD_BUDGET_S`) ends the tick quietly too. A real failure backs off 30 minutes, up to 6 times. A
  whole run is ~150 GETs + 72 bulletins, ~4 minutes on this machine.
- **Grid**: every message's identity (shortName, surface level 1, step, cycle) and grid (Lambert 581x361, LoV 265, one
  standard parallel 25 N, 2539.703 m, scanning mode 64, sphere R 6371229 m) are checked. `decode.lambert_colrow` is the
  spherical Lambert projection; each build checks it against eccodes' own coordinates (within 1e-4 of a cell; measured
  3e-12). Each node of the browser grid (`decode.GLWU_GRID`: 0.02 deg, 831x401, 49.2..41.2 N, 92.4..75.8 W,
  centre-registered, not periodic) takes its NEAREST GLWU cell (no averaging: every value is the model's). Land is the
  GRIB's missing value (44,863 water cells). A water cell without a period (WAVEWATCH III leaves the period undefined
  on ice-covered and inactive points) is left empty in all three fields. Calm water (`hs` below 0.1 m, `glwu.CALM_M`)
  keeps its height but gets no period or direction (owner 2026-10-21, G33a P2-1: GLWU writes a period over flat-calm
  water, often half the lakes on a quiet day, and those cells carried the map's longest periods; particles never draw
  there anyway). A nearest-water fill of 2 nodes (`glwu.FILL_CELLS`, ~3-4 km) carries the colour to
  the lake shores, where the browser clips it to GSHHG's lake polygons; the period's and the direction's fill enters
  only cells without a height (fill version 2, plan section 50 step 6b: the first fill had copied a neighbour's period
  into calm cells). Same encoding and encode ranges as the global frames (one resolution, "full"): ~63 KB a step,
  ~10 MB a run.
- **Forecast tables**: after the frames, the job reads each station's bulletin (`bulls.tCCz/glwu.<id>.bull`, the
  GFS-Wave "day & hour" layout; 72 stations in `glwu_fetch.STATIONS`: the 45xxx buoys, C-MAN / NOS sites and named
  beaches; the rip-current points left out), checks it (station, position within 0.02 deg, cycle, 150 rows) and stores
  it as `glwu/v1/<RUN>/bull/<id>.bull`. A bulletin that is missing, bad or unreachable is left out (once NOMADS
  throttles, the rest are not asked for) and the site's table then uses the newest kept run that has it; bulletins never
  hold the frames back (G33a P2-3): more than 7 left out is a summary WARNING. A partial (`--steps`) build stores no
  bulletins or winds (immutable keys). The NDFD wind at each
  station (its own GLWU cell, else the nearest water cell within 3) goes to `glwu/v1/<RUN>/winds.json` (m/s and degrees
  FROM per step; 45195 on Lake Champlain lies outside the grid: no wind). Both are stored before the manifest (keys
  `bulletins`, `winds`), so the pointer never names a run without them. The site reads them from R2, never NOMADS.
  Conventions: the frames' `pdir` and `winds.json` are FROM; the stored bulletins keep the WW3 bulletin convention
  (direction TO), which the site's bulletin parser turns into FROM (+180), as for GFS-Wave.
- **Bucket**: `glwu/v1/` (`<RUN>/<field>/fNNN.png`, `bull/`, `winds.json`, manifests, stats, `latest.json`, `failed/`,
  `notready/`); 4 runs kept. The other prefixes are never touched. The rebuild guard compares this source's fields and
  fill. Stop it by disabling `model-glwu.yml` (and removing it from the keepalive and the Worker's `GH_WORKFLOW`).
- **The lake shores**: `tools/coast/build_coast.py --lakes` builds `static/coast/lakes-v1/` (coast-v1 format, the same
  tiers; `"kind": "lakes"` in its index): GSHHG's three Great Lakes polygons (level 2, >= 10,000 km2 in the lake box:
  Superior + Michigan + Huron + St Clair, Erie, Ontario) counter-clockwise and the 139 islands they contain (level 3)
  CLOCKWISE, so under the browser's nonzero fill an island cancels its lake. 9.6 KB overview file + 7 cells (53 KB);
  `--check` uses lake probes and the net water area (28.19 sq deg, ~246,500 km2). Published by the coast-build
  workflow's dispatch with `set: lakes`. The frames (2-node fill) colour 99.68 % of that water (the rest: narrow
  channels and harbours GLWU does not model, e.g. the Bay of Quinte and the Thousand Islands, which stay uncoloured);
  the land set is unchanged. A build from the pinned GSHHG 2.3.7 archive is always held to the real checks (3 lakes,
  >= 100 islands, probes in both tiers, the area), whatever it produced (G33a P2-4). In winter the fill can colour up
  to ~3 km over an ice edge.
- **Fixtures**: `tests/capture_glwu_fixtures.py` (network + eccodes) writes `tests/fixtures/glwu/` (four steps' `.idx`
  lines, step 0's metadata with eccodes' coordinates at a few nodes, one bulletin) for `tests/model_frames/test_glwu.py`;
  `tests/fixtures/glwu/{latest.json, manifest.json, hs_f000.png, tp_f000.png, pdir_f000.png, f000_samples.json}` are
  the published run 2026102119's pointer, manifest, three step-0 frames and 60 node values decoded independently, for
  `tests/overlay/lake.test.js`.
- **The browser (overlay asset 2.21.0, the client core; the page flag, the credit, the readout text and the lake
  tables follow)**: under the GFS model's wave height and period the lake frame of the SAME VALID TIME rides beside the
  step's own frames as two more frame kinds in the scheduler (`'lake'`, `'lakedir'`; keys `glwu/<run>/...`, their own
  caches, one more download at once each, the same per-step wait cap as the pressure frame: a slow or missing lake frame
  never holds a step more than a second, the lake joins when it arrives, never an old lake under a new time). One
  `ModelGridLayer` draws both: the tiles of the lakes' box take their lake water coverage from `static/coast/lakes-v1`
  (`_lakeFor`, cached per tile like the land mask), `sampleLake` writes the lake frame's codes there (bilinear over the
  present nodes, not periodic, nothing beyond the grid), and `composeTile`'s alpha is the larger of the ocean fraction
  and the lake coverage; the readout and the particles' lattice use the same rule, so the readout is the drawn pixel
  across the shore and `lakeAt` tells the page where lake water shows nothing ("no data"). Contours read the composite
  lattice. The particles take the lake direction frame through `FlowAnimator.setLakeData` (the lattice reads the two
  lake frames per point, `lakeVec`; a lake point with no lake vector gets none). Under ECMWF only the mask
  applies: its own 0.25-degree lake cells show through (the GFS frames hold 0 over the lakes, so without a lake run the
  lakes are blank). A newer lake run noted by the run check takes over at the next step (its old fetches aborted, its
  caches afresh). Measured on the real frames: the lake pass 0.6-0.7 ms per tile with full coverage, the lake vectors
  ~4.5 ms per step when the whole grid is in view.
- **The page (overlay asset 2.21.1)**: env `GLWU_OVERLAY=1` hands the setting to the module (`var GLWU` in the gated
  block -> `create({glwu: GLWU})`; off by default, the flag-off page untouched); the stores exist only then. While a
  lake frame is drawn the map credit reads "... · Lakes: NOAA GLWU" (its title names the NDFD winds); a hover over lake
  water that shows nothing (past +149 h, no lake run, ice) reads "no data". The overlay's run line says "the forecast
  table is a NOAA GLWU (Great Lakes) run" while a lake station's table is on the page.
- **The lakes set's overview (overlay asset 2.21.2)**: the coast store fetches each set's own tier-0 overview beside its
  `index.json` (the land set `world-i.bin`, the Great Lakes set `lakes-i.bin`) and refuses an index that names another
  file. 2.21.1 asked for `world-i.bin` under `lakes-v1/` (404): no lake coverage, so the lakes were never drawn; the
  step-6 test site found it, and `tests/overlay/lake.test.js` now loads the published index and overview.
- **Lake water in all-land tiles (overlay asset 2.21.3)**: the land set counts the Great Lakes as land, so most tiles
  over the lakes are "nothing but land" there; the draw's all-land shortcut (G31-6) cleared them before the lake
  coverage was looked at (2.21.2 drew only the tiles that also held sea, e.g. Lake Ontario's). The coverage now
  comes first and the shortcut applies only without lake water; `composeTile` reads the all-land marker as alpha 0, so
  lake pixels take their coverage. Both the lake frames (GFS) and ECMWF's own lake cells were affected.
- **Only near the view (overlay asset 2.21.4, step 6b)**: the lake frames are fetched only while the lake grid's box
  lies within one screen of the view (`lakeNearView`, re-judged on moveend / zoomend / viewreset and a resize); away
  from the lakes nothing of them is downloaded, decoded or kept (the step-6 Hawaii cell had paid +9 MB and +72 ms/s of
  main thread for lake frames nobody saw), and the lake caches are emptied when the view leaves them. A pan onto the
  lakes during playback asks for the shown step's lake frames at once (the next steps wait for theirs up to the step
  cap). The particles' lake vectors are read per lattice point from the frames (no arrays over the lake grid: about
  3 MB less while the lakes are in view).
- **The G33 fix round (overlay asset 2.21.5)**:
  - **The view gate.** It compares the reach with the one it last acted on (`_lakeGateNear`), so a resolution change's
    step in the same zoom cannot hide the transition. It also acts while a step is still pending (an Update's first
    landing, the error panel): leaving the lakes aborts the lake fetches, empties both lake caches, and drops the drawn
    lake and the animator's lake data (`_dropLakes`).
  - **Lake runs.** The lake data carries its run, and the animator takes a lake direction only beside the height frame of
    the same run: after a newer lake run is adopted, the old run's lake stays drawn until the step lands, never mixed with
    the new run's directions. The store's 30-minute re-read keeps the run in hand usable (no blank lake on a Retry). A
    newer run it finds goes through the scheduler's one adoption path. An older pointer is ignored.
  - **Retries.** A lake run or lakes coast set that failed is asked again at a landing once its cooldown has passed. No
    lake frame is fetched while the coast set has failed (it could not be drawn).
  - **Calm water.** Under peak period, calm water reads "calm" on hover: the shown step's lake height there is present and
    under 0.2 m. That height frame is fetched on demand, one per hovered step, and never drawn. "No data" stays for
    everything else: past +149 h, no lake run, ice, and channels GLWU does not model (the Thousand Islands, the St Marys
    River, the Niagara River, the Keweenaw waterway).
  - **The credit.** "Lakes: NOAA GLWU" shows only while the lake water is on screen, not within the one-screen fetch
    margin.
  - **The tables.** A newest manifest without a bulletin list sends the tables to the kept runs.
- **The G33 re-check fix round (overlay assets 2.21.6 and 2.21.7)**:
  - **One adoption per lake run.** The store judges a re-read's answer against the run in hand when it answers, and
    never takes the run in hand a second time (a page left past a new lake run blinked its lakes and downloaded them
    again at the next field switch).
  - **Out of reach is out of reach.** Leaving the lakes drops every lake fetch, frame and drawn lake under any field or
    mode (wind and SST included), and the view gate's state is re-judged at once when a lake run loads.
  - **The hover.** The height frame re-shows the readout only while it is still the shown step's (no fetch chain during
    playback on a slow connection); one that lands after playback moved on shows the hovered step's word in place of
    "…" without asking for another frame (2.21.7); a height frame silent for 15 s reads "no data".
  - **The credit** counts lake water in the view (a tile's lake coverage in its visible part), not the lake grid's box
    (which holds most of Michigan's Lower Peninsula).
  - **Coast retries.** No lake frame is fetched while the lakes coast set loads again after a failure; its arrival starts
    the shown step's lake frames.
- **The lake tables** (UI asset 1.24.0): the 72 stations (`glwu_stations.json`: name, position and nearest civil zone,
  built by `tools/build_glwu_stations.py` from `glwu_fetch.STATIONS`, NDBC's station table and names written there for
  NOAA's 14 beach points) join the station list, the map and the picker after the GFS ones; they live in their OWN file,
  so `station_list.json` / `station_coords.json` / `station_timezones.json` and the forecast-point zone rule stay as
  reviewed. `resolve_model` makes a lake station's model `GLWU` (and never anywhere else); `parse_glwu` reads the
  bucket, never NOMADS: the pointer and manifest (5 min; a pointer that cannot be read keeps the last good run 6 h),
  the station's bulletin of the newest run that lists it, else of the kept runs before it (6, 12, 18 h back; the
  Cycle line names the run read: "Cycle : NOAA GLWU 20261021 19 UTC", the window says "GLWU · run ..."), and that run's
  `winds.json` for the Wind column. The text goes through the GFS bulletin parser itself (`_parse_bull_text`, the same
  layout: 150 hourly rows, directions turned TO -> FROM, the site-wide swell order). The cache keeps a lake table the
  full 30 min (a run's winds never heal; 45195 on Lake Champlain has none) and `wind_complete` is true for them.
- **Bulletin cycle hour** (job fix, 2026-10-22): NOAA writes the 01Z and 07Z cycles' hour space-padded ("Cycle :
  20261022  1 UTC"); the job's check wanted two digits and dropped every bulletin of those runs (run 2026102201 was
  published with none). `glwu.BULL_CYCLE_RE` takes one or two digits and compares the hour as a number.

### GFS station winds (plan section 53, the job)

The forecast table's Wind column is GFS's 10 m wind at the station: one quoted point line per hour in the station's
WAVEWATCH III spectra file. NOAA's AWS copy keeps those only inside the run's `gfswave.tHHz.spec_tar.gz` (about 1.7 GB,
a gzip of 918 members of 7.75 MB). The job `tools/model_frames/gfs_winds.py` (workflow `model-gfswinds.yml`, every 10
minutes and by dispatch, also through the trigger Worker) streams that archive once per run: gzip, then tar in stream
mode, one member in memory at a time. It keeps every step's point line with the site's own parse rule, so the values
equal what the site read from NOMADS's `.spec`.

- **Objects** under `gfswave/winds/v1/` (immutable but the pointer, which is written last):
  - `<RUN>/winds.bin`: count x 385 x 2 little-endian uint16, speed in 0.01 m/s and direction (FROM, degrees true) in
    0.1 deg; 65535 = missing. The `.spec` prints 2 and 1 decimals, so the values round-trip exactly.
  - `<RUN>/index.json`: `format` gfswinds-v1, `run`, `steps` 0..384, `stations` (id -> slot), `count`,
    `record_bytes` 1540, `missing`, `units`, `sha256` of winds.bin, `members`, `left_out`, `built_utc`, `source`.
  - `latest.json`: `run`, `published_utc`, `index`, `stations`, `steps` (max-age 300).
- **Discovery**: the last four 6-hour cycles, newest first, by a HEAD of each archive (at least 1 GB). NOAA writes the
  archive whole or not at all, about 5.5 hours after the cycle.
- **Exit codes**: 0 published or already live; 3 no complete run yet, NOAA not serving it, or the 20-minute build
  budget ran out (the next tick retries); 1 a failure (recorded under `failed/<RUN>.json`, retried after an hour, at
  most 6 times) or the stale alarm (the live run 18 h old or more, at most once every 6 h).
- **Checks**: every member a regular file `./gfswave.<id>.spec` of 1 B to 32 MB, once each, at least 500 members;
  at least 90 % of them start at the run's hour (another run's archive under this run's name is refused); the gzip
  stream is read to its end, so its CRC and length are checked. A changed layout fails loudly. A stalled download
  (60 s without a byte) is a failure; only the build budget is an exit 3. While a newer run cannot be built (not
  served, over budget, waiting after failures) the job still raises the stale alarm once the live run is 18 h old.
- **`--run RUN`** never moves the pointer back to an older run and never rewrites a published run.
- **Retention**: 8 runs (two days). The SWAN tables' wind back-fill reads the GFS run of the SWAN table's first hour
  (12Z of PacIOOS's publish day) for as long as that table is shown, about a day: just before PacIOOS's next update
  that is the 5th or 6th newest run, up to about 30 hours older than the newest. 8 leaves room for a late update.
- **Cost**: run 2026102512 on GitHub's runner took 67 s at a maximum RSS of 67 MB; it published 1,413,720 B for 918
  stations. Writes per run: 3.
- **Local**: `python tools/model_frames/gfs_winds.py --dry-run [--run RUN] [--out DIR]` builds without publishing and
  can write the two files to DIR; `--local DIR --run RUN` builds from a downloaded archive.

### NWPS forecast tables (plan section 59)

NOAA NWPS is the National Weather Service offices' nearshore SWAN model. Each office runs it 1-8 times a day (when
its forecasters start a run) to +144 h and publishes hourly 2-D wave spectra at named points on NOMADS
(`com/nwps/prod/<region>.<date>/<office>/<HH>/CG1/nwps.tHHz.spc2d_<id>_cg1.<office>.txt`; until 2026-11-09 the
names were `spc2d_<id>_CG1.<office>.txt` and `<office>_nwps_CG1_<date>_<HH>00.grib2`, now `nwps.tHHz.cg1.<office>.grib2`:
the job reads both and fetches each file by the name NOAA lists). At 112 forecast
stations (`nwps_stations.json`: the office's point within 25 km of NDBC's buoy, the nearest office when two publish
it; built by `tools/build_nwps_stations.py`) the forecast window offers a model button **GFS | NWPS**; GFS-Wave opens
first.

- The job `tools/model_frames/nwps.py` (workflow `model-nwps.yml`, every 10 min, dispatched by the trigger Worker):
  per office the newest run whose CG1 directory is complete (the grib present, the newest file 5 min old) and newer
  than the live one; each station's spectrum read by `spc2d.py` and split into swells per hour by `partition2d.py`
  (the watershed of Hanson and Phillips; small parts merged; Tp from a log-parabola on the per-Hz spectrum; the
  energy-weighted mean FROM direction; ties after rounding each value's mantissa to 40 bits). Published to the frames
  bucket: `nwps/v1/<office>/<run>/<sid>.json`, the run's `index.json`, then `nwps/v1/latest.json` last; 4 runs kept per
  office. NOMADS is asked one request at a time; a throttle, a NOMADS that does not answer or the 20-min budget stops
  the tick (exit 3); a failed office build is retried after an hour, six times; a stale alarm after 24 h without a new
  run anywhere.
- The site (`parse_nwps` in app.py) reads only the bucket: the pointer (5 min; the last good one serves 6 h), the
  office's newest run listing the station, else its kept runs; each file checked. Rows in the GFS table's shape
  (feet, FROM, the site's swell rank); the Wind column is the GFS station winds (section 53). `?model=NWPS` is honoured
  only at the 112 stations; `/healthz` reports `nwps`.
- Limits (G41, step 8): the pointer is read by one thread at a time (a request holding a good pointer is served it
  meanwhile; one holding nothing waits up to 10 s); a failed read with nothing held is asked again only after a minute;
  every run name must be a real date; at most the newest 8 kept runs are tried, in 20 s in all (a read starts only with
  a whole read's time left), and none after the bucket stops answering (a missing or refused file, or one over its size
  cap, still moves on to the next run). The Location line names the NWPS point the numbers are for (the file's), not
  the GFS bulletin's point.
- An office that stops (owner, G41): the window says "· N h old" (header, in its own span so phones keep it, and the
  line above the table, also on the no-script page) once the run is over 36 h old (Honolulu's own runs reach ~32 h
  before the next lands). Past 72 h the station is served as one without NWPS: no NWPS button, and a request for NWPS
  gets the GFS table, until the office publishes again. The GFS path judges this from the pointer the server already
  holds (never a bucket read on a request's path); the live scheduler's pass (every 30 s) re-reads a pointer past its
  5-min TTL in a background thread, so the button follows the offices within about 6 minutes whether or not anyone opens
  an NWPS table, and a pointer whose last good read is over 6 h old decides nothing (G41 re-check F-1). The NWPS table's
  cache key carries the run the held pointer names, so a new run is served at once. One answer judges the model once.
  A run over 48 h old has early hours older than every GFS winds run kept, so its wind gaps there are final (the table
  kept the full 30 min; `wind_complete` true).
- Validation (2026-10-28, 30 stations, 4,350 hours): combined Hs vs NOAA's GFS bulletins |diff| 0.19 m; NOAA's swell
  systems of 0.5 m or more matched within 2 s / 30 deg 88 %; hour 0 vs the buoys |Hs - WVHT| 0.22 m. Record:
  `docs/reviews/nwps-G41-adversarial.md`.
- Rollback: `prod-pre-nwps-job` (the job), `prod-pre-nwps` (the site). Disabling `model-nwps.yml` stops new runs; the
  site keeps the last ones for the runs kept.

### The GFS table's swell split: "GFS Spectral" (plan section 77)

NOAA's station bulletin (the GFS table) merges two swells into one in about 6.5 % of hours at the Hawaii, California
and Guam points (sections 76a-76e measured it: a 6-7 ft NW groundswell and a 5-7 ft N wind swell shown as one 8-9 ft
"swell" from 355 deg). The site now splits the swells itself from NOAA's own station spectra: the job
`tools/model_frames/gfs_spectral.py` (workflow `model-gfsspec.yml`, cron `*/10`, the trigger Worker's list) streams
the run's `spec_tar.gz` a second time (the GFS winds job's stream helpers; NOAA's AWS copy, no charge), sends every
listed station's member to a process pool (`GFSSPEC_WORKERS`, default the runner's cores; a bounded queue, at most two
members per worker in flight) that reads the WAVEWATCH III spectra (`ww3spec.py`: 50 frequencies, 36 directions
"going to" in the file's order, +180 = FROM, per-degree densities) and splits each hour with `partition2d.partition_v2`
(the measured section-76e rules: no smoothing below 0.20 Hz, a rejoin of touching pieces within 30 deg / 12 % in
period across a shallow pass, fragments under 0.25 m folded into their nearest neighbour, wind-sea pieces joined within
45 deg of each other and 60 deg of the wind; `RULES` names every setting and is published in the index). One binary per
run: `gfswave/spectral/v1/<RUN>/spectral.bin` (per station slot x 385 steps: the combined height, the part count, six
parts of height 0.01 m / peak period 0.1 s / direction FROM 1 deg with the wind-sea flag in bit 12; 65535 = none;
~11 MB), `index.json` (stations -> slots, sha256, rules, what was left out) and the pointer `latest.json` LAST; four
runs kept under the prefix; `failed/` and `notready/` records; the stale alarm at 18 h; a 25-minute budget. Measured:
723 stations in ~6 min on a 4-core runner; the runner's build equals the laptop's byte for byte.

The site (`GFS_SPECTRAL=1`; unset = the bulletin as before): the live scheduler's pass re-reads the pointer every
5 minutes and fetches a new run's index and binary in one background thread (never on a request thread), checks them
(format, run, steps, record size, count, sha256) and holds the two newest runs in memory (~22 MB); a station's rows are
sliced from memory, the wind of the SAME run joined from the GFS winds table (section 53). The spectral table IS the GFS
table whenever its run is the site's bulletin run or newer. While the site's run is newer (the ~15 minutes after each
new run before the job's file lands, or a job behind) the PRIOR run's spectral table keeps serving (its own run line,
its own wind) with the note "12 UTC run spectral analysis in progress" (one cycle behind) or "... delayed", for up to
18 hours (`_GSPEC_PRIOR_MAX_H`; section 77c, owner 2026-11-02); the page keeps such an answer only one minute, so the
next load of the station after the job's file lands shows the new run. A table already on screen follows by itself
(section 77d): while it carries the note the page asks again quietly, every minute while the run is due ("in progress",
"ours arrives shortly") and every 5 minutes otherwise (a late run, or NOAA's split meanwhile), with no spinner and no
error box. A re-ask that fails (busy, an HTTP error, no answer, an error answer) waits twice as long each time, up to
10 minutes, until an answer comes; an error answer on screen is never asked again by itself. When the answer changes
it swaps in place and the note goes: the detailed table keeps the hour in view (in Graph view, Summary mode or a
parked window the hour comes back when the table shows again), and the overlay's run line follows without rebuilding
its panel. Another load cancels it; a hidden tab waits and asks the moment it is shown. On phones the station name keeps its room and this note is cut (whole in
the tooltip and on the meta line); an age note ("· 40 h old") stays whole. Past 18 hours, with nothing held (the first
minute after a restart) or when a newer held run lacks the station (the job left it out), NOAA's own split of the
site's run is served, through the bulletin
path's cache, under its own key kept one minute, with the note "Swell split: NOAA's (ours arrives shortly)" (nothing held
yet and the reads not failing for half an hour) or "Swell split: NOAA's".
The answer says which split it carries (`split`: spectral / noaa; `split_note`). NOAA's own split stays one press away:
the model button **GFS | GFS (Bulletin)** (model `GFSB`; shown at every listed GFS station; never at a forecast point
or a lake station), the header then "GFS (Bulletin) · run …". A spectral run 48 h or older has early hours older than
every winds run kept, so its blank wind cells are final. The combined height is the spectrum's own (NOAA's to 0.03 ft);
the table shows the six most powerful parts of 5 cm or more (a seventh goes). `/healthz` reports `gfs.spectral` (the
pointer's run, the runs held, the last error, answers served from each split and from the prior run; never part of `ok`). With the flag unset
every station answer still gains one key, `gfsb_available: false` (the tables are byte-identical otherwise), and the
48-hour wind rule now reaches the bulletin path too: an old GFS run's blank early wind cells are final there as well
(G48 A P4-1).

### PacIOOS SWAN tables: the Pacific islands and the freshness rule (plan section 64)

PacIOOS publishes a bulletin table for each of its SWAN nests' buoys in one format
(`https://www.pacioos.hawaii.edu/ssi/wavebuoy/swan_bull/tables/buoy.cdipNNN.table`: hourly rows of the total and six
partitions, the first 6 hours a spin-up the site drops). `SWAN_STATIONS` in app.py maps the NOAA station ids to the
table ids: the 12 Hawaii buoys and, since section 64, five Pacific-island buoys whose NOAA forecast station the site
already lists: 52200 Ipan and 52202 Ritidian Point (Guam), 52211 Tanapag (Saipan), 51209 Aunu'u (American Samoa) and
52212 Ngaraard (Palau, a 14-day run). The three Guam / Saipan buoys are NWPS stations too (office GUM), so their model
bar shows **GFS | SWAN | NWPS**. Left out: 51214 King-Poloa (American Samoa) and a second Palau point (cdip283): PacIOOS
has tables for them but NOAA no forecast station, so they cannot be a page station. The Wind column of a Pacific table is
the GFS station winds (section 53) joined by hour, back-filled from the earlier GFS run as for Hawaii.

PacIOOS runs once a day (~23:00 UTC) and skips some days; its whole table export stalled for three days once (section
58). The freshness rule is the NWPS rule of section 59: every table fetch records its region's publish time (the
table's `Last-Modified`), and the live scheduler's pass (every 30 s) asks one region's representative table for its
header (a HEAD, ~300 B) in a background thread whenever its record is over 5 min old (never on a request's path; a failed
probe is tried again after a minute; off with `SWAN_PROBE=0`). The regions share one run and one publish time per
region: `SWAN_REGION` = hawaii (cdip106), mariana (cdip121), samoa (cdip189), palau (cdip219). Past 36 h the window says
"· N h old" (the header's own span, the line above the table, the no-script meta line); past 72 h the station is served
as one without SWAN (no button, a request for SWAN gets the GFS table; the page's station list follows the answers in an
open tab) until PacIOOS publishes again. A record whose last good read is over 6 h old decides nothing (SWAN is offered;
the reader then judges the table by its own cycle line). The SWAN table's cache key carries the publish time the held
record names, so a new table is built at once. A table over 48 h old has early hours older than every GFS winds run
kept, so its blank wind cells are final (the table kept the full 30 min). `/healthz` reports `swan` (each region's
publish time, age and last error; never part of `ok`).

### Sea surface temperature tiles (plan section 44, the job)

A daily observation layer beside the model overlays: `tools/model_frames/sst.py` (GitHub Actions `model-sst.yml`, its own
concurrency group, cron hourly at :20, re-enabled by the keepalive; NOT dispatched by the 10-minute trigger Worker: a daily
product) publishes the newest NASA JPL MUR SST v4.1 day as tiles; `sst_tiles.py` holds the tiling (pure numpy).

- **Data**: MUR v4.1 (GHRSST L4, doi:10.5067/GHGMR-4FJ04): a gap-free daily analysis of satellite infrared and microwave
  data and in-situ measurements on a 0.01-degree grid (36,000 x 17,999), the night-time "foundation" temperature (below
  the daytime warm layer). Taken from NOAA CoastWatch's ERDDAP mirror (`erddap/files/jplMURSST41/`, anonymous HTTPS,
  NetCDF-4 read with h5py: ~750 MB a day; a day's file appears ~26 h after its nominal 09Z time; ERDDAP revises the last
  7 days daily, the job takes each new day once). Free and redistributable; credit "NASA JPL MUR SST v4.1 via NOAA
  CoastWatch ERDDAP" (the manifest's `source` block). Nothing free is global, cloud-free AND hourly at this resolution
  (hourly geostationary SST has cloud holes); the owner chose this daily analysis (2026-10-16).
- **Values**: open sea (MUR mask 1); MUR's own analysed values on land-flagged pixels within 3 pixels (3 km) of open sea
  (MUR extends its analysis smoothly over the coast: next to the sea those values differ from the sea pixel by 0.003-0.03
  deg C, like two sea pixels; 2026-10-14 file); then two rings of the mean of valued neighbours over other land pixels,
  so water the precise GSHHG coastline has inside MUR's coarser land mask gets a value (the client clips land with
  GSHHG). Lakes (mask 5, incl. the Great Lakes) and ice-covered water (mask 9 / 13: sea-ice fraction 15 % or more in
  every such pixel) stay empty, as the wave overlays leave ice empty. deg C = 25 + raw / 1000 (MUR stores kelvin as
  int16 x 0.001 + 298.15).
- **Tiers** (all on MUR's own 0.01-degree lattice, nothing resampled): `t0` the whole globe at 0.25 degree (the mean of
  the 25 x 25 pixels centred on each node: the overlay frames' 1440 x 721 grid; fixed code range -2..35 deg C);
  `t1` 0.05 degree (5 x 5 means) in 20-degree cells; `t2` every pixel in 5-degree cells. Cells are named by their
  south-west corner on multiples of the cell size from 0 (`<lat0>_<lon0>`, the client's `coastCellsForTile` rule:
  20-degree cells run -100..80) and hold n + 2 nodes a side, a one-node apron shared with the neighbours: row r / column
  c is centred at lat = lat0 + cell - r * res, lon = lon0 + (c - 1) * res (rows north to south). Codes are 8-bit, 0 = no
  value, v = lo + (code - 1) / 254 * (hi - lo) with lo / hi per cell (in the manifest, covering the apron so nothing
  clamps); steps were at most 0.07 deg C (t2) and 0.10 deg C (t1) on 2026-10-14. A t1 / t0 node with no valued pixel
  but land in its block takes the mean of its valued neighbour nodes (one ring).
- **Bucket**: `sst/v1/<YYYYMMDD>/<BUILD>/t0.png`, `t1/<cell>.png`, `t2/<cell>.png` (immutable; BUILD = the build's start,
  `YYYYMMDDTHHMMSSZ`: a tile's bytes depend on its cell's lo / hi in the manifest that names it, so a day built again never
  reuses a cached key), `sst/v1/<YYYYMMDD>/stats-` and `manifest-<published>.json` (the manifest's tier `dir` and `tier0.key`
  name the build directory), then `sst/v1/latest.json` (`{format, day, run, manifest, published_utc, complete}`, max-age
  300) LAST; `failed/<day>.json` (a failed build backs off 1 h, up to 6 times; pruned once older than every kept day);
  3 days kept (`--keep`), pruning whole `sst/v1/<8 digits>/` directories only. One day: 1,837 t2 cells (79.5 MB), 152 t1
  cells (5.1 MB), t0 221 KB; built in ~95 s here, 75 s on GitHub's runner (download 10 s, RSS 3.3 GB).
- **Download**: one whole request per try (ERDDAP answers every Range request on `/files/` with 416, so a cut transfer
  starts again from byte 0); 4 tries; the size must equal the listing's; given up after 40 minutes (a recorded failure with
  its back-off, well inside the workflow's 60).
- **Exit codes**: 0 published, nothing new, or a quiet outage (the ERDDAP listing fails, or a day keeps failing) while the
  LIVE day is fresh; 1 a download / build failure, or the live day more than 4 days old (on any quiet path; the run fails,
  GitHub mails, at most once every 12 h, record `sst/v1/stale-alarm.json`; nothing published yet counts as stale);
  2 bad arguments. `--dry-run`, `--local DIR` (write every object to a folder), `--file PATH --day YYYYMMDD` (a file on
  disk), `--force`; a run with `--day` never raises the stale alarm.
- **Accuracy** (2026-10-14 tiles against NDBC's own water temperature that day, daily means, US coasts and Hawaii):
  open-water buoys 129, median difference 0.24 deg C, RMS 0.58, 77 % within 0.5 and 91 % within 1 deg C (tiles 0.16
  warmer on average); coastal and harbour stations 128, median 0.48, RMS 1.01, 52 % within 0.5 and 80 % within 1 (tiles
  0.36 COLDER: shallow harbour water runs warmer than the foundation temperature; Honolulu Harbor 1.4, Kaneohe 1.0).
  Hawaii's seven buoys all within 0.5 deg C (the largest, Waimea 51201, +0.50). No value at the Great Lakes (lakes are left empty) or in rivers and back-bays
  beyond the 2-pixel fill. The coastal error goes BOTH ways: at open surf beaches the tiles can read warmer than the
  water (2026-10-15, through the site's own readout: all four Gold Coast / Tweed surf buoys 0.6-1.1 deg C warmer; G31),
  while harbours and bays read colder. MUR is a night-time "foundation" temperature: the afternoon surf zone can be
  warmer. The readout keeps one decimal (owner, 2026-10-16); the credit's title says the above.
- **Tests**: `tests/model_frames/test_sst.py` runs the same tiling code on a 20-pixels-per-degree synthetic world (the
  `Geo` lattice parameter). Review record: `docs/reviews/overlays-G31a-adversarial.md`.
- **The client store** (asset 2.18.0, plan section 44 step 3; nothing on the page yet): `static_overlay/overlay.js` reads the
  day through an `SstStore` (one per bucket root per page, like the coast stores): the pointer (`no-cache`, 15-s watchdog),
  the manifest (validated: the fixed -2..35 range, the tier geometry px x res = cell, a one-node apron, every cell a
  [lo, hi, bytes] triple), the 0.25-degree frame through the frames' own decoder, then cells on demand: a tile draws from
  the finest tier its zoom wants (the frame below tile zoom 5, 0.05-degree cells from 5, 0.01-degree cells from 8) whose
  cells are all in hand, the next coarser meanwhile, and is redrawn when they land; <= 4 cell downloads at once, a 24 MB
  LRU that never drops a cell a tile on the map could read, 404 / undecodable = final, other failures a 60-s cooldown; the
  pad cells one contour step around a tile are fetched too (never a condition for drawing). The store is a pluggable SOURCE
  on the tile layer (`setSource`): its sampler writes fractional codes over the fixed range into the layer's code buffer,
  bilinear over the four nodes around each pixel centre within its own cell (absent nodes drop out as in the frames), so
  the composer, the land clip, the readout (= the drawn pixel: the tile records the tier it drew) and the contours are the
  frames' code unchanged; the isotherms are traced on the unsmoothed values with the deg F offset carried as a level offset
  (hs / tp contours are byte-identical). A world copy samples the one world; a point on a cell edge reads the same from
  either side within the cells' quantisation (exactly when their ranges agree). `tests/overlay/sst.test.js` (14, incl. two
  published cells of 2026-10-15 against ERDDAP's own values and the real seam between them).
- **The overlay field** (asset 2.18.1, plan section 44 step 4): env `SST_OVERLAY=1` adds "Sea surface temperature" to the
  overlay dropdown (off by default: the client shipped first; a saved `sst` with the setting off starts Off). It is an
  OBSERVATION: while it is shown the model dropdown, the play button, the ribbon, the overview slider and the Run /
  Updated / Next Update lines go (the panel's mode `obs`); the head names the source ("NASA MUR (1 km, daily)"), the
  details show the scale and ONE date line ("Day: Thu, Oct. 15 (daily analysis)"; a warning past 4 days old, the job's own
  stale line); folded: "SST · Thu, Oct. 15". Units follow the site unit (deg F as an affine unit: the ticks 40-80 + "95+ °F",
  the isotherms every 2 F; Metric 0-25 + "35+ °C", every 1 C); the legend's knots give 15-30 C 56 % of the bar; the scale is
  the owner's pick B (2026-10-16), a thermal ramp from deep purple through blue, teal, green, yellow, orange and red to dark
  red, over the imagery at 0.75 opacity, clipped at the GSHHG coastline. No particles. The credit reads "Overlay: NASA MUR
  SST" (+ "· GSHHG"). A switch to it keeps the model's run, caches and time: back on a model field the picture returns at
  the time the viewer had (the same carry as a model switch) and resumes playing if it was; the observation saves no time.
  The 30-minute check only notes a newer day; the next switch to it shows the new one.
- **G31 fix round** (asset 2.18.3; record `docs/reviews/overlays-G31-adversarial.md`): the day's load times each step by
  stall (no answer or no bytes for 15 s), not one 15-s budget, so a slow link loads it; a viewer's pick, Retry or On tries
  again at once (the 60-s cooldown only paces automatic re-loads); each cell download has its own 15-s stall timer (then a
  cooldown and a retry); the tiles at the date line ask for the cells beyond it (their isotherms reach the 180 meridian);
  tiles entirely on land ask for no cells; one least-recently-used order across both tiers; leaving SST clears the decoded
  cells (owner; the day's frame and manifest stay); the isotherms every 2 C / 4 F below tile zoom 7 (owner), and the 0 C
  line is drawn; a time carried through SST keeps the model's run (a newer one stays an Update banner) and, after a reload,
  its play state; the stale line can appear on a tab left open on SST; the overlay select is named "Map overlay".
- **G31 re-check, fix round 2** (asset 2.18.4): a page loaded on SST keeps the saved play state (only a carried state writes
  it); Retry with nothing on the map and a newer run known lets a carried time's pinned run go (a run pruned while SST was
  up); bodies are read chunk by chunk wherever the browser streams them, so the stall timers measure silence on browsers
  without DecompressionStream too; a rejected `cancel()` is caught. `tests/overlay/sst_timers.test.js` (with `sst_net.js`: a
  fake clock and a held network of real PNG bytes) drives the real `decodeFrame` / `readBody` path.

### Satellite wave heights and Sentinel-1 swell (plan sections 45 and 81, the jobs)

Two observation products beside the model overlays, published by GitHub Actions on the frames bucket and read by the
map's satellite layer (section 81's client; nothing on the page until it ships):

- **`tools/model_frames/alt.py`** (workflow `model-alt.yml`, group `model-alt`, cron `7,37 * * * *` as the fallback,
  dispatched every 10 minutes by the trigger Worker with the other jobs, kept alive by the keepalive): the last ~30 h of
  along-track altimeter significant wave height from Copernicus Marine `WAVE_GLO_PHY_SWH_L3_NRT_014_001` (1 Hz `VAVH`,
  every mission flying, buoy- and cross-calibrated), read anonymously from the open CloudFerro bucket (STAC first for
  the datasets' native prefixes, then the pointer's cached list, then the bucket's own directory listing; the 1 Hz
  datasets only). Credit "Generated using E.U. Copernicus Marine Service Information", doi 10.48670/moi-00179, in every
  chunk and the pointer. NOAA's Jason-3 OGDR (public domain, ~25 min behind) joins as a fourth source from NOAA's
  public directory of cycles (`alt.JASON3_INDEX`; the newest two cycle indexes are read; the repository variable
  `ALT_JASON3_INDEX` overrides the URL, `off` leaves OGDR out): its 1 Hz Ku-band ocean readings with the retracking
  quality flag 0 (`swh_ocean_compression_qual`), over open ocean, under neither rain nor ice; those inside CMEMS's own
  Jason-3 pass are dropped, so OGDR only fills the hours CMEMS has not delivered (a real day: 13-134 readings a window
  survive). Verified on 2026-11-04 against CMEMS's Jason-3 file of the same pass: 3594 readings match to the second,
  median difference 3 mm, 5-95 % within 0.2 m. Each
  reading is **collocated with GFS-Wave**: the newest run whose cycle is at or before the reading (the live run, then
  6 / 12 / 18 h older; a run without the frame gives way to the next older), linear in time between its hourly `hs`
  frames, each sampled bilinearly over the present 0.25-degree nodes with the client's absent rule (weight < 0.25 =
  none); `model_edge` marks a reading beside an absent node, `near_land` one within a cell of GSHHG land (the fill
  mask `fill_allow.png`). The frames' hs range must be `encode.FIELDS["hs"]` (else the job exits 1: a range change
  needs a deliberate change here first).
- **`tools/model_frames/sarswell.py`** (workflow `model-sarswell.yml`, group `model-sarswell`, cron `9,39 * * * *`,
  dispatched and kept alive the same way): the last ~56 h of Sentinel-1C and CFOSAT (Sentinel-1A's dataset ended in
  April 2026, 1B's in 2020) SAR wave-mode swell partitions from `WAVE_GLO_PHY_SPC-FWK_L3_NRT_014_002`. Verified on a real
  file (2026-11-04): a dataset folder holds the 3-hour observation files
  (`dataset-wav-sar-l3-spc-nrt-global-<sat>_<t0>Z_<t1>Z_P<production>Z-3H-nrt.nc`, the only ones read) beside the
  propagated storm-source "fireworks" files (a 20-day span, a storm id in the name: never matched); the observations are
  the group `obs_params`, one row per partition (`VAVH` m, `VTPK` s with the CF name `..._at_variance_spectral_density_
  maximum` = the PEAK period, `VPED` with `..._from_direction_...` = FROM, time in days since 1950, the product's
  per-partition quality flag `L2_partition_quality_flag` 0 very_good .. 4 poor), the rows sharing a time and position one
  point; the file's root arrays of the same names are the partitions propagated along their great circles (left out).
  Per point up to 3 partitions of quality very_good / good / medium (low and poor dropped), the dominant (by height)
  first: height, PEAK period, direction the swell comes FROM; the per-variable coherency flags (`VAVH_flag` etc.) are
  counted in the stats, not filtered (38 % of a real file's partitions fail the Hs one while the product's own flag calls
  them very good). The reader refuses a file whose period variable is not a peak period or whose direction is not
  "from" (the variables' attributes say which; the MFWAM lesson), one without `obs_params`, a time axis in neither
  days since 1950 nor seconds since 2000. One batch a day lands about 23Z covering the 36 h up to ~18Z (the day
  before's windows produced again under the new stamp: rebuilt), so the newest point is 5-31 h old and the job keeps
  56 h (19 windows): the 24 h before the newest point stay in reach until the next batch. Credit as above, doi
  10.48670/moi-00178.
- **Chunks** (`altfmt.py`; one per 3-hour window, magic `ALT1` / `SWL1`): the magic, a u32 header length, a JSON header
  (`format, window, t0, t1, build, n, columns [[name, dtype, scale, none]...], missions, segments [[mission index,
  start, count]...]` (time-sorted per mission), the heights' `runs` and `model` block, `inputs`, `credit`) and ONE zlib
  stream (the browser's `DecompressionStream('deflate')`) of the columns concatenated, little-endian. Heights: `t u32`
  (s since 2000-01-01) · `lat i32` x1e-6 · `lon i32` x1e-6 (-180..180) · `swh u16` x0.001 m · `model u16` x0.001 m
  (65535 = none) · `mission u8` · `run u8` (255 none) · `flags u8` (near_land 1, model_edge 2): 19 bytes a reading, ~44k
  readings a window. Swell: `t, lat, lon, n u8, mission u8, flags u8`, then `hs1..3 u16` x0.001 m, `tp1..3 u16` x0.01 s,
  `dir1..3 u16` x0.01 deg (65535 none): 33 bytes a point. A chunk over 2 MB is refused (a warning past 1 MB).
- **Bucket**: `<prefix>/w/<WINDOW YYYYMMDDTHH>/<BUILD YYYYMMDDTHHMMSSZ>.bin` (immutable; a rebuilt window is a new
  key), `<prefix>/stats/<BUILD>.json`, `failed/<WINDOW>.json`, `stale-alarm.json`, then `<prefix>/latest.json` LAST
  (max-age 300): `{format, magic, build, published_utc (the last chunk change), checked_utc (every run), newest_utc,
  window_s 10800, keep_h 30 (swell 56), encoding "deflate", missions [{id, short, name}], chunks [{key, window, t0, t1,
  n, bytes, build, missions, newest_utc, inputs}] (ascending, at most 20), model, columns, datasets, stats, source}`; prefixes
  `alt/v1` and `sarswell/v1`. A window is rebuilt when the digest of its inputs (file names and sizes + the format key)
  differs from the pointer's (upstream regenerates a window's file every 30 min while data arrives); the live model run
  joins the digest of the windows ending after its cycle, so a new run re-collocates the readings it covers (the newest
  run whose cycle is at or before the reading holds; older windows keep their model value); the window's readings are
  `t0 <= t < t1` (half-open: a daily swell file splits into windows without duplicates); nothing changed = the pointer
  rewritten with `checked_utc` only. A file that fails to download (a 404 is not retried: files are purged between the
  listing and the GET) or that the reader refuses (a summary WARNING names it) is dropped from that build (the chunk is
  published with `inputs: null` and tried again; after 3 attempts on the same inputs the window waits 2 h between
  tries, never given up for good); a dataset whose listing fails is left out of the digest (the chunk comes back whole
  when the listing returns); a frames host that cannot be read ends the run quietly, charged to no window. Prune:
  windows the pointer no longer names and older than 36 h go whole (their failure records too); a superseded build 2 h
  after its supersession (the pointer's `superseded` list carries the time: a client holding the previous pointer still
  reads it meanwhile); unnamed stats older than 24 h. Stale: the newest reading older than 12 h (heights) / 48 h (swell:
  daily batches 7-10 h behind) ends the run with `STALE:` and exit 1, at most once every 12 h (a model range change
  alarms the same way, once every 12 h, and publishes nothing); a mission whose newest reading (the pointer's
  `missions[].newest_utc`) is older than 48 h (HY-2B 96 h) is a summary WARNING. The dataset list is re-read from STAC
  every 6 h (the pointer caches it, `datasets_utc`). Exit codes as the SST job (0 published / nothing new / a quiet
  outage; 1 a failure or an alarm; 2 bad arguments); a manual `--window` run never alarms and exits 1 when it fails;
  `--dry-run`, `--local DIR`, `--force`, `--keep-h`, `--frames-root`, `--no-model`, `--jason3-index URL|off`;
  `sarswell.py --inspect FILE` prints a file's variables. Jason-3 OGDR readings inside a CMEMS Jason-3 pass (readings
  up to 60 s apart, 1.5 s of slack) are dropped, CMEMS's own quality gaps included; only the hours CMEMS has not
  delivered survive. A real local build (2026-11-04, `--local`): heights 10 windows, 433k readings, 9 missions, 61 s,
  obs - model over open ocean median +0.13 .. +0.17 m, p90 0.5-0.6 m (the altimeters read above GFS-Wave); swell 1
  window in reach that evening (154 points: Sentinel-1C 84, CFOSAT 70), the chunk read back equal to the NetCDF.
- **Known limits**: the model runs tried are the live one and the three before it (publish.py keeps four), so readings
  older than the live cycle minus 18 h (about the oldest 1-7 h of the 24-h window) carry no model value (`model` none);
  the swell layer's "last 24 h" are the 24 h before its newest point, 5-31 h behind the clock (one batch a day); a swell
  partition's height is drawn whatever its Hs coherency flag (`VAVH_flag`; counted in the stats) because the product's
  own quality flag, the documented one, keeps most of them: the owner can tighten this later.
- **Tests**: `tests/model_frames/test_alt.py` (a fake STAC, bucket listing, product files written with h5py and frames
  host drive both jobs end to end: the digests, the chunk round trip, the collocation against a hand-computed value, the
  pointer last and only on a change, prune, the stale alarms, the swell reader's refusals).

### The gridded satellite wave height (plan section 82, the job)

- **`tools/model_frames/altgrid.py`** (workflow `model-altgrid.yml`, group `model-altgrid`, crons `17,47 7-10 * * *`
  and `17 0,3,6,12,15,18,21 * * *`; a daily product, so NOT on the trigger Worker; kept alive by the keepalive): the newest day of
  Copernicus Marine's level-4 gridded significant wave height, `WAVE_GLO_PHY_SWH_L4_NRT_014_003` (doi
  10.48670/moi-00180), dataset `cmems_obs-wave_glo_phy-swh_nrt_multi-l4-0.5deg_PT6H-i`: `VAVH_INST`, "an estimate of
  the instantaneous wave field every 6 h at 0.5 degrees, using all available level-3 along-track measurements and
  accounting for their spatial and temporal proximity". Anonymous on the same CloudFerro bucket as the level-3 jobs
  (`alt.py`'s STAC discovery, listing, download and failure machinery, imported). One ~9 MB NetCDF a day holds the
  four steps 00 / 06 / 12 / 18Z of a day and lands about 07:30Z the next day (the day's older production purged), so
  the newest step is 13-37 h behind the clock. Verified on the real file of 2026-11-03: the axes, scale and fill as
  expected, 55 % of the cells valid (open ocean only: blank within ~50 km of coasts and under ice), `VAVH_INST_FLAG`
  1 = an invalid value thresholded to 0 m (treated as absent); a local build decoded within half a quantum of the
  NetCDF at every cell sampled.
- **Frames**: the 359 x 720 grid (latitude ascending -89.5 .. 89.5) is flipped north-up and placed at rows 1..359 of
  the model's half grid (`run.GRID_HALF`: 720 x 361, lat0 90, lon0 -180, 0.5 deg, centre, periodic), the poles
  absent, so the client draws it through `ModelGridLayer` as it stands; quantised on `encode.FIELDS["hs"]` (the
  model's and the dots' colours), no coastal fill. Keys `altgrid/v1/<day>/<production>/hs-<HH>.png` (immutable),
  `altgrid/v1/<day>/manifest-<published>.json` (`{format "altgrid-v1", day, run, production, production_utc, grid,
  fields {hs}, frames [{step, valid_utc, file, valid_cells, max_m, clamped_high}], newest_utc, source, credit}`) and
  `stats-<published>.json`, then `altgrid/v1/latest.json` LAST (max-age 300: `{format, day, run, manifest, newest_utc,
  production, production_utc, published_utc, checked_utc, datasets, datasets_utc, credit}`).
- **Runs**: the newest listed day (the newest production per day); the same day and production = a heartbeat
  (`checked_utc`); a re-produced day = new frame keys, the older production kept 2 h after the pointer left it, then
  pruned (also on quiet runs; a prune error is a warning); an older day or production never moves the pointer (under
  `--force` it is rebuilt beside the live one, the pointer untouched); 3 complete days kept (`--keep` >= 2). A refused
  file (the reader's checks; a step with fewer than 50,000 valid cells, a real one holding ~143,000) is recorded under
  `altgrid/v1/failed/<day>.json` (3 attempts on the same production, then a scheduled try every 2 h; a manual `--day`
  run goes ahead); a failed download is a warning, never charged to the production; a pointer that is not an
  altgrid-v1 object is refused (nothing written over it). The newest step older than 48 h ends a scheduled run with
  `STALE:` and exit 1, at most once every 12 h. `--dry-run`, `--local DIR`, `--day YYYYMMDD`, `--file PATH` (a local
  L4 file: the real-file check; a LIVE publish without `--local` / `--dry-run`), `--force`, `--keep N`. Tests:
  `tests/model_frames/test_altgrid.py`; review record `docs/reviews/gridded-G53-job.md`.

### The satellite layer on the map (plan sections 81 and 82, the client; overlay asset 2.24.3)

- **Settings**: `ALT_OVERLAY=1` adds "Satellite waves" to the overlay dropdown (off by default: on once `alt/v1` is
  live); `SARSWELL=1` (with it) adds the Heights | Swell switch to the layer's own entry (on once `sarswell/v1` is live).
  A saved `sat` with the setting off starts Off (the SST rule).
- **The own entry** ("Satellite waves", mode `obs` like SST: no player, no model choice; the model's run, caches and time
  stay for the switch back): the last 24 h of readings up to the newest the pointer names, drawn in a `SatLayer` (a grid
  layer in its own pane, `obsPane` z 260, above the field tiles, below the particles) from the store of the kind
  chosen: **Heights** = the altimeter readings as dots in the wave-height colours (`SAT_FDEF` = the 0-60 ft scale: a dot
  is coloured exactly as the field would draw that value, `composeTile`'s LUT index), faded from alpha 1 at the newest
  to 0.35 at the window's far end, hollow (rim only) where the job flagged the reading near land; **Swell** = the
  Sentinel-1 points as arrows pointing where the swell GOES (the stored direction is FROM; + 180), the colour by the
  dominant partition's height on the same scale, the length by its peak period (4 + 1.1 s px, 6-26 px). Thinning by
  tile zoom (every 2^(7 - z)-th reading of a chunk segment, everything from zoom 7), newest drawn last (on top). The
  panel: the head "Satellite waves (CMEMS, last 24 h)", the Heights | Swell switch (remembered per tab), the wave-height
  scale, the readings line ("Readings: last 24 h, newest 11:40 AM HST (2 h ago) · 7 satellites"; "loading 3 of 8…" while
  chunks land, in place), the credit line the licence requires, a warning past the job's own stale limit (12 h; swell
  48 h); folded: "Satellite · newest 11:40 AM". The map credit reads "Overlay: Copernicus Marine" (the title carries the
  full credit and both DOIs). The hover on a dot: "6.2 ft · Sentinel-6A · 11:40 AM HST · model 5.4 ft (+0.8)" (the chunk's
  collocated GFS-Wave value; "model —" without one); on a swell point every partition ("Swell 1: 6.6 ft · 14 s · from 216°
  | Swell 2: … (Sentinel-1C, 6 h ago)"); nothing else is shown on this entry.
- **The gridded map** (plan section 82; `ALT_GRID=1`, with `ALT_OVERLAY=1`): a "Gridded map" box in the Satellite waves
  panel (off by default, remembered per tab as `satGrid`) draws the NEWEST step of the gridded job's day (`altgrid/v1`,
  Copernicus Marine L4, 0.5 deg) UNDER the dots and the arrows alike, in the entry's own `ModelGridLayer` (modelPane,
  z 250, under obsPane) as field `sat`: the wave-height colours and scale (`SAT_FDEF`, `satLut()`), the coast clip
  (`CLIP_FIELDS.sat`; the product is blank near coasts anyway), no lake mask, no contours. `GridStore` (`gridStore(root)`):
  the pointer (`no-cache`, a 15-s re-armed watchdog), the manifest (refused unless the grid is the model's half grid
  and the field's range is `SAT_FDEF`'s), the newest frame through the frames' decoder (`{720, 361}`); a failed re-read
  keeps the frame; a first failure cools down 60 s unless a viewer acts; re-read on the 12-minute satellite timer (a
  newer production taken in place). The note beside the box: "CMEMS L4 · Nov 3, 1:00 PM EST (31 h ago)" (the page's
  zone) / "loading…" / "unavailable"; past 48 h a warning line "The gridded map is 49 h old."; past 72 h the map comes
  off ("hidden: 73 h old"; owner). The hover appends " · grid 8.1 ft" to a dot's or a swell point's text and, over
  water with no reading under the cursor, shows "grid 8.1 ft · Nov 3, 1:00 PM EST"; the credit line adds
  `doi:10.48670/moi-00180` while the box is on (the map credit's title always lists the three DOIs). The Swell
  readings line names its window's end ("Readings: 24 h to 12:23 PM EST (7 h ago) · 2 satellites": the daily batch
  runs up to 31 h behind; owner). G54 fix round (asset 2.24.1; record `docs/reviews/gridded-G54-client.md`): the map
  needs the readings layer (never under the error panel); the hover readout goes with the map; one render a toggle;
  the frame in hand is drawn at once while a re-read runs; a new manifest naming the same newest frame keeps it (not
  fetched again); a pointer noted by the re-check is not read twice; the hover names the drawn step.
- **No readings over the model** (owner, 2026-11-05): the "Satellite readings" box under Wave height (the height dots
  within 3 h of the frame, in the model's colours; G51 / G52 reviewed) was removed in asset 2.23.5: a 3-h window of
  tracks covered too few frames to help. The hover's "model" value is the chunk's collocated one.
- **The store** (`SatStore`, one per bucket root and kind): the pointer (`no-cache`, a 15-s watchdog, validated:
  format, magic, `deflate`, the columns pinned against this file's copy of `altfmt.py`'s, at most 20 chunks each with a
  key under its prefix, a parseable disjoint span, counts within the caps), then the chunks a window needs, nearest the
  reference time first, at most 3 at once, each with a 15-s stall timer (404 / undecodable final; anything else a 60-s
  cooldown, the window asked for again when it ends). `decodeSatChunk`: the magic, the header length, the header's
  format / columns / n / missions / credit, the stream through the frames' inflater into exactly n x stride bytes, the
  segments contiguous and time-sorted, every mission index listed, lat / lon in range. The flat store (every loaded
  chunk the pointer names, time-sorted, missions mapped onto the pointer's list, `ord` = the reading's place in its
  segment for the thinning) carries a bucket index (`SatIndex`, CSR over 0.5-degree cells) the tiles and the hover read:
  `hitAt` = the top-most DRAWN mark holding the cursor (a dot's disc, an arrow's shaft and head: the newest, painted last,
  wins where tracks cross), else the nearest mark centre within 3 px of slack (the same window, stride and order as the
  tiles); G51 fix round, asset 2.23.1: see `docs/reviews/satellite-G51-client.md`; asset 2.23.2 (the real-data checks):
  the swell product's DOI is 10.48670/moi-00178 (the credit title and the panel's credit line), at most 20 chunks a
  pointer (the swell job keeps 56 h). G52 fix round (reviewer B, the test site; asset 2.23.3; record
  `docs/reviews/satellite-G52-test-site.md`): a reading the job flagged `model_edge` shows "model 0.6 ft (edge)" with no
  difference (the model beside an absent node is no comparison); a near-land reading says " · near land" and the panel
  carries the key "Hollow dots: within a grid cell of land (less reliable)."; the difference is that of the two numbers
  printed; the readings line counts spacecraft (Jason-3 and its OGDR feed once) and names a window retrying ("loading
  8 of 9… (1 retrying)") or one the bucket lacks ("· 8 of 9 windows"); on touch a plain tap on a dot or an arrow shows
  its readout for 4 s (the field keeps its long press). Asset 2.23.4: the readout's satellite flag is a closure variable,
  not a DOM attribute (the lake and playback test worlds' fake elements have no `removeAttribute`: coast-build #584 / #585).
  The pointer is re-read every 12 min while attached: a newer one becomes `next` and is adopted only once the chunks the
  current window needs from it have landed (no empty picture between pointers); chunks it no longer names go. `idle()`
  (another field) stops the downloads and keeps the samples; `abortAll()` (Off) stops the pointer load too.
- **Tests**: `tests/overlay/sat.test.js` (12, with the G52 cases: the decoder on real zlib bytes and every rejection, the pointer rules, the
  index against a brute-force scan, the colour pin against `composeTile`, the store with held downloads, the layer's
  draw order / hollow dots / alpha / empty-tile rule / split draw / hitAt, the controller's own entry, switch and hover
  texts); `bootstrap.test.js` and `tests/test_overlay_flag.py` cover the page's settings.

### Radar frames (plan section 85, the job)

`tools/model_frames/radar.py` (with `mrms.py` and `opera.py`, workflow `model-radar.yml`, dispatched by the trigger Worker's
10-minute tick) publishes the newest precipitation radar under `radar/v1/` on the frames host: a frame every 10 minutes, kept 24 h.

| Region | Source | Grid | Frame |
|---|---|---|---|
| conus, alaska, carib, hawaii, guam | NOAA MRMS SeamlessHSR (AWS Open Data, GRIB2) | 0.01 deg (Hawaii, Guam 0.005 deg, pooled to 0.01) | the file at slot + 4 min, else + 2, + 0: an instant |
| europe | EUMETNET OPERA maximum reflectivity (object storage, ODIM HDF5, CC BY 4.0) | 1 km Lambert azimuthal equal-area, regridded by the nearest source pixel | the label at the slot: the maximum over the 10 minutes ending there |

OPERA's files are read from EUMETNET's main bucket (`s3.waw3-1.cloudferro.com/openradar-24h`) and, for any slot it has
no file for or does not answer, from EUMETNET's documented backup with the same paths
(`object-store.os-api.cci1.ecmwf.int/openradar-24h-backup`). A slot is "not published" only when both answer 404; a host that
does not answer makes it Down (asked again next tick). The main bucket was empty from 2026-11-11 20:10 UTC (EUMETNET's
cloud-provider problem): Europe's radar stopped until the backup was added (section 83b).

A slot is a nominal time, `YYYYMMDDHHMM`. Every tier sits on one lattice of 1/ppd-degree pixels from a whole-degree box, row 0 at the
north edge. Codes u8: 0 = no radar coverage, 1 = covered, no echo (below 5 dBZ), code >= 2: dBZ = 5 + (code - 2) x 0.5.

| Tier | Pixels a degree | Unit | Written |
|---|---|---|---|
| t0 | 10 | the whole region | always; the client's tint and "no coverage" always come from here |
| t1 | 25 | 20-degree cells | with at least 6 pixels of 10 dBZ or more; echo only |
| t2 | 100 | 5-degree cells | with at least 40 such pixels; echo only |

A coarser pixel takes the k-th strongest fine pixel under it (k = 2 for t1, 3 for t0), so a storm core stays and one stray pixel cannot
paint 11 km; it counts as covered when any fine pixel is. A cell is named by its south-west corner and carries a one-pixel apron
(n + 2 pixels a side): row r is centred at `lat0 + cell + 0.5/ppd - r/ppd`, column c at `lon0 - 0.5/ppd + c/ppd`.

    radar/v1/<slot>/<region>/t0.png, t1/<lat0>_<lon0>.png, t2/<lat0>_<lon0>.png     immutable
    radar/v1/latest.json     max-age 60, written after each slot's frames: {slots: [{t, r: {region: {o, t1, t2}}, x}], gone, newest, ...}
    radar/v1/stale-alarm.json

`o` is the region's offset in minutes, `t1` / `t2` hex bitsets over the fixed cell tables (`radar.cell_table`, four bits a character,
least significant first), `x` the failed tries of a file never published (after 3 on a slot over an hour old, a gap). A tick tries the
last 3 slots, then fills older gaps newest first while its budget lasts (so a 24-hour loop fills in a few hours after a start or an
outage, never all in one tick). A slot past 24 h leaves the pointer for `gone`, and its objects go an hour later, per slot.

Failure mail stays rare. A source that does not answer (a time-out, a refusal, a cut body) is a summary line and exit 0, asked again
next tick; only a 404 counts as "not published". A file a reader cannot make sense of costs its own region at most two tries a tick and
nothing else: the other regions, older slots and the other source go on. One alarm per 12 h (exit 1), per region, when a region has no
frame newer than 6 h, or none newer than 30 minutes while its files fail to read; one when old slots stay undeleted for 6 h. One damaged
file among good ones is a line in the log, and after 3 tries a gap. What no tick can cure and no alarm can record (a bucket refusing
writes, a pointer that is not this job's) fails the run only around 00:00 and 12:00 UTC. The time limits: no new slot, region or delete past 5 minutes, uploads stop at 7, the workflow
at 12; a whole file 2 minutes; the bucket's client 10 s to connect, 30 s to read, 2 attempts. Run by hand:

    python -I tools/model_frames/radar.py --local out --slots 3     # write under a folder
    python -I tools/model_frames/radar.py --dry-run --slots 1       # fetch and encode, store nothing

The sources sit in one table, `radar.SOURCE` (plan section 86): each has its reader, how long after a slot its file can exist, how far
back it can be asked for and how long it may take. They run in that order inside one job, so the two oldest have written their frames
before a newer source's code runs, and a stray exception in one source costs the others nothing. `began` in the pointer records when a
region joined, so a new region does not read as silent since the job's first tick. The repository variable `RADAR_SOURCES` (e.g.
`mrms,opera`) switches a source off with no deploy; empty means all. `tests/model_frames/test_radar_golden.py` holds MRMS and OPERA to
their output before the table existed.

Stopping a source: use `RADAR_SOURCES`. Its regions stay listed and their frames age out, and the pointer stays valid for every client.
Rolling the job back past a region's merge is safe from the commit that added `drop_unlisted`: the older job then removes the region's
slot entries on its first tick. A client also ignores slot entries of a region the pointer does not list.

Terms: NOAA asks for attribution and that modified data does not pass as original; OPERA is CC BY 4.0, property rights EUMETNET. Both are
named, with "modified", in the job's `credit` and on the page.

#### Japan and Taiwan (plan section 86)

| Region | Source | Grid | Frame |
|---|---|---|---|
| japan | JMA's nowcast tiles (`jma.py`), zoom 6, about 2 km a pixel, Web Mercator; the website's own backend, undocumented | 8 rain-rate classes, not a reflectivity | the 5-minute label at the slot, out about 20-50 s later |
| taiwan | CWA's composite on its public bucket (`cwa.py`), 0.0125 deg, nearest point | dBZ | the 10-minute label at the slot (the key is in +08:00), out about 7 minutes later |

Japan: only tiles holding rain exist. A published frame answers every other tile, and any tile off the grid, with one 334-byte
transparent picture (dry, not missing); a frame not yet published answers 404. So a 404 on any of the 42 tiles means the frame is not
there and nothing of it is stored (a partial frame must never read as "no rain"), and a palette colour off the table or an opaque RGBA
pixel is a changed feed. Each class is stored as the job's code at the class's geometric middle (Z = 200 R^1.6: 28, 49, 65, 75, 82, 89,
96, 102), so it draws in the colour of that dBZ; the region's `scale` (`jma8`) tells the client to snap to these codes and say the class
in the hover. Coverage is JMA's own data area, the hole in `hrpns_nd/data.geojson` (read once a tick), cut at 122.5 E so Taiwan keeps its
own island; rain outside it is dropped and counted in the log.

Taiwan: -999 is out of range, -99 "invalid data", read here as covered with no echo (an inference, so far out at sea the tint overstates
useful range); the file's `DateTime` must equal the slot. The file states the TWD67 datum; no shift is applied (under a kilometre by the
datum, not measurable against JMA's frames so far).

One source pixel of theirs fills several lattice pixels, so the coarse tiers take the 4th (t1) and 12th (t0) strongest instead of the
2nd and 3rd: measured on real frames, a coarse tier's rain area against t2 then matches the others' (t1 1.25, t0 1.6).

Terms: JMA's Public Data License 1.0 (equal to CC BY 4.0: "Source: Japan Meteorological Agency website", say the data was edited), never a
forecast; Taiwan's Open Government Data License v1.0, credited by provider, year and dataset.

#### Rain, mix and snow (plan section 89)

In the MRMS regions (the pointer's region `types: "rms"`) echo carries its type. Each reflectivity file is read with NOAA's
PrecipFlag file of the same minute (`PrecipFlag_00.00`, 8-bit, on the reflectivity's own grid): flag 3 is snow; 1, 6, 7, 10, 91 and 96
are rain classes. A rain or snow pixel whose model wet-bulb temperature (`Model_WetBulbTemp_00.50`, the newest hour at most 3 h old;
Guam's file comes every 6 h, so 8 h there) lies in `radar.TW_BAND`, -0.5 to +1.5 C inclusive, is drawn as an estimated mix. Codes:

| Codes | Meaning |
|---|---|
| 2-142 | rain, 5-75 dBZ in 0.5-dB steps (unchanged) |
| 143-213 | snow, 5-75 dBZ in 1-dB steps |
| 214-249 | mix (estimated), 5-75 dBZ in 2-dB steps |
| 250-255 | never written |

The pointer's `type_codes` gives each band's [first code, last code, dB step]. A region entry says what its frame holds: `ty: "rms"`
typed with a wet-bulb hour, `ty: "rs"` typed without one (rain and snow only), no `ty` untyped (every echo drawn as rain). The coarse
tiers pool by strength across the types and keep the chosen pixel's own type (`radar.KEY`). Europe, Japan and Taiwan stay rain.

A flag file never costs a frame: when the same minute has none yet, an older minute that has both files is used; when no minute has one,
the newest reflectivity is written untyped. A flag file that cannot be read leaves the frame untyped; one that does not answer is the
source's outage like any other file. A wet-bulb file that is missing, does not answer, cannot be read or lies on another grid only means
no mix for that frame. It is asked once, and after one that does not answer the other regions' files are not asked that tick, so a
hung bucket costs one file's time limit (60 s) a tick. It is read once a tick and held in memory (3 hours at most, about 25 MB each for
CONUS; decoding CONUS's 24-bit file peaks near 0.7 GB for about a second).

Plan deviation, on record: the plan stored the wet-bulb as our own small mask under `radar/v1/tw/`. The job reads NOAA's hourly file
directly instead (about 23 MB a tick from AWS Open Data at no charge, 1-3 s): no extra objects, pointer entries or prune, and the band can
be retuned in code without republishing anything. `tests/capture_radar_types_fixtures.py` cuts the real fixtures of
`tests/model_frames/test_radar_types.py` (a 1 x 2 degree piece of CONUS with rain, snow and mix) from a set of NOAA files.

On the map (overlay asset 2.26.1; snow lavender to purple, mix pink: the owner's pick of 2026-11-08): a pixel of a typed region takes the type of the node with the most weight among the four
around it (the first of equals) and its value from all of them, so no colour is ever a blend of rain and snow; it is stored as
type x 143 + its value on the rain codes' scale, which keeps one colour table (rain, snow and mix sections) and one readout.
The client draws codes past the rain ones only when the pointer's `type_codes` match its own exactly (`radarTypeCodesOk`;
`tests/model_frames/test_radar_types.py` pins the two against each other). Under the scale two thin bars, "Snow" and
"Mix (est.)", show while a typed region with frames is in view. The hover says e.g. "20 dBZ · light snow · 7:40 PM" or
"30 dBZ · mix (estimated) · ...".

### The radar layer on the map (plan section 85, the client; overlay asset 2.25.8)

`RADAR_OVERLAY=1` offers "Radar" in the map overlay's dropdown. An observation, like the sea surface temperature: no model choice, no
run lines. It opens still on the newest frame and plays only on Play; the loop choice is 2 hours (a frame every 10 minutes), 6 (20), 12
(30) or 24 (60), remembered for the tab, plus the newest frame whatever its minute. The speeds are the animals'. Echoes use the familiar radar colours; a
light tint (16 % white) marks the water and land radar can see; nothing is drawn outside it.

A transparency slider sits under the scale (plan section 89, overlay asset 2.25.13): 0 % (fully opaque) to 80 % (faint), 25 % on a first
visit, kept on the device (`localStorage` `allshore.radarOpacity.v1`, the layer's opacity 20-100). It is one CSS opacity on the radar
layer, so moving it redraws nothing; the tint fades with the echoes. The colours' own alpha rises from 57 % at 5 dBZ to 100 % from 25 dBZ,
so the slider's value is the strongest echo's opacity. No notes sit under the scale (owner, section 89); the hover still says where there is
no radar.

What is drawn is what the hover reads: one sampler for both, over the same pieces. A pixel belongs to the first region in the order
Hawaii, Guam, US, Alaska, Caribbean, Europe, Japan, Taiwan whose newest whole-region frame covers it (by coverage, never by box: the US box's no-coverage
strip does not hide the Caribbean). Inside that region: at tile zoom 7 and up the 100-a-degree cell, from 4 the 25-a-degree cell, below
that the 10-a-degree frame: about one screen pixel per picture node at each switch. While playing, a cell takes a tier only once every step of the loop that lists it has landed, so no tile flips
between tiers from frame to frame; paused, whatever has landed. A region missing a step keeps its last frame for at most two steps.

The hover says "32 dBZ · moderate rain · 7:40 PM" (Europe: "10-min max to 7:40 PM"), "no echo" or "no radar coverage". dBZ in both unit
systems; the rain words are rough: radar sees echoes, not rain on the ground. Japan's files hold JMA's eight rain-rate classes, not a
reflectivity (the region's `scale` in the pointer says so): each is drawn in the colour of the same rain on the dBZ scale, a pixel is one
class and never between two (snapped in the one sampler), and the hover says the class, "5-10 mm/h · moderate rain · 8:10 AM", in mm/h in
both unit systems. A scale this client does not know is drawn as dBZ, no failure.

The downloads are the view's and nothing else: the newest coverage first, the shown frame, then the loop forward, at most 4 at once; a
download the view no longer needs is dropped. Files are immutable, so a loop played twice costs nothing the second time. 48 MB of pictures at
most (32 MB on screens under 768 px wide), counting what cells really hold: a cell keeps only the box round its rain (rain fills about 2 % of a 20-degree cell and sits in about a
quarter of it), and a cell not yet landed counts as the mean of those that have. A stack that would not fit is not started, heavier rain than expected
stops it, and only the shown frame gets that tier. Playback never waits for a finer tier: it plays on the coarser one until a whole loop of the finer is in. A file that answers 404 is tried again after a
minute with the list read again (a slot can come back); a damaged file after five minutes. Play waits up to 3 s for the view's stacks, so the
picture does not drop a tier as the loop starts, and a step waits up to 5 s for its whole-region frame rather than draw an empty map. A refused list is asked again
once a minute while the error shows. The list is read just after the next expected
publish, then every minute (and once more about two minutes after a publish, when the job's later regions are in); a new slot joins the loop once what the view needs of it has landed, so the picture never goes blank for it.
A region whose pictures do not answer says so in the panel: an empty map must not read as a dry one.

Credit, and the panel's head, name the sources of the regions in view: "Radar: MRMS · OPERA CC BY 4.0", "Radar: JMA · CWA", "Radar: 3 sources"
when three or more are, linking `/notice/radar` (NOAA named at its request, OPERA's licence and EUMETNET's rights, JMA's citation and that its
data is edited, Taiwan's provider, data set and licence, what was changed). A region one slot behind the shown frame (Taiwan's file lands a tick
later) says nothing; further behind, the panel says which time it shows.

### Bathymetry tiles (plan section 93b, the builder)

`tools/bathy/build_bathy.py` builds the data tiles of the Bathymetry layer, one REGION at a time, by hand (the sources change
yearly; nothing is scheduled). Stage 1's regions (`tools/bathy/bathy_sources.py`): `hawaii`, `marianas` (Guam + CNMI),
`samoa`, `prvi` (Puerto Rico + USVI) from NOAA NCEI's CUDEM 1/9 arc-second topobathy grids (~3 m, to zoom 15), and `gebco`
(the GEBCO 2026 grid under everything, zooms 0-7). Every source is on a local mean-sea-level datum (checked 2026-11-11), so
depths are below mean sea level with no offsets.

- **Reading.** CUDEM is read by window through GDAL over `/vsis3/noaa-nos-coastal-lidar-pds/` (unsigned; its own VRT), never
  downloaded whole. GDAL's HTTP uses certifi's list (plan section 57). Every source must declare a nodata value (in its file
  or in `bathy_sources`), else the build stops; any value of 12,000 m or more either way (`SANE_M`: an undeclared fill
  value such as -3.4e38) is dropped, never stored as a depth. Where sources overlap, the lowest source id wins, whatever
  order the region lists them in. GEBCO comes from its GeoTIFF zip, read through `/vsizip/` (nothing extracted); the set
  must hold its eight 90 x 90-degree quadrants, each once, or the build stops.
- **Tiles.** Web-mercator data tiles, 256 px plus a one-pixel apron, ONE 8-bit grey PNG of 258 x 774 px: rows 0-257 the depth
  code's high byte, 258-515 its low byte, 516-773 the source id (bits 0-4) and flags (0x20 filled, 0x40 blended, 0x80 coarse).
  The site's existing 8-bit grey decoder reads it unchanged.
- **Depth code** (16 bits): 0 = land / no data; 1 + (d + 10) x 100 for -10 to 400 m (1-cm steps); then 0.1-m steps to 2,500
  m; then 2.5-m steps to 11,000 m (the plan's 1-m steps beyond 2,500 m do not fit 16 bits; 2.5 m does). Negative = above mean
  sea level (reef flats).
- **Water.** A pixel is water when its stored depth is at or below the region's mean higher high water AND it connects to
  water deeper than 20 m. Connectivity is decided at the region's FINEST zoom (G61a: a coarser "any of 2 x 2" mask let ponds
  behind a one- or two-pixel wall join the sea), with 4-neighbour joins (a diagonal touch is not a channel): each block is
  labelled on its own and the labels are joined across block edges with a union-find, the same result as labelling the
  whole region at once. The rule reads the stored depth codes (1-cm steps), so every pass sees the same pixels. Inland
  ponds and quarries drop out; walled fishponds follow the data. A coarser tile's pixel is water when 2 of its 4 are
  (their mean depth). GEBCO: water = below 0 m and not on GSHHG land (`--land`: the site's own coast-v1 file
  `static/coast/v1/world-i.bin`, its sha256 pinned in `bathy_sources.LAND`; a lake or basin inside the land, the Caspian or
  the Dead Sea, stays land).
- **Build.** Blocks of one zoom-(zmax-3) tile with an 8-px margin, read and merged best first in a process pool, cut into
  tiles at zmax..zmax-3 with aprons from the same read (neighbouring tiles agree on their shared edge), never below the
  region's zmin; coarser zooms down to zmin (8) from those, aprons from the neighbour tiles.
- **Layout.** `static/bathy/regions.json` (the pointer, max-age 300: each region's version, box, zooms, priority, digest);
  `static/bathy/<region>/vN/` with `t/<z>/<x>/<y>.png`, `idx/<x10>_<y10>.bin` (per zoom-10 tile: one bit per tile at each
  zoom from 11 to zmax), `index.json` (written last: sources with year, resolution, datum, licence and credit; presence of
  zooms <= 10; counts; a digest of every file and of LICENSE.txt) and `LICENSE.txt`. Objects immutable. A rebuild = a new
  version. `upload` refuses: a different build under an existing version unless `--replace`, and pointing regions.json
  back to an older version than it names unless `--replace`. A replace first deletes the old build's index.json (no client
  reads a half-written mix as a whole build), writes the new files, deletes the old build's files the new one lacks, then
  writes LICENSE.txt and the new index.json. The same build again rewrites only regions.json (and says so). Every write
  that matters is read back.
- **The check** (`check DIR`, run by the workflow before any upload): the format, every zoom inside the region's range,
  every tile inside its zoom's range, every tile a PNG the site's decoder reads (8-bit grey, not interlaced: the IHDR is
  read before decoding), the codes in use, the source plane = the depth plane, the source ids known, the idx files, the
  digest, LICENSE.txt, and at least one tile (an empty build is never published).
- **Running.** Locally (tests, a box): `python -I tools/bathy/build_bathy.py build --region hawaii --out build/bathy --box
  -158.3,21.2,-157.6,21.75` then `check build/bathy/hawaii/v1` (a box starting with a minus sign is passed through as
  `--box=...`). A real region: the `bathy-build` workflow (Actions: run
  workflow; inputs region, version, upload, replace). The R2 keys live only in GitHub. A first run with `upload` false shows
  the build's time, memory, disk and counts in the summary.
- **Passing faults.** A download that meets HTTP 429 / 5xx or a dropped connection, and an upload that meets the store's
  "slow down" / "unavailable" answers, are tried again after 5, 15, 45 and 120 s (`RETRY_WAITS`); a lasting fault (404,
  403, a refused key) fails at once. GDAL's own reads retry 5 times (`GDAL_HTTP_MAX_RETRY`). Added 2026-11-16 after one
  NOAA HTTP 500 and one R2 slow-down each ended a region's build.
- **Measured.** A Hawaii box (Oahu's north shore) 427 tiles, 14 MB, 61 s on this laptop; tiles read back against the CUDEM
  grid with an independent reader: median error 3 mm, p95 under 4.3 cm (the merge averages a 3-m grid into each pixel).

**Version 2 of the data (the G61 fix round, owner decisions 2026-11-12).**
- **Land mark.** On a pixel with no depth (code 0) the source plane says why: `bathy_tiles.LAND_ID` (30) = the region's own
  survey has a value there and it is land (above high water, or low ground not joined to the sea); 0 = outside every
  survey of the region. A client draws GEBCO under "outside", never under land. When a tile is halved, a coarse pixel is
  land when one of its 4 is land and land and water together make 2 or more; else an edge mostly outside the survey stays
  outside. A core of land only is kept for the coarser zooms (they mark its land) but never written as a tile of its own.
  No source may use id 30; ids repeat nowhere in a region (the build refuses).
- **The 1/3 arc-second grid.** NOAA's 1/3" CUDEM (~10 m) is the second, lower-priority source of every region: it fills the
  1/9" grid's holes (the 21.25 N gap off Diamond Head, 20.5 N through Kaho'olawe) and reaches further offshore. Regions
  grew to its extent (Hawaii 160.5-154.5 W x 18.5-22.5 N; Puerto Rico to 19 N, the Virgin Islands to 17.25 N). It is read
  bilinear (it is coarser than the zoom-15 grid). Each source earns its own zooms: a tile is written at a zoom only where a
  water pixel's source earns it (`zmax`: 1/9" 15, 1/3" 14; `deep`: 1/3" pixels deeper than 200 m earn zoom 12 only). The
  client enlarges the coarser tile elsewhere.
- **GEBCO onto the shore.** GEBCO's water is carried two cells onto the land next to it (`GEBCO_FILL_STEPS`, each new cell
  the mean of its neighbours, flagged filled + coarse), so the site's GSHHG coastline decides the edge. Every zoom-7 tile
  and its neighbours are redone from the original tiles with a two-pixel apron (wrapping at the date line, never past the
  poles), so the result equals filling the whole world at once.
- **Measured.** A local Oahu box (2,762 tiles, 99 MB, 322 s): at the Diamond Head gap every 1/3" pixel sits where the 1/9"
  grid is empty, within 3 mm median of NOAA's own 1/3" values; 1/9" water within 1-2 cm median; every sampled land pixel
  above high water or a pond; no "outside" pixel at Diamond Head, Koko Head or Kaneohe.

Deviations from the plan's text, on record: the depth code above 2,500 m (2.5-m steps); the feather between sources came with
stage 1b (section 96, inside the lidar regions only); the tile-edge parity rule is not built. Two seams show meanwhile (G61b, on record): where NOAA's 1/9" grid ends and the
1/3" grid fills (a faint straight line in deep water: the 1/3" grid reads a median 0.3-0.7 m deeper below 30 m, so the
step across the seam is a median 1 m at 30-100 m and 2.3 m at 100-300 m), and between neighbouring tiles drawn from
different data zooms (each zoom's shading has its own exaggeration, so the relief texture changes along a tile line); GEBCO's "filled"
flag from its TID grid is not read (GEBCO pixels carry the "coarse" flag); the workflow installs with pip (rasterio's wheels
bundle GDAL) instead of the publishers' micromamba environment.

### Bathymetry 1b: the 1-m lidar regions (plan section 96)

Four more regions, each drawn over the regional grids (priority 20 against their 10): `hawaii-lidar`, `guam-lidar`,
`pr-lidar` and `nwhi-lidar`, from NOAA's 1-m topobathy lidar elevation models on the same open bucket (gridded, no point
clouds), to zoom 17.

- **Sources.** Hawaii: USACE's 2013 surveys of Oahu, Kauai, Maui, Molokai, Lanai, the Big Island and Niihau, and NOAA NGS's
  2021 Niihau survey, which wins where the two overlap (owner: the newer survey wins; it has the lower source id). Guam:
  NGS 2020. Puerto Rico: NGS 2019, then USACE 2018 where 2019 has no value, faded in at 2019's edge (2019 against the
  regional grid: -0.03 to
  -0.25 m; 2018 against 2019 up to -0.7 m at 15-30 m). The NW Hawaiian Islands: NGS 2021 (French Frigate Shoals, Necker,
  Nihoa). Each lidar source's footprint is read from its VRT; a VRT in a projected CRS (UTM, for example) has its
  rectangles transformed to longitude and latitude (grown by 0.001 degree for the curved edges). A build stops when a
  lidar footprint reaches outside the region's configured box (its data would be dropped without a word): Guam's box
  starts at 144.4 E for the offshore banks NGS 2020 surveyed west of the regional grid's 144.5.
- **Ellipsoid heights.** NGS's 2021 Niihau and NW Hawaiian Islands surveys give heights above the NAD83(PA11) ellipsoid (about
  15 m above sea level there). They are converted with the EGM2008 geoid (PROJ's `us_nga_egm08_25.tif`, read through
  `/vsicurl/`, bilinear onto each block) less 0.3 m (`bathy_sources.EGM2008`): against USACE's 2013 Niihau survey on local
  mean sea level that leaves about 0.3 m either way (owner decision 2026-11-14; the NW Islands have no sea-level survey to
  check against, so the readout there is approximate). The geoid is subtracted before the check for impossible values
  (beyond 12,000 m), and a geoid value beyond 200 m (`GEOID_SANE_M`) counts as missing, so a fill value in a geoid grid
  can never come through as a 32,000-m height.
- **Fill sources.** Each lidar region lists the regional grids beneath it as `fill` (Hawaii, Guam and Puerto Rico; the NW
  Islands have none; Puerto Rico's also lists the Virgin Islands grids, since its lidar reaches past 65.25 W at Culebra
  and Vieques, where only they hold data). A fill source is read and merged under the lidar (its ids must be above every lidar id) but never
  decides where blocks are built: blocks come from the lidar footprints only, plus a `ring` of one block around them (read
  for the fill and the water rule, which needs a path to water deeper than 20 m beyond the lidar's reach). So a zoom-16 or
  -17 tile carries the regional grid wherever the lidar has a hole inside it, and the tile never switches source halfway.
  Tiles are still written only where a lidar pixel earns the zoom (the earned rule), and never below the region's `zmin`:
  16 for Hawaii, Guam and Puerto Rico (zoom 15 and coarser stay the regional grids' tiles), 8 for the NW Islands (nothing
  finer beneath them).
- **The blend.** Next to a pixel only the fill has (the lidar's outer edge and its holes) the depth goes linearly from the
  fill to the lidar's own value, flagged blended (0x40); the pixel keeps the lidar's source id. The fade's width follows
  the gap's size (owner's choice, 2026-11-14, of three options compared on Pipeline, Kaneohe and Rincon): the gap's depth
  near it (the largest distance from a fill-only pixel to the lidar within `FEATHER_PX` of the gap pixel nearest it),
  between `FEATHER_MIN_PX` (2) and `FEATHER_PX` (24). So the survey's edge and big holes fade over the full 24 pixels and
  a hole a few pixels across over a few, keeping the reef round it the lidar's own. A hard edge was ruled out: the lidar
  and the regional grid differ by 0.2-0.3 m in the median at the gaps (17-32 % of edge pixels by over 0.5 m). The width
  is measured within 3 x `FEATHER_PX` of a pixel, so a block reads `margin` 72 pixels around itself (was 8; region_config
  refuses less for a region with fill or with two or more lidar surveys) and the blend is the same on both sides of a block
  edge. The `LICENSE.txt` of such a build says so.
- **Where two lidar surveys meet.** The same rule between a region's own surveys (owner's choice, 2026-11-14, after the
  test site showed a hard step at the hand-over: Rincon NGS 2019 / USACE 2018 median +0.42 m, up to 6.25 m; Niihau NGS
  2021 / USACE 2013 +0.10 m, up to 4.10 m): where the newer survey stops and the older one carries on, the older one
  fades in under the newer over the gap's own width (2-24 px), flagged blended with the newer survey's id; where the two
  never overlap (different islands) nothing changes. The fade never turns the newer survey's water into land (owner,
  2026-11-14, after G63b found a reef channel lifted above sea level beside an older survey's dry ground): a pixel the
  newer survey holds at or below the region's mhhw stays at or below mean sea level (or at its own value on a reef flat
  between 0 and mhhw; `survey_fade`). Only sources marked `survey_fade` (the `LIDAR` template) take part:
  the stage-1 regions' 1/9 and 1/3 arc-second CUDEM grids keep their first-valid merge and their 8-px margin, so their
  published builds do not change.
- **Running.** As the other regions: `bathy-build` with region `hawaii-lidar`, `guam-lidar`, `pr-lidar` or `nwhi-lidar`,
  version 1. A local build of a box: `build --region guam-lidar --out build/bathy --box=144.6,13.3,144.8,13.5`; a local
  geoid grid can stand in (`local["geoid:egm2008"]`, tests only).

- **Measured (local builds, 2026-11-14).** Every tile read back against the source files, not the builder's code (median
  signed / absolute difference at zoom 17):

  | Box | Tiles | Size | Time | Lidar | Fill (regional grid) | Blended pixels between their two sources |
  |---|---|---|---|---|---|---|
  | Waimea-Pipeline | 352 | 13.8 MB | 84 s | 0.000 / 0.027 m | 0.001 / 0.021 m | 15 of 15 |
  | Guam (Tumon) | 92 | 3.0 MB | 54 s | -0.003 / 0.025 m | +0.054 / 0.150 m | 37 of 37 |
  | Niihau west, NGS 2021 converted from ellipsoid heights | 355 | 15.3 MB | 118 s | -0.010 / 0.100 m | +0.024 / 0.033 m | 22 of 22 |
  | Kaneohe Bay | 1,397 | 49.4 MB | 222 s | 0.000 / 0.020 m | -0.003 / 0.009 m | 65 of 65 |

  Kaneohe Bay's water is joined to the deep water beyond the reef. Where the 2013 lidar has holes in the turbid bay, the
  regional grid fills them.

On record: the tile-edge parity rule of section 93b is not built: where a lidar region's tiles end, the map falls back to the
regional grid's own tile, and the lidar tile's edge pixels there already carry that grid (the fill), so only resampling
differences remain.

### Bathymetry 1c: the Pacific satellite depths (plan section 97)

One more region, `pacific-sdb`, drawn between GEBCO and the US surveys (priority 5 against GEBCO's 0 and the surveys' 10
and 20): Digital Earth Pacific's Sentinel-2 satellite-derived bathymetry (Pacific Community, SPC; version 0-0-1, a
2024 Sentinel-2 composite; CC BY 4.0), to zoom 14.

- **Source.** DEP publishes one Cloud-Optimised GeoTIFF per 96-km tile of its own grid: EPSG:3832 (Mercator, central
  meridian 150 E), origin (-3,000,000, -4,000,000), 10-m pixels (9,600 x 9,600 a tile), float32 elevation (negative
  below sea level), NaN where there is no estimate, on the open bucket `dep-public-data` (us-west-2). The 499 tiles were
  listed once (`tools/bathy/dep_tiles.json`, 2026-11-15); the builder writes a GDAL VRT over them
  (`tools/bathy/bathy_dep.py`, no network to write it) and reads it like the other sources. The grid runs across 180
  degrees as one plain rectangle; the region's box is the whole width (-180 to 180) and its coarse zooms join the two
  sides (`wrap`).
- **What is drawn.** Every pixel DEP gives is water (`water_all`: DEP masked land itself; its estimate stops at about 26 m,
  so the deep-water connectivity rule would find no open sea); a value at or above 0 m is never drawn. Water deeper than
  12 m is left out (`max_depth`), so GEBCO shows there (owner, 2026-11-15: past about 12 m the estimate saturates). The cap
  is applied to the value after the warp has averaged DEP's 10-m pixels onto the tile grid (G64a F2): a few pixels over
  water a little deeper than 12 m can show, and a shallow pixel next to deep water can drop out. The four turbid Torres
  Strait / Gulf of Papua tiles (020_030, 021_030, 022_030, 024_031) are left out. Nothing is drawn inside the US regions'
  boxes (`exclude`: Hawaii, the Marianas, American Samoa, Puerto Rico and the lidar regions have their own surveys), at
  any zoom: the cut is repeated after every pooling step. No bias correction: DEP's numbers as published (owner,
  2026-11-15).
- **Accuracy (measured).** Against NOAA's CUDEM at Oahu, Molokai and Guam (873,000 pixels at 20 m): where DEP says 2-12 m,
  56-65 % of pixels are within 2 m of the survey; where it says 0-12 m, the water is really deeper than 15 m in at most
  8 %. On shallow reef flats (0-2 m surveyed) it reads about 2 m too deep. The readout names the source "DEP satellite
  estimate 2024, often off by 2 m"; the notice gives DEP's citation, the licence, "modified" and the Copernicus line.
- **Reading only the blocks with data.** A tile's depths cover under 1 % of its footprint. Before the build, a pre-pass
  reads each tile meeting the region's box once at full resolution, 512 rows at a time, and lists the zoom-11 blocks
  holding a usable pixel (by the build's own rules: finite, not a fill value, the offset added, below 0 m and no deeper
  than the cap) within 30 m (`GROW_M`: the warps' reach). A listed tile that will not open is asked 3 times, then the
  build stops (a missing tile would leave its blocks silently empty). The
  build reads those blocks only. Whole region: 5,297 blocks of the 14,039 under the tiles' rectangles; the pre-pass took
  7 minutes on 4 processes from here. DEP's overviews are drawn by nearest and miss pixels, so they cannot be used to
  find the data. A local source (tests) and fill sources keep the rectangle rule.

### Bathymetry stage 2: the Lower 48 and the Great Lakes (plan section 98, the builder)

Owner decisions 2026-11-15: the region split below; base rule A (CUDEM 1/9 arc-second everywhere to zoom 15, BlueTopo to
zoom 15 down to 100 m, CUDEM 1/3 arc-second to zoom 14 down to 200 m); the 1-m lidar to zooms 16-17 comes later, over the
owner's chosen areas (key surf areas, all of California to 30 m, all of Florida, the Great Lakes to 30 m).

- **Ocean regions.** Twelve boxes (`bathy_sources.US_BOXES`): `us-me-nh`, `us-sne-ny`, `us-nj-ches`, `us-va-nc`,
  `us-sc-ga`, `us-fl-east`, `us-fl-south`, `us-gulf-east`, `us-gulf-west`, `us-ca-south`, `us-ca-north`, `us-or-wa`; each
  priority 10, zooms 8-15, and `cut`: nothing is drawn outside the box, so its neighbour draws there. Each region reads
  0.3 degree past its box (`reach`, `REACH_DEG`) for the water rule only, so a river or bay whose mouth lies in the
  neighbour's box still joins the sea (the St Johns through Jacksonville, the Raritan), then cuts back to its own box at
  every zoom. The eastern Gulf's box reaches 31.2 N; its corner east of 82.0 W and north of 30.7 N is the Georgia box's and
  is left out only after the water rule (`exclude_late`), which needs that corner's water to join the St Marys to the sea.
  `us-sne-ny` reaches 74.5 W (the Raritan and Arthur Kill) and 42.8 N (the Hudson's tide to Troy).
- **Sources, best first at each pixel.** CUDEM 1/9" (NOAA's national set: two VRTs, split only by how NOAA tagged the
  files' coordinate system); where CUDEM has a gap, 1-m surveys read at zoom 15 inside `clip` boxes only (USGS CoNED 2016
  Southern California, 2017 Central California, 2020 Northern California; the USACE 2014 Oregon lidar; the clip is cut per
  pixel: a block reaches past it, the pixels past it are dropped); NOAA BlueTopo 4 m (CC0); CUDEM 1/3"; BlueTopo 8 m and
  16 m. BlueTopo's 4-m and 8-m pixels deeper than 100 m earn zoom 13 only (the deep water needs no fine tiles). BlueTopo
  comes as one GeoTIFF per tile in its UTM zone: the builder reads NOAA's newest tile scheme (a GeoPackage, read with
  sqlite3, `bathy_bluetopo.py`), takes the delivered tiles of each resolution that meet the region's box (with its reach),
  and each block warps the tiles that meet it one by one, finest first: the first tile with a value wins each pixel (no
  VRT is written).
- **Datum.** Every mainland source is in NAVD88. Depth below mean sea level = -(NAVD88 height - mean sea level's height
  above NAVD88), the second term from `tools/bathy/us_msl_navd88.tif` (0.05 degree, read bilinear per pixel like a geoid).
  The water rule's high-tide line is `us_mhhw_msl.tif` (mean higher high water above mean sea level; region `mhhw: "grid"`).
  Both grids are built by `tools/bathy/build_datum_grids.py` from NOAA CO-OPS tide-station datums (1,795 stations kept in
  `us_datum_stations.json`, so a rebuild needs no network and gives the same bytes; sha256 pinned in
  `bathy_sources.DATUM_GRIDS`). The MSL grid leaves out, worst first, every station its neighbours predict more than
  0.3 m off (13 river-stage gauges far inland: their mean level is the river's; Carrollton alone put Lake Pontchartrain
  0.43 m off). Leave-one-out check: MSL above NAVD88 median 0.022 m, p90 0.079 m, max 0.29 m; MHHW above MSL median
  0.022 m, p90 0.122 m (the worst are real tide contrasts across barriers, kept). NOAA's VDatum grids would be finer but
  refused automated download.
- **Open water.** The Lower 48 seeds the open sea from the shoreline (`seed: "sea"`): low pixels on GSHHG's water side (the
  site's own `world-i.bin`, pinned) at least 1 km from its shore (`SEED_M`), or deeper than 20 m on that side. Lidar that
  stops 10-19 m deep (south Oregon) still reaches the sea; a deep quarry inland does not.
- **The Great Lakes.** Each lake is two regions over one box: the lake's NOAA NCEI bathymetry grid (~90 m, zooms 5-11,
  priority 10) and its 1-m USACE / NOAA lidar DEMs read to zoom 15 (zooms 12-15, priority 12) with the grid filling their
  holes. The grid is downloaded once per build by `tools/bathy/bathy_lakes.py` from www.ngdc.noaa.gov: the archive's size
  and sha256 are pinned, the one GeoTIFF inside must be named for its lake and be geographic, one band, nodata -9999 and
  inside the lake's known bounds. Depths are below each lake's Low Water Datum (IGLD 1985: Superior 183.2 m,
  Michigan-Huron 176.0, St Clair 174.4, Erie 173.5, Ontario 74.2), the lake's chart datum, NOT mean sea level: the grids
  are already relative to it, the IGLD 1985 lidar subtracts it, the two NAVD88 surveys (Whitefish Bay 2023, the upper Lake
  Michigan islands 2016) subtract it plus 0.01 m. Lake St Clair has no grid of its own: Lake Erie's covers it, 0.9 m lower.
  Water = at or below the lake's mean level above its datum (NOAA's monthly means 1991-2020, rounded up: Superior 0.19 m,
  Michigan 0.39, Huron 0.33, St Clair 0.69, Erie 0.77, Ontario 0.49) and connected to open water seeded from the published
  Great Lakes shorelines (`static/coast/lakes-v1/lakes-i.bin`, pinned; `seed: "lake"`: inside a lake, outside its
  islands), so Erie's shallow west basin and Lake St Clair need no water deeper than 20 m. The boxes are cut at the straits
  and meet no ocean box: Huron's reaches 46.6 N for the lower St Marys River (at Huron's level below the Soo locks) and
  leaves out Superior's and Ontario's boxes; Erie's reaches 43.1 N for the Niagara River's lidar past Grand Island and
  leaves out St Clair's and Huron's; Superior's never reaches east of 84.36 W (its grid there reads Huron-level water).
  Not in any lake box: the head of the St Lawrence and the Thousand Islands north of 44.3 N (Ontario's grid ends at
  44.25 N). Where a box edge crosses a connecting river the depth steps by the two datums' difference: the Detroit River
  at St Clair's south-west edge (0.9 m), the St Clair River's head at 43.0 N (1.6 m).
- **Known limits.** The MHHW grid knows no barriers: an ocean beach behind a barrier lagoon's gauges (the Outer Banks at
  Rodanthe 0.13 m against the open coast's ~0.55 m) and a lagoon shore near an ocean gauge (the Indian River at Vero)
  get a blend, so part of their intertidal fringe is judged wrongly as land or water. A lake held above the sea by locks
  (Lake Washington, Lake Union) lies below the sea's high-tide line in NAVD88 and joins the sea through its canal: it is
  drawn as sea, its depth below mean sea level (the lake's surface is ~4.5 m above it).
- **Regions in all.** 34 with stage 1, 48 with the mainland lidar, 53 with section 111a (the client takes up to 256). The notice (`/notice/bathy`) names every source,
  the datum conversion and the lakes' chart datum.
- **Before any lake upload.** The panel says "Depth below mean sea level" for every region today; the client's datum line
  for the lakes ships first (a later step of section 98).

### Bathymetry stage 3a: Australia and New Zealand (plan section 111a, the builder)

Five regions, each built on its own and cut to its box (prio 20, zooms 8 to their source's finest, GEBCO beneath, open
water seeded from the GSHHG land file, `reach` 0.3 degrees):

| Region | Source (kind) | Finest zoom | Datum to mean sea level | Water's edge (MHHW above MSL) |
|---|---|---|---|---|
| `au-nsw-s`, `au-nsw-n` (split at 32.85 S) | NSW Marine LiDAR Topo-Bathy 2018, 5 m (`tilezip`) | 15 | AHD taken as MSL (within 0.05 m at most NSW ocean gauges) | 0.7 m |
| `nz-north`, `nz-central`, `nz-south` | LINZ New Zealand Coastal LiDAR 1m DEM (`stac`) | 17 (deeper than 30 m: 15) | NZVD2016 less `nz_msl_nzvd2016.tif` (10 LINZ ports) | `nz_mhhw_msl.tif` (EOT20 + 12 gauges) |

- **`stac`** (`tools/bathy/bathy_stac.py`). The collection's id, item count and a digest of its item links are pinned in
  `bathy_sources.py`; each item document is checked against its listed checksum and its sheet COG read by window over
  https (`/vsicurl/`). LINZ's collection is "ongoing": when a sheet is added or changed the build stops with
  "renew the pin" and the new digest. Look at what changed (the collection's `updated`, the new items), then update
  `items` and `digest` (and the README / notice if the coverage grew).
- **`tilezip`** (`tools/bathy/bathy_fetch.py`). NSW's archives came from ELVIS order links that expire after two days, so
  they were copied once to `static/bathy-src/nsw-marine-2018/<sha16>.zip` (`tools/bathy/bathy_mirror.py`,
  `mirror_nsw.json`: size, SHA-256 and the GeoTIFF member of each; never overwritten; a README.txt with the credit and
  licence beside them). The build downloads each from the public host, checks it against the manifest, takes out the one
  GeoTIFF (EPSG:7856, nodata -3.4028e38) and reads it by window.
- **The NZ datum grids** (`tools/bathy/build_tide_grids.py`, laptop only: pyTMD 3.1.0 and the 2.3 GB EOT20 model). MSL in
  NZVD2016 from the ports in `nz_datum_stations.json` (inverse distance squared, nearest 4); MHHW above MSL from EOT20
  predicted hourly for 19 years at each 1/8-degree cell near a region, the mean of each UTC day's highest hour less the
  mean (the gauges' own method), plus the gauges' difference from the model interpolated the same way. Both committed and
  pinned in `DATUM_GRIDS`.
- **Coverage.** LINZ has published 65 sheets so far, not the whole coast: Piha and Raglan, for example, lie outside them
  and keep GEBCO; some sheets hold little seabed (BH28, Taranaki: nothing off Stent Road). The NSW 2018 survey has
  gaps close inshore round Sydney (Bondi bay, Cronulla: its data starts about 400 m out), which keep GEBCO there.
- **Published** 2026-11-27 (bathy-build run #76, version 1, one region after another): au-nsw-s 4,504 tiles, au-nsw-n
  4,874, nz-south 17,238, nz-central 12,693, nz-north 48,412 (87,721 tiles, 2.44 GB; 53 regions in `regions.json`). Each
  digest equals its dry run's; the bucket read-back (400 finest-zoom tiles per region from the public host against the
  source) gave |median| 0.010-0.019 m, signed median within 0.001 m.

### Bathymetry stage 3b: Europe (plan section 111b, the builder)

Six regions, each built on its own and cut to its box (zooms 8 to their source's finest, GEBCO beneath, open water
seeded from the GSHHG land file, `reach` 0.3 degrees, water's edge from `eu_mhhw_msl.tif`):

| Region | Source | Finest zoom | Datum to mean sea level | prio |
|---|---|---|---|---|
| `eu-atlantic-n`, `eu-atlantic-s` | EMODnet Digital Bathymetry DTM 2024, ~115 m | 11 (deeper than 200 m: 9) | EMODnet's own MSL version (GTSM) | 5 |
| `fr-naq`, `fr-finistere` | Litto3D (Shom - IGN), 1 m: Nouvelle-Aquitaine 2020-22, Finistere 2011-13 | 17 (deeper than 30 m: 15) | IGN69 less `fr_msl_ign69.tif` (83 Shom RAM ports) | 20 |
| `ie-n`, `ie-s` (split at 53.15 N) | INFOMAR inshore surveys, 1-12 m (mostly 2 and 5), newest first | 16 (deeper than 30 m: 14) | LAT less `ie_msl_lat.tif` (EOT20 + 9 Irish gauges) | 20 |

- **Prepared once, then mirrored** (`tools/bathy/bathy_prep.py`, the `prep_*.json` lists). The publishers' packages are
  too big for every build (Litto3D Nouvelle-Aquitaine: 324 7z packs, 219 GB, mostly point clouds; INFOMAR grids up to
  8 GB), so a one-off run downloads each archive, checks it (Shom's MD5; size), keeps what the builder reads and writes
  one compressed GeoTIFF per archive inside a zip under `static/bathy-src/<set>/<sha16>.zip`: Litto3D's 1-km 1-m tiles
  with a value at or below +6 m IGN69 mosaicked per pack; INFOMAR's grid cut to the pixels within 45 m of LAT (grids
  in another UTM zone or lon/lat warped to UTM 29N); EMODnet's MSL ASCII tiles cut to the two Atlantic boxes. Values
  are unchanged. `bathy_prep.py merge` joins the parts' rows into the committed `mirror_*.json` the builder reads as
  kind `tilezip` (in the prep list's order: for INFOMAR the newest survey wins where surveys overlap). The zips are
  written with a fixed date and as "Unix", so a part run again finds its keys already there. INFOMAR's zips are
  Deflate64: the prep uses 7-Zip when installed (the runners have it), else `zipfile-deflate64`.
- **Mirrored 2026-11-28** (runs 46090377364 and 46169854175): EMODnet 9 box cuts (0.40 GB), Litto3D Finistere 264 packs
  (5.79 GB), Nouvelle-Aquitaine 308 packs (8.70 GB), INFOMAR 213 surveys (3.90 GB; 69 hold nothing within 45 m of LAT).
  `prep_infomar.json` keeps two records apart from its archives: `gone`, six links INFOMAR's own index still names that
  GSI's server answers 404 for (Greystones, Wexford, Drogheda, Lough Foyle; HEAD-checked 2026-11-28), and `rejected`,
  three lidar grids whose values are not heights above LAT (Lough Swilly 2010: 86 % exactly 0.0; Mulroy Bay 2010: +44
  to +70 m, ellipsoid heights; Mulroy Bay 2005: 2.15 m below the 2014 multibeam throughout, Malin Head's MSL above
  LAT). The prep now stops on a grid mostly 0.0 or with a median over +20 m. The builder reads 210 Irish surveys.
- **Older Irish surveys.** INFOMAR's metadata calls Celtic Voyager surveys before March 2011 "on average 0.54 m deeper"
  than the later VORF-levelled ones. Measured against the newer surveys where they overlap (median of the differences),
  the four it names read 0.08-0.38 m deeper and most surveys before 2012 within 0.3 m, so none is shifted: the newest
  survey wins where they overlap and an older one only fills its gaps.
- **The datum grids** (`tools/bathy/build_tide_grids.py --area eu`, laptop only, from `eu_datum_stations.json`): MHHW
  above MSL from EOT20 at the model's coastal cells near a European region, corrected at 121 tide gauges (MHHW from
  their TICON-4 constants; 16 estuary / harbour gauges more than 0.15 m off the model left out); MSL above LAT the same
  way, corrected at 9 Irish gauges (Marine Institute); MSL in IGN69 by inverse distance from 83 Shom RAM ports (river
  ports, ties before 1980 and 11 ports more than 0.15 m off their neighbours left out). EOT20 counts the Corrib at Galway
  (M2 1.2 cm) as ocean: a computed cell with next to no tide (under 0.1 m) and under a quarter of the MHHW round it is not
  used (the Sound of Jura's amphidrome, 0.26 m like Port Ellen's gauge, stays), so inner Galway Bay reads MSL 2.9-3.0 m above LAT (the Galway gauge: 3.0) and MHHW 1.6 m, not 0.2 and 0.09 (G82). Under
  the surveys MSL is 0.6-3.2 m above LAT (smallest by Arklow) and 0.31-0.59 m above IGN69.
  Of the 60 surveys before 2012 that meet a newer one, 49 agree within 0.3 m; the six more than 0.5 m off are offshore
  (30-45 m: the 2004-05 Celtic Explorer grids off Inishowen against CV13, the mouth of Dingle Bay) or in Cork Harbour
  (dredged): the newest wins where they meet, and none is changed.
- **Dry runs** on the runner (no upload), the last after review G82's two rounds: every region green, 0 problems,
  read-back signed medians within 0.002 m and |median| 0.002-0.018 m, the sheets' low ground drawn as water (median
  0.93-0.99; the sheets under half are inland or estuary ground not joined to the sea). eu-atlantic-n 12,812 tiles
  (digest 789d5e36), eu-atlantic-s 537 (a1931109), fr-naq 52,660 (bb128247), fr-finistere 71,989 (442daff2), ie-n 46,687
  (ab7c0a8b), ie-s 42,392 (0e89faf5): 227,077 tiles, 6.2 GB.
- **Not covered:** England (the Environment Agency's SurfZone DEM has no seabed at Fistral or Croyde), Wales, Scotland's
  surf coasts, Spain, Portugal (DGT's 2 m coastal lidar asked for on 2026-11-27), and the Irish beaches INFOMAR does not
  reach close inshore (Lahinch; Bundoran, Mullaghmore, Easkey and Rossnowlagh start 0.5-1.5 km out): those keep
  EMODnet / GEBCO.
- **Published** 2026-11-28/29 (bathy-build runs #86-#91, version 1, one region per run): eu-atlantic-s 537 tiles,
  eu-atlantic-n 12,812, fr-naq 52,660, fr-finistere 71,989, ie-n 46,687, ie-s 42,392 (227,077 tiles, 6.2 GB; 59 regions
  in `regions.json`). Each digest equals its dry run's; the bucket read-back (400 finest-zoom tiles per region from the
  public host against the source) gave |median| 0.002-0.019 m, signed median within 0.001 m (ie-s the widest: 86 % of
  pixels within 0.1 m). Site views at Soorts-Hossegor, Anglet, Lacanau-Ocean, Pointe de la Torche, Crozon, Bundoran,
  Mullaghmore, Strandhill, Lahinch, Tramore, Peniche, Ericeira, Cornwall and the Outer Hebrides: readout = drawn with 0
  mismatches, phone width without sideways scroll, no requests with the layer off. Where INFOMAR and EMODnet stop short
  of the shore (Bundoran, Mullaghmore Head, the north of Lahinch) the GEBCO layer (zoom 7, cut by the GSHHG coast) still
  draws flat patches over land, as it did before 111b; a coast set for Europe would remove them.

### Bathymetry stage 3c: Portugal (plan section 122, the builder)

Region `pt-lidar` (36.9-40.26 N, zooms 8-14, prio 20, over `eu-atlantic-s`): the 2011 coastal lidar of mainland Portugal
(Direcao-Geral do Territorio / Instituto Hidrografico) as EMODnet's 1/128 arc-minute grids, CC BY 4.0, a strip ~550 m wide.

- **Zero level:** chart zero (about LAT), 2.0 m below mean sea level, good to ~0.2 m. Marsh tops in the Ria Formosa and
  the Aveiro lagoon stand 3.0-3.4 m above the grid's zero, impossible if it were mean sea level.
- **False seabed.** Where the laser no longer reached the bottom the grid goes on level to the strip's end (16 m off Cabo
  da Roca, 19 m off Cabo de Sao Vicente). `bathy_prep.pt_keep` leaves that out (~9 % of the sea cells), and every piece
  not joined to land; the west side of Peniche is dropped by a box. `pt_lidar_edge.py` compares the strip's end with the
  depths beyond it: median step -0.1 m, 90-97 % of the coast within 2 m. From 40.3 to 40.9 N it ends 3-5 m deep beside
  11 m of water, and north of that it is patchy: not used.
- **Built** 2026-12-07 (run 47891736717): 1,049 tiles, 11.5 MB, digest d1090338, read-back green. Live the same day (run
  47896282286, same digest; 60 regions in `regions.json`). It was first tried on the test site alone: `build_bathy.py
  upload --test-list` writes `regions-test.json` (the live list plus the regions waiting) and never `regions.json`,
  which both sites read; a test-branch commit points the client at it.

### The Bathymetry layer (plan section 93b, the client; overlay asset 2.27.5)

`BATHY_OVERLAY=1` adds "Bathymetry" to the overlay dropdown: an observation kind like SST and radar (no player, no model
choice, the imagery under it). Unset, the page is unchanged.

- **Data.** `static/bathy/regions.json`, then a region's `index.json` the first time its box is in view, then the zoom-10
  presence files and the tiles on demand. The store keeps decoded tiles up to 32 MB (least recently used first; tiles in
  view are never let go), asks at most 4 files at once, and only those some tile on the map still wants. 404, 410 and
  undecodable files are final; other failures cool down 60 s, then the tiles that asked draw again; 15 s with no answer
  counts as a failure. Off or another field stops every request.
- **Drawing.** Per map tile, every region with data there in priority order (the lidar regions, then the regional grids,
  then GEBCO), each at the finest zoom it holds: at each pixel the first region with water wins, a region's land mark ends
  the search, and where a region has no survey the next one shows. A coarser tile of the same region already held stands
  in while the finer one loads. GEBCO lies under everything at every zoom
  (enlarged from its zoom-7 tiles), so every coast without a finer grid still has its regional depths. It is clipped by
  the coastline: the 1-km world coastline to tile zoom 6, the detailed (full-resolution GSHHG) coastline cells from tile
  zoom 7, which the layer asks for as tiles need them and draws again when they land (the world coastline stands in
  meanwhile; the same files as the wave layers' clip). With data v2 a region's own codes decide where GEBCO shows: its
  land mark (code 0 with the land source id) is land, nothing is drawn there and nothing below it; code 0 without it is
  outside the survey, where GEBCO shows through. While a region's index, presence file or tile is still on the way (or
  cooling down after a failure), and over a v1 tile (no land mark), GEBCO stays out of the shallows (under 30 m). Depth is bilinear over the nodes present (under a quarter of the weight present = no
  depth). One colour scale (turquoise to blue): 0-30 m takes 60 % of it, deeper water a muted navy; GEBCO takes the
  colour of its own depth too (its shelves show; the readout calls it a regional estimate). A hillshade from each data tile (light from the north-west, more
  exaggerated at coarse zooms) is interpolated with the depth, at 60 % strength on survey grids and 35 % on GEBCO and
  other coarse pixels; a survey's water deeper than 200 m eases to GEBCO's exaggeration (at most 3x) and strength, fully
  past 1,000 m, so a survey's footprint never stands out in deep water; filled (interpolated) pixels are drawn a little darker. Each map tile is sampled with a 3-pixel
  apron read from its neighbouring data tiles, so depths, shading and contours join across tile edges; a tile drawn
  before a neighbour arrived is drawn again when it lands. A new map tile tells the map it is ready only after its first
  full draw (or after 2 s at most), so a zoom keeps the old tiles on screen instead of blinking to an empty map.
- **Drawing time.** Tiles are drawn in short slices, the tiles in view first: in the page's idle time while the idle
  period has room for another tile (a running average of the tile's cost, about 5-30 ms); when the page stays busy
  past the idle callback's 500-ms limit (a pinch zoom), in slices of at most 12 ms of drawing (one tile at least),
  one slice per screen frame: each slice runs in a task posted from the next animation frame, after that frame is
  painted (a 100-ms timer instead when no frame comes, as in a hidden tab). Asset 2.27.3 drew every waiting tile in
  that one task (48 tiles in 0.8 s at San Juan: the freeze seen around Puerto Rico); 2.27.4's back-to-back slices still
  let Chrome go 0.9 s without painting during a long pinch.
- **Contours** on the same samples, smoothed twice: in metres or feet by the site's unit; at zoom 15 and closer every 1 m
  to 10 m, 2 m to 30 m, 10 m to 100 m (feet: 5 ft to 30 ft, 10 ft to 100 ft), sparser to zoom 10; below zoom 10 only
  100, 500, 1,000 and 2,000 m (300, 1,500, 3,000 and 6,000 ft); never a line at 0 (the shoreline). GEBCO and other
  coarse pixels always take the sparse levels (a 450-m grid holds no 1-m line); where they meet survey pixels no line
  is drawn.
- **Readout** from the same sampler as the drawn pixel: "18.4 ft · NOAA CUDEM 2021 · approximate", "· estimated" on filled
  pixels, "~1,234 m (GEBCO, regional estimate)" (whole numbers from 100 up, thousands separators), "dries at mean sea
  level"; the source is named by label ("NOAA CUDEM 1/9 arc-second (about 3 m)", "... 1/3 arc-second (about 10 m)").
- **Panel.** The depth scale; "Sources here:" (the sources drawn in view, with year and grid size, each printed text
  once; "loading…" while files are on the way; a note while a file a tile in view asked for is waiting out its retry);
  "Approximate; not for
  navigation. Depth below mean sea level." (in the Great Lakes, "Depth below the lake's Low Water Datum (its chart datum)";
  with both in view, both; it follows the view like the sources line, from each source's datum in the region index, and a
  lake's dry ground reads "dries at the lake's Low Water Datum": overlay asset 2.27.9, section 98); a transparency slider (20-100 % opacity, default 85 %, kept on the device as
  `allshore.bathyOpacity.v1`).
- **Credit.** "Bathymetry: NOAA · GEBCO" by the sources in view (29 visible characters at most, else "Bathymetry: N
  sources", "1 source"), linking `/notice/bathy`: CIRES and NOAA NCEI's CUDEM (1/9 and 1/3 arc-second) with its DOI and
  NOAA's not-an-official-product line, GEBCO's citation with its DOI and its no-endorsement line, GSHHG, what Allshore
  Surf changed (incl. GEBCO carried one or two cells onto its land), not for navigation.
- **Tests.** `tests/overlay/bathy.test.js` on real tiles of the published `hawaii` and `gebco` sets
  (`tests/fixtures/bathy`), with its own PNG reader for the readout = drawn-pixel checks; `tests/overlay/bathy_v2.test.js`
  on three v2 tiles built locally by the builder (`tests/fixtures/bathy/v2`: the land mark, the 1/3" fill, the apron
  across tile edges, the ready rule, the GEBCO hold, the contour seam, the store's cap / retry / stall / Off).

### NOAA RRFS (plan section 99, the job)

`tools/model_frames/rrfs.py`, workflow `model-rrfs.yml` (dispatched every 10 minutes by the trigger Worker; the eleventh
entry of `GH_WORKFLOW`, sharing minute 0 with `model-frames.yml`). NOAA's RRFS has run operationally since 2026-11-03:
every hour a cycle, the four at 00/06/12/18Z to +84 h (`2dfld.<res>.fNNN.<grid>`), the other twenty to +18 h as 15-min
"subh" files (`2dfld.<res>.subh.fNNN.<grid>`, the whole-hour records used). The job reads NOAA's AWS copy
(`noaa-rrfs-ops-pds`) by byte range (each step's `.idx`, adjacent records in one read, HTTP 206 with the exact length),
for the four fine grids pinned in `rrfs_grid.py` (Hawaii and Puerto Rico Mercator 2.5 km, CONUS Lambert 3 km, Alaska
polar stereographic 3 km; a changed grid fails loud). RRFS winds are grid-relative: CONUS and Alaska are turned to true
north. Each tick builds the newest complete hourly cycle and the newest complete run (complete = the last step's `.idx`
on all four grids) when newer than what is live, and publishes under `rrfs/v1/`:

| Object | Contents |
|---|---|
| `<CYCLE>/stations.bin` + `.json` | the listed and NWPS stations inside a grid (about 340): per step speed (0.01 m/s), direction FROM (0.1 deg), gust (0.01 m/s), uint16, 65535 missing |
| `<CYCLE>/<grid>.bin` + `.json` | every cell of the grid, cell-major (cell = j * Nx + i, row 0 south): per step 14 B = speed, direction, gust, temperature and dew point (0.1 K), the hour's precipitation (0.01 mm), cloud % (255 in hourly cycles: they carry none), type (0 none under 0.1 mm, 1 rain, 2 snow, 3 mix, 4 ice, 5 thunder; 255 unknown). The site reads one cell with one ranged GET. |
| `latest.json` | the pointer, written last: the kept sources newest first (8 hourly cycles + 2 runs; cell files only for the newest 3 cycles + 2 runs) |

Sizes: an 84-h run ~4.7 GB of cell files (CONUS 2.3 GB, Alaska 2.2 GB), an hourly cycle ~1 GB; ~12.5 GB kept. Exit
codes as the other publishers: 0 published or nothing new, 3 not complete / not served / over the 25-min budget (the
next tick retries), 1 a failure (`failed/<CYCLE>.json`, retried after 30 min, at most 6 times) or the stale alarm (no
new source for 6 h). Manual: `python tools/model_frames/rrfs.py --dry-run --cycle 2026111713 --grids hi --out DIR`.
Fixtures: `tests/capture_rrfs_fixtures.py`; the decode tests need eccodes (skipped in the tests CI, run locally).

**The overlay frames (plan section 99 D1).** The same build writes the Wind-speed overlay's frames for RRFS as its own
model (never drawn over GFS / ECMWF), under `rrfs/v1/frames/` with their own pointer:

| Object | Contents |
|---|---|
| `frames/<CYCLE>/<region>/{wind,wdir}/f<step>.png` | per region (`hi`, `pr` 0.025 deg; `conus` 0.05 deg; `ak` 0.07 deg across the date line, `REGIONS` in rrfs.py; each <= 2^20 nodes) the speed (the GFS frames' `wind` encoding and range, so the legend and colours match) and the direction FROM (circular), 8-bit grey, 0 = missing. Each node is the nearest RRFS cell of the source's cell series (the tables' numbers), drawn only where `rrfs_grid.locate` picks that grid (CONUS before Alaska off Washington). |
| `frames/<CYCLE>/frames.json` | the source's frame set: template, regions with the grid each was drawn on, the fields' ranges, PNG sizes, and why a region was dropped |
| `frames/<NEWEST>/manifest-<stamp>.json` | schema `rrfs-frames-v1`: each valid hour from the newest source covering it (the newest hourly cycle's +1..+18 h, then the newest run to +84 h; sources past 8 h (cycle) / 18 h (run) after their cycle time are not used; a source's region only when drawn on today's grid and ranges), an explicit key per region and field; per region its grid, fields and `cover` (1-degree cells holding data, hex: the browser fetches a region only near its data); `signature` = the manifest's identity |
| `frames/latest.json` | the overlay's pointer (`run`, `manifest`, `complete`, `encoding`, `frames`, `sources`, `signature`), written last; `complete: false` and no manifest when no source is usable (a stalled job never shows old RRFS) |

The main pointer's sources carry a `frames` block (template, regions, grids, ranges) for the newest 2 runs and 3
cycles. `run` (the newest source's cycle) repeats and can go back, so the browser adopts a manifest by its `signature`
(G67a P1-1). Every live tick, whatever it built, rewrites the manifest only when its signature changes (a new source, or
one gone stale), so a failed manifest write is repaired by the next tick and a sync error is never a failure record of
a live source. Prune keeps the frames of every source either main pointer keeps and every source either overlay pointer
names, the frames.json of every kept source, and the manifests the two overlay pointers name. A region with a frame over
2 MB (the browser's cap) is dropped from its source and the workflow fails (the owner hears of it). Writes: 680 PNGs a
run, 144 a cycle (~170k a month). Review: `docs/reviews/rrfs-frames-G67a-adversarial.md`. The direction (`wdir`) is
published at half resolution (every second node of the region grid, `grid_half` in the manifest; the speed keeps the
full grid): the browser decodes a quarter of the pixels for the particles (section 99 D2 perf gate). Before the pointer names a source, the job reads 14 bytes of each new cell file through the public host
(`warm_cells`, `PUBLIC_ROOT`): the first read of a new multi-GB R2 object takes 2.5-9 s, past the site's 5-s read
timeout (the first CONUS / Alaska tables after a new source were short), later reads 0.2-0.4 s anywhere in the file.
That alone did not cure it (2026-11-19: Alaska still 17 of 81 rows): R2 ranged reads also stall at random, about 1 in
25 for 1.6-40 s, in patches of minutes (most often just after a publish). The site (`rrfs_wind.HEDGE_AFTER_S`) asks a
cell or cells-index read a second time when it has not answered 1.5 s after starting and takes the first good answer
(300 live reads: p99 6 s, max 6.7 s, inside the 8-s limit). RRFS reads use their own session (`app._RRFS_HTTP`, room
for both copies). `/healthz` `rrfs.reads_hedged` / `rrfs.hedge_won` count them.

**RRFS in the overlay (section 99 D2, asset 2.28.0).** With `rrfs` in `MODEL_OVERLAY_MODELS` (e.g.
`gfswave,ecmwf,rrfs`), the model dropdown offers "RRFS (NOAA, 3 km)" under Wind speed only (a wave layer switches to the
first model offering it, the time kept). RRFS is shown alone: blank outside its four regions, the readout "outside
RRFS" where no region has data. Each step is a bundle of the region frames whose data (the manifest's `cover`) lies
within a tenth of a screen of the view; a pan re-checks; a failed region draws blank and is asked again after its
cooldown. Caches and adoption go by the manifest's `signature` (its `run` repeats). Particles from each region's speed
and half-resolution direction, born in the regions' data cells. Review: `docs/reviews/rrfs-overlay-G67-adversarial.md`.

### RRFS wind in the forecast tables (plan section 99, the site)

With `RRFS_WIND=1` (unset = every table byte for byte as before) the station and forecast-point tables inside RRFS's
four fine grids (Hawaii, Puerto Rico, CONUS, Alaska: `rrfs_grid.locate`, CONUS wins where it overlaps Alaska) take
their wind from RRFS for the hours RRFS covers and from GFS after. `rrfs_wind.py` reads the job's objects from the
points bucket (`POINTS_ROOT` / `MODEL_FRAMES_BASE`): the pointer (cached 2 min), the stations table of each source
(sha256 checked), and for a point ONE ranged GET per source of its cell's series. Per forecast hour the newest source
wins; a table uses the newest 3 hourly cycles and the newest 2 runs, so the next ~16 h come from the newest hourly
cycle and the rest to +84 h from the newest run.

- Rows: wind at `row[20]`/`row[21]` as before, gust `row[22]`, the source label `row[23]`, combined `row[-1]` (25 cells
  with the flag on; `_wind_row_cells`, `point_forecast.point_rows(..., extra_wind=True)`).
- Table: Wind = Spd | Gust | Dir when any row has an RRFS hour, a caption "Wind: RRFS 19Z to Wed 11/18 3:00 AM &middot;
  RRFS 18Z to Fri 11/20 8:00 PM &middot; then GFS" and a top border on the wind cells of each row where the source
  changes. The Summary view adds the day's peak gust. GLWU (Great Lakes) tables keep their NDFD wind.
- Cache: the tables' keys gain the newest RRFS source, so a new hourly cycle rebuilds a table at its next request.
- Failure: an unreadable pointer or object leaves the table on GFS (remembered 1-2 min); `/healthz` `rrfs` reports reads,
  failures, the newest source and the pointer's publish time (never part of `ok`).
- numpy is loaded on the first POINT read only (the app's import stays numpy-free).
- A point reads its sources side by side (`READ_WORKERS` 5). The job uploads the cell files with
  `Cache-Control: no-store`: Cloudflare in front of the bucket would otherwise cache a new hourly cycle's 480 MB file
  WHOLE on its first ranged read (~16 s, past the 8-s cap); the station tables and indexes stay immutable.

**The land-weather RRFS tab** (`RRFS_WEATHER=1`, with `LAND_WEATHER=1`): at a land point inside a fine grid the bar gains
RRFS (between AIFS and NWS). The server builds it from the same cell series (`RRFS.point_cells`,
`weather_sources.rrfs_rows`): hourly rows to +84 h, newest source per hour, temperature and dew point (RH computed), RRFS's
1-h precipitation and its 24-h sum, cloud (an hourly cycle's hours take the run's), RRFS's type (thunder from
lightning, ice, mix, snow, rain), wind, gust, direction. No Open-Meteo request: the browser fetches nothing and posts
nothing for this tab. The cycle line names the sources ("Weather · NOAA RRFS 20Z to Wed 11/18 4:00 AM, then RRFS 18Z").

**The verification gate** (`tools/rrfs_verify.py --out DIR`): RRFS station winds (every kept source, up to 3 days) and
the site's GFS station winds (8 runs) against NDBC real-time observations (buoys scaled from ~4 m to 10 m by the
over-sea power law, x1.103; `--no-height` turns it off), paired by valid hour within 10 min, per grid and lead band on
the station-hours both models have. `report.md` / `report.json`: speed MAE / bias / RMSE, direction MAE (>= 3 m/s),
RRFS gust MAE / bias, and the gate per grid (>= 200 pairs and RRFS MAE <= GFS = pass; worse = the owner's call).
`--stations` adds the site's wind stations (`tools/rrfs_verify_stations.py`; `--station-grids`, default `hi,pr`, since
most Hawaii forecast stations are wave-only buoys): NWS API, METAR, CO-OPS and NDBC observations against RRFS's own
cell at each station (the kept cell sources: short leads only) and GFS's 0.25-deg 10-m wind there (NOAA's S3 copy by
byte range, bilinear; needs eccodes). Land stations are taken as measured.

**Open-Meteo retry** (UI 1.31.0): the browser's Open-Meteo request for the other weather tabs is asked once more after
2 s on a network error, a 5xx or the 20-s deadline (never on a 429, the visitor's own limit). A failure that stands
is reported by reason only (`POST /api/weather-fail?reason=timeout|network|empty|size|http-NNN`), counted in
`/healthz` `weather.browser_om_fails`.

## GFS bulletins and winds: where they come from (plan sections 40 and 53)

The forecast table of a GFS station is NOAA's GFS-Wave station bulletin (`gfswave.<id>.bull`) of the newest run.
NOMADS refused the production server's address on 2026-10-11 and every table said "No recent run found"; since then
the site reads NOAA's copy on AWS Open Data (`noaa-gfs-bdp-pds`, no per-address limit) first. From the 2026-10-22 18Z
run on, that copy keeps only run ARCHIVES under `gfs.YYYYMMDD/HH/wave/station/` (the per-station files answer 404), so
the bulletins come from the run's bulletin archive:

- **The archive**: `gfswave.tHHz.bull_tar`, 49,356,800 B, 918 members `./gfswave.<id>.bull` of 52,063 B, each behind
  a small pax header (access and change times only) and its own 512-byte ustar header. NOAA writes it whole or not at
  all, about a minute after NOMADS's files. Its layout has been the same in every run checked (member order, names,
  sizes, offsets).
- **The index**: `gfs_bull_index.json` (committed) gives each station's data offset and size; `gfs_bulletins.py` reads
  one bulletin with ONE byte-range request of `[offset - 512, offset + size)` and checks the member's ustar header (name,
  size, checksum: proof the layout still holds) and the text (Location = the station, Cycle = the run, at least 100 table
  rows). Build or check the index with `tools/build_bull_index.py RUN` / `--check RUN [RUN ...]` (the build streams one
  run's archive; the check reads six members of each run by range).
- **The order**: the archive first; NOMADS's per-station file second (at most 256 KB; the same station and run check)
  when the archive is missing, damaged or unreachable, or the station is not in the index. The error texts are unchanged
  ("Could not download .bull ..." when nothing answered, "No .bull file found ..." when a server answered without it).
- **The run probe** (cached 30 min, failures 2 min, one probe at a time: a request that comes meanwhile gets the run
  already held at once if it is younger than 12 hours; only a process that holds no run, or an older one, waits for
  the probe): the run's archive is asked (a HEAD) for each cycle, newest first (18/12/06/00Z today, then yesterday; a
  cycle younger than 3 hours is skipped: nothing is published that soon), until one is there; then NOMADS's 51201
  bulletin only for the cycles newer than that archive (NOMADS has a cycle a minute or two before AWS). Each HEAD has
  a 3 s connect / 5 s read timeout and is asked once more after a dropped connection or a 429, 500, 502, 503 or 504
  answer, while at least a second of the probe is left; no HEAD is started after 15 s. Only "not there" moves on to an
  older cycle: a 404 from the archive, a 403 or 404 from NOMADS (NOMADS answers 403 for a cycle it has not written
  yet). Any other answer (none, a refusal, another status, a 5xx again) stops asking that host in that probe, so a
  silent NOMADS costs one timeout and a hiccup on the newest archive never makes an older run look newest. An archive
  403 is a refusal too: NOAA's bucket answers 404 for a file that is not there. When a probe finds nothing, the last
  run found keeps being served (for up to 12 hours) and the probe is asked again after 2 minutes. An archive of
  another length than the index's still counts: its members are still read and checked one by one, and `/healthz` says
  so.
- **When NOAA changes the archive**: a member that moved or changed is refused by its header check and served from
  NOMADS; a station NOAA appended is not in the index and comes from NOMADS too. `/healthz` -> `gfs.bulletins`:
  `layout_suspect` is the last probe's verdict on the archive's size (cleared by a probe that sees the index's size),
  `probe_layouts` how many probes saw another size, `reads.layout` and `last_layout_read` (with its time) the members
  refused by their header. The repair: build the index from a new run, check it against a few others, run the tests,
  commit.
- **Dropped connections**: NOAA's bucket closes an idle keep-alive connection after about 5.6 s. A range read (or a
  probe HEAD, or a read of the winds table) that meets such a closed connection before any answer is asked once more
  on a new one, its connect and read timeouts clipped to what is left of the read's time limit (and only with at least
  a second of it left); timeouts and refusals are not repeated. A range answer must name the asked bytes in its
  `Content-Range`.
- **`/healthz` -> `gfs.bulletins`**: whether the archive and NOMADS are used, the index (members, archive size, a load
  error), the archive reads by outcome (`ok`, `unknown`, `missing`, `layout`, `content`, `transport`), the NOMADS
  fallbacks, the last error (a station id that is not in the index is counted under `unknown` but is not an error)
  and the last run served from the archive, plus the layout keys above. Reported only, never part of `ok`.
- **`/healthz` -> `gfs.run`**: the run served, whether the last probe failed (the run served is then the one kept
  from the last good probe, or none once that is older than 12 hours), `good_run`, and the ages of the last probe and of
  the last good one (`probe_age_s`, `good_age_s`; null before the first probe). Reported only.
- **The Wind column** (and the SWAN tables' wind back-fill): the GFS station winds job's table in the frames bucket
  first (`gfswave/winds/v1/<RUN>/index.json` + `winds.bin`, see "GFS station winds" under Model overlays; the bucket's
  address is the forecast points', from `MODEL_FRAMES_BASE` or `POINTS_ROOT`), NOMADS's per-station `.spec` second.
  A run's table is read once per process (two objects, ~1.4 MB) and the last 4 runs read are held (the newest and the
  SWAN back-fill's); it must be whole (its index's run, layout, slots and the sha256 of winds.bin), else NOMADS serves
  and the run is asked again after a minute (a 403 from the bucket counts as such an error). A run the job has not
  published yet (HTTP 404; about 10 to 20 minutes after the bulletin archive) is asked again after two minutes;
  meanwhile NOMADS's `.spec` serves as before. The values are the `.spec`'s own, so the table and the graphs are the
  same from either source.
- **`/healthz` -> `gfs.winds`**: whether the table is read, the runs held, and counts of stations served from it
  (`r2`), from NOMADS (`nomads`), stations not in a run (`not_in_run`), runs not published yet (`run_missing`),
  errors (`errors`, `last_error`) and the newest run served from the table (`last_run`). Reported only.
- **Diagnostics** (env): `BULL_ARCHIVE=0` reads NOMADS alone for the bulletins; `GFS_WINDS=0` reads NOMADS alone for
  the Wind column; `NOMADS_DISABLED=1` never asks NOMADS (the archive and the winds table only).
  `GFS_SPECTRAL=1` makes the site's own swell split of the station spectra the GFS table (plan section 77; unset = the
  bulletin's split as before).

### The Calibration checkbox

`GFS_CALIB=1` (unset = off) offers a "Calibration" checkbox after "Time Zone: ..." on the GFS table's line, only at the
stations in `gfs_calib.json` and only while the site's own spectral split is the table on screen. Checked, the server
(`/api/forecast?...&calib=1`, `gfs_calib.py`) multiplies each swell's height by a factor read from its period, direction
and lead hour, and the total, graphs and summary follow. Periods, directions and wind stay GFS's. Off by default; the
choice is kept in the browser (`allshore.settings.v1`), never in the address. The correction fades out between hours 120
and 240; a swell's factor stays within 0.5-1.6 and a wind sea's within 0.8-1.3; the correction
also fades out as GFS's wind goes from 20 to 24 m/s. A missing or damaged file means no checkbox. `/healthz` -> `gfs.calib` lists the stations.

**When NOAA upgrades the GFS.** The factors belong to one major GFS version (`"gfs": "v16"` in the file). Once a day, in the
background, the server reads NOAA's version folder (`nomads.ncep.noaa.gov/pub/data/nccf/com/gfs/`: `v16.3/`). A new major
version (v17, planned for late 2027) takes the checkbox away by itself and raw GFS keeps serving; a minor one changes nothing;
an unreadable page leaves the last answer standing. `/healthz` -> `gfs.version` shows it.

**Upkeep: `.github/workflows/gfs-calib.yml`.** Every outcome is a GitHub issue assigned to the owner, which GitHub mails.
- Mondays, `tools/calib/watch.py`: a new GFS version, or a new NWS notice about the GFS, opens an issue; so does a page that
  could not be read three weeks running. Its memory is the text of one closed issue ("GFS upgrade watch: what it has
  seen"); deleting that issue makes it start again from what the pages show. A new minor version starts an early retraining.
- 1 January, April, July, October: `collect.py` downloads the whole history again, `fit.py` fits and judges it, and
  `refresh_guard.py` (its header lists the rules) decides. Yes: `publish.sh` tags `prod-pre-calib-<date>-<run>`, pushes
  `gfs_calib.json` alone to `Live-Buoy-Update` and checks the live site (owner, 2026-12-08: this one file may publish
  without asking). No: the factors wait on a branch `calib-refresh-<date>-<run>`.
- By hand: Actions -> gfs-calib -> Run workflow. `retrain` without `publish` is a dry run.
- On a computer: `python tools/calib/collect.py --out DIR` (about 7 minutes a station), then
  `python tools/calib/fit.py --data DIR --write gfs_calib.json`. Only stations that pass the held-out gate are written.
- For v17: change `GFS` in `fit.py` and `FIRST` in `collect.py`, and train on v17 runs only.

## Forecast points

Live on allshoresurf.com since 2026-10-03 (UI asset 1.15.2; rollback tag `prod-pre-point`). A visitor picks **Map tools
-> Forecast point** and clicks (or taps) the sea. The server checks the point first:

- **Open water**: the forecast window opens with the same table and graphs a buoy station has, titled with the
  point's coordinates ("21.700N 158.200W"), and the point is kept under **My points** (a ring on the map, an entry at
  the top of the station picker; rename and remove there). Where the point looks out to the open sea through a narrow
  mouth, the Location line adds the distance, e.g. "37.811N 122.477W (open water 31 km away)".
- **Refused**, with the reason in the tool bar and the tool left on for another click: land (including the first few
  hundred metres where the coastline data is off the real shore: "try a point a little farther from the shore");
  sheltered water whose nearest model points lie beyond land (San Francisco Bay, Pearl Harbor, Moreton Bay); water the
  model does not cover (sea ice, the Black Sea).
- **How it differs from a station**: the values are those of the nearest NOAA GFS-Wave model cell reachable over water
  (1/6 degree, about 18 km; 1/4 degree south of 12.75 S and north of 52.25 N), with the wind sea and up to three
  swells (bulletins have up to six); rows are hourly to +120 h, then every 3 hours to +384 h; a run appears about 6 h
  after its cycle. The time zone is the nearest station's (across the date line, the point's own).
- **Swell order, site-wide**: in every table (points, NOAA stations, SWAN, the live-buoy components) each hour's
  systems are ranked by height squared x peak period, so "Swell 1" is the system that makes the most surf. The
  numbers in a station's row are NOAA's; only their columns follow this rank.
- **Data path**: GitHub Actions (`model-points.yml`) -> the R2 bucket (`gfswave/points/v1`) -> `point_forecast.py` on
  the server -> `/api/forecast?station=pt_...` -> the page. No third-party API; $0 while the
  repo is public (Actions minutes) and the bucket stays in R2's free tier.
- **Reviews**: `docs/reviews/forecast-point-G22a-adversarial.md` (the job) and
  `docs/reviews/forecast-point-G22-adversarial.md` (the reader and the page: the reviews, the owner's decisions, three
  fix rounds and the test-site verifications).

The three sections below describe the job, the reader and the page in detail.

## The forecast-station list (plan section 32)

`station_list.json` (the station dropdown, the picker and the map's forecast markers via `/stations.json`) holds 723
points: 450 numbered buoys and 273 named points (more buoys and platforms such as the BSH, LF and TF sets, the forecast
offices' own points numbered below 51 such as HNL01 or MIA01, the OPC and TPC offshore points, the Pacific islands, the
African and Indian Ocean coastal points, and others). Since 2026-10-03 (owner) it leaves out the 3,302 BOUNDARY points
of regional and coastal models, which drew boxes around ocean areas on the map: the NWPS edges of each NWS office
(`NW-<office><n>`), the hurricane model's domain edges (`HWRF<basin>-<n>`), the NHC domain edges `RW-NH1`/`RW-NH2`,
other models' edges (`BKMG` Indonesia, `CDIP` Scripps' Southern California model, `KNY`, `MDG`, `SYC`) and the older
office sets numbered 51 and up (KEY, MIA, SJU, BER, MLB, PCB, SRH, CRP, LIX, TBW, JXFL, LCH, CHS, HGX, CCTX, MOB, BRO,
JAX, MNE, HNL; HNL51-68 are the boxes around Oahu and Kauai). `tests/test_station_list.py` holds the rule.
- Blank bulletins (plan section 52, owner 2026-10-24): NOAA also lists points inside sheltered water the 0.25-degree
  wave model has no sea for (Long Island Sound, Chesapeake Bay, the Potomac at Alexandria, the Strait of Juan de
  Fuca), whose bulletins have 385 rows with a literal 0 for the combined height and empty swell
  cells; the site showed a table of blank cells with only the wind column. `tools/build_station_blank.py` reads every
  listed station's bulletin of one run (NOAA's AWS tar of the run, `gfswave.tHHz.bull_tar`; else the per-station files,
  paced), records the blank ones in `station_blank.json`, and with `--apply` rewrites `station_list.json` without the
  ids blank in BOTH of the two newest recorded runs (one cycle's hiccup removes nothing; a missing bulletin never
  counts; the file keeps the newest four scans). A station that may be blank because of SEA ICE is never removed
  (owner, 2026-10-24: the model masks iced water, and the point carries waves again when the ice goes): a blank station
  poleward of 50 degrees, or in the Bohai / northern Yellow Sea, the Sea of Okhotsk / Tatar Strait / Hokkaido, the Gulf
  of St Lawrence / Newfoundland / Labrador or the Sea of Azov, is recorded under "ice" and kept (Alaska_NS3, 72 N, is
  blank under ice now). Removed on 2026-10-24 (runs 2026102406 + 2026102412): 44039, 44040, 44043, 44058, 44061,
  44062, 44063, 44064, 44072, 44087, 46088. An old link to a removed station still
  opens: `/api/forecast` answers the note "No model data at this point (sheltered water ...)" as final (no Retry), from
  the committed file, without asking NOAA. A visitor's stored default among them opens like no default (the page's head
  forgets it before the forecast module reads it, from `retired_stations` the server renders: the 11 ids) and says so
  once; a favorite the site no longer offers is dropped with a note. Every scan also reads the removed stations' bulletins (G35 F1): one with data
  again in both of the two newest scans leaves "removed" for "restore" in `station_blank.json`, is scanned every run
  while it waits there, and comes back at its old place with the next `--apply` (never on its own; the console names
  it; a plain scan never loses it: re-check R1-1); one still blank, absent or failed stays removed, and one waiting in
  "restore" that is blank in both newest scans again goes back to "removed". The removed station's answer carries its
  coordinates (`lat`, `lon`). The coordinates and zone tables stay whole (the point time-zone rule).
- Source of the rule: NOAA's own point list for GFS-Wave (`parm/wave/wave_gfs.buoys.full` in NOAA-EMC/global-workflow)
  gives each point a TYPE. Every removed id is a boundary type there (3,118 `IBP` for NCEP models, 184 `BPT` for other
  models); the kept ones are data points (`DAT`, `XDT`) and virtual buoys (`VBY`), with one exception kept on purpose:
  `DIABLO_01` (`BPT`, a single point that draws no box). If NOAA's list changes, re-derive the rule from that column.
- `station_coords.json` and `station_timezones.json` keep all 4,036 entries: they are lookup tables, and the
  forecast-point time-zone rule (below) reads every coordinate. Taking the boundary points out there would move point
  time zones (measured: 202 of 1,078 sample points, some for the worse).
- A link to a removed point (`?station=NW-HFO51`) still works: its forecast is NOAA's bulletin, shown under its raw id
  like any id not in the list.

## Forecast-point product (job; plan section 31)

`tools/model_frames/points.py` (GitHub Actions `model-points.yml`: its own workflow and concurrency group, dispatched
every 10 minutes by the same Cloudflare Worker as the frames, GitHub's schedule as the fallback) publishes, for every
sea cell of NOAA's gridded GFS-Wave output and every step of the newest COMPLETE run, what a point bulletin holds:
the combined wave height, the wind sea and three swell partitions (height, PEAK period, direction the waves come
FROM) and the wind (speed, direction it blows FROM). The site reads one tile to build a forecast table for any
ocean point (`point_forecast.py`, next section; this section is the job).

- **Grids** (`pointfmt.GRIDS`; the rows that hold waves do not overlap and leave no gap): `g16` = `gfswave
  global.0p16` (1/6 degree, 52.167 N to 12.5 S, the model's own grid), `s25` = `gfswave gsouth.0p25` (1/4 degree,
  12.75 S to 79.5 S, the model's own grid), `n25` = `gfswave global.0p25` (1/4 degree, 52.25 N northward; NOAA's
  interpolated global grid, the only one that reaches there). NOAA's `global.0p16` FILE spans 52.5 N to 15 S, but
  its first two and last fifteen rows carry no waves (most carry wind), so the other grids are stored up to the rows
  it has waves for (cutting at the file's bounds left no wave data from 12.75 S to 14.85 S: review G22a). Every build
  checks that those rows are still the ones `pointfmt.GRIDS` expects (`data`) and fails if NOAA moved them. A cell
  is a grid point: latitude `lat0 - row / per_deg`, longitude `col / per_deg`. A reader takes the nearest sea cell
  of any grid; on a tie, the earlier grid. One pocket is left INSIDE g16's band: off the Dutch coast (51.5-52.0 N,
  3.5-3.75 E) NOAA's `global.0p16` has no waves on a few cells, so four cells of water are more than 1.5 cells from
  any stored cell (the same in every cycle checked); the reader's 40 km reach covers it.
- **Records**: 15 per file, found by their GRIB2 code numbers (discipline, category, number, surface type, and the
  sequence number 1-3 of a swell partition), never by a decoder's short names; every used record is checked for its
  cycle, forecast hour, grid geometry and a plausible range, and a file with a missing or duplicated record fails
  the build. NOAA orders the three swell partitions by height at every step (on the interpolated `n25` grid not
  always, and there the wind sea can even exceed the combined height): partition 1 at one step is not the same
  swell train as partition 1 at the next, and a reader must not rely on the order (the site ranks every row itself).
- **Values**: uint16 at the bulletins' precision: heights 0.01 m, periods 0.1 s, directions 1 degree (360 stored as
  0), wind 0.1 m/s. NOAA's files hold two decimals, so ties are common; they all round up. Land and ice cells are
  not stored at all. 65535 inside a tile means no value at that step: a partition the model did not find, or a sea
  cell without waves at that step.
- **Layout** (`gfswave/points/v1`, its own prefix: the frames' pruning never sees it and this job's never sees the
  frames): `<RUN>/<grid>/<tr>_<tc>.bin` (one 4-degree tile: a JSON header, the block's sea bitmap, then one xz
  stream of the planes `[field, step, cell]`), `<RUN>/<grid>/mask.bin` (the grid's sea mask), `stats-<ts>.json`,
  `manifest-<ts>.json`, then `latest.json` LAST and only for a complete run; `failed/<RUN>.json` and
  `notready/<RUN>.json` as for the frames. About 2,900 objects and 1.0 GB a run; two runs are kept. Format `apt1` is
  defined, byte by byte, in `tools/model_frames/pointfmt.py` (pure numpy + standard library: the reader uses the
  same module). Its decoders accept only what a real tile can be (at most 16 MB unpacked, xz only, the dictionary
  capped) and raise `ValueError` for anything else.
- **Sea cells**: the cells with a wave height at the build's first step, inside the grid's stored rows. NOAA's land
  and ice mask is the same at every step of a run. A later step that disagrees is counted: a cell that lost its
  waves is stored as missing there, one that gained waves is not in the product; the manifest's `sea_cells` says how
  many, the step summary warns, and beyond 1 % of a grid's cells at any step the build fails instead of publishing.
- **How a build runs**: each step's three files are downloaded whole (about 28 MB a step, 6 GB a run, anonymous S3;
  a failed or damaged download is tried three times) and decoded in worker processes (eccodes is not thread-safe);
  each worker writes its step into a scratch file on the runner's disk (about 5.6 GB: a whole run does not fit in
  memory); the first failure stops the build when it happens (a file missing late in the run is still only asked for
  after the steps before it: about 3 minutes and 3 GB of downloads, again on every tick until NOAA serves it). The tiles are then cut one tile row at a time, compressed in
  threads and uploaded behind the build. Every tile and mask is stored before the manifest, the manifest before the
  pointer. About 22 minutes on the runner; the manifest carries a `digest` of every stored value (two builds of the
  same NOAA files agree on it exactly when they stored the same values).
- **Guards**: a run that is live is left alone; without `--force` the pointer never moves back, also not when a
  newer run went live while this one was building; a failed build is retried after 3 h, three times at most; a
  complete run whose pointer write failed is re-pointed on the next tick, not rebuilt; a run published in another
  format (`format_key` in the manifest: fields, scales, grids, tile size, step schedule) is never rewritten, not even
  with `--force` -- a format change takes a new prefix version. `--force` rebuilds the newest complete run even when
  a newer one is live and then points to it: use it only knowing that.
- **Run it**: `python tools/model_frames/points.py` (R2 secrets in the environment), `--dry-run` (build everything,
  upload nothing), `--local DIR` (publish into a directory, same layout), `--steps 0,3,6` (a subset) and `--run
  YYYYMMDDHH` (a given cycle): both only with `--dry-run` or `--local`, a subset is never pointed to; `--force`,
  `--keep N` (default 2), `--workers N` (0 = in this process). The workflow's `steps` input always implies a dry run.
- **Stop it**: disable `model-points.yml` (and remove it from `model-frames-keepalive.yml`, which re-enables it twice a
  month); the Worker's tick then reports an error for that workflow and still dispatches the frames. The last complete
  run stays in the bucket.
- **NOAA changes on the horizon**: GFS v17 (proposed for late 2026) renames wave files and may change grids. A change
  of grid geometry, record identity or the rows with waves fails the build loudly, with a failure record. RENAMED
  files do not: the run then never counts as complete, every tick ends quietly as "no complete run", and the only
  signal is the age of the run `latest.json` names (the reader must show it). The file tags, grid geometry, record
  identities and step schedule are constants in `pointfmt.py` / `fetch.py`.

## Forecast points: the reader (plan section 31, step 4)

`/api/forecast?station=pt_21667N_158054W` answers for ANY ocean point with the payload a station gets: the same
table and graph data, built by the same code, from the forecast-point product above. `point_forecast.py` does the
reading; `app.py` (`point_forecast_data`) puts the service's limits around it.

- **The id**: `pt_<latitude in thousandths><N|S>_<longitude in thousandths><E|W>`, one spelling per point (no leading
  zeros, zero is N / E, the antimeridian is 180 W); anything else is "Invalid forecast point". No NOAA station id
  starts with `pt_`.
- **Water or land** (owner, 2026-10-02: land is refused): the site's own coastlines (`static/coast/v1`, the
  full-resolution GSHHG cells the swell-exposure tool reads) decide, at the id's coordinates, on the server, for tool
  clicks, links and saved points alike. Water = the coast data says water, or water lies within 300 m (`SHORE_M`,
  searched on rings every 50 m in 32 directions: a beach, a pier, the data's own error; the id of Pipeline's line-up
  is "land" by 70 m). Land: "That point is land or inland water in the site's coastline data. If it is the sea, try
  a point a little farther from the shore." (`reason: "land"`; owner, 2026-10-02: at a few breaks the data lies 1-2 km
  off the real shore - Puerto Escondido, the Peahi cliffs, inner Honolua Bay - and the band stays 300 m). The Python
  decoder and land test give the page's answers (`decodeCoastLL` / `inLand`) everywhere off the coastline itself;
  `tests/fixtures/coast/land_parity.json` is checked on both sides. A coast cell must lie inside its own 5-degree box,
  and a cell whose size disagrees with the index makes the index be read again. Coast data that cannot be read answers
  "temporarily unavailable": a point is never served untested.
- **The cell**: the nearest sea cell of any grid within 40 km (`REACH_KM`; on a tie the earlier grid) that can be
  REACHED OVER WATER (owner: water whose only cells lie beyond land is refused). The straight path from the point
  (from the nearest water when the point stands on the shore band; if no cell is reachable from there, from the band's
  other water samples, nearest first, at most 8 at least 100 m apart: a shore whose nearest water is a pocket) to the
  cell's centre is judged by its EXACT
  crossings of the coast edges (`path_crossings`, `land_runs`; longitudes unwrapped from the point, the cells beyond
  180 shifted by 360): any stretch of land of 100 m or more blocks it (`PATH_LAND_KM`), wherever it lies; only the
  stretch that reaches the cell's centre is forgiven, up to 3 km (`PATH_CENTRE_KM`: some sea cells have their centre
  on an islet or a headland; half a cell let a whole barrier island through, G22 R2-1: Moreton Bay). The nearest
  cell blocked: the next one; none: "No forecast here: the wave model's nearest points lie beyond land"
  (`reason: "sheltered"`: San Francisco Bay, Pearl Harbor, the Solent, Venice, lagoons behind barrier islands), or
  `reason: "land"` when the click itself is on the shore band's land. Water that sees an open-sea cell
  through a mouth is served from it (owner, 2026-10-02: the Golden Gate, Cowes, lower Tampa Bay). No sea cell within
  reach (sea ice; a sea the model does not have, such as the Black Sea, which is water in the coast data):
  `reason: "nodata"`; the Great Lakes are land in the coast data (`reason: "land"`). Measured on the reviewers'
  sets: 19 of 19 sheltered waters refused, 35 of 36 surf spots served (inner Honolua Bay: the coast data barely has
  the bay), 551 of the 596 live-buoy positions served. The table's and the graphs' Location line shows the clicked
  point's coordinates (owner, 2026-10-02: "Location : 21.700N 158.200W"); where the point is served through a narrow
  mouth, the open water's distance follows (owner, 2026-10-03: "37.811N 122.477W (open water 31 km away)"). A narrow
  mouth (`mouth_aperture`): along the served path, outside the model cell's own box, land within 10 km on BOTH sides
  (`MOUTH_CAP_KM`) makes a gap, and the narrowest gap, as seen from the point (atan(L/s) + atan(R/s)), is under 70
  degrees (`MOUTH_DEG`): Cowes 5, northern Pamlico Sound 23, lower Tampa Bay 40, Fort Point at the Golden Gate 67
  get the note; Hanalei Bay 85, Hilo Bay 112, coves such as Waimea and the open coast do not (about 3 % of the
  near-coast points served). Land on a ray is the first stretch of 100 m or more (the coast cells' closing edge pairs
  along the 5-degree lines are no land). Known misses: an entrance inside the cell's own box gets no note (Botany Bay,
  Western Port, Kaipara Harbour), and "open water" is the owner's word also where the cell lies in an archipelago.
  The payload's `point` carries `mouth_deg` (None: open water all the way) and says where
  the point and its cell are (`cell_lat`, `cell_lon`, `cell_km`, `grid`) and which run this is (`run`, `run_utc`,
  `published_utc`, `age_hours`); a refusal carries `final: true` and its `reason` (also `invalid`, and `off` without a bucket).
- **The rank of a row's swells** (owner, 2026-10-02, ONE rule for every forecast table of the site): at each hour the
  wind sea and the swells in descending order of height squared x peak period (`rank_groups`), packed from the left.
  That is the energy arriving per metre of crest in deep water and the only wave quantity in the usual breaker-height
  formula: "Swell 1" is the system that makes the most surf. NOAA's bulletins list their systems by height (100 % of
  53,577 rows of 225 bulletins); the site re-ranks them (`rank_rows`, in `parse_bull` and `parse_swan`: the numbers
  of a row stay, the columns they sit in change in about a third of rows), and the live-buoy components take the
  same order, so a point reads like the station beside it. A swell moves across columns as it grows and fades.
  Differences from a station's bulletin: four systems at most (the bulletins have up to six), rows hourly to
  +120 h and then every 3 hours, and the values are the model CELL's. North of 52.25 N the product comes from
  NOAA's interpolated quarter-degree grid: its systems are blended (the bulletin has the site's system in 93.5 % of
  cases against 98-99 % on the native grids).
- **The graphs' time axis**: `graph_data` of a point has one slot per HOUR of the run (385 labels, empty between the
  3-hourly rows), so a day is as wide on day 10 as on day 1, as a station's; the table keeps its 209 rows.
- **The time zone** (owner: the nearest station's): the civil zone of the point's own waters when the lookup gives
  one; else the zone of the nearest forecast station within 1,000 km (all 4,036 NOAA points, boundary points
  included: `station_coords.json`) unless it lies across the date line (12 hours or
  more from the point's nautical offset in January and in July; `_point_tz`: 340 km north of Oahu is Hawaii time,
  the Bering Sea keeps Nome time, but off the Commander Islands Asia/Kamchatka, not America/Adak); else the nearest
  land's; else the nautical
  zone, shown as "UTC-11", never "Etc/GMT+11" (`zone_label`, also on the no-script page).
- **Limits** (one worker, four threads): a cache of its own (`_POINT_CACHE`, 64 forecasts keyed by run, point and
  zone: points never push a station's forecast out); two builds at a time, shared with the tide and wind windows (the
  build cap below), a third waits two seconds and is then told "The server is busy right now; try again in a moment"
  (`busy: true`, not kept): one deadline for the whole wait, and at once when both slots have been held longer than
  that (by any build: `SharedCap.stuck`); the forecast window asks a busy answer again quietly five times, 4 s apart,
  before it shows it with Retry (the point tool's first request likewise); a point's objects are fetched with ONE attempt (3 s to connect,
  6 s between bytes, about 8 s for the whole object from the request on: the socket of a body that trickles is shut
  down, which also stops a body with a Content-Length - closing the response from another thread waited for all of it;
  headers that trickle are not cut, R2 sends them at once); a tile that
  fails its check is not kept; the pointer is read every five minutes and, when it cannot be read, the last manifest serves for
  up to six hours; a 24 MB cap on kept tiles, 256 kept cell series (a change of time zone or units costs no fetch).
  `pointfmt` loads on the first point (numpy is already there: the time-zone lookup behind the live-buoy list loads
  it): about +22 MB then, +35 MB after sixteen points around the world. Measured against the live bucket: the first point 1.4 s, a new point about 0.5 s, a kept one 11 ms.
- **Where it reads**: env `POINTS_ROOT` (the bucket's public root), else `MODEL_FRAMES_BASE` without its
  `/gfswave/0p25/v1`; neither: "Forecast points are not available on this server". Object keys are built here, never
  taken from the manifest; every object is checked against what was asked for (run, grid, tile, steps, fields).
- **Check by hand**: `python tools/model_frames/check_points.py` compares the live product, read as the site reads
  it, with NOAA's bulletins of the same run at 45 stations (2026-10-02, run 2026100206: combined height within
  0.007 m at the median open-ocean station; 87 % of the bulletins' partitions of 0.3 m or more found, the rest being
  their fifth and sixth; the found ones within 0.03 m, 0.05 s and 1.4 degrees). Run it again when NOAA changes its
  wave products.

## Forecast points: the page (plan section 31, steps 5 and 8; UI asset 1.15.2)

- **The tool**: Map tools -> **Forecast point** (first in the menu). A click (or tap) ASKS the server first
  ("Checking that point..." in the tool bar; `AllshoreForecast.prefetch` fetches and keeps the forecast without
  showing it). A forecast: the tool ends and the point opens in the forecast window from that cache (the same table
  and graphs as a station, titled with its coordinates: "21.700N 158.200W", "Pipeline — 21.667N 158.054W" once named).
  A refusal (owner, 2026-10-02: land is refused; so is sheltered water and water without model data) or a failure:
  the server's message in the tool bar, the tool stays on for another click, nothing on screen changes, nothing is
  kept. A closed or restarted tool drops a late answer, and so does a visitor who opened another forecast meanwhile.
  An HTTP error is told as the server's, a failed connection as the connection's. The tool shows only where a points
  bucket is set.
- **My points**: kept in each visitor's own browser (localStorage `allshore.points.v1`, `[{id, lat, lon, name}]`, 50
  at most; the coordinates are read from the id, never trusted from storage; accounts may adopt the record later). A
  point opened with the tool is kept at once; when it cannot be (50 already, storage full or switched off) the window
  says so (`#fwNote`) and the screen-reader line too. A point opened from a link (`?station=pt_...`) is shown with a
  dashed ring and not kept until its star is set; the star cannot keep a refused point. Kept points are white rings
  with a pink edge (their own legend entry, "My points", ticked again when a point is added), options of the station
  select (an optgroup the page adds; the no-script page renders the point's own option), and a "My points" group at
  the top of the picker's list with Rename (the browser's prompt) and Remove (a named point asks first). The arrow
  keys, Home and End move between the list's rows. Another tab's changes arrive through the `storage` event.
- **Names**: cleaned (no control or bidi-control characters), 40 characters as the visitor counts them, isolated
  (U+2068 / U+2069) so a right-to-left name cannot turn the coordinates round; written as text everywhere,
  tooltips included (a Leaflet tooltip given a string is HTML: the point and live-buoy tooltips are text nodes).
  Where room runs out the NAME is cut, never the coordinates (`writeLabel`, CSS `.lbl-split`); on phones the run
  text yields first.
- **The window**: the run's age is shown after the cycle once it passes 13 hours ("· 15 h old": a NOAA cycle was
  missed). A point's graph data has one slot an hour (the server fills the 3-hourly part with gaps), so days are as
  wide as a station's and the 7-day and 3-day ranges count rows as for every station; the tooltip and the
  three-chart sync take the nearest ROW (a Chart.js interaction mode of the page's own, `allshoreRow`: Chart.js's
  own modes went blank between the 3-hourly rows). The row is the nearest one with a value in a SHOWN series (a
  series hidden from the legend does not count), and the other two charts list only the swells present at that row
  (no "Swell 4: 0"); stations keep Chart.js's index mode with the same sync rule.
  A refusal or error is said once, in the window's box; a failed load clears the last table, the run text, the
  model bar and the note; Retry keeps the keyboard in the window. A refusal is forgotten when a forecast for the
  point lands. Nautical zones are written as offsets ("Etc/GMT+11" ->
  "UTC-11"). A map tool's click on a point marker goes to the tool. Names are cut by what a visitor sees as one
  character (a family emoji or a flag is one).
- **Ids**: `static_ui/forecast.js` `pointId` follows `point_forecast.point_id` exactly; `tests/fixtures/point_ids.json`
  (522 inputs) is checked against both.

## Weather at land forecast points (plan sections 91 and 91c, UI asset 1.30.2)

With `LAND_WEATHER=1` a Forecast-point click on land (beyond the 300-m shore band) opens a WEATHER table instead of the
refusal "land". Sea points, sheltered water, water without model data, stations and every swell table are unchanged;
with the variable unset the site behaves exactly as before.

- **Sources.** Open-Meteo (open-meteo.com, CC BY 4.0; its free tier is for non-commercial use) for four models in ONE
  call per point and model run: GFS (`gfs_global`), ECMWF IFS 0.25 (`ecmwf_ifs025`), DWD ICON (`icon_global`) and ECMWF
  AIFS (`ecmwf_aifs025_single`). At US points also the NOAA National Weather Service grid forecast (api.weather.gov
  `/points` -> `forecastGridData`, public domain). Since section 91c the VISITOR'S BROWSER asks Open-Meteo (its free
  limit is counted per IP address, and the site server's address on Render is shared with other customers: a test
  server was refused "Daily API request limit exceeded" after ~50 of its own calls). So Open-Meteo sees the visitor's
  address and the clicked point; the NWS is still asked by the server (the click's coordinates only).
- **Rows at each model's own steps** (no filled-in hours): GFS hourly to +120 h then 3-hourly; ECMWF 3-hourly to +144 h
  then 6-hourly; ICON hourly to +78 h then 3-hourly to +180 h; AIFS 6-hourly (no gusts: the model has none); NWS at
  its own intervals (~7 days). A row's precipitation is the sum since the previous row; "24-h" is the sum of the 24 hours
  ending at the row; the type (rain, snow, mix, ice, thunder) comes from the weather codes in the step, blank under
  0.1 mm. The meta line gives the whole forecast's total and the source's credit.
- **Columns**: Date, Time, Temp, Dew pt, Humidity, Cloud, Precip, 24-h, Type, Wind, Gust, Dir, Sun/Moon; units by the
  site's switch (°F / in / mph or °C / mm / km/h). Summary: per day the high / low, precipitation, the most frequent
  type, peak wind and gust, mean cloud, sunrise / sunset and the moon. Graph: temperature with dew point,
  precipitation bars with the 24-h line, wind and gust with the direction on its own 0-360 axis.
- **Model tabs**: GFS | ECMWF | ICON | AIFS (| NWS at US points), offered by the server per answer. The weather tabs
  are asked for only at points with land weather on (the loader's `normalise` and the head's early rule agree; pinned
  by `tests/ui/early.test.js`); at a station or a sea point a weather tab answers GFS.
- **The browser's route (section 91c).** `GET /api/forecast` for a land point and an Open-Meteo model answers no rows
  but `om_url` (the exact Open-Meteo request: the four models, the variables, GMT, 16 days + 1 before, m/s) and
  `om_key` (every model's run, from Open-Meteo's `meta.json`, which the server still reads every 10 minutes: it has no
  CORS header and no rate limit). The page (`static_ui/forecast.js`, `fillWeather`) fetches `om_url` without
  credentials (20-s deadline, only from `https://api.open-meteo.com/`, at most 1.2 MB) and POSTs the text to
  `POST /api/forecast/weather?station=&tz=&unit=&model=&compact=` (body at most 1.2 MB, else 413; a `pt_` point with an
  Open-Meteo model and the flag on, else 400). The server parses and CHECKS the answer before building anything: its
  grid point within 0.3 degrees of the click, hours one apart and at most 18 days, every value inside physical bounds
  (temperature -90..60 C, wind 0..120 m/s, precipitation 0..500 mm ...), some temperature. A refused answer says
  "Weather temporarily unavailable" with Retry. The built answer is never cached on the server and the body is never
  logged (it is the visitor's own; a made-up answer can only show on the sender's own screen). The page keeps up to
  8 points' Open-Meteo answers for 30 minutes while `om_key` stays the same, so model tabs, units, zones and Retry
  ask Open-Meteo once; a new model run asks again. Open-Meteo refusing the visitor (429) says "Weather is busy right
  now; try again in a moment"; no answer, a slow one or one the server refuses says "Weather temporarily
  unavailable". The page without scripts (`render=full`) says "Weather needs JavaScript in this browser". An
  ad-blocker or firewall that blocks api.open-meteo.com shows the same "unavailable". `/healthz` gives a `weather`
  key (answers built and refused, metadata ages, NWS calls, last error), never part of `ok`.
- **Overlay.** The overlay panel never compares a weather table with a model run (its run note ignores a cycle line
  starting "Weather").
- **Rollback**: unset `LAND_WEATHER` (the land refusal returns at once).

## The sky in the forecast table and graphs (plan section 35, UI asset 1.16.8)

The window's table and graphs know the real sun and moon at the station (`sky.py`, PyEphem; `requirements.txt`
`ephem==4.2.1`; checked to the minute against USNO in `tests/test_sky.py`). What the server sends (`/api/forecast?compact=1`
only; the classic table and payload are unchanged apart from the relabel; without coordinates, without ephem or on any
error the table keeps its old 6 AM - 7 PM bold rule and the graphs their fixed night hours):

- `table_html`: rows classed `sky-day` when any part of the row's FIRST HOUR lies between first light and last light
  (the sun's centre above -6° at the row's time, or first light inside that hour: with first light at 6:02 the 6 AM row
  is a daylight row; owner: a row at least partly in daylight looks like full daylight, there is no twilight look, and a
  3-hourly row is judged by its first hour, like the graphs' hourly shading), else `sky-night`; events are slotted by
  the minute they are shown at; `day-first` on each day's first row, `now-row` on the current hour, `data-t`. Without sky data the window's
  rows get the same classes from the fixed 6 AM - 7 PM clock rule (the classic table keeps that rule inline). Columns: Date, Time, Sig. Wave Height, the swells, Wind, Sun/Moon (owner: the
  significant height first after Time, Sun/Moon last). "Comb." is now "Sig. Wave Height" (the bulletins' Hst, SWAN's
  Hsig, a point's HTSGW: the significant wave height of the combined seas; the classic table keeps it after the swells,
  named "Significant Wave Height"). The Sun/Moon column (`col-sun`): first light ◐, sunrise ☀↑, sunset ☀↓, last light ◑,
  moonrise ☾↑, moonset ☾↓ in the row's slot (an hourly row's hour or a 3-hourly row's three hours; "AM" / "PM" added
  when the event's half of the day differs from the row's, e.g. a 12:40 AM moonrise in a 3-hourly 11 PM row), the
  moon's phase glyph and lit fraction on the first row of each night (its name in the hover text: a principal phase
  only within 12 h of its instant, else waxing / waning crescent / gibbous, on USNO's phase instants; USNO's own daily name can differ by a day). The whole table is ASCII:
  the glyphs are numeric character references (one non-ASCII character in the `html +=` string made a 385-row build
  ~30x slower); the rows' parsed times and the new moons are cached, so a window payload costs ~17 ms against the
  classic one's ~8 ms (it was ~290 ms). The right-edge cells carry `col-last`. `col-date` / `col-time` on the first two cells (the sticky
  columns); directions read "248° WSW" with an arrow (`.dir-arrow`, rotated to where the waves go).
- `summary_html`: the Summary view, one row per forecast day over its daylight rows (first light to last light):
  significant wave height range + trend (↗ rising / ↘ falling / ▲ peak at an hour / → steady: the last third of the window
  against the first, 10 % bands), the two most powerful swell SYSTEMS of the day (the hourly columns are re-ranked by
  power, so a column is not a system: every hour's samples are grouped by period, within 20 % and at least 1.5 s, and
  direction, within 40°; power = height² × period), wind range + mean direction, sunrise, sunset, the moon (tonight's:
  the first badge from the date's noon to the next noon, else the moon at tonight's last light). The day's samples are
  the rows whose own time lies between first light and last light (a row only partly in daylight looks like daylight but
  its value is taken outside it). A first or last day without such samples is left out; a polar night keeps a row with a
  note; only the forecast's first and last dates can be cut: "from 8:00 AM" (its first row more than an hour after
  sunrise, else first light, else midnight under the midnight sun) and / or "until 2:00 PM" (likewise before sunset).
- `graph_data.sky`: one state per slot (a point's hourly slots included), for the charts' shading.

The page: daylight rows are bold with solid black borders and night rows normal with dashed grey ones (the look the
clock rule always had; the Date column is bold only in daylight rows, like every other cell), a `--tint` gradient laid over
each cell's own swell colour (night slate-blue, hover, the now row blue with a left accent), a 2 px rule where each day
starts, tabular numerals, the group headers softened 15 %, Date and Time sticky on the left (the Time column's offset is the
Date column's measured width, `--date-w`, re-measured whenever the detailed table shows), the Sun/Moon column's glyphs
coloured by kind (each colour at least 4.5:1 against every row tint). The now row is scrolled under the frozen header once per station or point (not on a
unit or zone change; deferred while the window is minimised, in Graph view or in Summary mode). A switch between the models of one station (GFS, GFS (Bulletin), SWAN, NWPS) keeps the table's time position instead: the first row showing under the header stays the first row, by its time stamp (the next row where the other table lacks that hour), with the sideways scroll kept, so the two tables can be compared hour for hour. The Detailed | Summary
buttons show only in Table view and only when the payload carries a summary; the detailed table, the summary and the graphs each keep their own place in the window's one scrolling body, down and sideways (a panel shown for the first time starts at its top left; another station's summary starts at its first day, while the detailed table keeps its columns in view and goes to the now row). The forecast window's body has no top or side padding, so the frozen header and the sticky columns sit at offset 0 (a sticky table header at a negative offset let a few pixels of the scrolled rows show above it in Chromium). The compact table's borders are SEPARATE (`border-collapse: separate`, each cell drawing its top and left edge, the frozen Time column and the right-edge `col-last` cells their right edge and the last row its bottom, all in their row's style): Chromium paints a frozen cell's collapsed borders where the cell would have been, which left 1-px slivers of the scrolled rows beside the frozen Date / Time columns and under the frozen header; `--date-w` is the Date column's rendered, fractional width for the same reason. The charts: night bands at
the real times (`makeNightShade`; between first light and last light there is no band), the combined series named "Significant Wave Height", and the direction axis fixed
0-360 with compass labels N NE E SE S SW W NW N. (A sky strip with sun / moon glyphs and a "now" line were tried in 1.16.0
and removed: the owner found them clutter.) An older cached payload with none of these fields draws as before (the
hour-rule shade, no mode buttons).

## Live buoys: background refresh (plan section 36, UI asset 1.17.1)

The "Live buoys" layer merges the agencies' station lists (ten at the time: NDBC, CDIP, QLD, AODN, AusWaves, Marine
Institute, CEFAS, SMHI, RWS, Copernicus; thirteen since plan section 63, which added NDBC's bulk report, GLOS and IOOS:
see "Live buoys: the US widen" below; fifteen since plan section 72, which added SiMCosta and KMA and widened Copernicus:
see "Live buoys: the data-poor regions"; nineteen since plan section 110: "Live buoys: New Zealand, the Pacific,
Chile"). Until this change the list route asked every agency whose list had expired INSIDE the visitor's
request and answered only when all of them had: every 30 minutes one visitor waited for a refresh, after a restart every
visitor waited for every feed, and one slow agency held everyone's markers (the Marine Institute's ERDDAP once timed out
three times: 124 s). Now nothing a visitor asks for waits for an agency.

The server (`buoy_sources.py`, `app.py`):
- Each provider keeps the list in hand and refreshes it in the background (stale-while-revalidate): due at 90 % of its
  list TTL, at the retry moment after a failure (300 s, also for a first failure) or at the full TTL. A failed refresh
  keeps the last good list for up to 6 h; an empty list after a good one counts as a failure. While the background
  service runs nobody waits for a provider's list: a caller asking a provider that has none yet gets an empty list at
  once and a refresh is queued (with the service off, the old rule: that caller fetches it, one fetch shared by every
  waiting caller). Positions that are not finite numbers are dropped (a NaN would make the whole list invalid JSON).
- One daemon thread, `live-scheduler`, starts with the FIRST REQUEST the process serves (Render's health check makes that
  the first seconds after a start), never at import: a gunicorn master that preloads the app forks its workers after the
  import, and a worker would inherit the locks the master's threads held but none of the threads. (Any forked child also
  resets every lock and flag of the service: `os.register_at_fork`.) Its first pass queues every agency, cheapest first
  (NDBC, NDBCW, CDIP, SMHI, MI-IE, CEFAS, KMA, SIMCOSTA, ECAN, EPA, HILLTOP, SPC, GLOS, RWS, QLD, AusWaves, AODN, IOOS,
  CMEMS:
  `LIVE_WARM_ORDER`), then it
  loads the time-zone finder; after that it
  runs whenever an agency publishes a new list (it is woken) and at least every 30 s (2 s until every agency has answered
  once): it queues the refreshes that are due and rebuilds the merged list. Refreshes run on `LIVE_REFRESH_WORKERS`
  background threads in that order.
- `/api/buoys/live-stations` never builds and never waits: it serves the merged list the scheduler built last (the merge
  and the per-buoy time zones cost seconds of CPU; built inside requests, the requests queued behind one build held every
  server thread). While some agencies are not in that list yet (the first seconds to minutes after a start) the answer
  says so in the header `X-Live-Stations-Partial: AODN,CMEMS`, with `Cache-Control: no-store`; complete answers keep
  `public, max-age=900` and the ETag.
- `/healthz` (never cached; starts no work beyond the first request a process serves): per agency the list's version,
  size, age, next refresh, the last error and the last refresh's duration; the merged list's age, build time and whether
  it is complete and current; the scheduler's passes and errors; the refresh queue (waiting / running); the process
  memory. **Render's rules decide its shape**: an instance whose check fails for 15 s gets no traffic and after 60 s is
  RESTARTED — a running or just restarted instance too, not only a deploy (render.com/docs/health-checks). So it answers
  200 as soon as the process serves pages and the scheduler has completed a pass (partial buoy lists are a normal state:
  the page shows the list it remembers and polls). It answers 503 only: before that first pass; within
  `LIVE_WARM_DEADLINE_SEC` (10 s, never more than 14) of the start while the served list is still incomplete (a deploy
  then keeps the old instance a moment longer when the feeds answer fast); when the scheduler has not completed a pass for
  180 s, or three ticks if longer (`"stalled": true`); when every refresh worker has been held by one fetch for 15 minutes
  (`"fetch_stuck": true`: a slow-drip feed; the read timeout is per read, not overall). Those two are process faults a
  restart cures, which is what Render then does. Failed list builds in a row are reported (`"build_failing": true`) but
  never answered with a 503: their cause is in a feed's data, which a restart would meet again (it would only restart the
  whole site in a loop). Set it as Render's Health Check Path (Deploy to Render, step 6) on the production AND the test
  service, once the deployed code has the route.
- A buoy window opened from the remembered list while that buoy's agency is still loading after a start gets
  `503 {"retry": true}` with `Retry-After: 5` at once from `/api/buoys/<id>/latest` (no request waits for a provider's list);
  the window keeps its spinner, says why, and asks again for up to two minutes; then it says the buoy is not available
  yet. The Marine Institute's per-station fallback (a buoy missing from its list) asks its server only while the list's
  last refresh succeeded, and then once with short timeouts (3 s / 8 s), never through the retrying session.
- The agencies' own log lines (each refresh's time and size, every failure) now reach the service log
  (`buoy_sources` logger).

The page (`static_ui/livelist.js`):
- Draws the list this browser saw last at once (localStorage `allshore.liveList.v1`: positions, names and what the
  detail panels need, no observations; at most 48 h old), with the note "cached list" beside **Live buoys** in the layer
  legend, then replaces it with the fresh list (unchanged markers are left alone).
- Takes the request the page started in `<head>` once; every request has a deadline of 8 s (16 and then 30 s after
  consecutive timeouts, so a steadily slow server is not starved); failures are retried after 2, 4, 8, 16, then every
  30 s, only while the tab is visible ("retrying…").
- A partial answer is drawn together with the remembered markers of the agencies still loading ("loading more…" once
  something is on the map), is never stored, and is asked for again after 3, 3, 5, 5, 10, 10, 15 s, … (40 times), then
  once a minute for two hours. A complete answer is stored.
- "loading…" and "cached list" appear only when the list has not landed within 300 ms, so a normal load never makes the
  legend grow a line and shrink back; the note is a visual hint (`aria-hidden`), the checkbox keeps the name
  "Live buoys".
- A `performance` mark `allshore:live-first-markers` (detail: cached / partial) records when the first markers were drawn.

Environment variables (all optional):

| Variable | Default | Meaning |
|---|---|---|
| `LIVE_BACKGROUND` | `1` | `0` turns the background service off: the route then asks every expired agency inline, as before (the tests and `start.sh`'s import check use this). |
| `LIVE_REFRESH_WORKERS` | `3` | Agencies refreshed at the same time (1-10). |
| `LIVE_TICK_SEC` | `30` | Seconds between the scheduler's passes once every agency has answered (1-120; a bad value falls back to 30). |
| `LIVE_WARM_DEADLINE_SEC` | `10` | `/healthz` waits at most this long after a start for the full list (clamped to 0-14: Render cuts traffic after 15 s of failed checks). |
| `LIVE_STATIONS_EDGE_TTL` | `0` | Seconds Cloudflare may keep a complete list (`CDN-Cache-Control: max-age`); capped at 300; `0` = never (`no-store`). Partial answers are never stored. (Before section 36 the value `1` switched on a lifetime computed from the lists' ages; it now means one second.) |
| `LIVE_BREAK_PROVIDERS` | empty | Diagnosis only (test site): a comma list of agencies (e.g. `AODN,CMEMS`) whose list fetch fails on purpose, to watch the kept lists, the retries and `/healthz`. Never set it on production. |

Gunicorn: the service runs one scheduler per worker process; the site runs one worker (with threads), so each agency is
asked once per refresh. More workers would each run their own scheduler (correct, but more feed traffic).

## Live buoys: the US widen (plan section 63)

Three more feeds join the "Live buoys" layer (`buoy_sources.py`: `NdbcBulkProvider`, `GlosProvider`,
`IoosSensorsProvider`; listed in `app._build_buoy_providers`, refreshed by the background service like the others). Each
ranks below every national feed with spectra in the dedup order (`_station_priority`: NDBC 100, spectra 90 ... CDIP 55,
AODN 50, GLOS 49, IOOS 47, NDBCW 45, CMEMS 30), so a buoy two feeds list keeps the richer marker and names the other in
`also_sources`. Feeds that name buoys by NDBC / WMO number (NDBC, NDBCW, GLOS, IOOS) also merge two markers of the SAME
number up to 300 km apart (`merge_stations`' number tier): the IOOS ERDDAP's positions for NDBC buoys can be the corner of
a range, 133 km from NDBC's own (41056 on 2026-10-30). Measured in one in-process merge of all thirteen live feeds
(2026-10-30, with the wave-height check below): 567 markers before, 656 after (+89): GLOS 34, IOOS 45, NDBCW 17 kept;
IOOS's copies of 154 NDBC buoys hidden under them; six UK North Sea platforms now come from NDBC's hourly report instead
of Copernicus's copy.

A marker is listed only when its feed had a wave height recently (test-site finding V3-1: 16 of the first 101 new
markers opened an empty window, platforms whose wave sensor was off while their wind and temperature sensors reported).
GLOS and IOOS ask each station once, at list time, for its newest wave height (one ERDDAP query of under 100 bytes,
four at a time, `_wave_probes`): GLOS through its ERDDAP mirror (3 days back: the mirror lags the API by about a day;
a verdict is kept 6 h), IOOS on the sensors ERDDAP (4 days back) at every list refresh. The query asks ERDDAP to leave
out rows stamped more than an hour ahead and heights outside 0-30 m, so the newest row it gives is a sane one. "Nothing
matches" leaves the station out; ERDDAP's other 404s ("Currently unknown datasetID" while it reloads a dataset), failed
and unreadable answers, and an answer whose rows are all refused by the reading check, count as unknown and keep the
last verdict (never asked: listed). Every probe of a refresh shares one deadline (`PROBE_BATCH_S`, 150 s); a probe's own
download is capped (1 MB, 30 s). Stations the NDBC provider lists with spectra are not asked (NDBC's marker wins there).
GLOS believes a "no" only for a dataset its mirror lists (a sensor off while the platform reports; in November most of
them), however many platforms answer so. It judges nothing by its mirror when the mirror's newest dataset is older than
2 days (every activated platform listed, no probe asked); when the mirror cannot be read, the last good read (up to
6 h old) judges with the verdicts in hand and no probe is asked. IOOS's marker time is that newest wave height:
allDatasets' `maxTime` is the dataset's stated end, which can lag its rows by a day and counts every variable. Cost: the
GLOS and IOOS list refreshes took 45-51 s on the free test instance instead of 2-9 s (background runner only); about 50
small IOOS queries an hour and about 50 GLOS queries every 6 hours.

Every reading of the three feeds (and every probe row) passes one check, `_sane_reading` (G42): a row stamped more than
an hour ahead of the clock is left out, so is a height outside 0-30 m (fill values such as -9999 or 9.97e36 included);
periods outside 0-40 s, directions outside 0-360, spreads outside 0-180 and temperatures outside -5 to 40 C are blanked.
Downloads are read in chunks under a byte cap and a time limit (`_capped_fetch`: lists 180 s, windows 20 s, probes 30 s);
a body that trickles is cut at the limit from outside (each socket read gets the time left as its timeout, and a timer
shuts the socket), so no thread waits on one. A refresh that lists nothing after a good list keeps the markers AND the
station-to-dataset maps their windows need; once the keep window (6 h) ends and the empty list is published, the next
refresh lets the maps go too. GLOS's list needs its parameter map: without it the list refresh fails (keep-last) rather
than opening empty windows, and a window never fetches the 3.6 MB parameter list itself. CEFAS's Sandettie LV, Clipper
and Lomond carry NDBC's numbers in the merge (`_BUOY_ALIAS`, the page's `LINK_ALIAS`), and so do CMEMS's 7-digit WMO
ids (`*_TS_MO_6200NNN` = 62NNN, the page's rule), so their copies a few km away are one marker.

- **NDBCW: NDBC's bulk report.** `latest_obs.txt` (~100 KB, every 30 min) lists every NDBC station's newest observation;
  the NDBC provider lists only stations with a spectral file, so the stations that report waves WITHOUT one were left out
  (Canada's DFO buoys, Great Lakes partner buoys, CORMP, CBIBS, UK platforms ...). Ids `ndbcw:<id>`, shown by number like
  NDBC's; names from NDBC's `activestations.xml`. Height, dominant and mean period, the direction at the dominant period
  (NDBC's MWD) where measured (DFO's buoys have none), water temperature; a window's 24 hours from `realtime2/<id>.txt`
  (asked only for a listed station). Korea's KMA buoys (22101-22108) are left out, and so is any report with a 0-s period
  (their placeholder values: 0.5 m / 0 s). NOAA's data are public domain; the partner buoys NDBC relays (Environment and
  Climate Change Canada, the UK Met Office, Great Lakes partners) stay under their operators' terms.
- **GLOS: the Great Lakes Observing System's Seagull API** (anonymous JSON). The roster lists the platforms; those
  `activated` with a wave height are listed (seasonal: buoys come out of the water November-April); a platform silent for
  more than 4 days by GLOS's ERDDAP mirror is left out. The API names series by numeric parameter ids, mapped through its
  parameter list (read once a day); temperatures are stored in kelvin. A window's 24 hours are one `obs` request; the period
  and direction are filled from the nearest earlier reading within 30 minutes (GLOS stamps them minutes apart). "Free to use
  and redistribute; not intended for legal use" (the credit names GLOS and its partner buoys).
- **IOOS: the IOOS sensors ERDDAP** (Axiom Data Science, for U.S. IOOS): every regional association's wave datasets.
  Every hour `allDatasets` (positions and the newest time, last 2 days, ~1.8 MB) and the wave-height check above; the
  wave-height category index (each dataset's variables are in its summary, ~2 MB) is read every 6 hours and a failed
  read keeps the held one for up to a day. A dataset whose positions span more
  than 0.2 degrees (a glider, a
  Saildrone, a re-deployed buoy) is left out; datasets of the same buoy (a network's copy and the regional association's)
  are one marker, the newest wins. A window's 24 hours are one tabledap CSV naming only that dataset's own variables (ERDDAP
  refuses a query naming one it lacks), starting no later than the dataset's stated end (ERDDAP also refuses a time
  constraint past it although newer rows exist: gov-ndbc-46004 on 2026-10-30); rows whose QARTOD aggregate flag is 4 (failed) are dropped; swell / wind-sea
  partitions when the dataset has them. The window's credit names the dataset's operator (its `institution`); each
  dataset carries its operator's own licence text, so the label says "each operator's terms".

Known limits: NDBCW and most IOOS buoys give bulk parameters only (no spectra); GLOS Spotters' wind is an estimate from the
wave data (GLOS); Canada's DFO buoys report hourly without direction. A marker's grey "stale" look is set when the list
is built: IOOS every hour, from its newest wave height (grey 6 h after it); GLOS from its newest wave height at the ERDDAP
mirror, which runs about 30 h behind the API, so a GLOS marker turns grey after 2 days without a wave height there and
leaves the map after 3 (a stalled mirror gives no times: nothing greys); a quiet GLOS platform's window starts a day
before its last wave height.
Tests: `tests/test_buoys_widen.py` and `tests/test_buoys_widen_g42.py` (the review's fixes) on real answers
cut by `tests/capture_buoy_widen_fixtures.py`; the three fakes in `tests/fake_buoy_providers.py` are in the live-stations
golden (captured on the code before this section: the new code merges them identically).

## Live buoys: the data-poor regions (plan section 72)

Almost no moored wave buoy in Africa, South America or South / Southeast Asia reports to any public exchange (plan
section 71). This adds what is open:
- **Copernicus Marine in-situ, widened.** Besides Europe the feed now reads three more boxes: the Indian Ocean (40 S-30 N,
  30-100 E), the Lesser Antilles and French Guiana (0-25 N, 65-50 W) and the Canaries (25-30 N, 19-12 W). The rest of the
  world stays out (NDBC, CDIP, AODN and the others carry those buoys first-hand). It also accepts `VGHS` as a wave height:
  the GTS-relayed buoys report under `VGHS` / `VTPK` / `VDIR` (India's NIOT moored buoys, the INCOIS / NIO wave
  drifters, Italy's RON network, Meteo-France's relays) and were left out before. Their values sit in the second DEPTH
  column of the file (beside a -3 m air row), so each variable now reads the column that holds values. A window reads
  the platform's file for the day before too (a daily file holds only the hours since 00Z); a row with a fill-value
  or impossible TIME is skipped, never the file. Drifting buoys (`GL_TS_DB_...`, named "Drifting buoy N") are drawn at
  the newest fix in their newest file (the index gives only the day's box, up to ~60 km across), read once each time
  the index shows that file grown, with no position check (they move); the box's middle when the file cannot be read.
  Saildrones (`GL_TS_SD_...`) are left out. On 2026-10-31 the widened feed listed 338 platforms (39 outside Europe).
- **A peak period that cannot be one is dropped** (`_peak_ok`, CMEMS and KMA): below 1 s, below half the record's mean
  period or above five times it (a calm Bothnian Sea chop has real 1.8-1.9 s peaks). Meteo-France's GTS relays carry a
  code in `VTPK`, whole numbers 0-3, beside a 3-11 s mean while their own spectrum peaks at 10-15 s: a file whose
  `VTPK` values are all whole numbers from 0 to 3, one of them 0 or 1, has its peak column dropped (`_vtpk_is_code`).
- **Europe changed too:** the `VGHS` rule adds 22 European platforms (Italy's RON, Meteo-France's relays, two drifters,
  Madeira), and the column rule fills the windows of European platforms that answered nothing before (e.g. Ireland's
  6200025, Troll-A, Soller: values outside the first DEPTH column).
- **SiMCosta (Brazil, FURG and partners):** anonymous JSON (`/api/equipamentos/` every 6 h; each platform's last 24 h every
  30 min). Listed: operating platforms updated within 2 days whose answer holds a wave height (RJ-4 Rio, CDRJ-1 Niteroi,
  RS-4 Rio Grande on 2026-10-31); the `_OLD` / `_INT` copies and the ADCP current profilers are left out. The height is
  `HM0` (spectral, as every other network shows; RJ-4's time-domain `Hsig` reads ~7 % lower), `Hsig` when `HM0` is
  missing. CDRJ-1 gives a sea / swell split and no total peak period: the window shows the split, and the peak period
  is the higher part's. One platform failing (an HTTP error or a timeout) keeps its rows; every platform failing is a
  failed refresh (the feed's keep-last and `/healthz` error), never the old rows republished.
  Directions are FROM. Terms: a disclaimer only ("SiMCosta does not give any guarantee regarding this data").
- **KMA (Korea) through its WMO WIS2 node:** 33 moored buoys, anonymous OGC API GeoJSON (one feature per variable). Each
  refresh (30 min) asks the last 26 h of the six wave variables, one query each; a station's readings are joined by the
  report time. A feature in another unit than expected (heights m, periods s, directions deg, temperatures K or
  Celsius) is left out, so a node that changes units shows no height rather than 25 cm as 25 m. A secondary variable
  failing (an HTTP error or a timeout) is logged; the heights still publish. WMO core data (free and unrestricted). The page links `kma:0-410-0-22101` to NOAA's forecast point 22101.
  **Backup route (plan section 120):** when the node cannot be read (from 2026-12-01 it timed out from the production
  server alone; the test site and other networks read it), the same buoys come from the WMO WIS2 global cache's public
  S3 bucket (`wis2globalcache.s3.amazonaws.com`, prefix `data/kr-kma/data/core/ocean/surface-based-observations/
  moored-buoys-and-moorings/`), where KMA publishes each hourly report as a BUFR file (template 301150 + 315008, read by
  `decode_bufr_moored` without eccodes and checked against eccodes). Same ids, names and readings as the node (the
  tests compare both routes row by row). The node is then left alone for 2 h and asked again; up to 300 new files a
  refresh (the newest first), so the latest reading of every buoy comes in the first refresh and the 26-h windows fill
  within three. `/healthz` shows the provider's `route` (`node` / `cache`), `node_error` and `node_retry_in_s`.
- Dedup priority: KMA 57, SiMCosta 56 (above Copernicus's relays of the same buoys, 30).
- The Antilles box also holds Copernicus's copies of NDBC's 41040, 41044 and 42060 (`GL_TS_MO_41040` ...), 3-13 km from
  NDBC's positions: a Copernicus id that is a plain 5-digit buoy number counts as that number in the dedup, so the copy
  joins NDBC's marker (as `..._TS_MO_6200NNN` counts as WMO 62NNN).
- NOAA's WIS2 node was considered for Italy's RON and the French overseas buoys and not used: Copernicus carries them,
  while the node's answer is 50 records a page, mostly US buoys the site already has.

>>>>>>> 1c0782f9 (GFS calibration upkeep: version check, upgrade watch, quarterly retraining with a publish guard)
## Live buoys: New Zealand, the Pacific, Chile (plan section 110)

A 2026-11-26 survey of Japan, New Zealand, the South Pacific and Chile (plan section 110) found four open feeds; they
join the layer as four providers in `buoy_sources.py`. Japan's NOWPHAS and Hiratsuka tower and Chile's SHOA buoys need
permission first (requested 2026-11-26), so nothing reads them yet.
- **New Zealand councils' Hilltop servers** (`HilltopWaveProvider`, source `HILLTOP`): Greater Wellington
  (`hilltop.gw.govt.nz`, Baring Head South, CC BY 4.0) and Tasman (`envdata.tasman.govt.nz`, Tuatea buoy in Tasman Bay).
  Each server's site list is read every 6 h: a site whose name says wave or buoy, with a position, not an "-Offline"
  copy, and with a wave height in its measurement list (units checked). Every 30 min each live site's last day
  (`GetData ... TimeInterval=P1D`) of height, period, direction FROM, Hmax and water / sea temperature is read and joined
  by time. Periods: Tasman's average period is shown as the mean period; GW's "Zero Crossing Wave Period (Tz)" as the
  zero-crossing period (labelled msecs but holding seconds, 6.0-6.3 s; a value above 100 is taken as milliseconds).
  GW's "Significant Wave Period (Tsig)" is T1/3 (7.5-8.0 s, close to the peak), neither a peak nor a mean period: not
  shown (G75 P1-2). A Hilltop error answer (HTTP 200 with `<Error>`) or an empty site list while one is held is a
  failure: the held list stands and is asked again in 30 min; one site's measurement list failing keeps that site's
  held entry. Hilltop times carry no zone:
  they are New Zealand STANDARD time, UTC+12 all year (`HILLTOP_TZ`, checked with windows anchored to the servers' own
  "now"). A site whose newest height is older than 3 days is not shown and is asked again only with the next site list,
  so a buoy that comes back appears by itself (GW's North (A), Taputeranga, Tasman's Golden Bay and Tasman Bay buoys are
  quiet today). Two live series of one council within 1 km show once (the newer). A series that ended long ago (Tuatea's
  Max Wave Height, 2025-06) joins no reading. The window credits the council. Northland's Bay of Islands buoy (true peak
  period and peak direction) is left out: quiet since 2026-08-22, and its server's chain needs `chain_tls.py`'s pinned
  GoDaddy cross-sign (a host added there needs the owner's word).
- **Environment Canterbury** (`EcanWaveProvider`, `ECAN`): the Banks Peninsula buoy (76 m of water, 17 km east of Le
  Bons Bay), from the JSON behind ECan's wave page (`WaveDirectionData/1_Week`, answered only with the page's
  `X-Requested-With: XMLHttpRequest` header). H1/3, Hmax, ECan's average period (shown as the mean period), direction
  FROM; 30-min records that reach shore every 3 hours (stale after 6 h). The buoy is run with Earth Sciences New
  Zealand; ECan confirmed the reuse on 2026-11-26, and the window credits both.
- **The Pacific Community (SPC) through WMO WIS2** (`SpcWis2Provider`, `SPC`): SPC publishes its wave buoys on WIS2 as
  core data (free and unrestricted), but its own servers refuse automated clients, so the provider lists the NOAA / Met
  Office global cache's public S3 bucket (`wis2globalcache.s3.amazonaws.com`, prefix
  `data/int-spc/data/core/ocean/surface-based-observations/wave-buoys/`) every 15 min and fetches only the files of the
  last 26 h it has not read (144 bytes each; at most 150 a refresh, newest first; an unreadable file is not asked again,
  a failed GET is; a file that breaks the decoder in any way is skipped, never the refresh). The files are BUFR
  edition 4 of the WMO moored-buoy wave template 301150 + 308015: `decode_bufr_wave` reads exactly that template in
  pure Python (the descriptors from WMO's BUFR4 tables; every section length is checked inside the message; anything
  else, compression or a data section longer than the template is refused). It matched eccodes on all 87-89 SPC
  messages in the cache when built (2026-11-26, a one-off check; the committed tests compare 3 messages with eccodes'
  values, fuzz 3,000 damaged copies and pin the refusals). Read: height, spectral PEAK period and dominant direction FROM
  (and the highest wave and mean period when sent: Honiara sends neither). A peak at the spectrum's lowest band (25 s or
  more; Honiara's 25.6 s in 20 of 86 messages, with directions all round) is noise: that reading's peak and direction
  are dropped (G75 P1-3). Every subset of a message is read. On 2026-11-26 one buoy reported (Honiara, Solomon
  Islands); any buoy SPC adds appears by itself ("SPC buoy <id>" until named in `SPC_NAMES`).
- **Puerto Arica** (`PuertoAricaProvider`, `EPA`): Empresa Portuaria Arica's buoy SIMAR-EPA-01, about 1 km off the port,
  from the JSON behind the port's "Condicion Maritima" page (`simar_api.php?action=wave-height|wave-direction|status`,
  24 h). H1/3 and mean direction FROM with spread every 20 min; no period is published. Times are UTC without a zone.
  The marker uses the buoy's own GPS while it stays within 2 km of its mooring. The port confirmed the reuse on
  2026-12-01; the window credits it in the port's own words, "Fuente: Empresa Portuaria Arica", linking to
  puertoarica.cl.
- Dedup priority: HILLTOP, ECAN, EPA 54 (they meet no other feed's buoys); SPC 44, below CDIP / NDBC / NDBCW, so a
  US-flag Pacific buoy SPC might relay never replaces the richer marker.
- XML answers (Hilltop, the S3 listing) are parsed with the standard library after refusing any DOCTYPE / ENTITY and
  any body that is not ASCII-compatible (UTF-16 / UTF-32, where those words would not show as text).
- An adversarial review (G75, record `docs/reviews/buoys-pacific-G75-adversarial.md`) found 0 P0, 3 P1, 5 P2, 6 P3:
  all fixed or recorded there.

## Live buoys: AusWaves refuses servers (2026-11-26)

Since about 2026-11-26 the AusWaves API (`auswaves.org/wp-json/waves/v1/...`, run by the IMOS Coastal Wave Buoys
facility at the University of Western Australia) answers our server `403 {"code":"waf_forbidden"}`: a firewall rule
against non-browser clients. The site does NOT get around it. `AusWavesProvider` names the site honestly
(`User-Agent: allshoresurf.com live buoys (https://allshoresurf.com)`; an earlier version copied a browser's User-Agent
and Referer, now removed), and the owner has asked UWA to allow it.

What happens while the refusal lasts:
- A 401 / 403 from the catalogue raises `buoy_sources.AccessDenied` (the text keeps the API's code:
  `AccessDenied: HTTP 403 from the AusWaves catalogue (waf_forbidden)`). The base class handles it like any failed
  refresh: the last good list (if this process had one) is kept for `keep_on_failure_sec` (6 h), then the layer has no
  AusWaves markers. Unlike a hiccup it is asked again only once per list TTL (30 min, not every 5 min), and a kept list
  is asked again no later than its expiry, so it never outlives the 6 h.
- The log says it once (WARNING); the same refusal again is logged at DEBUG, so there is no warning every 5 minutes.
  A different error, or the refusal after a good refresh, warns again.
- `/healthz` shows AusWaves with `stations: 0` and that `last_error`; the overall health stays OK (as before).
- A refused per-buoy request (a window opened from a kept marker) answers "no data" quietly.
- When UWA allows the site, the next refresh (within 30 min) brings the markers back by itself: nothing to deploy,
  unless they ask for a key or a different address.

What is really lost (checked 2026-11-26 against the public AusWaves page and the live map): AusWaves showed 56 fixed
buoys reporting within 24 h. 43 of them are also on AODN, which the merge now shows in their place:
- 15 AODN buoys with full spectra (Hillarys, Torbay West, Ocean Beach, Cape Bridgewater, Central, Wilsons Prom, North
  Kangaroo Island, Brighton, Ceduna, Wooli, Collaroy-Narrabeen, Bengello, Maningrida, Mission Beach, Storm Bay): AODN's
  marker already won there; nothing changes.
- 28 AODN bulk buoys (WA: Quinns Dog Beach, King George Sound, Coral Bay, Tantabiddi, Exmouth Gulf N / S / E, Cygnet
  Bay, Jurien Bay Offshore / Inshore, Shark Bay, Cockburn Sound, Bunbury, Augusta Offshore, Woodmans Point FAD05; VIC:
  Mt Eliza, Indented Head, Werribee, Dutton Way, Inverloch, Port Fairy, Sandringham, Rosebud, Bob, Lakes Entrance,
  Weeroona Bay; SA: Victor Harbor Offshore; QLD: Karumba): the marker stays (from AODN), but the AusWaves sea / swell
  split and its swell-over-time table are gone.
- 13 have no other source and are off the map: WA Yanchep Lagoon, Two Rocks Marina, Dongara Offshore, Dongara Inshore,
  Busselton Jetty, Middleton Beach, Torbay (the smart mooring, not Torbay West), Dampier FAD 41, Cocos Island North
  Entrance; SA Robe Guichen Bay, Boston Island, Cape Jervis; VIC Point Addis.

