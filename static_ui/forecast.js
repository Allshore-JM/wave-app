/* Allshore Surf forecast window (plan section 25). Loaded on every page; touches no DOM until init()
 * is called, so tests/ui/forecast.test.js can evaluate it in Node and drive each piece with fakes.
 *
 * Pieces: the pure state helpers; createLoader (ONE entry point for every change: URL sync, a small
 * client cache, request sequencing with abort, stale-while-loading); createForecastGraphs (the three
 * Chart.js charts, rebuilt per forecast: instances destroyed, canvas listeners aborted, the range and
 * night shading reapplied); FloatingWindow (drag, corner resize, minimise / maximise, geometry kept in
 * the tab); the settings panel; init() wires them to the page's ids.
 *
 * Page contract (templates/index.html): #forecastWin #fwHeader #fwTitle #fwCycle #fwBusy #fwMin #fwMax
 * #viewBar[data-view] #modelBar[data-model] #rangeBar[data-days] #modeBar[data-mode] #fwBody #fwError #forecastMeta
 * #forecastTable (#forecastLoading inside it until the first forecast lands) #forecastSummary #graphs (.chart-box > canvas
 * #heightChart #periodChart #directionChart) #fwResize; #settingsBtn #settingsPanel #legendBtn #legendPanel #tz #unit #station
 * #stationTrigger #stationCurrent (the favourites picker is the window's heading; #fwTitle is its field);
 * #liveBuoyPanel #lwHeader #lwMin #lwClose #lwResize (createLiveWindow); #tideWin #twHeader #twMin #twClose #twResize
 * (createTideWindow, plan section 38). The page dispatches 'allshore:station' {sid, source} on a
 * marker click ('map') or a favourites pick ('picker'). After each forecast this module dispatches 'allshore:forecast'
 * {station, tz, model, view, ok, point}. Forecast points (plan section 31): pointId / parsePointId (the server's id rule)
 * and createPointStore (the visitor's own points, localStorage 'allshore.points.v1').
 */
(function () {
  'use strict';

  var SETTINGS_KEY = 'allshore.settings.v1';   // localStorage {tz, unit, calib}
  var DEFAULT_KEY = 'allshore.defaultStation.v1';
  // The one rule for a default station's id (the <head>, this module, the map's first view and the picker: G32 A-P3-2):
  // trimmed, 1-32 letters, digits, '_' or '-' (a NOAA id or a forecast point's pt_ id).
  var DEFAULT_ID = /^[A-Za-z0-9_-]{1,32}$/;   // localStorage {id, lat, lon, name, at}: the viewer's default station (the blue star, plan section 46)
  var WINDOW_KEY = 'allshore.forecastWin.v1';  // sessionStorage {x, y, w, h, mode, prev}
  var LIVE_WINDOW_KEY = 'allshore.liveWin.v1'; // the live-buoy window's (the same shape)
  var TIDE_WINDOW_KEY = 'allshore.tideWin.v1'; // the tide-station window's (plan section 38)
  var WIND_WINDOW_KEY = 'allshore.windWin.v1'; // the wind-station window's (plan section 39)
  // The station windows' refresh button (plan section 56): an open, expanded window whose data is this old asks again
  // once when its tab is shown again or it is expanded from its chip; the button's title after a failed refresh.
  var STATION_STALE_MS = 15 * 60000;
  var REFRESH_TITLE = 'Refresh', REFRESH_FAILED = 'Could not refresh. Try again.';
  var RANGE_KEY = 'chartRange';                // sessionStorage 'full' | '7' | '3' (unchanged from the old page)
  var POINTS_KEY = 'allshore.points.v1';       // localStorage [{id, lat, lon, name}]: the visitor's forecast points
  var POINTS_MAX = 50, POINT_NAME_MAX = 40;
  var OLD_RUN_H = 36;                          // an NWPS run or a PacIOOS SWAN table older than this: its office missed its
                                               // runs (owner, G41 K-7; plan section 64; Honolulu's own NWPS runs reach ~32 h
                                               // and PacIOOS's daily tables ~24-28 h before the next lands)
  var NWPS_STALE_H = OLD_RUN_H;                // (the older name, kept for the pins)
  var STALE_H = 13;                            // a point's run older than this: a NOAA cycle was missed (runs go live ~5.5 h after
                                               // the cycle and are replaced 6 h later, so a live run is 5.5-11.5 h old)
  function isUnit(u) { return u === 'US' || u === 'Metric'; }   // (an object lookup matched 'constructor' and the like)
  var CACHE_MAX = 16, CACHE_TTL_MS = 10 * 60 * 1000;
  var GAP_TTL_MS = 60 * 1000;                     // a forecast with wind gaps (a transient NOAA miss): kept a minute only
  var MIN_SIZE = { w: 360, h: 220 };
  var PHONE_QUERY = '(max-width: 500px), (max-height: 500px)';   // "phone mode": a bar + full screen, no drag / resize
  var API = '/api/forecast';
  var LABEL_PX = 44;                                                // room for one flat date label on the charts
  var TABLE_MODE_KEY = 'allshore.tableMode.v1';                     // sessionStorage 'detailed' | 'summary' (plan section 35)
  var COMPASS = ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW', 'N'];  // the direction axis, every 45 deg
  var SKY_FILL = { night: 'rgba(30,60,110,0.10)' };   // the plot's night bands (the table's tint); daylight runs first light to last light

  // ---- pure state helpers ----
  // The state a page starts from: the URL wins, then the viewer's default station (dflt, the blue star; station only),
  // then the viewer's saved settings (tz, unit only), then what the server rendered. tz '' means Buoy Local; an
  // explicit empty tz in the URL counts.
  // The forecast models a station's table can be on: GFS-Wave everywhere, PacIOOS SWAN at its 12 Hawaii stations, NOAA
  // NWPS at the 112 stations its offices publish (plan section 59); anything else reads as GFS (the server says GLWU
  // for a Great Lakes station whatever is asked). GFSB = "GFS (Bulletin)": NOAA's own swell split of the GFS run,
  // offered where the site's own split of the station's spectra is the GFS table (plan section 77; the server says
  // when: gfsb_on, gfsb_available).
  // ECMWF / ICON / AIFS / NWS: the weather tabs of a forecast point on land (plan section 91; GFS is the first tab
  // there too). The server judges land; the page keeps them only for a point (pt_ ids) where land weather is on.
  // RRFS (plan section 99): NOAA's hourly-updated 2.5-3 km model inside its grids, built by the server from the site's
  // own RRFS files (no Open-Meteo request from the browser, like NWS).
  var WEATHER_MODELS = ['ECMWF', 'ICON', 'AIFS', 'RRFS', 'NWS'];
  var MODELS = ['GFS', 'SWAN', 'NWPS', 'GFSB'].concat(WEATHER_MODELS);
  function modelOf(v) { var m = typeof v === 'string' ? v.trim().toUpperCase() : ''; return MODELS.indexOf(m) >= 0 ? m : 'GFS'; }
  function resolveInitialState(search, stored, server, dflt) {
    var p = new URLSearchParams(search || ''), st = stored || {}, sv = server || {};
    var unit = p.has('unit') ? p.get('unit') : (typeof st.unit === 'string' ? st.unit : sv.unit);
    var ds = dflt && typeof dflt === 'object' && typeof dflt.id === 'string' && DEFAULT_ID.test(dflt.id.trim()) ? dflt.id.trim() : '';
    var s = {
      station: (p.get('station') || '').trim() || ds || sv.station || '51201',   // a link with white space after the id (G22 A-17)
      tz: p.has('tz') ? p.get('tz') : (typeof st.tz === 'string' ? st.tz : (sv.tz || '')),
      unit: isUnit(unit) ? unit : 'US',
      model: modelOf(p.get('model') || sv.model || 'GFS'),
      view: (p.get('view') || sv.view) === 'Graph' ? 'Graph' : 'Table'
    };
    if (st.calib === true) s.calib = true;                          // the Calibration checkbox: the viewer's own choice, never in the address
    return s;
  }
  // The /api/forecast query for a state (view is client-only; the window takes the compact table).
  // calib=1 while the Calibration checkbox is on; the server calibrates only the GFS table of a station with factors.
  function queryFor(s) {
    var q = { station: s.station, tz: s.tz || '', unit: s.unit, model: s.model, compact: '1' };
    if (s.calib) q.calib = '1';
    return new URLSearchParams(q).toString();
  }
  // The address bar for a state: the station always; tz and unit whenever they differ from what a reload
  // would assume (the viewer's saved settings, else Buoy Local / US: resolveInitialState's rule, so the
  // address always reloads to the view on screen); model and view when not the default.
  function urlFor(s, saved) {
    var st = saved || {}, tz0 = typeof st.tz === 'string' ? st.tz : '', unit0 = isUnit(st.unit) ? st.unit : 'US';
    var p = new URLSearchParams({ station: s.station });
    if ((s.tz || '') !== tz0) p.set('tz', s.tz || '');
    if (s.unit !== unit0) p.set('unit', s.unit);
    if (s.model !== 'GFS') p.set('model', s.model);
    if (s.view !== 'Table') p.set('view', s.view);
    return '?' + p.toString();
  }
  // The client cache key: one forecast per station, time zone, unit, model and calibration choice.
  function keyOf(s) { return [s.station, s.tz || '', s.unit, s.model].concat(s.calib ? ['calib'] : []).join('|'); }
  // A window geometry kept inside a viewport of vw x vh below a top edge: the size shrinks to fit (never
  // below min), the position is pulled back so the whole window (and so its header) stays on screen.
  // (The table no longer caps the width, plan section 35: a wider window spreads the table's columns.)
  function clampGeometry(g, vw, vh, top, min) {
    var m = min || MIN_SIZE, t = top || 0, pad = 8;
    var w = Math.max(Math.min(m.w, vw - 2 * pad), Math.min(g.w, vw - 2 * pad));
    var h = Math.max(Math.min(m.h, vh - t - 2 * pad), Math.min(g.h, vh - t - 2 * pad));
    var x = Math.min(Math.max(g.x, pad), Math.max(pad, vw - pad - w));
    var y = Math.min(Math.max(g.y, t + pad), Math.max(t + pad, vh - pad - h));
    return { x: x, y: y, w: w, h: h };
  }
  // A resize from one edge or corner ('n', 's', 'e', 'w', 'ne', 'nw', 'se', 'sw') of the window box r by (dx, dy):
  // the opposite edges stay where they are; the moving edge stops at the minimum size and at the viewport (8 px pad,
  // below the top edge). (plan section 27)
  function resizeGeometry(r, edge, dx, dy, vw, vh, top, min) {
    var m = min || MIN_SIZE, t = top || 0, pad = 8;
    var minW = Math.min(m.w, vw - 2 * pad), minH = Math.min(m.h, vh - t - 2 * pad);
    var x = r.x, y = r.y, w = r.w, h = r.h;
    if (edge.indexOf('e') >= 0) { w = Math.max(minW, Math.min(r.w + dx, vw - pad - r.x)); }
    if (edge.indexOf('w') >= 0) {
      var right = r.x + r.w;
      x = Math.max(pad, Math.min(r.x + dx, right - minW)); w = right - x;
    }
    if (edge.indexOf('s') >= 0) { h = Math.max(minH, Math.min(r.h + dy, vh - pad - r.y)); }
    if (edge.indexOf('n') >= 0) {
      var bottom = r.y + r.h;
      y = Math.max(t + pad, Math.min(r.y + dy, bottom - minH)); h = bottom - y;
    }
    return { x: x, y: y, w: w, h: h };
  }
  function readJson(storage, key) {
    try { var o = JSON.parse(storage.getItem(key) || '{}'); return o && typeof o === 'object' && !Array.isArray(o) ? o : {}; } catch (e) { return {}; }
  }
  function writeJson(storage, key, value) {
    try { storage.setItem(key, JSON.stringify(value)); return true; } catch (e) { return false; }
  }
  // ---- forecast points (plan section 31) ----
  // The id of a point: latitude and longitude in thousandths of a degree, one spelling per point (point_forecast.py's
  // point_id, which the server checks: no leading zeros, zero is N / E, the antimeridian is 180 W). null off the map.
  function pointId(lat, lon) {
    lat = +lat; lon = +lon;
    if (!Number.isFinite(lat) || !Number.isFinite(lon)) return null;
    var latM = Math.floor(Math.abs(lat) * 1000 + 0.5);
    if (latM > 90000) return null;
    if (!(lon >= -180 && lon < 180)) lon = (((lon + 180) % 360) + 360) % 360 - 180;
    var lonM = Math.floor(Math.abs(lon) * 1000 + 0.5);
    var ns = lat < 0 && latM ? 'S' : 'N', ew = (lon < 0 && lonM) || lonM === 180000 ? 'W' : 'E';
    return 'pt_' + latM + ns + '_' + lonM + ew;
  }
  var POINT_RE = /^pt_(\d{1,5})([NS])_(\d{1,6})([EW])$/;
  function isPointId(s) { return typeof s === 'string' && s.indexOf('pt_') === 0; }
  // {lat, lon} of an id, or null for anything pointId would not have written.
  function parsePointId(s) {
    var m = POINT_RE.exec(typeof s === 'string' ? s : '');
    if (!m) return null;
    var latM = +m[1], lonM = +m[3];
    if (latM > 90000 || lonM > 180000) return null;
    var lat = latM / 1000 * (m[2] === 'S' ? -1 : 1), lon = lonM / 1000 * (m[4] === 'W' ? -1 : 1);
    return pointId(lat, lon) === s ? { lat: lat, lon: lon } : null;
  }
  function fmtPoint(lat, lon) {
    return Math.abs(lat).toFixed(3) + (lat >= 0 ? 'N' : 'S') + ' ' + Math.abs(lon).toFixed(3) + (lon >= 0 ? 'E' : 'W');
  }
  // A name as the visitor typed it, made safe to keep: no control characters (bidi controls included: a name could
  // turn the coordinates round, G22 A-14), single spaces, at most 40 characters counted as the visitor sees them: a
  // family emoji, a flag or a skin tone is one character and is never cut apart (G22 B-11, R-A12).
  function graphemes(t) {
    if (typeof Intl !== 'undefined' && typeof Intl.Segmenter === 'function') {
      try { return Array.from(new Intl.Segmenter(undefined, { granularity: 'grapheme' }).segment(t), function (g) { return g.segment; }); } catch (e) {}
    }
    return Array.from(t);
  }
  function cleanName(s) {
    if (typeof s !== 'string' && typeof s !== 'number') s = '';                     // a stored object cannot stop the page (G22 R-A13)
    var t = String(s).replace(/[\u0000-\u001f\u007f-\u009f\u2028\u2029\u200e\u200f\u202a-\u202e\u2066-\u2069]/g, ' ').replace(/\s+/g, ' ').trim();
    var g = graphemes(t);
    if (g.length <= POINT_NAME_MAX) return t;
    return g.slice(0, POINT_NAME_MAX).join('').replace(/[\u200d\ufe0f]+$/, '').trim();   // without a Segmenter: no dangling joiner
  }
  // The text a point goes by: its coordinates always (owner: "the location should show the gps coordinates"), its
  // name in front when it has one ("Pipeline — 21.667N 158.054W", like "51201 — Waimea Bay, HI"). The name is
  // isolated (U+2068 ... U+2069): a right-to-left name cannot pull the coordinates into it (G22 B-10).
  function pointLabel(p) { var c = fmtPoint(p.lat, p.lon); return p.name ? '\u2068' + p.name + '\u2069 — ' + c : c; }
  // A label into an element. A point's coordinates are never what gets cut when room runs out (G22 B-4): they go
  // in a span that does not shrink, the name in front of them in one that does (CSS .lbl-split).
  var LABEL_TAIL = /^([\s\S]*) — (\d{1,2}\.\d{3}[NS] \d{1,3}\.\d{3}[EW])$/, COORDS_ONLY = /^\d{1,2}\.\d{3}[NS] \d{1,3}\.\d{3}[EW]$/;
  function writeLabel(el, label) {
    if (!el) return;
    label = String(label == null ? '' : label);
    if (el.firstChild && typeof el.removeChild === 'function') while (el.firstChild) el.removeChild(el.firstChild);
    var doc = el.ownerDocument, m = LABEL_TAIL.exec(label), only = COORDS_ONLY.test(label);
    if (!doc || typeof doc.createElement !== 'function') { el.textContent = label; return; }
    if (el.classList) el.classList.toggle('lbl-split', !!(m || only));
    if (!m && !only) { el.appendChild(doc.createTextNode(label)); return; }
    if (m) {
      var name = doc.createElement('span'); name.className = 'lbl-name'; name.setAttribute('dir', 'auto');
      name.textContent = m[1].replace(/^\u2068|\u2069$/g, ''); el.appendChild(name);
    }
    var tail = doc.createElement('span'); tail.className = 'lbl-coord'; tail.textContent = m ? '\u00a0— ' + m[2] : label; el.appendChild(tail);
  }
  // A time zone as a visitor reads it: the nautical "Etc/GMT+11" means UTC-11 (its sign is POSIX's, backwards;
  // G22 B-2), so it is shown as "UTC−11".
  function zoneLabel(name) {
    var z = String(name == null ? '' : name), m = /^Etc\/GMT([+-])(\d{1,2})$/.exec(z);
    if (m) return +m[2] ? 'UTC' + (m[1] === '+' ? '\u2212' : '+') + (+m[2]) : 'UTC';
    return /^Etc\/(GMT|UTC|UCT|Universal|Zulu|Greenwich)(0|[+-]0)?$/.test(z) ? 'UTC' : z;
  }
  // The visitor's points, in this browser only (accounts may come later: the record is versioned and self-contained).
  // Read back strictly: an entry whose id is not a point id is dropped; the coordinates come from the id.
  function readPoints(storage) {
    var raw;
    try { raw = JSON.parse(storage.getItem(POINTS_KEY) || '[]'); } catch (e) { return []; }
    if (!Array.isArray(raw)) return [];
    var seen = {}, out = [];
    raw.forEach(function (r) {
      var c = r && typeof r === 'object' ? parsePointId(r.id) : null;
      if (!c || seen[r.id]) return;
      seen[r.id] = true;
      out.push({ id: r.id, lat: c.lat, lon: c.lon, name: typeof r.name === 'string' ? cleanName(r.name) : '' });
    });
    return out.slice(0, POINTS_MAX);
  }
  function createPointStore(storage) {
    function write(list) { try { storage.setItem(POINTS_KEY, JSON.stringify(list)); return true; } catch (e) { return false; } }
    function list() { return readPoints(storage); }
    function get(id) { var l = list(); for (var i = 0; i < l.length; i++) if (l[i].id === id) return l[i]; return null; }
    return {
      list: list, get: get,
      has: function (id) { return !!get(id); },
      // 'added' (newest first), 'exists', 'full' (POINTS_MAX), 'invalid', or 'unsaved' (the storage refused it)
      add: function (id, name) {
        var c = parsePointId(id); if (!c) return 'invalid';
        var l = list();
        if (l.some(function (p) { return p.id === id; })) return 'exists';
        if (l.length >= POINTS_MAX) return 'full';
        l.unshift({ id: id, lat: c.lat, lon: c.lon, name: cleanName(name) });
        return write(l) ? 'added' : 'unsaved';
      },
      remove: function (id) { var l = list(), n = l.length; l = l.filter(function (p) { return p.id !== id; }); return l.length !== n && write(l); },
      rename: function (id, name) {
        var l = list(), hit = false;
        l.forEach(function (p) { if (p.id === id) { p.name = cleanName(name); hit = true; } });
        return hit && write(l);
      },
      label: function (id) { var p = get(id) || parsePointId(id); return p ? pointLabel(p) : null; }
    };
  }

  // "GFS · run 20260926 12 UTC" / "SWAN · updated 20260925 23 UTC" / "GLWU · run 20261021 19 UTC" (a Great Lakes station,
  // plan section 50: the server's cycle reads "NOAA GLWU 20261021 19 UTC") / "NWPS · run 20261028 06 UTC (NWS HFO)" (plan
  // section 59: "NOAA NWPS 20261028 06 UTC (NWS HFO)") for the window's header.
  function shortCycle(model, header) {
    var c = header && header.cycle ? String(header.cycle) : '';
    if (!c) return model || '';
    if (/^Weather\b/.test(c)) return c;                                    // a land point's weather table (plan section 91)
    if (model === 'SWAN') { var m = /updated\s+(.*)$/i.exec(c); return 'SWAN · updated ' + (m ? m[1] : c); }
    if (model === 'GLWU') return 'GLWU · run ' + c.replace(/^NOAA GLWU\s+/, '');
    if (model === 'NWPS') return 'NWPS · run ' + c.replace(/^NOAA NWPS\s+/, '');
    if (model === 'GFSB') return 'GFS (Bulletin) · run ' + c;              // NOAA's own swell split (plan section 77)
    return (model || 'GFS') + ' · run ' + c;
  }
  // The graph's label strings -> Date (the old page's rule: "8/30/25 6:00 AM", else the browser's parser).
  var MONTHS = { january: 0, february: 1, march: 2, april: 3, may: 4, june: 5, july: 6, august: 7, september: 8, october: 9, november: 10, december: 11 };
  function hm(h, mi, ap) { h = +h; if (ap === 'pm' && h < 12) h += 12; if (ap === 'am' && h === 12) h = 0; return [h, +mi]; }
  function parseLabel(lbl) {
    var s = lbl || '', m = /^(\d{1,2})\/(\d{1,2})\/(\d{2,4})\s+(\d{1,2}):(\d{2})\s*([APap][Mm])$/.exec(s), t;
    if (m) { t = hm(m[4], m[5], m[6].toLowerCase()); return new Date(m[3].length === 2 ? 2000 + +m[3] : +m[3], +m[1] - 1, +m[2], t[0], t[1], 0); }
    // the server's own form, "Saturday, September 26, 2026 2:00 PM" (the browser's Date parser is not trusted with it)
    m = /^[A-Za-z]+,\s+([A-Za-z]+)\s+(\d{1,2}),\s+(\d{4})\s+(\d{1,2}):(\d{2})\s*([APap][Mm])$/.exec(s);
    if (m && MONTHS.hasOwnProperty(m[1].toLowerCase())) { t = hm(m[4], m[5], m[6].toLowerCase()); return new Date(+m[3], MONTHS[m[1].toLowerCase()], +m[2], t[0], t[1], 0); }
    var d = new Date(s);
    return isNaN(d) ? new Date() : d;
  }
  // The x window for a range of days from the START of the series. With the rows' times (parsed labels), the last
  // row less than `days` x 24 h after the first: a forecast point's rows are hourly to +120 h, then 3-hourly (plan
  // section 31). Without them, one row an hour (the old page's rule).
  function rangeWindow(n, days, times) {
    var end = n - 1;
    if (Number.isFinite(days) && days > 0) {
      var t0 = times && times.length === n && times[0] ? +times[0] : NaN;
      if (Number.isFinite(t0)) {
        var lim = t0 + days * 24 * 3600 * 1000;
        end = 0;
        for (var i = 1; i < n; i++) { if (+times[i] < lim) end = i; else break; }
      } else end = Math.min(n - 1, Math.round(days * 24) - 1);
    }
    return { min: 0, max: Math.max(0, end) };
  }

  // ---- the loader ----
  // deps: fetch(url, {signal}) -> Response-like {ok, status, json()}; now(); replaceState(url);
  //       swanStations (array); ui.apply(d, state), ui.busy(bool), ui.error(message | null, retry | null);
  //       wait(ms) -> Promise (optional; setTimeout).
  // A "busy" answer (the server's build slots are taken: forecast points share them with the tide and wind windows) is
  // asked again quietly BUSY_TRIES times, BUSY_WAIT_MS apart, before it is shown with Retry (G28 re-check R1-N1).
  var BUSY_TRIES = 5, BUSY_WAIT_MS = 4000;
  // Land weather from the visitor's browser (plan section 91c): Open-Meteo's free limit is per IP and the site server's
  // address is shared, so the browser asks Open-Meteo itself (the URL comes from /api/forecast as om_url) and POSTs the
  // answer to WEATHER_API, where the server checks it and builds the table. The answer is held for the tab (OM_HELD_MAX
  // points, OM_HELD_MS) while the models' runs (om_key) stay the same: model tabs, units, zones and Retry reuse it.
  var WEATHER_API = '/api/forecast/weather', OM_HOST = 'https://api.open-meteo.com/';
  var OM_BODY_MAX = 1200000, OM_TIMEOUT_MS = 20000, OM_HELD_MAX = 8, OM_HELD_MS = 30 * 60 * 1000;
  var OM_BUSY = 'Weather is busy right now; try again in a moment', OM_DOWN = 'Weather temporarily unavailable';
  // Open-Meteo sometimes fails to load for a point (owner, 2026-11-17): a network error, a 5xx or the deadline is asked
  // once more after OM_RETRY_MS (never a 429: the visitor's own limit); a failure that stands is reported, its reason
  // only, to OM_FAIL_API (counted in /healthz: plan section 99).
  var OM_RETRY_MS = 2000, OM_FAIL_API = '/api/weather-fail';
  var POST_AGAIN = [502, 503, 504, 520, 521, 522, 523, 524];          // the POST asked once more on these (G60 B-2)
  // ... after a short pause (a restarting gateway answers 503 for a few seconds): the answer's Retry-After when it
  // gives one, between POST_PAUSE_MS and POST_PAUSE_MAX_MS (G60 re-check F-4)
  var POST_PAUSE_MS = 800, POST_PAUSE_MAX_MS = 3000;
  function postPause(r) {
    var h = r && r.headers && typeof r.headers.get === 'function' ? r.headers.get('Retry-After') : null;
    var s = h === null || h === undefined || String(h).trim() === '' ? NaN : Number(h);
    var ms = isFinite(s) && s > 0 ? s * 1000 : POST_PAUSE_MS;
    return Math.min(POST_PAUSE_MAX_MS, Math.max(POST_PAUSE_MS, ms));
  }
  function needsOm(d) {
    return !!d && typeof d === 'object' && typeof d.om_url === 'string' && !d.table_html && !d.error;
  }
  function ttlOf(d) { return d && (d.wind_complete === false || d.split_note) ? GAP_TTL_MS : CACHE_TTL_MS; }
  // The open GFS table follows the new run by itself (section 77d, owner 2026-11-02): a GFS answer with a split note
  // (the prior run's table while the new run's analysis runs, or NOAA's split meanwhile) is asked for again quietly,
  // every RECHECK_SOON_MS while the note says the run is due, every RECHECK_LATE_MS while it is late.
  // A re-ask that fails (busy, an HTTP error, no answer, an error answer) waits twice as long each time, up to
  // RECHECK_MAX_MS; an answer gets the interval back. An answer that is itself an error (no table) never waits: it
  // has no run to wait for (77d review P2-1: each such re-ask cost the server a NOAA fetch).
  var RECHECK_SOON_MS = 60 * 1000, RECHECK_LATE_MS = 5 * 60 * 1000, RECHECK_MAX_MS = 10 * 60 * 1000;
  // A calibrated table that follows the live buoys (calib_live: its note, '' while no buoy can be used) is asked for again
  // every LIVE_MS, as often as the server reads the buoys (without a note every RECHECK_MAX_MS: the server may have just
  // started).
  var LIVE_MS = 30 * 60 * 1000;
  function recheckMs(d) {
    var split = splitMs(d), live = d && d.calib_on === true && typeof d.calib_live === 'string' && d.table_html ? (d.calib_live ? LIVE_MS : RECHECK_MAX_MS) : 0;
    return split || live;
  }
  function splitMs(d) {
    if (!d || d.model !== 'GFS' || typeof d.split_note !== 'string' || !d.split_note || (d.error && !d.table_html)) return 0;
    return /in progress|arrives shortly/.test(d.split_note) ? RECHECK_SOON_MS : RECHECK_LATE_MS;
  }
  function recheckAfter(d, fails) {
    var ms = recheckMs(d);
    return ms ? Math.min(Math.max(RECHECK_MAX_MS, ms), ms * Math.pow(2, Math.min(fails || 0, 10))) : 0;
  }
  function sameAnswer(a, b) {                       // the same run and the same split: nothing on screen would change
    var ca = a && a.graph_header ? a.graph_header.cycle : null, cb = b && b.graph_header ? b.graph_header.cycle : null;
    return ca === cb && (a.split || '') === (b.split || '') && (a.split_note || '') === (b.split_note || '') && (a.calib_live || '') === (b.calib_live || '') &&
      (a.calib_on === true) === (b.calib_on === true) && (a.calib_available === true) === (b.calib_available === true);
  }   // a gap, or a split note: the prior run's table while the new run's analysis runs, or NOAA's split meanwhile (§77, §77c)
  function createLoader(deps, state) {
    var cache = new Map(), seq = 0, ctrl = null;
    var wait = deps.wait || function (ms) { return new Promise(function (res) { setTimeout(res, ms); }); };
    function trim() { while (cache.size > CACHE_MAX) { var k = cache.keys().next().value; cache.delete(k); } }
    function normalise(s) {                                                    // never a SWAN / NWPS request off their stations
      s.model = modelOf(s.model);
      if (s.model === 'SWAN' && deps.swanStations && deps.swanStations.indexOf(s.station) < 0) s.model = 'GFS';
      if (s.model === 'NWPS' && deps.nwpsStations && deps.nwpsStations.indexOf(s.station) < 0) s.model = 'GFS';
      if (s.model === 'GFSB' && !(deps.gfsbOn && !isPointId(s.station))) s.model = 'GFS';   // NOAA's split only where ours is the default (§77; the server answers GFS for a lake station)
      if (WEATHER_MODELS.indexOf(s.model) >= 0 && !(deps.landWeather && isPointId(s.station))) s.model = 'GFS';   // weather tabs: land points only (§91; a point at sea answers its swell table, GFS)
      return s;
    }
    function sync() { if (deps.replaceState) deps.replaceState(urlFor(state, deps.saved ? deps.saved() : null)); }
    // The page's NWPS and SWAN lists follow the answers: an office (or PacIOOS) back from a 72-h silence offers its model
    // again while the tab is open, and one past it stops (the lists were the page load's: G41 fix2check F2C-1; plan
    // section 64). The bar reads the same arrays.
    function followList(list, sid, offered) {
      if (!list || typeof offered !== 'boolean') return;
      var i = list.indexOf(sid);
      if (offered && i < 0) list.push(sid);
      else if (!offered && i >= 0) list.splice(i, 1);
    }
    function follow(d) {
      if (!d) return;
      var sid = typeof d.station === 'string' && d.station ? d.station : state.station;
      followList(deps.nwpsStations, sid, d.nwps_available);
      followList(deps.swanStations, sid, d.swan_available);
    }
    // The quiet re-ask (section 77d). It belongs to the answer on screen: any load (from the cache too) moves seq on and
    // cancels it; a newer answer replaces it. No spinner, no error box: a failure, a busy server or an error answer just
    // asks again later. While the tab is hidden it waits, and is asked the moment the tab is shown (wake).
    var watch = null;
    function unwatch() {
      if (!watch) return;
      if (watch.timer !== null && deps.clearTimer) deps.clearTimer(watch.timer);
      if (watch.ctrl) watch.ctrl.abort();
      watch = null;
    }
    function arm(d, key, fails) {
      unwatch();
      var ms = recheckAfter(d, fails);
      if (!ms || !deps.setTimer) return;
      var w = watch = { key: key, q: queryFor(state), my: seq, shown: d, fails: fails || 0, timer: null, ctrl: null, waiting: false };
      w.timer = deps.setTimer(function () { w.timer = null; fire(w); }, ms);
    }
    function fire(w) {
      if (watch !== w || w.my !== seq) return;
      if (deps.hidden && deps.hidden()) { w.waiting = true; return; }
      w.waiting = false;
      var c = w.ctrl = new AbortController();
      deps.fetch(API + '?' + w.q, { signal: c.signal }).then(function (r) {
        if (!r.ok) throw new Error('HTTP ' + r.status);
        return r.json();
      }).then(function (d) {
        if (watch !== w || w.my !== seq) return;
        w.ctrl = null;
        if (!d || typeof d !== 'object' || d.busy || (d.error && !d.table_html)) { arm(w.shown, w.key, w.fails + 1); return; }
        cache.set(w.key, { d: d, ts: deps.now(), ttl: ttlOf(d) }); trim();
        if (sameAnswer(d, w.shown)) { arm(d, w.key); return; }                 // not yet: the screen stays as it is
        apply(d, true);                                                        // the new run (or our split) in place
      }, function (err) {
        if (watch !== w || w.my !== seq || (err && err.name === 'AbortError')) return;
        w.ctrl = null;
        arm(w.shown, w.key, w.fails + 1);
      });
    }
    function wake() { var w = watch; if (w && w.waiting) fire(w); }
    // ---- land weather: the browser asks Open-Meteo, the server builds the table (section 91c) ----
    var omHeld = new Map();                           // om_url -> { key: om_key, text, ts }
    var setT = deps.setTimer || function (f, ms) { return setTimeout(f, ms); };
    var clearT = deps.clearTimer || function (t) { clearTimeout(t); };
    function omFail(busy, reason, again) {
      var e = new Error(busy ? 'busy' : 'down'); e.omBusy = !!busy; e.omFail = true;
      e.omReason = reason || 'network'; e.omAgain = !!again; return e;
    }
    function omReport(reason) {
      try {
        var p = deps.fetch(OM_FAIL_API + '?reason=' + encodeURIComponent(reason), { method: 'POST', keepalive: true });
        if (p && typeof p.catch === 'function') p.catch(function () {});
      } catch (e) { /* a report never matters to the page */ }
    }
    function omText(d, signal) {
      var h = omHeld.get(d.om_url), now = deps.now();
      if (h && h.key === d.om_key && now - h.ts < OM_HELD_MS) return Promise.resolve(h.text);
      if (d.om_url.indexOf(OM_HOST) !== 0) return Promise.reject(omFail(false));   // never another host
      return omOnce(d, signal).catch(function (err) {
        if (!err || !err.omFail || !err.omAgain || (signal && signal.aborted)) throw err;
        return wait(OM_RETRY_MS).then(function () {
          if (signal && signal.aborted) { var a = new Error('aborted'); a.name = 'AbortError'; throw a; }
          return omOnce(d, signal);
        });
      }).catch(function (err) {
        // a load that was superseded meanwhile reports nothing (G66 P3-4)
        if (err && err.omFail && !err.omBusy && !(signal && signal.aborted)) omReport(err.omReason);
        throw err;
      });
    }
    function omOnce(d, signal) {
      var c = new AbortController(), timedOut = false;
      var timer = setT(function () { timedOut = true; c.abort(); }, OM_TIMEOUT_MS);
      function off() { c.abort(); }
      if (signal) { if (signal.aborted) c.abort(); else signal.addEventListener('abort', off); }
      function done() { clearT(timer); if (signal) signal.removeEventListener('abort', off); }
      return deps.fetch(d.om_url, { signal: c.signal, credentials: 'omit' }).then(function (r) {
        if (r.status === 429) throw omFail(true);                             // the visitor's own Open-Meteo limit
        if (!r.ok) throw omFail(false, 'http-' + r.status, r.status >= 500);
        var len = Number(r.headers && r.headers.get ? r.headers.get('content-length') : NaN);
        if (len > OM_BODY_MAX) throw omFail(false, 'size');
        return r.text();
      }).then(function (text) {
        done();
        if (typeof text !== 'string' || !text || text.length > OM_BODY_MAX) throw omFail(false, text ? 'size' : 'empty');
        omHeld.delete(d.om_url);
        omHeld.set(d.om_url, { key: d.om_key, text: text, ts: deps.now() });
        while (omHeld.size > OM_HELD_MAX) omHeld.delete(omHeld.keys().next().value);
        return text;
      }, function (err) {
        done();
        if (err && err.omFail) throw err;
        if (err && err.name === 'AbortError' && !timedOut) throw err;          // the load was superseded
        throw omFail(false, timedOut ? 'timeout' : 'network', true);           // no answer, or too slow: once more
      });
    }
    // d: the /api/forecast answer; q: its query. -> the weather answer, or d with the error to show (Retry).
    // the POST asks for the model the server answered with: a tab it could not serve (NWS without a grid here, or a
    // tab kept from another point) came back as GFS with its Open-Meteo request (G60 A-1)
    function postQuery(q, model) {
      if (typeof model !== 'string' || !model) return q;
      var p = new URLSearchParams(q);
      if ((p.get('model') || 'GFS') === model) return q;
      p.set('model', model); return p.toString();
    }
    function fillWeather(d, q, signal) {
      if (!needsOm(d)) return Promise.resolve(d);
      return omText(d, signal).then(function (text) {
        var url = WEATHER_API + '?' + postQuery(q, d.model);
        function aborted() { var e = new Error('aborted'); e.name = 'AbortError'; return e; }
        function later(ms) {
          return wait(ms).then(function () { if (signal && signal.aborted) throw aborted(); return send(false); });
        }
        function send(again) {
          return deps.fetch(url, { method: 'POST', body: text, signal: signal, headers: { 'Content-Type': 'text/plain' } })
            .then(function (r) {
              // a gateway's passing error (Render / Cloudflare) is asked once more, quietly, with the held text (G60 B-2)
              if (again && POST_AGAIN.indexOf(r.status) >= 0) return later(postPause(r));
              if (!r.ok && r.status !== 400 && r.status !== 413) throw omFail(false);
              return r.json();
            }, function (e) {
              if (again && !(signal && signal.aborted) && !(e && e.name === 'AbortError')) return later(POST_PAUSE_MS);
              throw e;
            });
        }
        return send(true).then(function (w) {
          if (!w || typeof w !== 'object') throw omFail(false);
          if (w.error && !w.table_html && !w.busy) omHeld.delete(d.om_url);    // refused: never offered again (busy: kept)
          return w;
        });
      }).catch(function (err) {
        if (err && err.name === 'AbortError' && !err.omFail) throw err;
        var out = Object.assign({}, d, { error: err && err.omBusy ? OM_BUSY : OM_DOWN });
        delete out.om_url;
        return out;
      });
    }
    function apply(d, quiet) {
      follow(d);
      if (d && typeof d.model === 'string') state.model = modelOf(d.model);   // the server's echo is authoritative
      sync();
      deps.ui.apply(d, state, function () { return load({}); }, !!quiet);
      arm(d, keyOf(state));
    }
    // An answer is kept under the key it was asked by and, when the server answered another model (an NWS tab with
    // no grid here comes back as GFS), under that model's key too, so pressing that tab needs no new request
    // (G60 re-check F-2).
    function keep(key, d, s) {
      if (d.error && !d.table_html) return;                                    // a failed build is not kept (the server does not keep it either)
      var e = { d: d, ts: deps.now(), ttl: ttlOf(d) };
      cache.set(key, e);
      if (s && typeof d.model === 'string') {
        var k2 = keyOf(Object.assign({}, s, { model: modelOf(d.model) }));
        if (k2 !== key) cache.set(k2, e);
      }
      trim();
    }
    function load(next) {
      unwatch();
      Object.assign(state, next || {});
      normalise(state);
      sync();
      var key = keyOf(state), hit = cache.get(key), now = deps.now();
      if (hit && now - hit.ts < (hit.ttl || CACHE_TTL_MS)) { if (ctrl) { ctrl.abort(); ctrl = null; } seq++; deps.ui.busy(false); deps.ui.error(null, null); apply(hit.d); return Promise.resolve(hit.d); }
      var my = ++seq;
      if (ctrl) ctrl.abort();
      var c = ctrl = new AbortController();
      deps.ui.busy(true); deps.ui.error(null, null);
      var q = queryFor(state), early = deps.takeEarly ? deps.takeEarly(q) : null;   // the page's <head> may have started this very request
      var tries = 0;
      function ask(first) {
        return (first && early ? early : deps.fetch(API + '?' + q, { signal: c.signal })).then(function (r) {
          if (!r.ok) throw new Error('HTTP ' + r.status);
          return r.json();
        }).then(function (d) {
          return my === seq ? fillWeather(d, q, c.signal) : null;              // a land point: Open-Meteo, then the table
        }).then(function (d) {
          if (my !== seq) return null;
          if (d && typeof d === 'object' && d.busy && tries < BUSY_TRIES) {    // quietly again (the spinner stays)
            tries += 1;
            return wait(BUSY_WAIT_MS).then(function () { return my === seq ? ask(false) : null; });
          }
          return d;
        });
      }
      return ask(true).then(function (d) {
        if (my !== seq) return null;                                           // superseded: no DOM writes
        if (!d || typeof d !== 'object') throw new Error('bad forecast');
        keep(key, d, state);
        deps.ui.busy(false);
        apply(d);
        return d;
      }, function (err) {
        if (my !== seq || (err && err.name === 'AbortError')) return null;
        deps.ui.busy(false);
        if (deps.ui.clear) deps.ui.clear();                                    // never the last station's table under this title (G22 B-7)
        deps.ui.error('Could not load the forecast.', function () { return load({}); });
        return null;
      });
    }
    // A forecast fetched and kept for a station WITHOUT showing it (the map tool asks first, opens after: G22).
    // -> the payload, or a rejection for a network failure. A refusal is returned, not kept.
    function prefetch(next) {
      var s = normalise(Object.assign({}, state, next || {})), key = keyOf(s), hit = cache.get(key), now = deps.now();
      if (hit && now - hit.ts < (hit.ttl || CACHE_TTL_MS)) return Promise.resolve(hit.d);
      var tries = 0;
      var q = queryFor(s);
      function ask() {
        return deps.fetch(API + '?' + q, {}).then(function (r) {
          if (!r.ok) throw new Error('HTTP ' + r.status);
          return r.json();
        }).then(function (d) {
          return fillWeather(d, q);                                            // a land click: Open-Meteo, then the table
        }).then(function (d) {
          if (d && typeof d === 'object' && d.busy && tries < BUSY_TRIES) { tries += 1; return wait(BUSY_WAIT_MS).then(ask); }
          return d;
        });
      }
      return ask().then(function (d) {
        if (!d || typeof d !== 'object') throw new Error('bad forecast');
        keep(key, d, s);
        return d;
      });
    }
    // A forecast the page already rendered (render=full): cached and shown, no fetch.
    function seed(d) { if (!(d.error && !d.table_html)) { cache.set(keyOf(state), { d: d, ts: deps.now(), ttl: ttlOf(d) }); trim(); } apply(d); }
    function started() { return seq > 0; }                                     // has any load been asked for (also from the cache)?
    return { load: load, seed: seed, prefetch: prefetch, state: state, cache: cache, sync: sync, started: started, wake: wake };
  }

  // ---- the graphs ----
  // deps: host (#graphs), boxes (3 elements holding the canvases), canvases (3), rangeBar (element with
  // [data-days] buttons) or null, loadChartJs() -> Promise, getChart() -> the Chart constructor,
  // storage (sessionStorage-like), bodyHeight() -> px, visible() -> bool.
  var COLORS = { s1: '#C00000', s2: '#ED7D31', s3: '#FFC000', s4: '#00B050', s5: '#00B0F0', s6: '#92D050', combined: '#7030A0' };
  function finiteVals(arr) { return (arr || []).filter(function (v) { return v !== null && v !== undefined && Number.isFinite(v); }); }
  function maxAcross(arrays) { return arrays.reduce(function (m, a) { return Math.max.apply(null, [m].concat(finiteVals(a), [-Infinity])); }, -Infinity); }
  function minAcross(arrays) { return arrays.reduce(function (m, a) { return Math.min.apply(null, [m].concat(finiteVals(a), [Infinity])); }, Infinity); }
  function padMax(v, p) { return Number.isFinite(v) ? v * (1 + (p || 0.1)) : v; }
  function niceCeil(v, step) { return Math.ceil(v / step) * step; }
  function heightStep(m) { if (m <= 1) return 0.1; if (m <= 2) return 0.2; if (m <= 4) return 0.5; if (m <= 8) return 1; return 2; }
  function periodStep(m) { if (m <= 8) return 1; if (m <= 16) return 2; return 5; }
  // the period axis starts one step under the shortest period (never below 0): 8-16 s swells fill the plot
  function periodFloor(min, step) { return Number.isFinite(min) ? Math.max(0, Math.floor((min - step) / step) * step) : 0; }
  // the swell series worth drawing: graph_data.swells from the server (plan section 26), else all six
  var ALL_SWELLS = ['s1', 's2', 's3', 's4', 's5', 's6'];
  function swellKeys(gd) {
    var s = gd && Array.isArray(gd.swells) ? gd.swells.filter(function (k) { return ALL_SWELLS.indexOf(k) >= 0; }) : null;
    return s && s.length ? s : ALL_SWELLS.slice();
  }
  var BOX_MIN = 300;                                        // px per chart (was 180-360: the plots were 60-80 px tall)
  // The rows that start a day: each row whose date differs from the row before (the first row only when it is
  // midnight: a day the series starts in the middle of gets no label). Hourly rows: the midnights. 3-hourly rows
  // (a forecast point after +120 h, plan section 31): whatever hour comes first that day.
  function dayStarts(parsed) {
    var out = [];
    for (var i = 0; i < parsed.length; i++) {
      var d = parsed[i], p = parsed[i - 1];
      if (!d || isNaN(d)) continue;
      if (i === 0 ? d.getHours() === 0 : (!p || isNaN(p) || d.getDate() !== p.getDate() || d.getMonth() !== p.getMonth() || d.getFullYear() !== p.getFullYear())) out.push(i);
    }
    return out;
  }
  // The rows that start an afternoon: the first row of a day at or after noon (the noon rows when hourly).
  function noonStarts(parsed) {
    var out = [];
    for (var i = 0; i < parsed.length; i++) {
      var d = parsed[i], p = parsed[i - 1];
      if (!d || isNaN(d) || d.getHours() < 12) continue;
      if (i === 0 ? d.getHours() === 12 : (!p || isNaN(p) || p.getHours() < 12 || p.getDate() !== d.getDate())) out.push(i);
    }
    return out;
  }
  // A flat date label at every n-th day start in view, n chosen so labels are at least LABEL_PX apart on this scale.
  function dateTick(scale, parsed, mids, i) {
    var d = parsed[i]; if (!d || isNaN(d) || mids.indexOf(i) < 0) return '';
    var lo = scale && Number.isFinite(scale.min) ? scale.min : 0, hi = scale && Number.isFinite(scale.max) ? scale.max : parsed.length - 1;
    var inView = mids.filter(function (k) { return k >= lo && k <= hi; }), w = scale && scale.width > 0 ? scale.width : 1000;
    var every = Math.max(1, Math.ceil(inView.length * LABEL_PX / w)), ord = inView.indexOf(i);
    return ord >= 0 && ord % every === 0 ? formatMD(d) : '';
  }
  function formatMD(d) { return !isNaN(d) ? (d.getMonth() + 1) + '/' + d.getDate() : ''; }
  function formatMDHour(d) {
    var M = d.getMonth() + 1, D = d.getDate(), h = d.getHours();
    return h === 0 ? M + '/' + D + ' 12am' : h === 12 ? M + '/' + D + ' 12pm' : '';
  }
  // A forecast point's graphs have one slot an hour and rows every 3 hours after +120 h: the slots between rows are
  // empty in every series. Chart.js's 'index' / 'nearest' modes look only at the two slots either side of the pointer
  // and skip empty ones, so the tooltip and the sync went blank over a third of the later days (G22 R-A4). This mode
  // takes the nearest slot that holds a row (any series with a value).
  var ROW_MODE = 'allshoreRow';
  function hasRow(datasets, j) {
    for (var d = 0; d < datasets.length; d++) { var v = datasets[d].data ? datasets[d].data[j] : null; if (v !== null && v !== undefined && Number.isFinite(+v)) return true; }
    return false;
  }
  // the slot of the row nearest to a slot value (fractional); -1 when none lies within `reach` slots
  function rowAt(datasets, n, value, reach) {
    if (!Number.isFinite(value)) return -1;
    var best = -1, bestD = Infinity, lo = Math.max(0, Math.floor(value) - reach), hi = Math.min(n - 1, Math.ceil(value) + reach);
    for (var j = lo; j <= hi; j++) { var dd = Math.abs(j - value); if (dd < bestD && hasRow(datasets, j)) { best = j; bestD = dd; } }
    return best;
  }
  var WEATHER_SERIES = ['temp', 'dew', 'precip', 'p24', 'wind', 'gust'];
  function slotted(gd) {                                                       // some slot holds no row in any series
    var n = gd && gd.labels ? gd.labels.length : 0, sets;
    if (gd && gd.kind === 'weather') sets = WEATHER_SERIES.map(function (k) { return { data: gd[k] || [] }; });   // a land point's weather (§91)
    else sets = ALL_SWELLS.concat(['combined']).map(function (k) { return { data: (gd.height || {})[k] || [] }; });
    for (var j = 0; j < n; j++) if (!hasRow(sets, j)) return true;
    return false;
  }
  function rowMode(chart, e) {
    var xs = chart.scales && chart.scales.x, area = chart.chartArea, labels = chart.data && chart.data.labels;
    if (!xs || !labels) return [];
    var x = e && typeof e.x === 'number' && ('native' in e || !('clientX' in e)) ? e.x : null;
    if (x === null && e && chart.canvas && chart.canvas.getBoundingClientRect) {
      var r = chart.canvas.getBoundingClientRect(), p = e.touches && e.touches[0] ? e.touches[0] : e;
      x = p.clientX - r.left;
    }
    if (x === null || !Number.isFinite(x) || (area && (x < area.left || x > area.right))) return [];
    var shown = chart.data.datasets.filter(function (ds, di) { return chart.isDatasetVisible(di); });   // a row is a slot with a SHOWN value (G22 R2-7)
    var j = rowAt(shown, labels.length, xs.getValueForPixel(x), 3);
    if (j < 0) return [];
    var out = [];
    chart.data.datasets.forEach(function (ds, di) {
      var v = ds.data ? ds.data[j] : null, meta = chart.getDatasetMeta(di);
      if (v === null || v === undefined || !chart.isDatasetVisible(di) || !meta || !meta.data[j]) return;
      out.push({ element: meta.data[j], datasetIndex: di, index: j });
    });
    return out;
  }
  function registerRowMode(Chart) {
    var modes = Chart && Chart.Interaction && Chart.Interaction.modes;
    if (!modes) return false;
    if (!modes[ROW_MODE]) modes[ROW_MODE] = rowMode;
    return true;
  }
  function readRange(storage) { try { var v = storage.getItem(RANGE_KEY); return v === '7' || v === '3' ? v : 'full'; } catch (e) { return 'full'; } }
  function readTableMode(storage) { try { return storage.getItem(TABLE_MODE_KEY) === 'summary' ? 'summary' : 'detailed'; } catch (e) { return 'detailed'; } }

  // ---- the sky on the charts (plan section 35) ----
  // The server's graph_data.sky: 'day' (first light to last light) or 'night' per slot (computed from the real sun
  // at the station), when it is there for every slot; a 'twilight' slot of an older payload counts as day (owner:
  // between first and last light it looks like daylight). Older or sky-less payloads fall back to the fixed
  // 6 PM - 6 AM rule on the labels' own hours.
  function hasSky(gd, n) { return !!(gd && Array.isArray(gd.sky) && gd.sky.length === n); }
  function skyOf(gd, parsed) {
    var n = parsed.length;
    if (hasSky(gd, n)) return gd.sky.map(function (s) { return s === 'night' ? s : (s === 'twilight' || s === 'day') ? 'day' : null; });
    return parsed.map(function (d) { var h = d ? d.getHours() : NaN; return !Number.isFinite(h) ? null : (h >= 18 || h < 6) ? 'night' : 'day'; });
  }
  // Runs of night slots inside [minIdx, maxIdx): [{from, to, kind}], slot i spanning [i, i+1).
  function skyBands(kinds, minIdx, maxIdx) {
    var out = [], cur = null;
    for (var i = minIdx; i < maxIdx; i++) {
      var k = kinds[i] === 'night' ? 'night' : null;
      if (cur && cur.kind === k) { cur.to = i + 1; continue; }
      if (cur) out.push(cur);
      cur = k ? { from: i, to: i + 1, kind: k } : null;
    }
    if (cur) out.push(cur);
    return out;
  }
  function viewRange(chart, n) {
    var x = chart.scales && chart.scales.x;
    var lo = Math.max(0, Math.floor(x && x.min != null ? x.min : 0)), hi = Math.min(n - 1, Math.ceil(x && x.max != null ? x.max : n - 1));
    return [lo, hi];
  }
  // the plot's night bands (drawn first: the grid lines paint over them)
  function makeNightShade(parsed, kinds) {
    return { id: 'nightShade', beforeDraw: function (chart) {
      var ctx = chart.ctx, area = chart.chartArea, x = chart.scales && chart.scales.x;
      if (!area || !x || !ctx) return;
      var r = viewRange(chart, parsed.length);
      ctx.save();
      skyBands(kinds, r[0], r[1]).forEach(function (b) {
        var x0 = x.getPixelForValue(b.from), x1 = x.getPixelForValue(b.to), w = x1 - x0;
        if (!Number.isFinite(w) || w <= 0) return;
        ctx.fillStyle = SKY_FILL[b.kind]; ctx.fillRect(x0, area.top, w, area.bottom - area.top);
      });
      ctx.restore();
    } };
  }
  function dirTick(v) { return Number.isFinite(v) && v >= 0 && v <= 360 && v % 45 === 0 ? COMPASS[v / 45] : ''; }
  var COMPASS16 = ['N', 'NNE', 'NE', 'ENE', 'E', 'ESE', 'SE', 'SSE', 'S', 'SSW', 'SW', 'WSW', 'W', 'WNW', 'NW', 'NNW'];
  function compass16(deg) { return Number.isFinite(deg) ? COMPASS16[Math.round((((deg % 360) + 360) % 360) / 22.5) % 16] : ''; }
  // A tooltip line: the value with its unit; a direction with its compass point.
  function weatherLabel(c) {
    var ds = c && c.dataset ? c.dataset : {}, v = c ? c.raw : null;
    if (v === null || v === undefined || !Number.isFinite(+v)) return '';
    if (ds.isDir) return ds.label + ': ' + Math.round(+v) + '\u00b0 ' + compass16(+v);
    return ds.label + ': ' + (c.formattedValue != null ? c.formattedValue : v) + (ds.unit ? ' ' + ds.unit : '');
  }
  var WX = { temp: '#B23A48', dew: '#7E8C9A', bar: 'rgba(21,101,192,0.55)', p24: '#0D47A1', wind: '#37474F', gust: '#90A4AE', dir: '#6D4C41' };
  // The three weather charts of a land point (plan section 91): [title, datasets, y scale, extra scales] each.
  // Temperature and dew point; each row's precipitation as bars with the running 24-h total; wind and gusts with the
  // direction (from) as dots on a 0-360 axis at the right. Lines join a model's rows across the empty hourly slots
  // between its steps (the rows themselves are the model's own steps: nothing is invented between them).
  function weatherSpecs(gd) {
    var u = gd && gd.units ? gd.units : {}, tU = u.temp || '\u00b0F', pU = u.precip || 'in', wU = u.wind || 'mph';
    function line(label, data, color, unit, extra) {
      return Object.assign({ label: label, data: data || [], borderColor: color, backgroundColor: color, showLine: true, spanGaps: true,
        borderWidth: 2, pointRadius: 1.4, unit: unit }, extra || {});
    }
    var hasGust = Array.isArray(gd.gust) && gd.gust.some(function (v) { return v !== null && v !== undefined; });
    var wind = [line('Wind', gd.wind, WX.wind, wU)];
    if (hasGust) wind.push(line('Gust', gd.gust, WX.gust, wU, { borderDash: [5, 3] }));
    wind.push({ label: 'Direction (from)', data: gd.dir || [], borderColor: WX.dir, backgroundColor: WX.dir, showLine: false, spanGaps: false,
      pointRadius: 2, yAxisID: 'yDir', isDir: true });
    var pMax = pU === 'in' ? 0.1 : 2;                                          // a dry week still gets a readable axis
    return [
      ['Temperature', [line('Temperature', gd.temp, WX.temp, tU), line('Dew point', gd.dew, WX.dew, tU, { borderDash: [4, 3], borderWidth: 1.6 })],
        { grace: '8%', title: { display: true, text: 'Temperature (' + tU + ')' } }, null],
      ['Precipitation', [
        { type: 'bar', label: 'Precipitation (row step)', data: gd.precip || [], backgroundColor: WX.bar, borderColor: WX.bar, borderWidth: 0,
          barPercentage: 1, categoryPercentage: 1, unit: pU, order: 2 },
        line('24-h total', gd.p24, WX.p24, pU, { borderWidth: 1.6, pointRadius: 0, order: 1 })],
        { beginAtZero: true, min: 0, suggestedMax: pMax, title: { display: true, text: 'Precipitation (' + pU + ')' } }, null],
      ['Wind', wind, { beginAtZero: true, min: 0, grace: '8%', title: { display: true, text: 'Wind (' + wU + ')' } },
        { yDir: { position: 'right', min: 0, max: 360, grid: { drawOnChartArea: false }, ticks: { stepSize: 45, callback: function (v) { return dirTick(+v); } },
          title: { display: true, text: 'Direction (from)' } } }]
    ];
  }

  function createForecastGraphs(deps) {
    var charts = [], data = null, dirty = true, ac = null, rendering = null;
    function makeXAxis(parsed) {
      var mids = dayStarts(parsed), major = new Set(mids), minor = new Set(noonStarts(parsed));
      var idx = function (c) { return c.tick && typeof c.tick.index === 'number' ? c.tick.index : c.index; };
      return { type: 'category',
        grid: { color: function (c) { var i = idx(c); return major.has(i) ? 'rgba(0,0,0,0.25)' : minor.has(i) ? 'rgba(0,0,0,0.15)' : 'rgba(0,0,0,0.08)'; },
                lineWidth: function (c) { var i = idx(c); return major.has(i) ? 1.4 : minor.has(i) ? 1.0 : 0.5; } },
        ticks: { autoSkip: false, maxRotation: 0, minRotation: 0, font: { size: 10 },
                 callback: function (v, i) { return dateTick(this, parsed, mids, i); } } };   // flat date labels at each day's start, thinned to fit
    }
    function dots(label, key, src, color) { return { label: label, data: src[key], borderColor: color, backgroundColor: color, showLine: false, spanGaps: false }; }
    function series(src, combined, keys) {
      var ds = keys.map(function (k) { return dots('Swell ' + k.slice(1), k, src, COLORS[k]); });
      if (combined) ds.push({ label: 'Significant Wave Height', data: src.combined, borderColor: COLORS.combined, backgroundColor: COLORS.combined, showLine: false, spanGaps: false, pointRadius: 1.6 });
      return ds;
    }
    function build(Chart, gd, parsed) {
      var kinds = skyOf(gd, parsed), xAxis = makeXAxis(parsed);
      var plugins = [makeNightShade(parsed, kinds)];
      var mode = slotted(gd) && registerRowMode(Chart) ? ROW_MODE : 'index';
      var common = { responsive: true, maintainAspectRatio: false, interaction: { mode: mode, intersect: false, axis: 'x' },
        layout: { padding: { top: 8, right: 8, bottom: 0, left: 8 } }, elements: { point: { radius: 1.6 }, line: { tension: 0.25, borderWidth: 0 } },
        // one line of legend above the plot (it used to wrap under it and eat the plot height)
        plugins: { legend: { position: 'top', align: 'start', labels: { usePointStyle: true, boxWidth: 8, boxHeight: 6, padding: 8, font: { size: 11 } } }, tooltip: { mode: mode === ROW_MODE ? ROW_MODE : 'nearest', intersect: false }, decimation: { enabled: false } },
        animation: false };
      if (gd.kind === 'weather') {                                              // a land point's weather (plan section 91)
        return weatherSpecs(gd).map(function (sp, i) {
          var o = Object.assign({}, common, { plugins: Object.assign({}, common.plugins, { title: { display: false, text: sp[0] },
            tooltip: Object.assign({}, common.plugins.tooltip, { callbacks: { label: weatherLabel } }) }),
            scales: Object.assign({ x: xAxis, y: Object.assign({ grid: { display: true, color: 'rgba(0,0,0,0.08)' }, border: { color: 'rgba(0,0,0,0.2)' } }, sp[2]) }, sp[3] || {}) });
          return new Chart(deps.canvases[i].getContext('2d'), { type: 'line', data: { labels: gd.labels, datasets: sp[1] }, plugins: plugins, options: o });
        });
      }
      var keys = swellKeys(gd);
      var hArr = keys.concat(['combined']).map(function (k) { return gd.height[k]; });
      var hMax = padMax(maxAcross(hArr), 0.05); if (!Number.isFinite(hMax)) hMax = 1; var hStep = heightStep(hMax); hMax = niceCeil(hMax, hStep);
      var pArr = keys.map(function (k) { return gd.period[k]; });
      var pMax = padMax(maxAcross(pArr), 0.05); if (!Number.isFinite(pMax)) pMax = 10; var pStep = periodStep(pMax); pMax = niceCeil(pMax, pStep);
      var pMin = periodFloor(minAcross(pArr), pStep);
      function opts(title, y) {
        return Object.assign({}, common, { plugins: Object.assign({}, common.plugins, { title: { display: false, text: title } }),
          scales: { x: xAxis, y: Object.assign({ grid: { display: true, color: 'rgba(0,0,0,0.08)' }, border: { color: 'rgba(0,0,0,0.2)' } }, y) } });
      }
      var specs = [
        ['Swell Height', series(gd.height, true, keys), { beginAtZero: true, min: 0, max: hMax, ticks: { stepSize: hStep }, title: { display: true, text: 'Height (' + gd.units + ')' } }],
        ['Swell Period', series(gd.period, false, keys), { min: pMin, max: pMax, ticks: { stepSize: pStep }, title: { display: true, text: 'Period (s)' } }],
        // the compass, N at both ends: a swell near north no longer jumps between 350 and 10 on a data-driven range
        ['Swell Direction', series(gd.direction, false, keys), { min: 0, max: 360, ticks: { stepSize: 45, callback: function (v) { return dirTick(+v); } }, title: { display: true, text: 'Direction (from)' } }]
      ];
      return specs.map(function (sp, i) {
        return new Chart(deps.canvases[i].getContext('2d'), { type: 'line', data: { labels: gd.labels, datasets: sp[1] }, plugins: plugins, options: opts(sp[0], sp[2]) });
      });
    }
    // hover / touch on one chart shows the same index on the other two (listeners die with the signal)
    function wireSync(list, signal) {
      function setActive(ch, idx) {
        if (!ch || !ch.data || !ch.data.labels) return;
        var i = Math.max(0, Math.min(idx, ch.data.labels.length - 1));
        var active = [];                                       // only the swells there: a missing one is no "Swell 4: 0" (G22 R2-4)
        ch.data.datasets.forEach(function (ds, di) {
          var v = ds.data ? ds.data[i] : null;
          if (v !== null && v !== undefined && Number.isFinite(+v) && (!ch.isDatasetVisible || ch.isDatasetVisible(di))) active.push({ datasetIndex: di, index: i });
        });
        ch.setActiveElements(active);
        var xs = ch.scales && ch.scales.x, x = xs ? xs.getPixelForValue(i) : undefined;
        if (ch.tooltip) ch.tooltip.setActiveElements(active, { x: x });
        ch.update('none');
      }
      function clear(ch) { if (!ch) return; ch.setActiveElements([]); if (ch.tooltip) ch.tooltip.setActiveElements([], {}); ch.update('none'); }
      function broadcast(src, evt) {
        var m = src.options && src.options.interaction && src.options.interaction.mode === ROW_MODE ? ROW_MODE : 'index';
        var pts = src.getElementsAtEventForMode(evt, m, { intersect: false, axis: 'x' }, true);
        if (!pts || !pts.length) return;
        list.forEach(function (ch) { if (ch !== src) setActive(ch, pts[0].index); });
      }
      list.forEach(function (ch) {
        var el = ch.canvas; if (!el) return;
        el.addEventListener('mousemove', function (e) { broadcast(ch, e); }, { signal: signal });
        el.addEventListener('mouseleave', function () { list.forEach(clear); }, { signal: signal });
        el.addEventListener('touchstart', function (e) { broadcast(ch, e); }, { passive: true, signal: signal });
        el.addEventListener('touchmove', function (e) { broadcast(ch, e); }, { passive: true, signal: signal });
        el.addEventListener('touchend', function () { list.forEach(clear); }, { signal: signal });
        el.addEventListener('touchcancel', function () { list.forEach(clear); }, { signal: signal });
      });
    }
    function destroy() {
      charts.forEach(function (c) { try { c.destroy(); } catch (e) {} });
      charts = [];
      if (ac) { ac.abort(); ac = null; }
    }
    function applyRange(v) {
      if (!data) return;
      var w = rangeWindow(data.labels.length, v === '7' ? 7 : v === '3' ? 3 : 0);   // one slot an hour (a point's too: the server fills the 3-hourly part)
      charts.forEach(function (ch) { ch.options.scales.x.min = w.min; ch.options.scales.x.max = w.max; ch.update('none'); });
      if (deps.rangeBar) Array.prototype.forEach.call(deps.rangeBar.querySelectorAll('[data-days]'), function (b) {
        var on = (b.getAttribute('data-days') === (v === '7' ? '7' : v === '3' ? '3' : '0'));
        b.classList.toggle('active', on); b.setAttribute('aria-pressed', on ? 'true' : 'false');
      });
    }
    function fit() {
      var h = Math.max(BOX_MIN, Math.floor((deps.bodyHeight() - 40) / 3));
      deps.boxes.forEach(function (b) { b.style.height = h + 'px'; });
      charts.forEach(function (c) { try { c.resize(); } catch (e) {} });
    }
    function render() {
      if (rendering) return rendering;
      if (!data) { destroy(); return Promise.resolve(); }
      var gd = data;
      rendering = deps.loadChartJs().then(function () {
        rendering = null;
        if (data !== gd) { if (!data) destroy(); else if (deps.visible()) return render(); return; }   // newer data landed meanwhile: draw that
        if (!deps.visible()) return;                                            // hidden while Chart.js loaded: show() draws it later
        destroy();
        var parsed = gd.labels.map(parseLabel);
        charts = build(deps.getChart(), gd, parsed);
        ac = new AbortController();
        wireSync(charts, ac.signal);
        fit();
        applyRange(readRange(deps.storage));
        dirty = false;
      }, function (err) {
        rendering = null;
        if (deps.onError) deps.onError(err);
      });
      return rendering;
    }
    function setData(gd) { data = gd && gd.labels ? gd : null; dirty = true; if (!data) destroy(); else if (deps.visible()) return render(); return Promise.resolve(); }
    function show() { if (dirty) return render(); fit(); return Promise.resolve(); }
    function setRange(v) { try { deps.storage.setItem(RANGE_KEY, v === '7' || v === '3' ? v : 'full'); } catch (e) {} applyRange(v); }
    if (deps.rangeBar) deps.rangeBar.addEventListener('click', function (e) {
      var b = e.target && e.target.closest ? e.target.closest('[data-days]') : null;
      if (!b) return;
      var d = b.getAttribute('data-days'); setRange(d === '7' ? '7' : d === '3' ? '3' : 'full');
    });
    return { setData: setData, show: show, resize: fit, destroy: destroy, setRange: setRange, charts: function () { return charts; }, hasData: function () { return !!data; } };
  }

  // ---- the floating window ----
  // deps: el (the window), header, handle, storage (sessionStorage-like), win (window-like: innerWidth,
  //       innerHeight, matchMedia, addEventListener), key (the storage key; the forecast window's by default),
  //       defaultMode ('min' by default: a new tab starts minimised), topBarHeight() -> px (optional, 0 now
  //       that the map is the page), onMode(mode), beforeMode(next mode, called while the old one shows), onResize().
  function FloatingWindow(deps) {
    this.d = deps; this.el = deps.el; this.key = deps.key || WINDOW_KEY;
    var saved = readJson(deps.storage, this.key);
    this.geom = typeof saved.w === 'number' && typeof saved.h === 'number' && typeof saved.x === 'number' && typeof saved.y === 'number' ? { x: saved.x, y: saved.y, w: saved.w, h: saved.h } : null;
    var dflt = deps.defaultMode === 'normal' || deps.defaultMode === 'max' ? deps.defaultMode : 'min';
    this.mode = saved.mode === 'normal' || saved.mode === 'max' || saved.mode === 'min' ? saved.mode : dflt;
    this.prev = saved.prev === 'max' ? 'max' : 'normal';
    if (deps.canMax === false) { if (this.mode === 'max') this.mode = 'normal'; this.prev = 'normal'; }
    this.opener = null;
    this._applyMode();
    // phone mode leaves the geometry to CSS: a saved desktop box is neither applied nor cut down to the phone (G18b-B P3-3)
    if (this.geom && !this.isPhone()) this._place(clampGeometry(this.geom, deps.win.innerWidth, deps.win.innerHeight, this._top()));
    this._bind();
  }
  FloatingWindow.prototype._top = function () { return this.d.topBarHeight ? this.d.topBarHeight() : 0; };
  FloatingWindow.prototype.isPhone = function () { var mm = this.d.win.matchMedia; return !!(mm && mm.call(this.d.win, PHONE_QUERY).matches); };
  FloatingWindow.prototype._save = function () {
    var g = this.geom || {};
    writeJson(this.d.storage, this.key, { x: g.x, y: g.y, w: g.w, h: g.h, mode: this.mode, prev: this.prev });
  };
  FloatingWindow.prototype._place = function (g) {
    this.geom = g;
    var s = this.el.style;
    s.left = g.x + 'px'; s.top = g.y + 'px'; s.width = g.w + 'px'; s.height = g.h + 'px'; s.right = 'auto'; s.bottom = 'auto';
  };
  FloatingWindow.prototype._applyMode = function () {
    var cl = this.el.classList;
    cl.toggle('fw-min', this.mode === 'min'); cl.toggle('fw-max', this.mode === 'max');
    if (this.d.onMode) this.d.onMode(this.mode);
  };
  FloatingWindow.prototype.setMode = function (mode) {
    if (mode !== 'min' && mode !== 'max' && mode !== 'normal') return;
    if (mode === 'max' && this.d.canMax === false) mode = 'normal';           // a window without a maximised state
    if (mode === 'min' && this.mode !== 'min') this.prev = this.mode;
    if (mode !== 'min' && this.mode === 'min') this._expandedAt = Date.now();
    if (mode !== this.mode && this.d.beforeMode) this.d.beforeMode(mode);       // the old mode still on screen (the forecast window reads its table's place)
    this.mode = mode; this._applyMode(); this._save();
    if (mode !== 'min' && this.d.onResize) this.d.onResize();
  };
  FloatingWindow.prototype.minimise = function () { this.setMode('min'); };
  FloatingWindow.prototype.expand = function () { if (this.mode === 'min') this.setMode(this.prev); };
  FloatingWindow.prototype.toggleMax = function () { this.setMode(this.mode === 'max' ? 'normal' : 'max'); };
  // the window's current box (from CSS until the first drag or resize)
  FloatingWindow.prototype._rect = function () {
    if (this.geom) return this.geom;
    var r = this.el.getBoundingClientRect();
    return { x: r.left, y: r.top, w: r.width, h: r.height };
  };
  FloatingWindow.prototype.resizeBy = function (dw, dh) {
    var r = this._rect(), d = this.d;
    this._place(resizeGeometry(r, 'se', dw, dh, d.win.innerWidth, d.win.innerHeight, this._top()));   // like the pointer grip (G19-A P3-2)
    this._save();
    if (d.onResize) d.onResize();
  };
  FloatingWindow.prototype.clamp = function () {
    if (!this.geom || this.isPhone()) return;
    this._place(clampGeometry(this.geom, this.d.win.innerWidth, this.d.win.innerHeight, this._top()));
    this._save();
  };
  FloatingWindow.prototype._bind = function () {
    var self = this, d = this.d;
    function drag(startEv, kind, edge) {
      if (self.isPhone() || self.mode === 'max') return;
      var r = self._rect(), sx = startEv.clientX, sy = startEv.clientY, moved = false;
      var target = startEv.currentTarget;
      if (target.setPointerCapture) try { target.setPointerCapture(startEv.pointerId); } catch (e) {}
      function onMove(ev) {
        var dx = ev.clientX - sx, dy = ev.clientY - sy;
        if (!moved && Math.abs(dx) + Math.abs(dy) < 2) return;
        moved = true;
        if (kind === 'move') { self._place(clampGeometry({ x: r.x + dx, y: r.y + dy, w: r.w, h: r.h }, d.win.innerWidth, d.win.innerHeight, self._top())); return; }
        self._place(resizeGeometry(r, edge || 'se', dx, dy, d.win.innerWidth, d.win.innerHeight, self._top()));
      }
      function onUp() {
        target.removeEventListener('pointermove', onMove); target.removeEventListener('pointerup', onUp); target.removeEventListener('pointercancel', onUp);
        if (moved) { self._save(); if (kind === 'resize' && d.onResize) d.onResize(); }
      }
      target.addEventListener('pointermove', onMove); target.addEventListener('pointerup', onUp); target.addEventListener('pointercancel', onUp);
      if (startEv.preventDefault) startEv.preventDefault();
    }
    d.header.addEventListener('pointerdown', function (e) {
      if (e.button !== undefined && e.button !== 0) return;
      if (e.target && e.target.closest && e.target.closest('button, a, input, select, .station-results')) return;
      if (self.mode === 'min') return;                                         // the minimised bar is not dragged (a click expands it)
      drag(e, 'move');
    });
    d.header.addEventListener('dblclick', function (e) {
      if (e.target && e.target.closest && e.target.closest('button, a, input, select, .station-results')) return;
      if (self.isPhone()) return;
      if (self.mode === 'min') { self.expand(); return; }
      if (Date.now() - (self._expandedAt || 0) < 600) return;                   // the first click of this double-click expanded the chip
      if (d.canMax !== false) self.toggleMax();
    });
    if (d.handle) d.handle.addEventListener('pointerdown', function (e) { if (self.mode === 'normal') drag(e, 'resize', 'se'); });
    // the edges and the other corners (plan section 27): each element carries data-edge
    var edges = this.el.querySelectorAll ? this.el.querySelectorAll('.fw-edge') : [];
    Array.prototype.forEach.call(edges, function (h) {
      var edge = h.getAttribute && h.getAttribute('data-edge');
      if (!/^(n|s|e|w|ne|nw|se|sw)$/.test(edge || '')) return;
      h.addEventListener('pointerdown', function (e) {
        if (e.button !== undefined && e.button !== 0) return;
        if (self.mode === 'normal') drag(e, 'resize', edge);
      });
    });
    // the arrow keys on the focused handle: 16 px a press, 64 with Shift (right/down grow, left/up shrink)
    if (d.handle) d.handle.addEventListener('keydown', function (e) {
      var k = { ArrowRight: [1, 0], ArrowLeft: [-1, 0], ArrowDown: [0, 1], ArrowUp: [0, -1] }[e.key];
      if (!k || self.mode !== 'normal' || self.isPhone()) return;
      if (e.preventDefault) e.preventDefault();
      self.resizeBy(k[0] * (e.shiftKey ? 64 : 16), k[1] * (e.shiftKey ? 64 : 16));
    });
    d.win.addEventListener('resize', function () {
      self.clamp();
      if (self.mode !== 'min' && d.onResize) d.onResize();
    });
  };

  // ---- the settings panel (Time Zone, Units under the gear) and the legend's (plan section 54) ----
  // One panel open at a time (G37 F2): opening one says so (PANEL_OPEN, which the map tools' menu sends and hears too),
  // and the others close, so a keyboard opening (no outside press) closes them as well. Escape closes the panel from
  // inside it or from its own button (G37 F4), never reaching a window behind it.
  var PANEL_OPEN = 'allshore:panelopen';
  function createSettings(deps) {
    var btn = deps.button, panel = deps.panel, doc = deps.document, open = false;
    if (!btn || !panel) return { open: function () {}, close: function () {}, isOpen: function () { return false; } };
    function set(on) {
      open = on; panel.hidden = !on; btn.setAttribute('aria-expanded', on ? 'true' : 'false');
      if (on) { try { doc.dispatchEvent(new CustomEvent(PANEL_OPEN, { detail: { panel: panel } })); } catch (e) { /* old browser */ } }
      if (on && deps.focusFirst) deps.focusFirst();
    }
    btn.addEventListener('click', function () { set(!open); });
    doc.addEventListener('pointerdown', function (e) { if (open && !panel.contains(e.target) && !btn.contains(e.target)) set(false); });
    doc.addEventListener(PANEL_OPEN, function (e) { if (open && !(e && e.detail && e.detail.panel === panel)) set(false); });
    panel.addEventListener('keydown', function (e) { if (e.key === 'Escape') { e.stopPropagation(); set(false); btn.focus(); } });
    btn.addEventListener('keydown', function (e) { if (open && e.key === 'Escape') { e.stopPropagation(); set(false); } });
    return { open: function () { set(true); }, close: function () { set(false); }, isOpen: function () { return open; } };
  }

  // ---- the station windows: live buoy (plan section 26) and tide station (plan section 38) ----
  // A FloatingWindow over the page's markup for one station kind, opened and closed by the map script; no maximised
  // state (owner: no gain); a new tab opens it as a window; minimised it is a chip at the bottom-right (a bar above
  // the forecast bar on phones) with the close button still there. Dispatches its event {open, mode} on every change
  // (the page sizes the map around the phone bars and stacks the chips).
  // spec: ids {el, header, min, close, resize, refresh, refreshStatus}, key (sessionStorage), event, label ("live buoy"
  //       in the buttons' names), window, document, storage, onClose() (the map script's own close work, e.g. abandoning
  //       a fetch), onResize() (the tide chart follows its window), onRefresh() -> a Promise of true (newer data shown),
  //       false (failed: the old data stays) or null (no verdict: another station meanwhile), staleMs (0 = never by
  //       itself; default STATION_STALE_MS), now() -> ms.
  // The refresh button (plan section 56): one refresh at a time (a click while one runs is ignored), aria-busy while it
  // runs, its title "Could not refresh. Try again." after a failure until a load succeeds; the page calls markLoaded()
  // after every good load. A new station (open) or a close forgets the running refresh's verdict.
  function createStationWindow(spec) {
    spec = spec || {};
    var win = spec.window || window, doc = spec.document || win.document, ids = spec.ids || {};
    var $ = function (id) { return doc.getElementById(id); };
    var el = $(ids.el), header = $(ids.header), minBtn = $(ids.min), closeBtn = $(ids.close), label = spec.label || 'window';
    if (!el || !header) return null;
    var refreshBtn = $(ids.refresh), refreshSay = $(ids.refreshStatus), nowMs = spec.now || function () { return Date.now(); };
    var staleMs = typeof spec.staleMs === 'number' ? spec.staleMs : STATION_STALE_MS;
    var rs = { busy: false, token: 0, loadedAt: 0 };
    var fw = null;
    var storage = spec.storage || (function () { try { var st = win.sessionStorage; if (st && typeof st.getItem === 'function') return st; } catch (e) {} return { getItem: function () { return null; }, setItem: function () {} }; })();
    fw = new FloatingWindow({ el: el, header: header, handle: $(ids.resize), storage: storage, win: win, key: spec.key, defaultMode: 'normal', canMax: false,
      onMode: function (m) {
        if (minBtn) { minBtn.setAttribute('aria-expanded', m === 'min' ? 'false' : 'true'); minBtn.setAttribute('aria-label', (m === 'min' ? 'Expand ' : 'Minimise ') + label); minBtn.textContent = m === 'min' ? '▴' : '–'; }
        notify();
        if (m !== 'min') refreshIfStale();                                   // expanded from its chip after a while
      },
      onResize: function () { if (spec.onResize) spec.onResize(); } });
    function notify() {
      if (!fw) return;                                                       // (onMode runs once inside the constructor)
      try { doc.dispatchEvent(new CustomEvent(spec.event, { detail: { open: !el.hidden, mode: fw.mode } })); } catch (e) {}
    }
    function isOpen() { return !el.hidden; }
    function refreshState(s) {                                               // 'idle' | 'busy' | 'failed'
      if (!refreshBtn) return;
      refreshBtn.setAttribute('aria-busy', s === 'busy' ? 'true' : 'false');
      if (refreshBtn.classList) refreshBtn.classList.toggle('fw-refresh-failed', s === 'failed');
      refreshBtn.setAttribute('title', s === 'failed' ? REFRESH_FAILED : REFRESH_TITLE);
    }
    function say(text) { if (refreshSay) refreshSay.textContent = text; }
    function refresh() {
      if (rs.busy || !spec.onRefresh || el.hidden) return Promise.resolve(null);
      var token = ++rs.token;
      rs.busy = true; refreshState('busy'); say('');
      var p;
      try { p = Promise.resolve(spec.onRefresh()); } catch (e) { p = Promise.resolve(false); }
      return p.then(null, function () { return false; }).then(function (ok) {
        if (token !== rs.token) return null;                                 // another station or a close meanwhile
        rs.busy = false;
        if (ok === true) { rs.loadedAt = nowMs(); refreshState('idle'); say('Refreshed.'); }
        else if (ok === false) { refreshState('failed'); say(REFRESH_FAILED); }
        else refreshState('idle');
        return ok;
      });
    }
    function markLoaded() { rs.loadedAt = nowMs(); if (!rs.busy) refreshState('idle'); }
    function forgetRefresh() { rs.token++; rs.busy = false; rs.loadedAt = 0; refreshState('idle'); say(''); }
    function refreshIfStale() {
      if (!fw || staleMs <= 0 || el.hidden || fw.mode === 'min' || doc.hidden || !rs.loadedAt) return;
      if (nowMs() - rs.loadedAt >= staleMs) refresh();
    }
    function open() {                                                       // a pick: shown, expanded, on top
      forgetRefresh();                                                       // the new station's load marks it loaded
      el.hidden = false;
      if (fw.mode === 'min') fw.expand();
      notify();
    }
    function close() { forgetRefresh(); el.hidden = true; if (spec.onClose) spec.onClose(); notify(); }
    if (refreshBtn) { refreshState('idle'); refreshBtn.addEventListener('click', function () { refresh(); }); }
    if (doc.addEventListener) doc.addEventListener('visibilitychange', function () { if (!doc.hidden) refreshIfStale(); });
    if (minBtn) minBtn.addEventListener('click', function () { if (fw.mode === 'min') { fw.expand(); if (header.focus) header.focus({ preventScroll: true }); } else fw.minimise(); });
    if (closeBtn) closeBtn.addEventListener('click', function () { close(); });
    header.addEventListener('click', function (e) {
      if (fw.mode === 'min' && !(e.target && e.target.closest && e.target.closest('button'))) { fw.expand(); }
    });
    return { window: fw, open: open, close: close, isOpen: isOpen, el: el, refresh: refresh, markLoaded: markLoaded,
             refreshing: function () { return rs.busy; } };
  }
  // the live-buoy window over #liveBuoyPanel (#lwHeader, #lwMin, #lwClose, #lwResize); opts: window, document, storage, onClose
  function createLiveWindow(opts) {
    return createStationWindow(Object.assign({}, opts || {}, { ids: { el: 'liveBuoyPanel', header: 'lwHeader', min: 'lwMin', close: 'lwClose', resize: 'lwResize',
      refresh: 'lwRefresh', refreshStatus: 'lwRefreshStatus' },
      key: LIVE_WINDOW_KEY, event: 'allshore:livewin', label: 'live buoy' }));
  }
  // the tide-station window over #tideWin (#twHeader, #twMin, #twClose, #twResize); opts: window, document, storage, onClose, onResize
  function createTideWindow(opts) {
    return createStationWindow(Object.assign({}, opts || {}, { ids: { el: 'tideWin', header: 'twHeader', min: 'twMin', close: 'twClose', resize: 'twResize',
      refresh: 'twRefresh', refreshStatus: 'twRefreshStatus' },
      key: TIDE_WINDOW_KEY, event: 'allshore:tidewin', label: 'tide station' }));
  }
  // the wind-station window over #windWin (#wwHeader, #wwMin, #wwClose, #wwResize; plan section 39); opts as the tide window's
  function createWindWindow(opts) {
    return createStationWindow(Object.assign({}, opts || {}, { ids: { el: 'windWin', header: 'wwHeader', min: 'wwMin', close: 'wwClose', resize: 'wwResize',
      refresh: 'wwRefresh', refreshStatus: 'wwRefreshStatus' },
      key: WIND_WINDOW_KEY, event: 'allshore:windwin', label: 'wind station',
      staleMs: (opts && typeof opts.staleMs === 'number') ? opts.staleMs : 0 }));   // its view asks again every 5 minutes itself
  }

  // ---- init: wire everything to the page ----
  // opts: initial (window.__initial), stationLabel(sid) -> text, loadChartJs() -> Promise, closeLivePanel(),
  //       liveOpen() -> bool, closeTidePanel(), tideOpen() -> bool, closeWindPanel(), windOpen() -> bool, fetch,
  //       document, window, storage (session), settings (local), onMode(mode).
  var app = null, earlyNotes = [];                                             // notes said before init (kept for it)
  function init(opts) {
    opts = opts || {};
    var win = opts.window || window, doc = opts.document || win.document;
    if (!doc || !doc.getElementById) return null;
    var $ = function (id) { return doc.getElementById(id); };
    // the title is the picker's own label (#stationCurrent: the favourites picker is the window's heading)
    var els = { win: $('forecastWin'), header: $('fwHeader'), title: $('stationCurrent') || $('fwTitle'), cycle: $('fwCycle'), old: $('fwOld'), busy: $('fwBusy'), min: $('fwMin'), max: $('fwMax'),
      viewBar: $('viewBar'), modelBar: $('modelBar'), rangeBar: $('rangeBar'), modeBar: $('modeBar'), body: $('fwBody'), error: $('fwError'), meta: $('forecastMeta'),
      table: $('forecastTable'), summary: $('forecastSummary'), graphs: $('graphs'), note: $('fwNote'), handle: $('fwResize'), tz: $('tz'), unit: $('unit'), station: $('station'), trigger: $('stationTrigger') };
    if (!els.win || !els.body || !els.table) return null;
    function safeStorage(name) {
      try { var st = win[name]; if (st && typeof st.getItem === 'function' && typeof st.setItem === 'function') return st; } catch (e) {}
      return { getItem: function () { return null; }, setItem: function () {} };   // nothing remembered, nothing broken
    }
    var session = opts.storage || safeStorage('sessionStorage'), local = opts.settings || safeStorage('localStorage');
    var initial = opts.initial || {}, swanStations = initial.swan_stations || [], nwpsStations = initial.nwps_stations || [];
    var gfsbOn = initial.gfsb_on === true;                                      // the spectral split is the GFS table here (§77)
    var landWeather = initial.land_weather === true;                            // land points answer the weather (§91)
    var search = (win.location && win.location.search) || '', dflt = readJson(local, DEFAULT_KEY);
    if (typeof dflt.id !== 'string' || !DEFAULT_ID.test(dflt.id.trim())) dflt = null;
    var state = resolveInitialState(search, readJson(local, SETTINGS_KEY), initial, dflt);
    // the table's Detailed | Summary mode (plan section 35): the tab's own preference, never in the address bar; each
    // mode keeps its own scroll position (the summary opens at its top, the detailed table where it was left)
    var tableMode = readTableMode(session), summaryAvail = false, revealPending = false, revealedFor = null;
    var panelScroll = {};                                                        // each panel's own place (panelKey)
    // The detailed table's place as a time (tablePlace), taken when it goes out of view (another view or mode, the
    // window parked); a quiet switch to a new run while it is out of view (section 77d) brings that hour back when the
    // table shows again (placeDue), never the old table's pixel offset (77d review P3-1).
    var heldPlace = null, placeDue = null;
    var fw = new FloatingWindow({ el: els.win, header: els.header, handle: els.handle, storage: session, win: win,
      onMode: function (m) {
        if (els.min) { els.min.setAttribute('aria-expanded', m === 'min' ? 'false' : 'true'); els.min.setAttribute('aria-label', m === 'min' ? 'Expand forecast' : 'Minimise forecast'); els.min.textContent = m === 'min' ? '▴' : '–'; }
        if (els.max) els.max.setAttribute('aria-pressed', m === 'max' ? 'true' : 'false');
        if (opts.onMode) opts.onMode(m);
        if (m !== 'min') { placeSticky(); if (!restoreDue()) revealNow(); }
      },
      beforeMode: function (m) { if (m === 'min' && fw && fw.mode !== 'min') holdPlace(); },
      onResize: function () { if (state.view === 'Graph') graphs.resize(); else placeSticky(); } });
    // A table narrower than the window stretches with it, so the Date column's width follows the window's. The window
    // can change width with no resize of its own: after a reload with it open, its box settles once the map's corner
    // controls are measured, after the table was measured (found at section 91's test-site check: the frozen Time
    // column covered 15.6 px of a weather table's Temp column at 1280 px, 8.6 px of a swell table's first column at
    // 1920). So the frozen columns are measured again whenever the table's box changes size; the measure moves only
    // the sticky cells (a style property, no layout size), so it cannot feed back into the observer.
    var RO = win.ResizeObserver;
    if (typeof RO === 'function' && els.table) {
      try { new RO(function () { if (!els.table.hidden) placeSticky(); }).observe(els.table); } catch (e) {}
    }
    var canvases = ['heightChart', 'periodChart', 'directionChart'].map($);
    var graphs = createForecastGraphs({ host: els.graphs, boxes: canvases.map(function (c) { return c.parentNode; }), canvases: canvases, rangeBar: els.rangeBar,
      loadChartJs: opts.loadChartJs || function () { return win.Chart ? Promise.resolve() : Promise.reject(new Error('Chart.js unavailable')); },
      getChart: function () { return win.Chart; }, storage: session,
      bodyHeight: function () { return els.body.clientHeight; },
      visible: function () { return state.view === 'Graph' && fw.mode !== 'min' && !els.graphs.hidden; },
      onError: function () { showError('Charts are unavailable right now.', function () { return setView('Graph'); }); } });
    function pressed(bar, attr, value) {
      if (!bar) return;
      Array.prototype.forEach.call(bar.querySelectorAll('[' + attr + ']'), function (b) {
        var on = b.getAttribute(attr) === value; b.classList.toggle('active', on); b.setAttribute('aria-pressed', on ? 'true' : 'false');
      });
    }
    function text(el, s) { if (el) el.textContent = s; }
    function clearNode(el) { el.textContent = ''; }                                // children and any innerHTML text alike
    function showError(msg, retry) {
      var box = els.error; if (!box) return;
      clearNode(box);
      if (!msg) { box.hidden = true; return; }
      var ld = $('forecastLoading'); if (ld && ld.parentNode) ld.parentNode.removeChild(ld);   // no spinner beside an error
      var lbl = opts.stationLabel ? opts.stationLabel(state.station) : state.station;        // the header names the station the address bar shows
      writeLabel(els.title, lbl); if (els.title) els.title.title = lbl;
      box.appendChild(doc.createTextNode(msg + ' '));
      if (retry) {
        var b = doc.createElement('button'); b.type = 'button'; b.className = 'btn btn-sm btn-outline-secondary'; b.textContent = 'Retry';
        b.addEventListener('click', function () { if (els.body && els.body.focus) els.body.focus(); retry(); });   // the button goes: focus stays in the window (G22 R-B8)
        box.appendChild(b);
      }
      box.hidden = false;
    }
    // The model bar: GFS plus the station's other model(s), the one on screen pressed; hidden where there is none. With no
    // answer (a failed load) the server's last answer for the station decides, else the station lists, so the way back
    // to GFS stays (G41 B-4) and a choice the server withdrew does not come back (G41 re-check F-4).
    function weatherList(d) { return d && d.kind === 'weather' ? (Array.isArray(d.weather_models) ? d.weather_models.slice() : []) : null; }
    var lastAvail = typeof initial.swan_available === 'boolean' && typeof initial.nwps_available === 'boolean' && initial.station
      ? { station: initial.station, swan: initial.swan_available, nwps: initial.nwps_available, gfsb: initial.gfsb_available === true,
          weather: weatherList(initial) } : null;   // G48 A P4-2
    function syncBar(d, st) {
      if (!els.modelBar) return;
      if (d && typeof d.swan_available === 'boolean' && typeof d.nwps_available === 'boolean') {
        lastAvail = { station: st.station, swan: d.swan_available, nwps: d.nwps_available, gfsb: d.gfsb_available === true, weather: weatherList(d) };
      }
      var known = !d && lastAvail && lastAvail.station === st.station ? lastAvail : null;
      var swan = d && typeof d.swan_available === 'boolean' ? d.swan_available : known ? known.swan : swanStations.indexOf(st.station) >= 0;
      var nwps = d && typeof d.nwps_available === 'boolean' ? d.nwps_available : known ? known.nwps : nwpsStations.indexOf(st.station) >= 0;
      // NOAA's own split beside ours (plan section 77): the answer says; with none, the page's flag and the station kind
      var gfsb = d && typeof d.gfsb_available === 'boolean' ? d.gfsb_available : known ? known.gfsb : (gfsbOn && !isPointId(st.station));
      // a land point's weather tabs (plan section 91): the answer's list, else the station's last answer
      var wx = d ? weatherList(d) : known ? known.weather : null;
      if (wx) { swan = nwps = gfsb = false; }
      els.modelBar.hidden = !(swan || nwps || gfsb || (wx && wx.length > 1)); pressed(els.modelBar, 'data-model', st.model);
      Array.prototype.forEach.call(els.modelBar.querySelectorAll('[data-model]'), function (b) {
        var m = b.getAttribute('data-model');
        b.hidden = (m === 'SWAN' && !swan) || (m === 'NWPS' && !nwps) || (m === 'GFSB' && !gfsb)
          || (WEATHER_MODELS.indexOf(m) >= 0 && !(wx && wx.indexOf(m) >= 0));
      });
    }
    // The Calibration checkbox (owner, 2026-12-08), after "Time Zone: ..." on the meta line: drawn only where the answer
    // says the table on screen can be calibrated (the server's gfs_calib.json is the one list). One element for the
    // page's life: the meta line is rebuilt on every answer, and the keyboard focus stays on the box.
    var calibBox = null, calibShown = false, cycleShown = null;
    function calibLabel(on) {
      if (!calibBox) {
        var l = doc.createElement('label'), c = doc.createElement('input');
        l.className = 'fw-calib'; l.title = 'Adjusts GFS swell heights and periods using past buoy readings';
        c.type = 'checkbox'; c.id = 'fwCalib';
        c.addEventListener('change', function () { 
          state.calib = !!c.checked; saveSettings({ calib: state.calib });
          // the kept table of the other choice is used only when it is the run on screen: on and off compare one run
          var hit = loader.cache.get(keyOf(state)), h = hit && hit.d.graph_header;
          if (hit && (h && h.cycle) !== cycleShown) loader.cache.delete(keyOf(state));
          loader.load({});
        });
        l.appendChild(c); l.appendChild(doc.createTextNode(' Calibration'));
        calibBox = { label: l, input: c };
      }
      calibBox.input.checked = on;
      return calibBox.label;
    }
    function setMeta(h, tail, wx, windSrc, calib) {
      var m = els.meta; if (!m) return;
      var focused = !!calibBox && doc.activeElement === calibBox.input;
      clearNode(m);
      if (!h) return;
      var pairs = [['Cycle : ', String(h.cycle == null ? '' : h.cycle) + (tail || '')], ['Location : ', h.location], ['Time Zone: ', zoneLabel(h.tz)]];
      if (wx && wx.total != null && wx.total !== '') pairs.push(['Total precipitation: ', String(wx.total) + ' ' + String(wx.total_unit || '') + ' (whole forecast)']);
      pairs.forEach(function (pair, i) {
        if (i) m.appendChild(doc.createTextNode('  |  '));
        var b = doc.createElement('strong'); b.textContent = pair[0]; m.appendChild(b);
        m.appendChild(doc.createTextNode(String(pair[1] == null ? '' : pair[1])));
      });
      if (calib) {
        m.appendChild(doc.createTextNode('  |  ')); m.appendChild(calibLabel(calib.on));
        if (calib.live) {                                // the buoys the next hours follow; text, never markup
          var lv = doc.createElement('span'); lv.className = 'fw-calib-live'; lv.textContent = ' (' + calib.live + ')';
          lv.title = 'The next 16 hours or so of NW swell also follow these buoys'; m.appendChild(lv);
        }
        if (focused) calibBox.input.focus({ preventScroll: true });
      }
      // the weather's source and licence (plan section 91): the server's own fixed credit line with its links
      if (wx && typeof wx.credit === 'string' && wx.credit) { var c = doc.createElement('div'); c.className = 'wx-credit'; c.innerHTML = wx.credit; m.appendChild(c); }
      // where the table's wind comes from (plan section 99: RRFS, then GFS), on its own line; text, never markup
      if (typeof windSrc === 'string' && windSrc) { var w = doc.createElement('div'); w.className = 'wind-source'; w.textContent = windSrc; m.appendChild(w); }
    }
    // A line of news for the visitor in the window (a point that could not be kept, G22 B-3; a removed default or
    // favorites, G35 B-8): shown until another station or point is on screen. Several for the station on screen are kept,
    // one per line, each once (a second replaced the first: test-site check V7-3). A note for no station in particular,
    // said before any forecast is on screen, waits for the first one to land.
    var noteFor = null, noteLines = [], notePending = [], landed = false;
    function note(msg, sid) {
      if (!els.note) return;
      if (msg && !sid && !landed) { if (notePending.indexOf(String(msg)) < 0) notePending.push(String(msg)); return; }
      if (!msg) { noteFor = null; noteLines = []; }
      else {
        var key = sid || state.station;
        if (key !== noteFor) { noteFor = key; noteLines = []; }
        if (noteLines.indexOf(String(msg)) < 0) noteLines.push(String(msg));
      }
      els.note.textContent = noteLines.join('\n');
      els.note.hidden = !noteLines.length;
    }
    // the <head>'s early request (window.__early.forecast = {q, p}): taken once, by the first load, and only
    // for exactly the same query; any other first query fetches as usual (the early response is dropped)
    var earlyBox = opts.early || null;
    function takeEarly(q) {
      var e = earlyBox && earlyBox.forecast; if (earlyBox) earlyBox.forecast = null; earlyBox = null;
      return e && e.q === q && e.p && typeof e.p.then === 'function' ? e.p : null;
    }
    // while the first load waits for the head's station (the geo race, plan section 46) the address bar is left alone:
    // it must not name the server's station meanwhile (a reload within the race would then fix it)
    var holdUrl = false;
    var loader = createLoader({ fetch: opts.fetch || function (u, o) { return win.fetch(u, o); }, takeEarly: takeEarly, now: function () { return Date.now(); },
      wait: opts.wait || function (ms) { return new Promise(function (res) { if (win.setTimeout) win.setTimeout(res, ms); else setTimeout(res, ms); }); },
      setTimer: opts.setTimer || function (fn, ms) { return win.setTimeout ? win.setTimeout(fn, ms) : setTimeout(fn, ms); },
      clearTimer: opts.clearTimer || function (id) { if (win.clearTimeout) win.clearTimeout(id); else clearTimeout(id); },
      hidden: function () { return !!doc.hidden; },
      replaceState: function (url) { if (holdUrl && !loader.started()) return; holdUrl = false; try { win.history.replaceState(null, '', url); } catch (e) {} }, swanStations: swanStations, nwpsStations: nwpsStations, gfsbOn: gfsbOn, landWeather: landWeather,
      ui: { busy: function (on) { if (els.busy) els.busy.hidden = !on; els.body.setAttribute('aria-busy', on ? 'true' : 'false'); },
            error: showError,
            clear: function () {                                              // a failed load leaves nothing of the last forecast (G22 B-7, R-A9, R-A10)
              revealedFor = null;                                             // the station's table is gone: reveal it again when it comes back (G24 B-8)
              clearNode(els.table); setMeta(null); graphs.setData(null);
              if (els.summary) clearNode(els.summary); summaryAvail = false; applyPanels();
              text(els.cycle, ''); if (els.cycle) els.cycle.title = '';
              if (els.old) { text(els.old, ''); els.old.hidden = true; els.old.classList.remove('fw-split'); }
              syncBar(null, state);                                           // GFS stays one press away (G41 B-4)
              note(null);
            },
            apply: function (d, st, retry, quiet) {
              syncBar(d, st);
              var label = opts.stationLabel ? opts.stationLabel(st.station) : st.station, cyc = shortCycle(d.model === 'GLWU' ? 'GLWU' : st.model, d.graph_header);
              var age = d.point && Number.isFinite(d.point.age_hours) ? d.point.age_hours : null;
              var pointNote = age !== null && age >= STALE_H ? ' · ' + Math.round(age) + ' h old' : '';   // a point's run NOAA stopped feeding (plan section 31)
              var oldAge = d.model === 'NWPS' ? d.nwps_age_hours : d.model === 'SWAN' ? d.swan_age_hours : null;
              var oldNote = typeof oldAge === 'number' && oldAge >= OLD_RUN_H
                ? ' · ' + Math.round(oldAge) + ' h old' : '';                      // an NWS office / PacIOOS that stopped (G41 K-7; §64)
              // the GFS table while the new run's analysis runs: the prior run's table or NOAA's split, said in a note (§77, §77c)
              var splitNote = d.model === 'GFS' && typeof d.split_note === 'string' && d.split_note ? ' · ' + d.split_note : '';
              // the note has its own span where the page has one: on phones the run text gives way first, an age note
              // stays whole (G41); a split note gives way to the station name (it is whole on the meta line and in the
              // tooltip: §77c), so the span says which one it holds (fw-split)
              var ageNote = pointNote + oldNote + splitNote;
              if (els.old) { text(els.old, ageNote.replace(/^ /, '')); els.old.hidden = !ageNote; els.old.classList.toggle('fw-split', !!splitNote); } else cyc += ageNote;
              writeLabel(els.title, label); text(els.cycle, cyc);
              if (noteFor !== null && noteFor !== st.station) note(null);
              if (!landed) { landed = true; notePending.splice(0).forEach(function (m) { note(m, null); }); }   // the notes that waited for a forecast
              if (els.title) els.title.title = label; if (els.cycle) els.cycle.title = els.old ? cyc + ageNote : cyc;
              setMeta(d.graph_header, oldNote + splitNote, d.kind === 'weather' ? d.weather : null, d.kind === 'weather' ? null : d.wind_source,
                d.calib_available === true ? { on: d.calib_on === true, live: d.calib_on === true && typeof d.calib_live === 'string' ? d.calib_live : '' } : null);   // the split note whole on the meta line too (§77c: the bar can cut it on phones)
              var landing = st.station + '|' + (d.model || st.model);         // once per station (or point) and model, not on a unit / zone change:
              // a model switch at the same station keeps the table's time position (the first row showing under the frozen
              // header stays the first row, by its time): read before the new table replaces the old one
              // the quiet switch to a new run (section 77d) keeps the hour in view the same way
              // and so does the Calibration checkbox (a new run can land with it)
              var flip = (d.calib_on === true) !== calibShown; calibShown = d.calib_on === true; cycleShown = d.graph_header && d.graph_header.cycle;
              var keep = d.table_html && (quiet || flip || landing !== revealedFor) && revealedFor !== null && revealedFor.split('|')[0] === st.station ? tablePlace() : null;
              if (d.table_html) els.table.innerHTML = d.table_html;           // the server's own table (build_html_table)
              else { clearNode(els.table); if (!d.error) { var p = doc.createElement('div'); p.className = 'text-muted'; p.textContent = 'No forecast available.'; els.table.appendChild(p); } }   // an error is said once, in its box (G22 K-5)
              if (els.summary) { if (d.summary_html) els.summary.innerHTML = d.summary_html; else clearNode(els.summary); }   // the day-by-day Summary (plan section 35)
              summaryAvail = !!(els.summary && d.summary_html);
              if (d.error && !d.table_html) showError(String(d.error), d.final ? null : retry || null);   // visible in both views, with Retry (a failed build is not cached; a land point's answer is final)
              else if (d.error) showError(String(d.error), null);
              else showError(null, null);
              graphs.setData(d.graph_data);
              applyPanels();
              if (!d.table_html) revealedFor = null;                           // an error answer: the next table is revealed again (G24 B-8)
              if (keep) { revealedFor = landing; revealPending = false; restorePlace(keep); }   // another model, the same station: the same hour stays in view
              else if (d.table_html && landing !== revealedFor) {               // another model's table starts at another hour (G41 B-1)
                revealedFor = landing; revealPending = true; panelScroll = {}; heldPlace = null; placeDue = null;
                if (panelKey() === 'summary') { els.body.scrollTop = 0; els.body.scrollLeft = 0; }   // another station's summary from its first day
              } else if ((quiet || flip) && d.table_html && !detailedShown()) {   // the new run (or the Calibration checkbox) while the detailed table is out of view (77d review P3-1)
                delete panelScroll.detailed;
                if (heldPlace) placeDue = heldPlace; else revealPending = true;
              }
              if (!restoreDue()) revealNow();
              syncSelects();
              // the page's other parts (the model overlay's valid-time zone and run line) follow the forecast on screen
              // ok: a forecast is on screen (a refused point - land, busy - is not; the page saves a new point only then)
              // final: the answer will not change (a point on land, sheltered water, no model data: the star cannot keep it)
              try { doc.dispatchEvent(new CustomEvent('allshore:forecast', { detail: { station: st.station, tz: d.tz_label || '', model: st.model, view: state.view,
                quiet: !!quiet, ok: !!d.table_html, kind: d.kind || 'swell', point: d.point || null, final: !!d.final, reason: d.reason || null,
                lat: typeof d.lat === 'number' && isFinite(d.lat) ? d.lat : null, lon: typeof d.lon === 'number' && isFinite(d.lon) ? d.lon : null } })); } catch (e) {}
            } }, saved: function () { return readJson(local, SETTINGS_KEY); } }, state);
    // a table waiting for its new run (section 77d) is asked for again the moment the tab is shown
    if (doc.addEventListener) doc.addEventListener('visibilitychange', function () { if (!doc.hidden) loader.wake(); });
    function syncSelects() {
      if (els.station && els.station.value !== state.station) els.station.value = state.station;
      if (els.tz) {
        els.tz.value = state.tz;
        if (els.tz.value !== state.tz && state.tz) { var o = doc.createElement('option'); o.value = state.tz; o.textContent = state.tz; els.tz.appendChild(o); els.tz.value = state.tz; }
      }
      if (els.unit && els.unit.value !== state.unit) els.unit.value = state.unit;
    }
    // What is on screen: the detailed table, the day-by-day summary or the graphs, and the toolbar groups that go
    // with each (the range buttons with the graphs, the Detailed | Summary buttons with a table that has a summary).
    function applyPanels() {
      var g = state.view === 'Graph', sum = !g && tableMode === 'summary' && summaryAvail;
      els.table.hidden = g || sum;
      if (els.summary) els.summary.hidden = !sum;
      if (els.graphs) els.graphs.hidden = !g;
      if (els.rangeBar) els.rangeBar.hidden = !g;
      if (els.modeBar) els.modeBar.hidden = g || !summaryAvail;
      if (!els.table.hidden) placeSticky();          // measured whenever the detailed table shows (hidden, it measures 0: G24 B-1)
    }
    // The detailed table, the summary and the graphs share the one scrolling body, and each keeps its own place in it,
    // down and sideways: a panel shown for the first time starts at its top left (the detailed table then goes to the
    // now row), and a panel shown again is where the visitor left it.
    function panelKey() { return state.view === 'Graph' ? 'graph' : (tableMode === 'summary' && summaryAvail ? 'summary' : 'detailed'); }
    function leavePanel() { var k = panelKey(); panelScroll[k] = { top: els.body.scrollTop || 0, left: els.body.scrollLeft || 0 }; if (k === 'detailed') holdPlace(); }
    function enterPanel() {
      if (panelKey() === 'detailed' && restoreDue()) return;
      var p = panelScroll[panelKey()]; els.body.scrollTop = p ? p.top : 0; els.body.scrollLeft = p ? p.left : 0;
    }
    function holdPlace() { var p = tablePlace(); if (p) heldPlace = p; }
    function detailedShown() { return state.view === 'Table' && fw.mode !== 'min' && tableMode === 'detailed'; }
    function restoreDue() {                                                      // true when the due hour was put back in view
      if (!placeDue || !detailedShown()) return false;
      var p = placeDue; placeDue = null; heldPlace = p; restorePlace(p); return true;
    }
    function setTableMode(m) {
      var next = m === 'summary' ? 'summary' : 'detailed', swap = next !== tableMode && state.view === 'Table' && summaryAvail;
      if (swap) leavePanel();
      tableMode = next;
      pressed(els.modeBar, 'data-mode', tableMode);
      if (readTableMode(session) !== tableMode) { try { session.setItem(TABLE_MODE_KEY, tableMode); } catch (e) {} }   // written on a choice only
      applyPanels();
      if (swap) enterPanel();
      if (tableMode === 'detailed') revealNow();
    }
    // The sticky Time column sits right of the sticky Date column: its left offset is the Date column's rendered width
    // (the page's CSS reads --date-w; it changes with the window's text size).
    function placeSticky() {
      var t = els.table.querySelector ? els.table.querySelector('table') : null;
      var c = t && t.querySelector ? t.querySelector('td.col-date') : null, w = 0;
      // the rendered (fractional) width, rounded down: a whole-pixel offsetWidth left a sliver of the scrolled cells
      // between the two frozen columns
      if (c && c.getBoundingClientRect) w = c.getBoundingClientRect().width || 0;
      if (!(w > 0) && c) w = c.offsetWidth || 0;
      if (t && t.style && w > 0) t.style.setProperty('--date-w', (Math.floor(w * 100) / 100) + 'px');
    }
    // The current hour's row is brought into view once per station or point: only in Table view, Detailed mode and
    // with the window open (deferred until then), just under the frozen header. The body alone scrolls.
    function revealNow() {
      if (!revealPending || state.view !== 'Table' || fw.mode === 'min' || tableMode !== 'detailed') return;
      revealPending = false;
      var row = els.table.querySelector ? els.table.querySelector('tr.now-row') : null; if (!row) return;
      var head = els.table.querySelector('thead'), hh = head && head.offsetHeight ? head.offsetHeight : 0;
      var rr = row.getBoundingClientRect ? row.getBoundingClientRect() : null, br = els.body.getBoundingClientRect ? els.body.getBoundingClientRect() : null;
      if (!rr || !br) return;
      var prev = row.previousElementSibling, ctx = prev && prev.offsetHeight ? prev.offsetHeight : (row.offsetHeight || 0);   // one row of context above the now row: its own height (G24 re-check RC-10)
      els.body.scrollTop = Math.max(0, (rr.top - br.top) + els.body.scrollTop - hh - ctx);
    }
    // The table's place as a time: the first row showing under the frozen header (its time stamp, how far its top
    // sits below the header's bottom, the sideways scroll); null when the detailed table is not on screen or has no
    // stamped rows. restorePlace puts the row of that time (else the next one, else the last) back at that offset, so a
    // switch between the models of one station (GFS, GFS (Bulletin), SWAN, NWPS: their tables start at different
    // hours and hold different numbers of rows) leaves the same hours in view for comparing.
    function tablePlace() {
      if (state.view !== 'Table' || fw.mode === 'min' || tableMode !== 'detailed' || !els.table.querySelectorAll) return null;
      var rows = els.table.querySelectorAll('tr[data-t]'); if (!rows || !rows.length) return null;
      var head = els.table.querySelector('thead'), hh = head && head.offsetHeight ? head.offsetHeight : 0;
      var br = els.body.getBoundingClientRect ? els.body.getBoundingClientRect() : null; if (!br) return null;
      var top = br.top + hh;
      for (var i = 0; i < rows.length; i++) {
        var rr = rows[i].getBoundingClientRect ? rows[i].getBoundingClientRect() : null;
        if (rr && rr.bottom > top) return { t: rows[i].getAttribute('data-t') || '', offset: rr.top - top, left: els.body.scrollLeft || 0 };
      }
      return null;
    }
    function restorePlace(place) {
      var rows = els.table.querySelectorAll ? els.table.querySelectorAll('tr[data-t]') : null; if (!rows || !rows.length) return;
      var row = rows[rows.length - 1];
      for (var i = 0; i < rows.length; i++) { if ((rows[i].getAttribute('data-t') || '') >= place.t) { row = rows[i]; break; } }   // ISO stamps compare as text
      var head = els.table.querySelector('thead'), hh = head && head.offsetHeight ? head.offsetHeight : 0;
      var rr = row.getBoundingClientRect ? row.getBoundingClientRect() : null, br = els.body.getBoundingClientRect ? els.body.getBoundingClientRect() : null;
      if (!rr || !br) return;
      els.body.scrollTop = Math.max(0, (rr.top - br.top) + (els.body.scrollTop || 0) - hh - place.offset);
      els.body.scrollLeft = place.left;
    }
    function setView(v) {
      var next = v === 'Graph' ? 'Graph' : 'Table', swap = next !== state.view;
      if (swap) leavePanel();
      state.view = next;
      pressed(els.viewBar, 'data-view', state.view);
      var g = state.view === 'Graph';
      applyPanels();
      if (swap) enterPanel();                                                    // the graphs from their top the first time
      loader.sync();
      if (!g) revealNow();
      return g ? graphs.show() : Promise.resolve();
    }
    // the element to give the focus back to: on screen, or none (a favourites button is hidden with its list)
    function visible(el) { return !!el && el.isConnected !== false && el.offsetParent !== null && el !== doc.body; }
    function expand() {
      if (fw.mode === 'min') { fw.opener = visible(doc.activeElement) ? doc.activeElement : null; fw.expand(); }
      if (state.view === 'Graph') graphs.show();
      if (els.header && els.header.focus) els.header.focus({ preventScroll: true });
    }
    function minimise() {
      var back = visible(fw.opener) ? fw.opener : els.trigger;
      fw.minimise();
      if (back && back.focus) try { back.focus({ preventScroll: true }); } catch (e) {}
      fw.opener = null;
    }
    // controls
    if (els.min) els.min.addEventListener('click', function () { if (fw.mode === 'min') expand(); else minimise(); });
    if (els.max) els.max.addEventListener('click', function () { if (fw.mode === 'min') { fw.prev = 'max'; expand(); } else { fw.toggleMax(); if (state.view === 'Graph') graphs.resize(); } });
    if (els.header) els.header.addEventListener('click', function (e) {
      if (fw.mode === 'min' && !(e.target && e.target.closest && e.target.closest('button, .station-results'))) expand();
    });
    if (els.viewBar) els.viewBar.addEventListener('click', function (e) { var b = e.target && e.target.closest ? e.target.closest('[data-view]') : null; if (b) setView(b.getAttribute('data-view')); });
    if (els.modelBar) els.modelBar.addEventListener('click', function (e) { var b = e.target && e.target.closest ? e.target.closest('[data-model]') : null; if (b) loader.load({ model: modelOf(b.getAttribute('data-model')) }); });
    if (els.modeBar) els.modeBar.addEventListener('click', function (e) { var b = e.target && e.target.closest ? e.target.closest('[data-mode]') : null; if (b) setTableMode(b.getAttribute('data-mode')); });
    // only what was changed is written over the saved settings: the Calibration checkbox never saves a zone that came
    // with a link or a map pick, and a zone change in one tab never undoes the checkbox set in another
    function saveSettings(change) { writeJson(local, SETTINGS_KEY, Object.assign(readJson(local, SETTINGS_KEY), change || { tz: state.tz, unit: state.unit })); }
    // the settings are saved BEFORE the load, so the address bar names nothing a reload would not assume anyway
    if (els.tz) els.tz.addEventListener('change', function () { state.tz = els.tz.value || ''; saveSettings(); loader.load({}); });
    if (els.unit) els.unit.addEventListener('change', function () { state.unit = isUnit(els.unit.value) ? els.unit.value : 'US'; saveSettings(); loader.load({}); });
    doc.addEventListener('allshore:station', function (e) {
      var det = e.detail || {}, sid = String(det.sid || ''); if (!sid) return;
      var next = { station: sid }; if (det.source === 'map') next.tz = '';    // a map pick goes back to Buoy Local, as before
      loader.load(next);
      syncSelects();                                                            // the selects show the new state at once, not after the fetch
      expand();
    });
    // Escape acts on the window holding the focus, else on the one in front (.fw-front: the window touched or opened
    // last), else the station windows in a fixed order: wind, tide, live (G35 B-2: after a link put the forecast window
    // in front, Escape closed the live window behind it). The forecast window is minimised, never closed.
    var stationWins = [[$('windWin'), opts.windOpen, opts.closeWindPanel], [$('tideWin'), opts.tideOpen, opts.closeTidePanel],
      [$('liveBuoyPanel'), opts.liveOpen, opts.closeLivePanel]];
    doc.addEventListener('keydown', function (e) {
      if (e.key !== 'Escape') return;
      var act = doc.activeElement, i, w;
      var open = function (w) { return !!(w[1] && w[1]()); };
      var holds = function (el) { return !!(el && act && el.contains && el.contains(act)); };
      var inFront = function (el) { return !!(el && el.classList && el.classList.contains('fw-front')); };
      var fwOpen = fw.mode !== 'min';
      if (fwOpen && holds(els.win)) { minimise(); return; }
      for (i = 0; i < stationWins.length; i++) { w = stationWins[i]; if (open(w) && holds(w[0])) { if (w[2]) w[2](); return; } }
      if (fwOpen && inFront(els.win) && stationWins.some(open)) { minimise(); return; }
      for (i = 0; i < stationWins.length; i++) { w = stationWins[i]; if (open(w) && inFront(w[0])) { if (w[2]) w[2](); return; } }
      for (i = 0; i < stationWins.length; i++) { w = stationWins[i]; if (open(w)) { if (w[2]) w[2](); return; } }
    });
    var settings = createSettings({ button: $('settingsBtn'), panel: $('settingsPanel'), document: doc, focusFirst: function () { if (els.tz && els.tz.focus) els.tz.focus(); } });
    // the layer legend's panel under its key button (plan section 54): the same toggle; closed on every load, never remembered
    var legend = createSettings({ button: $('legendBtn'), panel: $('legendPanel'), document: doc, focusFirst: function () {
      var lp = $('legendPanel'), first = lp && lp.querySelector ? lp.querySelector('input') : null;
      if (first && first.focus) first.focus();
    } });
    // start
    // Without a station in the address or a default, the <head> may be choosing the station nearest the visitor's IP
    // address (window.__early.station, plan section 46): the first load waits for it (its request has started by
    // then), and so does the address bar. A load the viewer caused meanwhile (a pick, a setting) wins: the race's
    // answer is then dropped.
    var urlStation = ''; try { urlStation = (new URLSearchParams(search).get('station') || '').trim(); } catch (e) {}
    var earlyStation = opts.early && opts.early.station;
    var deferred = !initial.inline && !urlStation && !dflt && !!earlyStation && typeof earlyStation.then === 'function';
    holdUrl = deferred;
    syncSelects();
    setTableMode(tableMode);                                                     // the buttons show the tab's preference before the first forecast
    setView(state.view);
    // (a page rendered by the server is never calibrated: with the checkbox on, the calibrated table is asked for)
    if (initial.inline && !initial.om_url && !(state.calib && initial.calib_available)) {          // a land point's inline answer has no table (section 91c): load it
      loader.seed({ table_html: initial.error ? null : (els.table.innerHTML.trim() || null), graph_data: initial.graph_data || null, graph_header: initial.graph_header || null,
        error: initial.error || null, model: initial.model, swan_available: initial.swan_available, nwps_available: initial.nwps_available, nwps_age_hours: initial.nwps_age_hours, swan_age_hours: initial.swan_age_hours, wind_complete: initial.wind_complete,
        gfsb_available: initial.gfsb_available, split: initial.split, split_note: initial.split_note, calib_available: initial.calib_available,   // the bar and the note follow the server's inline answer (G48 B P2-1 / P2-2)
        point: initial.point || null, final: !!initial.final, reason: initial.reason || null, summary_html: initial.summary_html || null });
    } else if (deferred) {
      Promise.resolve(earlyStation).then(function (sid) { return typeof sid === 'string' && sid.trim() ? sid.trim() : '51201'; }, function () { return '51201'; })   // (G32 A-P3-4)
        .then(function (sid) {
          if (loader.started()) return;
          state.station = sid; syncSelects(); holdUrl = false;
          // the picker names the race's station at once, not the server's 51201 until the forecast is in (G32 B-12)
          try { doc.dispatchEvent(new CustomEvent('allshore:stationshown', { detail: { station: sid } })); } catch (e) { /* old browser */ }
          loader.load({});
        });
    } else loader.load({});
    app = { state: state, loader: loader, window: fw, graphs: graphs, settings: settings, legend: legend, setView: setView, setTableMode: setTableMode,
      tableMode: function () { return tableMode; }, expand: expand, minimise: minimise, note: note, els: els };
    earlyNotes.splice(0).forEach(function (n) { note(n[0], n[1]); });
    return app;
  }

  window.AllshoreForecast = {
    init: init, createLiveWindow: createLiveWindow, createTideWindow: createTideWindow, createWindWindow: createWindWindow,
    pointId: pointId, parsePointId: parsePointId, isPointId: isPointId, pointLabel: pointLabel, fmtPoint: fmtPoint, cleanName: cleanName,
    createPointStore: createPointStore, POINTS_MAX: POINTS_MAX, writeLabel: writeLabel, zoneLabel: zoneLabel,
    load: function (next) { return app ? app.loader.load(next) : Promise.resolve(null); },
    // a station's forecast fetched and kept, not shown (a map pick goes back to Buoy Local, as allshore:station does)
    prefetch: function (sid) { return app ? app.loader.prefetch({ station: String(sid), tz: '' }) : Promise.reject(new Error('no forecast window')); },
    note: function (msg, sid) { if (app) app.note(msg, sid); else if (msg) earlyNotes.push([msg, sid]); },   // said before init: kept for it
    expand: function () { if (app) app.expand(); },
    minimise: function () { if (app) app.minimise(); },
    getMode: function () { return app ? app.window.mode : null; },
    getState: function () { return app ? Object.assign({}, app.state) : null; },
    _internals: {
      weatherSpecs: weatherSpecs, weatherLabel: weatherLabel, compass16: compass16, WEATHER_MODELS: WEATHER_MODELS,
      SETTINGS_KEY: SETTINGS_KEY, DEFAULT_KEY: DEFAULT_KEY, DEFAULT_ID: DEFAULT_ID, WINDOW_KEY: WINDOW_KEY, RANGE_KEY: RANGE_KEY, CACHE_MAX: CACHE_MAX, CACHE_TTL_MS: CACHE_TTL_MS, MIN_SIZE: MIN_SIZE, PHONE_QUERY: PHONE_QUERY,
      resolveInitialState: resolveInitialState, queryFor: queryFor, urlFor: urlFor, keyOf: keyOf,
      clampGeometry: clampGeometry, resizeGeometry: resizeGeometry, dateTick: dateTick, rowAt: rowAt, rowMode: rowMode, slotted: slotted, periodFloor: periodFloor, swellKeys: swellKeys, readJson: readJson, writeJson: writeJson, shortCycle: shortCycle, modelOf: modelOf, parseLabel: parseLabel, rangeWindow: rangeWindow,
      TABLE_MODE_KEY: TABLE_MODE_KEY, readTableMode: readTableMode, hasSky: hasSky, skyOf: skyOf, skyBands: skyBands, viewRange: viewRange, makeNightShade: makeNightShade, dirTick: dirTick,
      createLoader: createLoader, needsOm: needsOm, WEATHER_API: WEATHER_API, OM_BUSY: OM_BUSY, OM_DOWN: OM_DOWN, OM_BODY_MAX: OM_BODY_MAX, OM_HELD_MAX: OM_HELD_MAX, OM_HELD_MS: OM_HELD_MS, OM_TIMEOUT_MS: OM_TIMEOUT_MS, OM_RETRY_MS: OM_RETRY_MS, OM_FAIL_API: OM_FAIL_API, POST_AGAIN: POST_AGAIN, POST_PAUSE_MS: POST_PAUSE_MS, POST_PAUSE_MAX_MS: POST_PAUSE_MAX_MS, postPause: postPause, ttlOf: ttlOf, recheckMs: recheckMs, recheckAfter: recheckAfter, RECHECK_SOON_MS: RECHECK_SOON_MS, RECHECK_LATE_MS: RECHECK_LATE_MS, RECHECK_MAX_MS: RECHECK_MAX_MS, BUSY_TRIES: BUSY_TRIES, BUSY_WAIT_MS: BUSY_WAIT_MS, createForecastGraphs: createForecastGraphs, FloatingWindow: FloatingWindow, createSettings: createSettings, PANEL_OPEN: PANEL_OPEN,
      createLiveWindow: createLiveWindow, LIVE_WINDOW_KEY: LIVE_WINDOW_KEY, createStationWindow: createStationWindow,
      createTideWindow: createTideWindow, TIDE_WINDOW_KEY: TIDE_WINDOW_KEY, createWindWindow: createWindWindow, WIND_WINDOW_KEY: WIND_WINDOW_KEY,
      STATION_STALE_MS: STATION_STALE_MS, REFRESH_TITLE: REFRESH_TITLE, REFRESH_FAILED: REFRESH_FAILED,
      NWPS_STALE_H: NWPS_STALE_H, OLD_RUN_H: OLD_RUN_H, POINTS_KEY: POINTS_KEY, POINT_NAME_MAX: POINT_NAME_MAX, STALE_H: STALE_H, readPoints: readPoints, dayStarts: dayStarts, noonStarts: noonStarts,
      app: function () { return app; }
    }
  };
})();
