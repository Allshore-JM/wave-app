from flask import Flask, render_template, request, send_file, jsonify, abort
from html import escape as html_escape
import requests
import json
import copy
import os
from datetime import datetime, timedelta
import pytz
# TimezoneFinder is imported lazily to avoid heavy startup cost on Render.
from calendar import monthrange
import calendar
from bs4 import BeautifulSoup
import re
import math
import functools
from collections import OrderedDict
import time
import threading
import http.client
import xml.etree.ElementTree as ET
import buoy_sources
import point_forecast
import gfs_bulletins
import gfs_calib                  # the GFS table's calibration factors (the Calibration checkbox)
import gfs_calib_live             # ... and their live part: the next hours follow the buoys
import gfs_calib_period           # ... and their period part
import sky
import tide_global              # plain json / math at import: numpy only on a worldwide window (tide_global._prep)
import tide_sources
import chain_tls
import cwa_tls
import wind_keyed
import wind_sources
import alert_sources
import wave_pools                 # the wave pools layer (plan section 119)
import weather_sources
import rrfs_wind

app = Flask(__name__)

# Unlinked reef bathymetry assessment page (key-gated, noindex; see bigwave_reef.py)
from bigwave_reef import bp as reef_bp
app.register_blueprint(reef_bp)

# --- Jinja filter: format a datetime in a given IANA time zone ---
from datetime import datetime, timezone
import pytz  # keeping your existing library

# A zone as a visitor reads it ("Etc/GMT+11" -> "UTC-11"; G22 R-A17). point_forecast is imported above.
app.add_template_filter(lambda name: point_forecast.zone_label(name), "zone_label")

@app.template_filter("in_tz")
def jinja_in_tz(dt, tz_name, fmt="%b %d, %Y %I:%M %p"):
    """
    Format dt (aware/naive/ISO string) in tz_name. Naive is treated as UTC.
    tz_name should be an IANA name like 'Pacific/Honolulu'.
    """
    # Accept strings (prefer ISO 8601, fallback to "YYYYMMDD HH" seen in Cycle lines)
    if isinstance(dt, str):
        # Try ISO first
        try:
            if dt.endswith("Z"):
                dt = datetime.fromisoformat(dt[:-1] + "+00:00")
            else:
                dt = datetime.fromisoformat(dt)
        except Exception:
            # Try a Cycle-like "YYYYMMDD HH" pattern
            try:
                import re
                m = re.search(r"(\d{8})\s+(\d{2})", dt)
                if m:
                    dt = datetime.strptime(m.group(1) + " " + m.group(2), "%Y%m%d %H")
                    dt = dt.replace(tzinfo=timezone.utc)
                else:
                    return dt  # give up; return as-is
            except Exception:
                return dt  # return as-is if unparseable

    # Treat naive as UTC
    if getattr(dt, "tzinfo", None) is None:
        dt = dt.replace(tzinfo=timezone.utc)

    # Resolve target tz
    try:
        tz = pytz.timezone(tz_name or "UTC")
    except Exception:
        tz = pytz.utc

    return dt.astimezone(tz).strftime(fmt)


# Lazy TimezoneFinder instance
tz_finder = None


_TZ_FINDER_LOCK = threading.Lock()


def get_tz_finder():
    """The TimezoneFinder instance (built once; ~1-2 s and tens of MB, so the live-buoy warm-up
    loads it off the request path and a request racing it waits rather than building a second)."""
    global tz_finder
    if tz_finder is None:
        with _TZ_FINDER_LOCK:
            if tz_finder is None:
                from timezonefinder import TimezoneFinder
                tz_finder = TimezoneFinder()
    return tz_finder

# Caches
STATION_META = None          # station_id -> {name, lat, lon}
STATION_COORDS = None        # station_id -> {lat, lon}
STATION_TZ = None            # station_id -> IANA tz name (precomputed nearest-civil)
BULLET_STATIONS = None
stations_data_cache = None

# NOAA URLs
NOAA_BASE = "https://nomads.ncep.noaa.gov/pub/data/nccf/com/gfs/prod"
# NOAA's copy of the same GFS directory tree on AWS Open Data (NODD), no per-address rate limit. NOMADS refused the
# production server's address on 2026-10-11 and every GFS forecast said "No recent run found" (section 40). From the
# 2026-10-22 18Z run on the copy holds only run ARCHIVES under wave/station/ (the per-station .bull files answer 404
# there), so the bulletins are read from the run's bulletin archive by byte range (gfs_bulletins, plan section 53),
# NOMADS's per-station files second. The run probe asks for the archive first.
NOAA_BUCKET = "https://noaa-gfs-bdp-pds.s3.amazonaws.com"
# NOMADS_DISABLED=1 skips NOMADS entirely (a diagnostic: shows what the site serves while NOMADS refuses us).
NOMADS_DISABLED = os.environ.get("NOMADS_DISABLED", "") == "1"
# BULL_ARCHIVE=0 skips the archive (a diagnostic: the bulletins and the run probe from NOMADS alone).
BULL_ARCHIVE = os.environ.get("BULL_ARCHIVE", "1") != "0"


def _host(url: str) -> str:
    return url.split("/")[2] if url.count("/") >= 2 else url

# ---------------------- HTTP session, logging, caches (Phase 2a) ----------------
import time
import logging
import threading
import hashlib
import struct
import socket
from requests.adapters import HTTPAdapter
try:
    from urllib3.util.retry import Retry
except Exception:  # pragma: no cover - urllib3 always present with requests
    Retry = None

# Configure only our own logger (don't call basicConfig, which mutates the root
# logger and can interfere with gunicorn's logging depending on import order).
logger = logging.getLogger("waveapp")
if not logger.handlers:
    _log_handler = logging.StreamHandler()
    _log_handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logger.addHandler(_log_handler)
logger.setLevel(logging.INFO)
logger.propagate = False
# The live-buoy providers log their refreshes (timings, failures) to their own logger, which
# had no handler of its own: route it to the same stream so the lines reach the host's log.
_providers_logger = logging.getLogger("buoy_sources")
if not _providers_logger.handlers:
    _providers_logger.addHandler(logger.handlers[0])
_providers_logger.setLevel(logging.INFO)
_providers_logger.propagate = False


def _build_http_session() -> requests.Session:
    """A shared session with connection pooling + automatic retries/backoff."""
    s = requests.Session()
    if Retry is not None:
        retry = Retry(
            total=2, connect=2, read=2, backoff_factor=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset(["GET", "HEAD"]),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=16)  # 3 concurrent buoy taps x 5 files
        s.mount("https://", adapter)
        s.mount("http://", adapter)
        cwa_tls.mount(s, max_retries=retry)        # Taiwan CWA's chain: without the strict X.509 flag (cwa_tls.py)
        chain_tls.mount(s, max_retries=retry)      # two WIS2 nodes' missing intermediates (chain_tls.py, section 73)
    else:
        cwa_tls.mount(s)
        chain_tls.mount(s)
    return s


HTTP = _build_http_session()

# The trust list (plan section 57). Every HTTPS request verifies against certifi's list (requests'
# default); requirements.txt pins certifi >= 2026.10.23, the release after eMudhra's compromised
# intermediates (October 2026) left Mozilla's list. Section 47's extra emSign root is gone: PacIOOS
# now serves a Let's Encrypt chain. /healthz "tls" reports certifi's version and whether a request of this
# process verifies against certifi's file once requests has applied the environment (REQUESTS_CA_BUNDLE or
# CURL_CA_BUNDLE replace it; SSL_CERT_FILE does not touch requests and is listed for information).
_CA_ENV_VARS = ("REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE", "SSL_CERT_FILE")


def _tls_health():
    """certifi's version, whether requests' effective CA file is certifi's, and the CA variables set on the host."""
    out = {"certifi": None, "bundle_is_certifi": None,
           "env_override": sorted(k for k in _CA_ENV_VARS if os.environ.get(k))}
    try:
        import certifi
        out["certifi"] = getattr(certifi, "__version__", None)
        ca = requests.Session().merge_environment_settings("https://example.com/", {}, None, None, None)["verify"]
        bundle = requests.certs.where() if ca is True else ca
        out["bundle_is_certifi"] = (isinstance(bundle, str) and os.path.normcase(os.path.abspath(bundle))
                                    == os.path.normcase(os.path.abspath(certifi.where())))
    except Exception as exc:
        out["error"] = repr(exc)
    return out


logger.info("TLS trust list: %s", _tls_health())


# Single lock guarding the in-memory caches (gunicorn serves multiple threads).
_CACHE_LOCK = threading.Lock()


def _fresh(ts: float, ttl: int) -> bool:
    return (time.time() - ts) < ttl


def _evict_oldest(cache: dict, max_entries: int) -> None:
    """Drop oldest entries until len <= max_entries. Caller must hold _CACHE_LOCK.

    Works for caches keyed by dicts carrying either a 'ts' or 'timestamp' field.
    """
    while len(cache) > max_entries:
        oldest = min(cache, key=lambda k: cache[k].get("ts", cache[k].get("timestamp", 0)))
        cache.pop(oldest, None)


def _json_cached(data, max_age: int, cdn_cache_control: str = "no-store"):
    """JSON response with ETag + Cache-Control; honors If-None-Match -> 304.

    The browser policy is `public, max-age`; the EDGE policy defaults to no-store, because a
    shared cache would serve one visitor's copy to everyone for the full max-age and skip the
    origin call that keeps live buoy data current. Routes whose data is static opt in by
    passing an explicit CDN-Cache-Control value.

    If-None-Match is matched per RFC 7232: tolerates the ``W/`` weak prefix, a
    comma-separated list of tags, and the ``*`` wildcard, so a CDN in front
    (Render fronts requests with Cloudflare) that rewrites the validator still
    revalidates to 304 instead of re-sending the full body.
    """
    payload, etag = _json_payload_and_etag(data)
    return _json_cached_bytes(payload, etag, max_age, {"CDN-Cache-Control": cdn_cache_control})


def _json_payload_and_etag(data):
    """The one serialization used for every cached JSON route (compact, sorted keys) and its
    strong ETag. Kept separate so a caller can serialize once and reuse the bytes."""
    payload = json.dumps(data, separators=(",", ":"), sort_keys=True)
    return payload, hashlib.md5(payload.encode("utf-8")).hexdigest()


def _json_cached_bytes(payload: str, etag: str, max_age: int, extra_headers=None):
    """Response for an already-serialized JSON payload + ETag (If-None-Match -> 304).
    `extra_headers` (e.g. CDN-Cache-Control) are set on BOTH the 200 and the 304, so a
    revalidation can never hand a shared cache a longer lifetime than the full response."""
    inm = request.headers.get("If-None-Match", "")
    supplied = []
    for tok in inm.split(","):
        tok = tok.strip()
        if not tok:
            continue
        if tok.startswith("W/"):
            tok = tok[2:]
        supplied.append(tok.strip().strip('"'))
    matched = inm.strip() == "*" or etag in supplied

    # Keep Content-Type identical across 200 and 304 (RFC 7232).
    if matched:
        resp = app.response_class(status=304, mimetype="application/json")
    else:
        resp = app.response_class(payload, mimetype="application/json")
    resp.headers["Cache-Control"] = f"public, max-age={max_age}"
    resp.headers["ETag"] = f'"{etag}"'
    for k, v in (extra_headers or {}).items():
        resp.headers[k] = v
    return resp


def _station_list_answer(payload: str, etag: str):
    """A committed station list (tide or wind stations). Its address never changes, so it is never kept without
    asking: the browser asks again on every page load and gets a 304 while the list is unchanged; the edge keeps
    nothing. (A 6-hour max-age kept a pre-deploy list in browsers for hours after the list grew: section 39 5e.)"""
    resp = _json_cached_bytes(payload, etag, 0, {"CDN-Cache-Control": "no-store"})
    resp.headers["Cache-Control"] = "public, no-cache"
    return resp


# ---------------------------------------------------------------------------------------------
# Response cache policy. Render's edge cache ("All files" mode) stores any header-less 200 for
# 120 min and 404s for 3 min, so EVERY response must say what it is. Default: not shareable.
# Routes that are safe to share opt in explicitly with public max-age (+ CDN-Cache-Control).
# ---------------------------------------------------------------------------------------------
_DEFAULT_CACHE_CONTROL = "private, max-age=0, no-transform"   # Render's documented "don't cache"


@app.after_request
def _default_cache_policy(resp):
    if "Cache-Control" not in resp.headers:
        resp.headers["Cache-Control"] = _DEFAULT_CACHE_CONTROL
    return resp


# /api/buoys/live-stations at the edge: BYPASS unless LIVE_STATIONS_EDGE_TTL gives a number of
# seconds (0 = no-store; capped at LIVE_STATIONS_EDGE_TTL_MAX). Since the lists are refreshed in
# the background (plan section 36) an edge HIT no longer skips a refresh an origin request
# would have triggered, so a short fixed lifetime is safe; a PARTIAL answer (a provider still
# warming up) is never stored anywhere.
LIVE_STATIONS_BROWSER_MAX_AGE = 900
LIVE_STATIONS_EDGE_TTL_MAX = 300


def _live_stations_edge_ttl() -> int:
    """Whole seconds the edge may keep a complete live-stations answer (0 = do not store)."""
    raw = os.environ.get("LIVE_STATIONS_EDGE_TTL", "0").strip()
    try:
        ttl = int(float(raw))
    except (ValueError, OverflowError):      # 'abc', 'inf', 'nan'
        return 0
    return max(0, min(LIVE_STATIONS_EDGE_TTL_MAX, ttl))


# ---------------------------------------------------------------------------------------------
# Optional model-overlay animations (NOAA GFS-Wave frames rendered by tools/model_frames and
# served from object storage). Off unless MODEL_OVERLAYS=1: with the flag unset the page is
# byte-identical to the pre-feature page (tests/test_overlay_flag.py replays a golden).
# ---------------------------------------------------------------------------------------------
OVERLAY_ASSET_VERSION = "2.38.0"          # bump on every change to static_overlay/* (immutable URLs)
OVERLAY_MODELS = ("gfswave", "ecmwf", "rrfs")   # the models the overlay panel can offer (plan section 43; each has a frames job;
                                              # rrfs: NOAA RRFS, Wind speed only, regional: plan section 99 D)
_OVERLAY_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static_overlay")
_OVERLAY_ASSETS = {"overlay.js": "application/javascript", "overlay.css": "text/css",
                   # the speed selector's illustrations (plan section 37; the owner's art)
                   "snail.png": "image/png", "fish.png": "image/png", "shark.png": "image/png",
                   "terrain_half.png": "image/png"}   # the isobars' high-ground mask (section 46, fix round 3)


def _model_overlays_enabled() -> bool:
    return os.environ.get("MODEL_OVERLAYS", "0") == "1"


def _model_frames_base() -> str:
    return os.environ.get("MODEL_FRAMES_BASE", "").rstrip("/")


def _overlay_models() -> list:
    """The models the panel offers, from MODEL_OVERLAY_MODELS (comma list, in order; the first is the default): known
    names only, deduplicated; unset, empty or all unknown -> the GFS frames alone (no dropdown)."""
    out = []
    for name in os.environ.get("MODEL_OVERLAY_MODELS", "").split(","):
        name = name.strip().lower()
        if name in OVERLAY_MODELS and name not in out:
            out.append(name)
    return out or [OVERLAY_MODELS[0]]


def _sst_overlay_enabled() -> bool:
    """SST_OVERLAY=1: the overlay dropdown offers "Sea surface temperature" (plan section 44: the daily NASA MUR tiles
    published by tools/model_frames/sst.py under the frames bucket's sst/v1/). Off by default: the client ships first, the
    setting goes on once a day is live."""
    return os.environ.get("SST_OVERLAY", "0") == "1"


def _sst_anomaly_enabled() -> bool:
    """SST_ANOMALY=1 (with SST_OVERLAY=1): the SST panel's "Anomalies" box (the day's departure from NOAA's 1991-2020
    average, the manifest's anomaly block published by tools/model_frames/sst.py). Off by default: on once a day with
    an anomaly is live."""
    return _sst_overlay_enabled() and os.environ.get("SST_ANOMALY", "0") == "1"


def _radar_overlay_enabled() -> bool:
    """RADAR_OVERLAY=1: the overlay dropdown offers "Radar" (plan section 85: NOAA MRMS and EUMETNET OPERA published by
    tools/model_frames/radar.py under radar/v1/). Off by default."""
    return os.environ.get("RADAR_OVERLAY", "0") == "1"


def _rrfs_precip_enabled() -> bool:
    """RRFS_PRECIP=1: the overlay dropdown offers "Precipitation" (plan section 102 A: RRFS's typed hourly precipitation
    frames under rrfs/v1/frames/), shown only when RRFS is among MODEL_OVERLAY_MODELS. Off by default."""
    return os.environ.get("RRFS_PRECIP", "0") == "1"


def _rrfs_precip_total_enabled() -> bool:
    """RRFS_PRECIP_TOTAL=1 (with RRFS_PRECIP=1): the dropdown also offers "Precipitation total", summed in the browser from
    the hourly precipitation frames from the hour now in progress to the slider time (plan section 102 B1). Off by default."""
    return os.environ.get("RRFS_PRECIP_TOTAL", "0") == "1"


def _bathy_overlay_enabled() -> bool:
    """BATHY_OVERLAY=1: the overlay dropdown offers "Bathymetry" (plan section 93b: the depth tiles published by
    tools/bathy/build_bathy.py under the frames bucket's static/bathy/). Off by default: the client ships first, the setting
    goes on once checked on the test site."""
    return os.environ.get("BATHY_OVERLAY", "0") == "1"


def _jet_overlay_enabled() -> bool:
    """JET_OVERLAY=1: the overlay dropdown offers "Jet stream" for GFS and ECMWF (plan section 106: 250 hPa wind speed as
    jet cores with particles and 250 hPa height contours, the frames job's jet / jdir / jhgt fields) and the settings gear
    its "Height contours" row. Off by default: on once checked on the test site."""
    return os.environ.get("JET_OVERLAY", "0") == "1"


def _sat_overlay_enabled() -> bool:
    """ALT_OVERLAY=1: the overlay dropdown offers "Satellite waves" (plan section 81: the altimeter wave-height chunks
    published by tools/model_frames/alt.py under alt/v1/) and wave height gets its "Satellite readings" box. Off by
    default: on once the job's data is live."""
    return os.environ.get("ALT_OVERLAY", "0") == "1"


def _swell_overlay_enabled() -> bool:
    """SARSWELL=1 (with ALT_OVERLAY=1): the satellite layer's Heights | Swell switch (the Sentinel-1 swell chunks of
    tools/model_frames/sarswell.py under sarswell/v1/). Off by default: on once its data is live."""
    return _sat_overlay_enabled() and os.environ.get("SARSWELL", "0") == "1"


def _grid_overlay_enabled() -> bool:
    """ALT_GRID=1 (with ALT_OVERLAY=1): the satellite layer's "Gridded map" box (plan section 82: Copernicus Marine's
    level-4 gridded wave height of tools/model_frames/altgrid.py under altgrid/v1/). Off by default: on once its data
    is live."""
    return _sat_overlay_enabled() and os.environ.get("ALT_GRID", "0") == "1"


def _coast_base() -> str:
    """An explicit home for the GSHHG coast data (tools/coast) used by the map tools' swell exposure (plan section
    29): env COAST_BASE. Without it the page takes the data published beside the model frames, derived inside the
    overlay's gated block (so the frames address still never changes a page with the overlay off). Neither = no
    exposure tool."""
    return os.environ.get("COAST_BASE", "").rstrip("/")


def _places_base() -> str:
    """An explicit home for the location aids' data (tools/places: borders and city names, plan section 51): env
    PLACES_BASE. Without it the page takes static/places/v1 beside the model frames, derived inside the overlay's
    gated block like the coast data (so the frames address never changes a page with the overlay off). Neither = the
    gear rows still show, nothing is drawn."""
    return os.environ.get("PLACES_BASE", "").strip().rstrip("/")


def _geo_base() -> str:
    """The geo Worker (tools/geo, plan section 46): env GEO_BASE, e.g. https://geo.allshoresurf.com. With it the page
    opens at the visitor's area (the station nearest the IP address) when the address names no station and the
    visitor set no default; empty = the page opens as before (Hawaii, 51201)."""
    return os.environ.get("GEO_BASE", "").strip().rstrip("/")


def _versioned_asset(directory: str, assets: dict, name: str, version: str):
    """A whitelisted static file, immutable at a versioned URL (?v=): only the version this build
    ships is served (any other ?v is a 404 nothing may cache); the path must stay inside `directory`."""
    if request.args.get("v") != version:
        resp = jsonify({"error": "not found"})
        resp.headers["Cache-Control"] = "no-store"
        return resp, 404
    target = os.path.realpath(os.path.join(directory, name))
    if not target.startswith(os.path.realpath(directory) + os.sep) or not os.path.isfile(target):
        return jsonify({"error": "not found"}), 404
    resp = send_file(target, mimetype=assets[name], conditional=True)
    resp.headers["Cache-Control"] = "public, max-age=31536000, immutable"
    resp.headers["CDN-Cache-Control"] = "max-age=31536000"
    resp.headers["X-Content-Type-Options"] = "nosniff"
    return resp


@app.route("/overlay/<name>")
def overlay_asset(name):
    """The overlay's static files (the module, its stylesheet and the speed selector's three illustrations),
    immutable at a versioned URL (?v=): only while the feature is on, and only for the version this build
    ships (any other ?v is a 404 nothing may cache)."""
    if not _model_overlays_enabled() or name not in _OVERLAY_ASSETS:
        abort(404)                                            # the same default 404 the site gives any unknown path
    return _versioned_asset(_OVERLAY_DIR, _OVERLAY_ASSETS, name, OVERLAY_ASSET_VERSION)


# The ECMWF notice the map credit links ("Overlay: ECMWF CC BY 4.0"; owner, G30-4): ECMWF's open-data terms
# (https://apps.ecmwf.int/datasets/licences/general/) and CC BY 4.0 section 3(a) ask for the copyright, the source, the
# licence with its link, ECMWF's disclaimer and an indication of the changes made. The same text as the ECMWF job's
# manifest credit (tools/model_frames/ecmwf.py ATTRIBUTION), laid out for reading. Not behind the overlay flag (harmless).
ECMWF_NOTICE = "\n".join([
    "ECMWF data in the Allshore Surf map overlays (allshoresurf.com)",
    "",
    "© {year} European Centre for Medium-Range Weather Forecasts (ECMWF).",
    "Source: www.ecmwf.int",
    "Licence: This data is published under a Creative Commons Attribution 4.0 International (CC BY 4.0) licence:",
    "https://creativecommons.org/licenses/by/4.0/",
    "",
    "The ECMWF overlays (wave height, peak period, mean wave direction, 10 m wind, mean sea level pressure, and the jet",
    "stream: 250 hPa wind and geopotential height) are based on data and products of ECMWF (IFS wave model ecWAM and IFS,",
    "open data at 0.25 degrees), modified by Allshore Surf: wind speed and direction computed from the wind components,",
    "quantised to 8 bits, calm water and sea ice left empty, filled along the coasts and rendered as map overlays.",
    "",
    "Disclaimer: ECMWF does not accept any liability whatsoever for any error or omission in the data, their",
    "availability, or for any loss or damage arising from their use. ECMWF does not endorse this product.",
    "",
])


# The radar notice the map credit links (plan sections 85, 86): NOAA's data is public domain and NOAA asks for attribution and that
# modified data not pass as the original; OPERA is CC BY 4.0 with EUMETNET's property rights; JMA's Public Data License 1.0 asks for the
# source and that edited data say so; Taiwan's Open Government Data License asks for the provider, year, data set and the licence.
RADAR_NOTICE = "\n".join([
    "Radar data in the Allshore Surf map (allshoresurf.com)",
    "",
    "United States, Alaska, Hawaii, Puerto Rico and the Caribbean, Guam:",
    "NOAA National Severe Storms Laboratory and National Weather Service, Multi-Radar/Multi-Sensor System (MRMS), Seamless Hybrid",
    "Scan Reflectivity, through the NOAA Open Data Dissemination Program on AWS. Public domain; NOAA is credited at its request.",
    "This is not an official NOAA product and has not been reviewed by NOAA.",
    "",
    "Europe:",
    "EUMETNET OPERA radar composite, maximum reflectivity over 10 minutes. Property rights: EUMETNET.",
    "Licence: Creative Commons Attribution 4.0 International (CC BY 4.0): https://creativecommons.org/licenses/by/4.0/",
    "",
    "Japan:",
    "Source: Japan Meteorological Agency website (https://www.jma.go.jp/bosai/nowc/), rain-rate observations, 2 km.",
    "Licence: Public Data License (Version 1.0): https://www.digital.go.jp/resources/open_data/public_data_license_v1.0",
    "Edited by Allshore Surf: regridded, thinned, and each rain-rate class drawn in the colour of the matching reflectivity on the map's",
    "scale (the hover gives the class, in mm/h). This is not a product of the Japan Meteorological Agency.",
    "",
    "Taiwan:",
    "Central Weather Administration (Taiwan), {year}, composite radar reflectivity, open data set O-A0059-001.",
    "Licence: Open Government Data License, version 1.0: https://data.gov.tw/license",
    "",
    "Modified by Allshore Surf, all: regridded to latitude and longitude, thinned for coarser map zooms, coloured and rendered as a",
    "map layer; all but Japan's rain-rate classes also quantised to 0.5 dBZ, echoes below 5 dBZ removed. Radar shows echoes, not rain on the ground; values can be",
    "wrong (sea clutter, beam blockage, snow or hail). No warranty: do not use this for safety decisions.",
    "",
])


# The bathymetry notice the map credit links (plan sections 93b, 96, 97 and 98): NOAA's, USACE's and USGS's data is public domain (BlueTopo
# CC0) and NOAA asks for attribution and that modified data not pass as the original; GEBCO and DEP ask for their citations and that modified
# data say so.
BATHY_NOTICE = "\n".join([
    "Bathymetry (water depth) in the Allshore Surf map (allshoresurf.com)",
    "",
    "Close in (map zooms 16 and 17), where 1-m topobathy lidar exists:",
    "Hawaii: US Army Corps of Engineers (USACE) National Coastal Mapping Program, 2013 topobathy lidar elevation models of",
    "Oahu, Kauai, Maui, Molokai, Lanai, the Big Island and Niihau; NOAA National Geodetic Survey (NGS), 2021 topobathy lidar",
    "of Niihau (used first where the two overlap) and of the Northwestern Hawaiian Islands (French Frigate Shoals, Necker,",
    "Nihoa; all zooms there). Guam: NOAA NGS 2020 topobathy lidar. Puerto Rico: NOAA NGS 2019 topobathy lidar, and USACE",
    "2018 topobathy lidar where the 2019 survey has no value, faded in at its edge. All through NOAA's Digital Coast",
    "(Office for Coastal Management) and the NOAA Open Data Dissemination Program on AWS. Public domain; NOAA and USACE",
    "are credited. This is not an official NOAA or USACE product and has not been reviewed by either.",
    "The 2021 NGS surveys give heights above the NAD83(PA11) ellipsoid: Allshore Surf converted them to mean sea level",
    "with the EGM2008 geoid, less 0.3 m (approximate, about 0.3 m either way; the Northwestern Hawaiian Islands have no",
    "sea-level survey to check against).",
    "",
    "Hawaii, Guam and the Northern Mariana Islands, American Samoa, Puerto Rico and the US Virgin Islands:",
    "Cooperative Institute for Research in Environmental Sciences (CIRES), University of Colorado Boulder, and NOAA",
    "National Centers for Environmental Information (NCEI): Continuously Updated Digital Elevation Model (CUDEM),",
    "1/9 arc-second (about 3 m) topobathy tiles, doi:10.25921/ds9v-ky35, and, where the 1/9 arc-second grid has no",
    "value, NOAA's 1/3 arc-second (about 10 m) CUDEM tiles; through the NOAA Open Data Dissemination Program on AWS.",
    "Public domain; NOAA is credited at its request. This is not an official NOAA product and has not been reviewed by NOAA.",
    "",
    "The US mainland coasts (the Lower 48), best first at each point:",
    "NOAA NCEI CUDEM 1/9 arc-second (about 3 m) topobathy, doi:10.25921/ds9v-ky35; where it has no value, 1-m topobathy",
    "models read at about 3 m: US Geological Survey (USGS) Coastal National Elevation Database (CoNED) 2016 Southern",
    "California, 2017 Central California and 2020 Northern California topobathymetric models, and the USACE National",
    "Coastal Mapping Program 2014 Oregon topobathy lidar; then NOAA Office of Coast Survey BlueTopo (4 m, CC0), CUDEM",
    "1/3 arc-second (about 10 m), and BlueTopo 8 m and 16 m. Through NOAA's Digital Coast and the NOAA Open Data",
    "Dissemination Program on AWS. Public domain (BlueTopo CC0); NOAA, USACE and USGS are credited. Not an official",
    "product of any of them and not reviewed by them. These sources give heights above NAVD88: Allshore Surf converted",
    "them to mean sea level with a grid of mean sea level above NAVD88 interpolated from NOAA CO-OPS tide-station datums",
    "(about 0.1 m either way near the gauges, more far from them).",
    "",
    "The Great Lakes (depth below each lake's Low Water Datum, its chart datum, not mean sea level):",
    "NOAA NCEI (formerly NGDC) lake bathymetry: 1996 Lake Michigan (doi:10.7289/V5B85627), 1999 Lake Huron",
    "(doi:10.7289/V5G15XS5), 1999 Lake Erie and Lake St. Clair (doi:10.7289/V5KS6PHK), 1999 Lake Ontario",
    "(doi:10.7289/V56H4FBH) and the draft Lake Superior compilation, downloaded from www.ngdc.noaa.gov. Lake St Clair is",
    "drawn from Lake Erie's grid, 0.9 m lower (St Clair's datum is 0.9 m above Erie's). Close in, 1-m topobathy lidar",
    "read at about 3 m: USACE National Coastal Mapping Program 2018-2020 surveys of Lakes Superior, Michigan, Huron,",
    "St. Clair, Erie and Ontario, USACE 2022 Keweenaw stamp sands, NOAA 2023 Lake Superior Whitefish Bay and Michigan's",
    "2016 upper Lake Michigan islands survey, through NOAA's Digital Coast. Low Water Datum (IGLD 1985): Superior 183.2 m,",
    "Michigan-Huron 176.0 m, St Clair 174.4 m, Erie 173.5 m, Ontario 74.2 m; the lidar's heights are taken below it (the",
    "two NAVD88 surveys 0.01 m lower). Public domain; NOAA and USACE are credited; not an official product of either.",
    "The lakes' water usually stands a few tenths of a metre above the datum and changes from year to year.",
    "",
    "Other Pacific islands (shallow reefs only, a satellite estimate):",
    "Digital Earth Pacific Satellite-Derived Bathymetry (Sentinel-2, 10 m), Pacific Community (SPC), version 0-0-1",
    "(a 2024 Sentinel-2 composite), accessed 2026-11-15 from",
    "https://registry.opendata.aws/dep-satellite-derived-bathymetry. Contains modified Copernicus Sentinel data 2024.",
    "Licence: CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). Shown here modified: depths deeper than 12 m left",
    "out, four turbid tiles of Torres Strait and the Gulf of Papua left out, nothing used where the US territories' own",
    "surveys are, every value it gives taken as water. It is an estimate from satellite images, often off by 2 m (measured",
    "against NOAA's surveys of Hawaii and Guam: too deep on shallow reef flats, too shallow past about 12 m). Not endorsed",
    "by SPC.",
    "",
    "New Zealand (the 65 map sheets LINZ has published so far, 1 m: parts of Northland, Auckland, the Waikato coast, the",
    "Coromandel and Bay of Plenty, Gisborne, Taranaki, Whanganui, Kapiti, Wellington, Nelson and Golden Bay, Haast, Otago,",
    "Southland and Stewart Island):",
    "Toitu Te Whenua Land Information New Zealand (LINZ), New Zealand Coastal LiDAR 1m DEM (2024-2026), from LINZ's open",
    "data on AWS (s3://nz-coastal). Licence: CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). Shown here modified:",
    "heights above NZVD2016 converted to mean sea level with a grid of mean sea level in NZVD2016 interpolated from 10 LINZ",
    "standard ports (-0.03 to -0.21 m); water deeper than 30 m drawn only to zoom 15. Not endorsed by LINZ.",
    "",
    "New South Wales, Australia (Point Danger to Cape Howe, 5 m):",
    "NSW Marine LiDAR Topo-Bathy 2018, Department of Planning, Industry and Environment (now the NSW Department of Climate",
    "Change, Energy, the Environment and Water), captured by Fugro; ordered through ELVIS (elevation.fsdf.org.au). Licence:",
    "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/). Heights are above the Australian Height Datum, which lies",
    "within 0.05 m of mean sea level at most NSW ocean tide gauges (MHL 2012), used as mean sea level. Not endorsed by the",
    "NSW Government.",
    "",
    "Where the water's edge is in New Zealand (mean higher high water above mean sea level): from the EOT20 global ocean",
    "tide model (Hart-Davis, M., et al. 2021, DGFI-TUM; SEANOE, doi:10.17882/79489; CC BY 4.0), predicted by Allshore",
    "Surf and corrected at 12 tide gauges of the University of Hawaii Sea Level Center.",
    "",
    "Europe's Atlantic coasts, Portugal to Shetland (about 115 m):",
    "EMODnet Bathymetry Consortium (2024): EMODnet Digital Bathymetry (DTM 2024),",
    "doi:10.12770/cf51df64-56f9-4a99-b1aa-36b8d7b743a1. This data product was created by EMODnet. Licence: CC BY 4.0",
    "(https://creativecommons.org/licenses/by/4.0/). EMODnet's own mean-sea-level version. Shown here modified: cut to the",
    "coast boxes; water deeper than 200 m drawn only to zoom 9.",
    "",
    "France, Nouvelle-Aquitaine (Charente-Maritime to the Spanish border) and Finistere (1 m):",
    "Shom - IGN, 2025. Litto3D Nouvelle-Aquitaine 2020-2022 (https://doi.org/10.17183/LITTO3D_NAQ_2020_2022); Shom - IGN,",
    "2014. Litto3D Finistere (surveys 2011-2013). Licence Ouverte 2.0 (Etalab,",
    "https://www.etalab.gouv.fr/licence-ouverte-open-licence). Shown here modified: heights above IGN69 converted to mean",
    "sea level with a grid interpolated from Shom's References Altimetriques Maritimes (Shom, 2025,",
    "doi:10.17183/MAREE_COURANTS_RAM; 83 ports, +0.31 to +0.59 m); water deeper than 30 m drawn only to zoom 15.",
    "",
    "Ireland (INFOMAR inshore surveys, 1-12 m, 2002-2026):",
    "Contains Irish Public Sector Data (Geological Survey Ireland & Marine Institute) licensed under a Creative Commons",
    "Attribution 4.0 International (CC BY 4.0) licence. INFOMAR, https://www.infomar.ie. Shown here modified: heights above",
    "Lowest Astronomical Tide converted to mean sea level with a grid from the EOT20 tide model corrected at 9 stations of",
    "the Irish National Tide Gauge Network (Marine Institute, CC BY 4.0; 0.6 to 3.2 m); where surveys overlap the newest",
    "is shown; water deeper than 30 m drawn only to zoom 14. Several surf beaches have no survey close inshore.",
    "",
    "Portugal, Quiaios to the Guadiana (a strip about 550 m wide along the shore, about 12 m):",
    "Instituto Hidrografico and Direcao-Geral do Territorio, coastal lidar of mainland Portugal (2011), gridded for EMODnet",
    "Bathymetry (https://emodnet.ec.europa.eu/en/bathymetry). Licence: CC BY 4.0",
    "(https://creativecommons.org/licenses/by/4.0/). Shown here modified: depths below chart zero converted to mean sea",
    "level (2.0 m); level ground at the strip's outer end, where the laser no longer reached the bottom, detached pieces",
    "and the west side of Peniche left out.",
    "",
    "Where the water's edge is in Europe: from EOT20 (as above), predicted by Allshore Surf and corrected at 121 tide",
    "gauges from their TICON-4 tidal constants (Hart-Davis, Dettmering & Seitz, DGFI-TUM, SEANOE 2025; CC BY 4.0).",
    "",
    "Everywhere else (regional context only, about 460 m):",
    "GEBCO Compilation Group (2026) GEBCO 2026 Grid (doi:10.5285/4f68d5c7-45eb-f999-e063-7086abc036fa).",
    "The GEBCO Grid is free to use with this credit; see https://www.gebco.net/data-products/gridded-bathymetry-data.",
    "Shown here modified (see below). Not endorsed by GEBCO, the IHO or the IOC; it has no official status.",
    "",
    "Land and sea: GSHHG (Wessel, P., and W. H. F. Smith, 1996), LGPL 3, decides where GEBCO's cells are drawn.",
    "",
    "Modified by Allshore Surf, all: reprojected to web map tiles, averaged to coarser zooms, quantised (1 cm to 400 m deep,",
    "10 cm to 2,500 m, 2.5 m deeper), kept only for water connected to the open sea, shaded and coloured. Where GEBCO is the only",
    "source its nearest value is carried one or two cells onto its land so the coastline decides the edge; those cells are drawn",
    "slightly darker. Within 24 pixels of a lidar survey's edge the depth blends into the grid beneath it, and where two",
    "lidar surveys meet the older one blends in under the newer one the same way (the newer survey's water stays water:",
    "the blend never lifts it above mean sea level). Depths are below mean sea level as each source gives it (in the Great",
    "Lakes, below the lake's Low Water Datum); surveys are years old and sand moves.",
    "Approximate: do not use this for navigation or safety decisions.",
    "",
])


@app.route("/notice/bathy")
def bathy_notice():
    """The bathymetry attribution notice (plain text)."""
    resp = app.response_class(BATHY_NOTICE, mimetype="text/plain")
    resp.headers["Cache-Control"] = "public, max-age=86400"
    return resp


@app.route("/notice/radar")
def radar_notice():
    """The radar attribution notice (plain text)."""
    resp = app.response_class(RADAR_NOTICE.format(year=datetime.now(timezone.utc).year), mimetype="text/plain")
    resp.headers["Cache-Control"] = "public, max-age=86400"
    return resp


@app.route("/notice/ecmwf")
def ecmwf_notice():
    """The ECMWF attribution notice (plain text, this year's copyright line)."""
    resp = app.response_class(ECMWF_NOTICE.format(year=datetime.now(timezone.utc).year), mimetype="text/plain")
    resp.headers["Cache-Control"] = "public, max-age=86400"
    return resp


# ---------------------------------------------------------------------------------------------
# The page's own client module (the forecast window, plan section 25): always served (not behind
# the overlay flag, never under /overlay/), immutable at a versioned URL like the overlay assets.
# ---------------------------------------------------------------------------------------------
UI_ASSET_VERSION = "1.36.4"                 # bump on every change to static_ui/* (immutable URLs)
_UI_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static_ui")
_UI_ASSETS = {"forecast.js": "application/javascript", "graticule.js": "application/javascript", "logo.png": "image/png",
              "tools.js": "application/javascript", "livelist.js": "application/javascript", "tides.js": "application/javascript",
              "winds.js": "application/javascript", "basemap.js": "application/javascript",
              "places.js": "application/javascript", "alerts.js": "application/javascript",
              "pools.js": "application/javascript",                          # the wave pools (plan section 119)
              "countries.json": "application/json",                         # the country names (plan section 114)
              "islands.json": "application/json"}                           # the island names (plan section 115)


@app.route("/ui/<name>")
def ui_asset(name):
    if name not in _UI_ASSETS:
        abort(404)
    return _versioned_asset(_UI_DIR, _UI_ASSETS, name, UI_ASSET_VERSION)


def _live_stations_cdn_headers(partial: bool = False) -> dict:
    ttl = 0 if partial else _live_stations_edge_ttl()
    if ttl > 0:
        return {"CDN-Cache-Control": f"max-age={ttl}"}
    return {"CDN-Cache-Control": "no-store"}


# Latest GFS-wave run detection cache (runs publish ~4x/day). "failed": the last probe found nothing, asked again after
# _RUN_NEG_TTL; "good" / "good_ts": the last run a probe found, still served through failed probes for _RUN_KEEP
# (G36 B-2: a NOAA outage keeps the last run's tables instead of "No recent run found").
_RUN_CACHE = {"ts": 0.0, "value": (None, None), "failed": False, "good": None, "good_ts": 0.0}
_RUN_CACHE_TTL = 30 * 60
_RUN_NEG_TTL = 2 * 60  # bound probe cost during a NOAA outage (SWAN wind now probes too)
_RUN_KEEP = 12 * 3600
_RUN_PROBE_LOCK = threading.Lock()     # one probe at a time (G36 B-2; the others take the run held, or wait)

# Parsed forecast cache: (station_id, tz_name, model) -> {"ts", "data", "ttl"}.
# Shared by GFS (.bull) and SWAN (PacIOOS bulletin) parses.
_FORECAST_CACHE = {}
_FORECAST_CACHE_TTL = 30 * 60
_FORECAST_CACHE_MAX = 64


def _forecast_entry_ttl(data) -> int:
    """Cache lifetime for a clean forecast. Short (=_WIND_NEG_TTL) when any row of the
    Wind column came back blank -- the .spec lagged the .bull at a cycle rollover, or
    the SWAN back-fill from the earlier GFS cycle failed (plan section 27, G19-A P2-1)
    -- so wind re-joins within minutes instead of being pinned incomplete for the full
    30 min (the page asks again after a minute: wind_complete false)."""
    rows = data[3] if data and len(data) > 3 else None
    if rows and any(len(r) <= 20 or r[20] is None for r in rows) and not _old_run_wind_final(data[0]):
        return _WIND_NEG_TTL
    return _FORECAST_CACHE_TTL


def _old_run_wind_final(cycle_str) -> bool:
    """An NWPS run or a SWAN table old enough that its early hours precede every GFS winds run kept (8 x 6 h): a wind
    gap there never heals by asking again, so the table is kept the full time (G41 A P3-5; plan section 64)."""
    return _nwps_wind_final(cycle_str) or _swan_wind_final(cycle_str) or _gfs_wind_final(cycle_str)


def _nwps_wind_final(cycle_str) -> bool:
    """An NWPS table whose run is older than _NWPS_WIND_HEAL_H: its early hours precede every GFS winds run kept, so a
    wind gap there never heals by asking again (G41 A P3-5): the table is kept the full time."""
    run = _nwps_cycle_run(cycle_str) if isinstance(cycle_str, str) else None
    age = _nwps_run_age_h(run) if run else None
    return age is not None and age >= _NWPS_WIND_HEAL_H


def _swan_wind_final(cycle_str) -> bool:
    """The SWAN counterpart: a table updated more than _SWAN_WIND_HEAL_H ago (its cycle line's time)."""
    age = _swan_cycle_age_h(cycle_str) if isinstance(cycle_str, str) else None
    return age is not None and age >= _SWAN_WIND_HEAL_H

# ---------------------- Forecast points (plan section 31) -----------------------
# A forecast for ANY ocean point: station ids of the form pt_21667N_158054W are read from the forecast-point
# product the points job publishes beside the model frames (tools/model_frames/points.py), not from a NOAA
# bulletin. point_forecast.py does the reading and the tracking; here are the service's limits around it.
# Their own cache: points never push the stations' forecasts out of _FORECAST_CACHE.
_POINT_CACHE = {}                 # (run, point id, tz) -> {"ts", "data": (the parsers' 6-tuple, meta)}
_POINT_CACHE_MAX = 64             # ~130 KB of rows each; a point's cell series is kept by the source, so a rebuild is cheap
_POINT_CACHE_TTL = 6 * 3600       # a run's values never change; the key carries the run
_POINT_INFLIGHT = {}              # key -> Lock (one build per point at a time)
# One build cap for every request-path service that asks an agency while a visitor waits: forecast points, tide windows
# and wind histories together build at most two at once, so two of the four request threads always stay free for the
# page, the forecasts and /healthz (G28 A-6: three pools of two could hold all four when NOAA is slow). A forked child
# gets a fresh one (buoy_sources' fork hook).
_REQUEST_BUILDS = buoy_sources.SharedCap(2)
_POINT_BUILDS = _REQUEST_BUILDS
# One budget for the CO-OPS requests made while a visitor waits (tide windows and gauge wind windows: same agency, same
# server address; NOAA blocked the test server for a minute after a burst of 232: G28 A-1). The paced wind feed's own
# 24 a minute come on top of it.
_COOPS_BUDGET = wind_sources.TokenBucket(wind_sources.COOPS_ON_DEMAND_PER_MIN, burst=wind_sources.COOPS_ON_DEMAND_BURST)
# A station window's refresh button (plan section 56) asks the same URL with this header: a per-station answer the
# server cached at least REFRESH_MIN_AGE_S ago is built again from the agency; a younger one is served (a button pressed
# again and again asks an agency at most once a minute per station). Budgets, caps, singleflight and keep-last hold.
REFRESH_HEADER = "X-Allshore-Refresh"
REFRESH_MIN_AGE_S = 60
# AODN's spectra (8 requests to its THREDDS server, 13-15 s a build) have no build cap of their own: a refresh rebuild
# takes this one slot without waiting, else answers "busy, try again" (G39-1: refreshes of different buoys must not hold
# every request thread; the button turns orange). NDBC's spectra are not capped: its summary route already asks NDBC on
# every request. A forked child gets a fresh one (buoy_sources' fork hook).
_SPECTRA_REFRESH = buoy_sources.SharedCap(1)
SPECTRA_BUSY = "The server is busy right now; try again in a moment"


def _spectra_busy(ident):
    resp = jsonify({"id": ident, "error": SPECTRA_BUSY, "retry": True})
    resp.status_code = 503
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["CDN-Cache-Control"] = "no-store"
    resp.headers["Retry-After"] = "5"
    return resp


def _refresh_s():
    """REFRESH_MIN_AGE_S when this request is a refresh (the header is "1"), else None."""
    return REFRESH_MIN_AGE_S if request.headers.get(REFRESH_HEADER, "").strip() == "1" else None


_POINT_BUILD_WAIT_S = 2.0         # the whole wait of one request: for the same point being built AND for a slot
POINT_BUSY = "The server is busy right now; try again in a moment"   # any build may hold the shared cap (re-check R1-N1)
POINT_NO_DATA = point_forecast.REFUSALS["nodata"]
POINT_INVALID = "Invalid forecast point"
POINT_OFF = "Forecast points are not available on this server"
_FRAMES_SUFFIX = "/gfswave/0p25/v1"
_POINT_FETCH_TIMEOUT = (3, 6)     # connect, read: ONE attempt (the shared session retries twice: 31 s on a hanging bucket; G22 A-6)
_POINT_FETCH_MAX_S = 8            # total wall-clock for one object


def _points_root() -> str:
    """The public root of the bucket the points product lives in: env POINTS_ROOT, else the model frames'
    address without its own prefix. "" = no forecast points on this server."""
    explicit = os.environ.get("POINTS_ROOT", "").strip().rstrip("/")
    if explicit:
        return explicit
    frames = os.environ.get("MODEL_FRAMES_BASE", "").strip().rstrip("/")
    return frames[:-len(_FRAMES_SUFFIX)] if frames.endswith(_FRAMES_SUFFIX) else ""


_POINT_HTTP = requests.Session()      # no retry adapter: a point's objects are asked for once
cwa_tls.mount(_POINT_HTTP)             # the CWA wind feed's fetch (plan section 69: cwa_tls.py)
chain_tls.mount(_POINT_HTTP)           # the WIS2 wind feed's fetch (plan section 73: chain_tls.py)


def _points_fetch(url: str, max_bytes: int, headers=None, retry_dropped=False) -> bytes:
    """A whole 200 body of at most max_bytes within about _POINT_FETCH_MAX_S from the request, or an exception
    (point_forecast turns it into its message). `headers` go with the request (the wind feeds name the site in a
    User-Agent). See _capped_get."""
    return _capped_get(url, max_bytes, headers, _POINT_FETCH_TIMEOUT, _POINT_FETCH_MAX_S, retry_dropped=retry_dropped)


# The far wind feeds (plan section 73: the WIS2 nodes in Africa and India, Hong Kong, Argentina) answer from the other side
# of the world: a 3-s connect and handshake from Oregon is too tight (G47 F8: Hong Kong timed out for 20 minutes). The
# feeds run in the background scheduler (a wider limit costs no request); a window's history runs in a request, so its
# limit stays shorter.
_FAR_FETCH_TIMEOUT = (8, 15)       # connect, read
_FAR_FETCH_MAX_S = 25              # one object, in all
_FAR_WINDOW_TIMEOUT = (8, 10)
_FAR_WINDOW_MAX_S = 15


def _far_fetch(url: str, max_bytes: int, headers=None) -> bytes:
    """_points_fetch with the far feeds' limits (the scheduler's refreshes)."""
    return _capped_get(url, max_bytes, headers, _FAR_FETCH_TIMEOUT, _FAR_FETCH_MAX_S)


def _far_window_fetch(url: str, max_bytes: int, headers=None) -> bytes:
    """_points_fetch with the far feeds' limits for a window's history (in a request: shorter)."""
    return _capped_get(url, max_bytes, headers, _FAR_WINDOW_TIMEOUT, _FAR_WINDOW_MAX_S)


class HTTPStatusError(IOError):
    """A capped fetch answered with another status than the one asked for; `status` keeps the number."""

    def __init__(self, status, detail=""):
        super().__init__(f"HTTP {status}" + (f" ({detail})" if detail else ""))
        self.status = status
        self.detail = detail                       # a refusal's own words (429 only; at most 300 characters)


class BodyTooLarge(IOError):
    """A capped fetch's body passed its byte cap: the server answered, the object is not what was expected."""


_DROPPED = (http.client.RemoteDisconnected, ConnectionResetError, ConnectionAbortedError, BrokenPipeError)


def _dropped_connection(exc) -> bool:
    """True when `exc` (or what it wraps) says the server closed the connection before answering: requests wraps it as
    ConnectionError(ProtocolError('Connection aborted.', RemoteDisconnected(...))). Timeouts and refused connections are
    not this."""
    seen, todo = set(), [exc]
    while todo and len(seen) < 20:
        e = todo.pop()
        if not isinstance(e, BaseException) or id(e) in seen:
            continue
        seen.add(id(e))
        if isinstance(e, _DROPPED):
            return True
        todo.extend(a for a in e.args if isinstance(a, BaseException))
        todo.extend((e.__cause__, e.__context__))
    return False


class _Dropped(Exception):
    """One attempt of _capped_get met a connection the server had dropped before answering (G36 B-1)."""

    def __init__(self, exc):
        super().__init__(repr(exc))
        self.exc = exc


_RETRY_MIN_LEFT_S = 1.0               # a retry (a dropped connection, a probe's 429 / 5xx) only with this much time left


def _time_left_to_retry(deadline: float) -> bool:
    return deadline - time.monotonic() >= _RETRY_MIN_LEFT_S


def _clip_timeout(timeout, left: float):
    """`timeout` (a number or (connect, read)) with each part at most `left` seconds (at least 0.1)."""
    left = max(0.1, left)
    if isinstance(timeout, (tuple, list)):
        return tuple(min(t, left) for t in timeout)
    return min(timeout, left)


def _capped_get(url: str, max_bytes: int, headers, timeout, max_s: float, session=None, byte_range=None,
                retry_dropped=False) -> bytes:
    """A whole 200 body of at most max_bytes within about max_s seconds from the request, or an exception. A body that
    trickles is cut by shutting its socket down: closing the response from another thread would wait for the reader's
    lock, i.e. for the whole body (G22 R-A2). A short body is urllib3's IncompleteRead. Headers that trickle are not
    cut. On Linux, where the service runs, the shutdown wakes a blocked read at once; on Windows such a read may last
    to the read timeout. With `byte_range` = (start, end) the request asks for those bytes (inclusive) and the answer
    must be a 206 of exactly that length, with that Content-Range (a 200 = the server ignored the range: refused).
    Another status raises HTTPStatusError. `session` defaults to the points' session (one attempt, no retry adapter).
    `retry_dropped`: a connection the server dropped before answering (NOAA's bucket closes an idle keep-alive one after
    ~5.6 s) is asked once more on a new connection, its connect and read timeouts clipped to the time left of the same
    max_s (and only with _RETRY_MIN_LEFT_S of it left); never after a timeout, a refusal or once an answer came (G36 B-1,
    re-check F-2)."""
    deadline = time.monotonic() + max_s
    for attempt in (0, 1):
        t = timeout if not attempt else _clip_timeout(timeout, deadline - time.monotonic())
        try:
            return _capped_get_once(url, max_bytes, headers, t, deadline, session, byte_range)
        except _Dropped as dropped:
            if attempt or not retry_dropped or not _time_left_to_retry(deadline):
                raise dropped.exc
            logger.info("%s dropped the connection before answering; asked again", _host(url))


def _capped_get_once(url, max_bytes, headers, timeout, deadline, session, byte_range) -> bytes:
    if byte_range is not None:
        start, end = byte_range
        headers = dict(headers or {}, Range=f"bytes={start}-{end}")
        max_bytes = end - start + 1
    held = {"sock": None, "late": False, "done": False}
    guard = threading.Lock()

    def cut():
        with guard:
            if held["done"]:                                         # the body is read: the socket may be the pool's now
                return
            held["late"] = True
            sock = held["sock"]
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)                      # needs no lock of the reader's
            except OSError:
                pass

    killer = threading.Timer(max(0.0, deadline - time.monotonic()), cut)
    killer.daemon = True
    killer.start()
    try:
        extra = {"headers": dict(headers)} if headers else {}        # the point callers make the call as before
        try:
            answer = (session or _POINT_HTTP).get(url, timeout=timeout, stream=True, **extra)
        except Exception as exc:
            if _dropped_connection(exc):
                raise _Dropped(exc) from exc
            raise
        with answer as resp:
            with guard:
                held["sock"] = getattr(getattr(resp.raw, "_connection", None), "sock", None)
                late = held["late"]
            if late:
                cut()                                                # the time ran out while the headers came
            try:
                if resp.status_code != (200 if byte_range is None else 206):
                    detail = ""
                    if resp.status_code == 429:                  # say which limit (Open-Meteo: minutely / daily ...)
                        try:
                            detail = resp.raw.read(600, decode_content=True).decode("utf-8", "replace")
                            detail = " ".join(detail.split())[:300]
                        except Exception:
                            detail = ""
                    raise HTTPStatusError(resp.status_code, detail)
                if byte_range is not None:
                    got = (resp.headers.get("Content-Range") or "").strip()
                    if not got.startswith(f"bytes {start}-{end}/"):  # another part of the object (G36 A P3-4)
                        raise IOError(f"Content-Range {got[:60]!r} for bytes {start}-{end}")
                body = bytearray()
                for chunk in resp.iter_content(65536):
                    body += chunk
                    if len(body) > max_bytes:
                        raise BodyTooLarge("body too large")
                    if time.monotonic() > deadline:
                        raise IOError("too slow")
                if byte_range is not None and len(body) != max_bytes:
                    raise IOError(f"{len(body)} bytes of the {max_bytes} asked for")
                return bytes(body)
            finally:
                with guard:                                          # before the connection goes back to the pool (G22 R2-8)
                    held["done"] = True
                killer.cancel()
    finally:
        killer.cancel()


POINTS = point_forecast.PointSource(_points_root, _points_fetch)

# NOAA RRFS wind in the forecast tables (plan section 99): the RRFS job's objects in the same public bucket as the
# points. RRFS_WIND=1 turns it on; unset = every table byte for byte as before. One ranged GET per point and source.
# Its own session: a slow cell read is asked a second time (rrfs_wind.HEDGE_AFTER_S), up to rrfs_wind.HEDGE_WORKERS at
# once, so the pool holds that many connections; a keep-alive connection the bucket dropped is asked once more (no retry
# adapter otherwise: one attempt, as the points).
_RRFS_HTTP = requests.Session()
_RRFS_HTTP.mount("https://", HTTPAdapter(pool_connections=4, pool_maxsize=rrfs_wind.HEDGE_WORKERS + 8))
RRFS = rrfs_wind.RrfsWinds(
    _points_root,
    lambda url, cap: _capped_get(url, cap, None, _POINT_FETCH_TIMEOUT, _POINT_FETCH_MAX_S, session=_RRFS_HTTP,
                                 retry_dropped=True),
    lambda url, a, b: _capped_get(url, b - a + 1, None, _POINT_FETCH_TIMEOUT, _POINT_FETCH_MAX_S, session=_RRFS_HTTP,
                                  byte_range=(a, b), retry_dropped=True))


def _rrfs_wind_on() -> bool:
    return os.environ.get("RRFS_WIND", "") == "1"


def _rrfs_key() -> tuple:
    """What the tables' cache keys gain with RRFS on: the RRFS pointer's version (its publish time and the sources in
    use), so a new hourly cycle or a late run rebuilds a table at its next request instead of after the cache's 30 min
    (G66 P2-5). () with RRFS off (the keys as before)."""
    return (RRFS.version(),) if _rrfs_wind_on() else ()


# A table built while an RRFS source could not be read is not cached for long (G66 P2-3): the readers set this on the
# building thread; _forecast_singleflight and the point build read it.
_RRFS_BUILD = threading.local()


def _rrfs_mark(degraded):
    if degraded:
        _RRFS_BUILD.degraded = True


def _rrfs_degraded_build():
    return getattr(_RRFS_BUILD, "degraded", False)


def _with_rrfs_station(station_id, wind_map):
    """A station table's wind map with RRFS's hours over GFS's (rrfs_wind.merge); the map unchanged with RRFS off,
    outside RRFS's grids, or when RRFS cannot be read (the table never waits for RRFS: GFS stays)."""
    if not _rrfs_wind_on():
        return wind_map
    try:
        r = RRFS.station(station_id)
    except Exception as exc:                                  # noqa: BLE001
        logger.warning("RRFS station %s: %s", station_id, exc)
        r = {}
        _rrfs_mark(True)
    _rrfs_mark(getattr(r, "degraded", False))
    return rrfs_wind.merge(wind_map, r) if r else wind_map


def _rrfs_point(lat, lon):
    try:
        r = RRFS.point(lat, lon)
    except Exception as exc:                                  # noqa: BLE001
        logger.warning("RRFS point %.3f,%.3f: %s", lat, lon, exc)
        _rrfs_mark(True)
        return {}
    _rrfs_mark(getattr(r, "degraded", False))
    return r

# ---- Weather at land forecast points (plan section 91): Open-Meteo (GFS, ECMWF IFS, DWD ICON, ECMWF AIFS) and the NWS
# grid forecast at US points. LAND_WEATHER=1 turns it on (unset: a land click is refused as before). Open-Meteo's
# forecast is asked by the VISITOR'S BROWSER (section 91c: its free limit is per IP, Render's outbound address is
# shared) and handed back by POST /api/forecast/weather; the server reads only Open-Meteo's run metadata and the NWS,
# in the request, behind the shared build cap, never in the background.
_WEATHER_HTTP = requests.Session()     # one attempt per object (no retry adapter)
_WEATHER_TIMEOUT = (5, 15)             # connect, read
_WEATHER_MAX_S = 20                    # one object, in all
WEATHER_BUSY = "Weather is busy right now; try again in a moment"
WEATHER_DOWN = "Weather temporarily unavailable"
WEATHER_NEEDS_JS = "Weather needs JavaScript in this browser"   # the no-script page (render=full) of a land point
WEATHER_CREDIT = {
    "open-meteo": ('Weather: <a href="https://open-meteo.com/" target="_blank" rel="noopener">Open-Meteo.com</a> '
                   '(<a href="https://creativecommons.org/licenses/by/4.0/" target="_blank" rel="noopener">CC BY 4.0</a>;'
                   " rows at the model's own steps)"),
    "nws": ('Weather: <a href="https://www.weather.gov/" target="_blank" rel="noopener">NOAA National Weather Service</a>'
            ' grid forecast'),
    "rrfs": ('Weather: <a href="https://gsl.noaa.gov/rrfs/" target="_blank" rel="noopener">NOAA RRFS</a>'
             " (2.5-3 km, updated every hour; hourly rows)"),
}


def _rrfs_weather_on() -> bool:
    """The land-weather RRFS tab (plan section 99): RRFS_WEATHER=1; unset = the tabs as before."""
    return os.environ.get("RRFS_WEATHER", "") == "1"


def _rrfs_weather_here(lat, lon) -> bool:
    if not _rrfs_weather_on():
        return False
    try:
        return rrfs_wind._grid().locate(lat, lon) is not None
    except Exception:                                          # noqa: BLE001
        return False


def _rrfs_weather_table(lat, lon):
    """The RRFS weather table of a land point from the RRFS job's cell series (our own bucket: no Open-Meteo, no
    browser fetch; plan section 99): {"model", "run", "rows", "elev", "source"}; WeatherError without rows."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    try:
        cells = RRFS.point_cells(lat, lon)
    except Exception as exc:                                   # noqa: BLE001
        raise weather_sources.WeatherError(f"RRFS: {exc}") from exc
    rows = weather_sources.rrfs_rows(cells, now)
    if not rows:
        raise weather_sources.WeatherError("no RRFS rows")
    newest = max(cells[r["t"]]["cycle"] for r in rows)
    return {"model": "RRFS", "run": datetime.strptime(newest, "%Y%m%d%H"), "rows": rows, "elev": None,
            "source": "rrfs"}


def _rrfs_sources_text(lrows):
    """'RRFS 19Z to Wed 11/18 3:00 AM, then RRFS 18Z': the sources of an RRFS weather table in row order."""
    segs = []
    for r, d, t, _ in lrows:
        lab = r.get("src") or "RRFS"
        if segs and segs[-1][0] == lab:
            segs[-1][1] = (d, t)
        else:
            segs.append([lab, (d, t)])
    parts = [f"{lab} to {_short_date(d)} {t}" for lab, (d, t) in segs[:-1]]
    return ", ".join(parts + [("then " if parts else "") + segs[-1][0]]) if segs else "RRFS"


def _land_weather_on() -> bool:
    return os.environ.get("LAND_WEATHER", "") == "1"


def _weather_fetch(url: str, max_bytes: int, headers=None) -> bytes:
    """A whole 200 body of at most max_bytes from Open-Meteo or api.weather.gov (see _capped_get)."""
    return _capped_get(url, max_bytes, headers, _WEATHER_TIMEOUT, _WEATHER_MAX_S, session=_WEATHER_HTTP)


WEATHER = weather_sources.WeatherService(_weather_fetch)


# Open-Meteo failures the visitors' browsers report after their one automatic retry (plan section 99: the owner saw
# points fail to load): counted by reason, never the request (it is the visitor's). POST /api/weather-fail?reason=...
OM_FAIL_REASONS = re.compile(r"^(timeout|network|empty|size|http-[1-5][0-9][0-9])$")
_OM_FAILS = {}
_OM_FAILS_LOGGED = {}
_OM_FAILS_LOCK = threading.Lock()


def _weather_health():
    """/healthz's weather key (plan section 91): the flag, today's counted Open-Meteo calls, cache sizes, last error;
    the browsers' reported Open-Meteo failures by reason (section 99)."""
    try:
        with _OM_FAILS_LOCK:
            fails = dict(_OM_FAILS)
        return dict(WEATHER.health(), enabled=_land_weather_on(), browser_om_fails=fails, rrfs_tab=_rrfs_weather_on())
    except Exception as exc:                                   # never let a report cost /healthz
        return {"enabled": _land_weather_on(), "error": str(exc)[:200]}


def _point_failure(message: str, reason: str | None = None):
    """An answer without rows. reason: why a point has no forecast ("land", "sheltered", "nodata", "invalid", "off":
    final answers, the same whenever asked), or None for something that may pass (busy, the bucket)."""
    return (None, None, None, None, 'UTC', message), ({"reason": reason} if reason else None)


def point_forecast_data(station_id: str, target_tz_name: str | None = None):
    """The forecast of a point id. -> (the parsers' 6-tuple, meta): rows in the bulletin parsers' shape, so the
    table and graph code downstream is the stations'; meta = where the point and its model cell are and which run
    this is, plus "_slots" (the graphs' hourly time axis); with an error: {"reason": ...} for a final refusal, None
    for a passing failure."""
    coords = point_forecast.parse_point_id(station_id)
    if coords is None:
        return _point_failure(POINT_INVALID, "invalid")
    lat, lon = coords
    tz_name = None
    if target_tz_name:
        try:
            tz_name = pytz.timezone(target_tz_name).zone
        except Exception:
            tz_name = None
    if not _points_root():
        return _point_failure(POINT_OFF, "off")
    try:
        man = POINTS.manifest()
    except point_forecast.PointError as exc:
        return _point_failure(str(exc))
    key = (man["run"], station_id, tz_name or "") + _rrfs_key()

    def cached():
        with _CACHE_LOCK:
            entry = _POINT_CACHE.get(key)
            return entry["data"] if entry and _fresh(entry["ts"], _POINT_CACHE_TTL) else None

    def build():
        cell, reason = POINTS.locate(man, lat, lon)
        if cell is None:
            return _point_failure(point_forecast.REFUSALS[reason], reason)
        codes = POINTS.series(man, cell)
        tz_eff = tz_name or _point_tz(lat, lon)
        try:
            zone = pytz.timezone(tz_eff)
        except Exception:
            tz_eff, zone = 'UTC', UTC
        if _rrfs_wind_on():
            rows = point_forecast.point_rows(codes, man["steps"], man["run_dt"], zone,
                                             wind_over=_rrfs_point(lat, lon), extra_wind=True)
        else:
            rows = point_forecast.point_rows(codes, man["steps"], man["run_dt"], zone)
        cycle_str, location_str = point_forecast.point_headers(man["run"], lat, lon, cell)
        meta = {"id": station_id, "lat": lat, "lon": lon, "cell_lat": round(cell["lat"], 4),
                "cell_lon": round(cell["lon"], 4), "cell_km": round(cell["km"], 1), "grid": cell["grid"],
                # the narrowest gap on the way to the cell, as the point sees it (degrees; None: open water all the way)
                "mouth_deg": round(cell["mouth"][0], 1) if cell.get("mouth") else None,
                "run": man["run"], "run_utc": man["run_dt"].strftime("%Y-%m-%dT%H:%M:%SZ"),
                "published_utc": man["published_utc"],
                "_slots": point_forecast.hour_slots(man["steps"], man["run_dt"], zone)}
        return (cycle_str, location_str, None, rows, tz_eff, None), meta

    data = cached()
    if data is not None:
        return data
    deadline = time.monotonic() + _POINT_BUILD_WAIT_S
    # both slots (points, tide or wind windows) held for longer than anyone may wait: say so at once (a hanging
    # bucket or agency must not cost every further request its two seconds as well; G22 A-6, G28 re-check R1-N4)
    if _POINT_BUILDS.stuck(_POINT_BUILD_WAIT_S):
        return _point_failure(POINT_BUSY)
    with _CACHE_LOCK:
        flock = _POINT_INFLIGHT.setdefault(key, threading.Lock())
    # Nobody waits long: not for the same point being built by another request, not for a free build slot. With
    # four request threads, two slow point builds and their waiters must never keep the stations' forecasts out.
    if not flock.acquire(timeout=max(0.0, deadline - time.monotonic())):
        return _point_failure(POINT_BUSY)
    try:
        data = cached()                                        # built by the caller we waited on?
        if data is not None:
            return data
        if not _POINT_BUILDS.acquire(timeout=max(0.0, deadline - time.monotonic())):
            return _point_failure(POINT_BUSY)
        try:
            _RRFS_BUILD.degraded = False
            data = build()
        except point_forecast.PointError as exc:
            return _point_failure(str(exc))
        finally:
            _POINT_BUILDS.release()
        if _rrfs_degraded_build():                             # an RRFS source left out: built again next time (G66 P2-3)
            return data
        if not data[0][-1] and POINTS.current_run() == man["run"]:   # only clean results, only of the run in hand
            with _CACHE_LOCK:
                for old in [k for k in _POINT_CACHE if k[0] < man["run"]]:
                    del _POINT_CACHE[old]                      # an earlier run's rows are never asked for again
                _POINT_CACHE[key] = {"ts": time.time(), "data": data}
                _evict_oldest(_POINT_CACHE, _POINT_CACHE_MAX)
        return data
    finally:
        flock.release()
        with _CACHE_LOCK:
            if _POINT_INFLIGHT.get(key) is flock and not flock.locked():
                _POINT_INFLIGHT.pop(key, None)


# ---------------------- Tide stations (plan section 38) -----------------------
# NOAA CO-OPS tide predictions for the map's tide layer. tide_sources.py does the reading, the subordinate curves and
# the per-station daily cache; the station list is a committed snapshot (tools/tides/fetch_stations.py), so the layer
# never depends on NOAA's metadata service at runtime. Not a live buoy provider: not in the live list, scheduler or
# /healthz. Upstream requests go through _points_fetch (one attempt, a wall-clock cap).
TIDE_STATIONS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tide_stations.json")
TIDE_MAX_AGE = 1800               # a station's forecast (the same all UTC day; the page asks again on a new visit)
TIDE_OBS_MAX_AGE = 300            # observed water level (6-minute samples)
TIDE_FINAL_MAX_AGE = 600          # NOAA says it has nothing for this station (it has said so for a moment: G27 RC-2)
TIDES_OFF = "Tide stations are not available on this server"
_TIDES = {"svc": None, "list": None, "global": None, "base": None, "display": None}
_TIDES_LOCK = threading.Lock()
# The agencies' official predictions (plan section 112): fetched in the visitor's request (a station at most once a UTC
# day), far hosts included (Japan, Hong Kong, New Zealand: the far feeds' limits), at most TIDE_AGENCY_MAX_BYTES an
# answer (Kartverket's 34 days of 10-minute heights, ~340 KB, is the largest), each agency within its own request budget.
TIDE_AGENCY_MAX_BYTES = 4 << 20
TIDE_AGENCY_PER_MIN = 30
TIDE_AGENCY_BURST = 15


def _tide_drawn(rows):
    """The list rows with each icon where the page draws it (plan section 116: over the water, tide_display.json);
    TIDE_DISPLAY=0 sends the real positions."""
    if os.environ.get("TIDE_DISPLAY", "1") == "0":
        return rows
    if _TIDES.get("display") is None:
        try:
            _TIDES["display"] = tide_global.load_display()
        except Exception as exc:                          # the real positions: never no list
            app.logger.warning("tide icon positions not loaded: %s", exc)
            _TIDES["display"] = {}
    return tide_global.drawn_rows(rows, _TIDES["display"])


def _tide_agency_get(url, headers=None, data=None):
    if data is not None:
        raise ValueError("no POST for the tide agencies")
    return _capped_get(url, TIDE_AGENCY_MAX_BYTES, headers, _FAR_WINDOW_TIMEOUT, _FAR_WINDOW_MAX_S)


def _tides():
    """(TideService, (list payload, etag)), loaded once; raises when the snapshot cannot be read. The list carries
    NOAA's stations and the worldwide ones (plan section 112: tide_global.py; their rows have type G); a worldwide
    snapshot that cannot be read leaves NOAA's list alone (logged)."""
    with _TIDES_LOCK:
        if _TIDES["svc"] is None:
            stations, doc = tide_sources.load_stations(TIDE_STATIONS_PATH)
            listing = tide_sources.client_list(doc)
            try:
                gstations, gdoc = tide_global.load()
                buckets = {p: wind_sources.TokenBucket(TIDE_AGENCY_PER_MIN, burst=TIDE_AGENCY_BURST)
                           for p in list(tide_global.PROVIDERS) + ["model"]}
                root = _points_root()
                _TIDES["global"] = tide_global.GlobalTideService(
                    gstations, get=_tide_agency_get, buckets=buckets, cap=_REQUEST_BUILDS,
                    model_base=(root + "/" + tide_global.model_prefix()) if root else None)
                listing["stations"] = listing["stations"] + tide_global.client_rows(gstations)
                listing["sources"] = [listing.get("source"), gdoc.get("source")]
            except Exception as exc:                      # NOAA's layer stands without the worldwide stations
                app.logger.warning("worldwide tide stations not loaded: %s", exc)
            listing["stations"] = _tide_drawn(listing["stations"])
            _TIDES["base"] = listing
            _TIDES["list"] = _json_payload_and_etag(listing)
            _TIDES["svc"] = tide_sources.TideService(stations, _points_fetch, bucket=_COOPS_BUDGET, cap=_REQUEST_BUILDS)
        return _TIDES["svc"], _TIDES["list"]


def _tide_list():
    """The list answer (payload, etag), the model points' list asked again at most hourly OUTSIDE the lock (a slow
    bucket never holds the other tide requests); a changed list is swapped in under the lock."""
    _tides()
    gsvc = _TIDES.get("global")
    if gsvc is not None and gsvc.refresh_models():
        with _TIDES_LOCK:
            listing = dict(_TIDES["base"])
            listing["stations"] = _TIDES["base"]["stations"] + _tide_drawn(gsvc.model_rows())
            _TIDES["list"] = _json_payload_and_etag(listing)
    return _TIDES["list"]


def _tide_uncached(payload, status, retry=False):
    resp = jsonify(payload)
    resp.status_code = status
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["CDN-Cache-Control"] = "no-store"
    if retry:
        resp.headers["Retry-After"] = "5"
    return resp


def _tide_station(sid):
    """(service, station) for a known station id, or (None, a response to return). An id with a source prefix
    ("ticon:...") is a worldwide station (tide_global); a bare id is NOAA's."""
    try:
        svc, _ = _tides()
    except Exception:
        return None, _tide_uncached({"error": TIDES_OFF}, 503)
    if ":" in sid:
        gsvc = _TIDES.get("global")
        if gsvc is None or not tide_global.valid_id(sid):
            return None, _tide_uncached({"id": sid, "error": "Unknown tide station"}, 404)
        if sid.startswith("model:") and not gsvc.models:
            _tide_list()                                  # a fresh process: the model points' list (G76 P0-1)
        if sid not in gsvc.stations and sid not in gsvc.models:
            return None, _tide_uncached({"id": sid, "error": "Unknown tide station"}, 404)
        return gsvc, None
    if not tide_sources.valid_id(sid) or sid not in svc.stations:
        return None, _tide_uncached({"id": sid, "error": "Unknown tide station"}, 404)   # never a proxy to NOAA
    return svc, None


def _tide_answer(status, payload, max_age):
    if status == "ok":
        return _json_cached(payload, max_age=max_age)
    if status == "final":
        return _json_cached(dict(payload, final=True), max_age=TIDE_FINAL_MAX_AGE)
    return _tide_uncached(dict(payload, retry=True), 503, retry=True)        # busy / NOAA unreachable: the page retries


@app.route("/api/tides/stations")
def api_tide_stations():
    try:
        payload, etag = _tide_list()
    except Exception:
        return _tide_uncached({"error": TIDES_OFF}, 503)
    return _station_list_answer(payload, etag)


@app.route("/api/tides/<sid>")
def api_tide_station(sid):
    svc, err = _tide_station(sid)
    if err is not None:
        return err
    return _tide_answer(*svc.forecast(sid), TIDE_MAX_AGE)


@app.route("/api/tides/<sid>/observed")
def api_tide_observed(sid):
    svc, err = _tide_station(sid)
    if err is not None:
        return err
    return _tide_answer(*svc.observed(sid, _refresh_s()), TIDE_OBS_MAX_AGE)


# ---------------------- Wind stations (plan section 39) -----------------------
# The latest wind reading of every station on the map's wind layer and a station's last 24 hours (wind_sources.py).
# The station list is a committed snapshot (tools/wind/fetch_stations.py). The four feeds are BuoyProvider
# subclasses in a list of their own: refreshed by the live-buoy scheduler (its pass runs _wind_tick after the buoy
# part), which prebuilds the merged table; the route never builds or waits. They are NOT in the live-buoy list, memo,
# warm-up or golden, and /healthz's `warm` ignores them. Off with WIND_STATIONS=0 (the tests set it; the routes then
# answer 503 and the scheduler leaves the feeds alone). Upstream requests go through _points_fetch.
WIND_ENABLED = os.environ.get("WIND_STATIONS", "1") != "0"
WIND_STATIONS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "wind_stations.json")
WIND_LATEST_MAX_AGE = 120         # the merged table (the page re-asks every 5 minutes; readings are 5-60 min apart)
WIND_HISTORY_MAX_AGE = 60         # a station's last 24 hours (a minute in the browser: the window must not lag the flag, G28 B-3)
try:                              # gauges asked at once (1-8) and per minute (1-500); a bad value never breaks the import
    WIND_COOPS_WORKERS = max(1, min(8, int(float(os.environ.get("WIND_COOPS_WORKERS", "2")))))
except (TypeError, ValueError, OverflowError):
    WIND_COOPS_WORKERS = 2
try:                              # NOAA blocks the server for ~60 s after a burst of 232 requests (section 39 step 5, F1)
    WIND_COOPS_PER_REFRESH = max(1, min(500, int(float(os.environ.get("WIND_COOPS_PER_REFRESH", str(wind_sources.COOPS_PER_REFRESH))))))
except (TypeError, ValueError, OverflowError):
    WIND_COOPS_PER_REFRESH = wind_sources.COOPS_PER_REFRESH
try:                              # the NWS API feed (step 5c): stations asked at once (1-8) and per minute (1-500)
    WIND_NWS_WORKERS = max(1, min(8, int(float(os.environ.get("WIND_NWS_WORKERS", "2")))))
except (TypeError, ValueError, OverflowError):
    WIND_NWS_WORKERS = 2
try:
    WIND_NWS_PER_REFRESH = max(1, min(500, int(float(os.environ.get("WIND_NWS_PER_REFRESH", str(wind_sources.NWS_PER_REFRESH))))))
except (TypeError, ValueError, OverflowError):
    WIND_NWS_PER_REFRESH = wind_sources.NWS_PER_REFRESH
# NOAA MADIS's public surface viewer as the NWS stations' backup (plan section 52 D): env WIND_MADIS_URL, default
# wind_sources.MADIS_HI_URL; "" = off. The viewer answers in 4-40 s: its own fetch (_madis_fetch), not the 8-s one.
WIND_MADIS_URL = os.environ.get("WIND_MADIS_URL", wind_sources.MADIS_HI_URL).strip()
WIND_MADIS_TIMEOUT = (10, 75)     # connect, read (the live query by receipt time took 45 s once: G38 P3-6)
WIND_MADIS_MAX_S = 90.0           # the whole answer (it takes 4-40 s)
# the back-fill's 2-hour windows (plan section 55): MADIS sends nothing until its query is done (20-55 s seen; on the
# test site two tries of one window were cut by the live fetch's read timeout, then 45 s), so their own, longer limits
WIND_MADIS_WINDOW_TIMEOUT = (10, 100)
WIND_MADIS_WINDOW_MAX_S = 120.0
# plan section 67's feeds (wind_more.py): each on unless WIND_<SRC>=0 (WIND_ECCC, WIND_JMA, WIND_IEM, WIND_SMHI, WIND_FMI,
# WIND_DMI, WIND_DWD, WIND_IPMA, WIND_MEI; plan section 73: WIND_WIS2, WIND_HKO, WIND_SMN); the paced ones' units per
# refresh: WIND_<SRC>_PER_REFRESH (ECCC, IEM, DWD, MEI, WIS2)
WIND_MORE_ENABLED = {k: os.environ.get("WIND_" + k.upper(), "1") != "0" for k in wind_sources.MORE_SOURCES}


def _wind_more_per_refresh():
    out = {}
    for k in ("eccc", "iem", "dwd", "mei", "wis2"):
        v = os.environ.get("WIND_" + k.upper() + "_PER_REFRESH")
        if v:
            try:
                out[k] = max(1, min(500, int(float(v))))
            except (TypeError, ValueError, OverflowError):
                pass
    return out


WIND_MORE_PER_REFRESH = _wind_more_per_refresh()
# plan section 69: the feeds that need a key (KNMI_API_KEY, FROST_CLIENT_ID, CWA_API_KEY in the environment); a source
# without its key is left out. The keys are passed to the feeds and Frost's windows only: never logged or shown.
WIND_KEYS = wind_keyed.keys_from_env()
wind_keyed.install_log_redaction()               # urllib3 names the URLs it retries: never with a key (G45 F-3)
# single-request feeds first; the paced feeds (one request per station or network) after them
WIND_WARM_ORDER = ["NDBC", "METAR", "JMA", "SMHI", "FMI", "DMI", "IPMA", "HKO", "SMN", "CWA", "KNMI", "FROST", "MADIS",
                   "MEI", "IEM", "WIS2", "DWD", "ECCC", "COOPS", "NWS"]
WIND_OFF = "Wind stations are not available on this server"
_WINDS = {"svc": None, "list": None, "providers": None, "stations": None, "base_stations": None, "base_doc": None,
          "extra_key": None}
_WINDS_LOCK = threading.Lock()
_WIND_MEMO = {"key": None, "payload": None, "etag": None, "built_ts": None, "build_s": None}
_WIND_BUILD_LOCK = threading.Lock()
_WIND_BG = {"ticks": 0, "prebuilds": 0, "errors": 0, "last_error": None, "last_tick_ts": None}
_WIND_EMPTY = _json_payload_and_etag(wind_sources.build_latest({}, {}, 0))   # the answer before anything was built


def _winds():
    """{svc: WindHistory, list: (payload, etag), providers: [...], stations: {id: station}}, loaded once; raises
    when the snapshot cannot be read."""
    with _WINDS_LOCK:
        if _WINDS["svc"] is None:
            stations, doc = wind_sources.load_stations(WIND_STATIONS_PATH)
            _WINDS["stations"] = stations
            _WINDS["base_stations"], _WINDS["base_doc"] = stations, doc
            _WINDS["list"] = _json_payload_and_etag(wind_sources.client_list(doc))
            _WINDS["providers"] = wind_sources.make_providers(stations, _points_fetch, WIND_COOPS_WORKERS, WIND_COOPS_PER_REFRESH,
                                                              WIND_NWS_WORKERS, WIND_NWS_PER_REFRESH,
                                                              madis_url=WIND_MADIS_URL or None, madis_fetch=_madis_fetch,
                                                              madis_window_fetch=_madis_window_fetch,
                                                              more_enabled=WIND_MORE_ENABLED,
                                                              more_per_refresh=WIND_MORE_PER_REFRESH,
                                                              more_far_fetch=_far_fetch,
                                                              keyed=WIND_KEYS)
            _WINDS["svc"] = wind_sources.WindHistory(stations, _points_fetch, coops_bucket=_COOPS_BUDGET, cap=_REQUEST_BUILDS)
            _WINDS["svc"].far_fetch = _far_window_fetch   # the far feeds' windows (G47 F8)
            madis = [p for p in _WINDS["providers"] if p.source == "MADIS"]
            _WINDS["svc"].madis = madis[0].row if madis else None
            # the NWS stations' 24 hours from MADIS (plan section 55) and whether it is still filling them in
            _WINDS["svc"].madis_hist = madis[0].hist if madis else None
            _WINDS["svc"].madis_filling = madis[0].filling if madis else None
            # the section-67 feeds whose windows read the feed's own 24 hours (ECCC, IPMA, Met Eireann)
            for p in _WINDS["providers"]:
                src = p.source.lower()
                if src in wind_sources.MORE_KEPT or src in wind_sources.KEYED_KEPT:
                    _WINDS["svc"].more_hist[src] = p.hist
                    if src != "ipma":                       # IPMA's feed brings its 24 hours at once
                        _WINDS["svc"].more_started[src] = time.time()
                if hasattr(p, "filling"):                   # KNMI reads its earlier files after a start
                    _WINDS["svc"].more_filling[src] = p.filling
            _WINDS["svc"].keyed = WIND_KEYS
        return _WINDS


def _wind_sync_extras(w=None):
    """Plan section 69: the stations KNMI's and Frost's feeds found at run time join the snapshot's (the station list
    the page reads, the ids the table and the windows accept). Rebuilt only when a feed's list of them changed; the
    snapshot's own rows are never replaced. True when the list was rebuilt."""
    w = w or _winds()
    got = []
    for p in w["providers"]:
        if hasattr(p, "extra_stations"):
            version, lst = p.extra_stations()
            got.append((p.source, version, lst))
    key = tuple((src, v) for src, v, _lst in got)
    with _WINDS_LOCK:
        if not got or w.get("extra_key") == key:
            return False
        stations = dict(w["base_stations"])
        doc = w["base_doc"]
        fields = doc["fields"]
        rows = [list(r) for r in doc["stations"]]
        for _src, _v, lst in got:
            for st in lst:
                if st["id"] in stations or not wind_sources.valid_id(st["id"]):
                    continue
                stations[st["id"]] = st
                rows.append([st.get(f) for f in fields])
        w["list"] = _json_payload_and_etag(wind_sources.client_list(dict(doc, stations=rows)))
        w["stations"] = stations
        w["svc"].stations = stations
        w["extra_key"] = key
    return True


def _madis_fetch(url: str, max_bytes: int, headers=None) -> bytes:
    """MADIS's viewer: a 200 body of at most max_bytes, one attempt, WIND_MADIS_TIMEOUT per read and WIND_MADIS_MAX_S in
    all (G35 F3: a trickling answer would otherwise hold one of the wind runner's two workers); the wind runner's
    thread, never a request; raises otherwise (the provider keeps its last list)."""
    return _capped_get(url, max_bytes, headers, WIND_MADIS_TIMEOUT, WIND_MADIS_MAX_S)


def _madis_window_fetch(url: str, max_bytes: int, headers=None) -> bytes:
    """A back-fill window of MADIS's viewer (plan section 55): as _madis_fetch with WIND_MADIS_WINDOW_TIMEOUT and
    WIND_MADIS_WINDOW_MAX_S (the viewer answers a window only when its query is done)."""
    return _capped_get(url, max_bytes, headers, WIND_MADIS_WINDOW_TIMEOUT, WIND_MADIS_WINDOW_MAX_S)


def get_wind_providers():
    """The wind feeds (NDBC, METAR, CO-OPS, NWS and, unless WIND_MADIS_URL is "", MADIS), built once with the
    snapshot; [] when wind stations are off or the snapshot cannot be read (the scheduler then has nothing to do)."""
    if not WIND_ENABLED:
        return []
    try:
        return list(_winds()["providers"])
    except Exception as exc:
        logger.warning("wind stations: no providers (%s)", exc)
        return []


def _wind_providers_ordered(providers):
    rank = {s: i for i, s in enumerate(WIND_WARM_ORDER)}
    return sorted(providers, key=lambda p: rank.get(p.source, len(rank)))


def _wind_memo_key(providers, snaps):
    return tuple((p.source, snap[1] if snap is not None else None) for p, snap in zip(providers, snaps))


def _wind_memo_bytes(key, providers, snaps):
    """(payload, etag) of the merged table for these snapshots: the memo's when built from exactly them, else
    one build (a burst of same-key misses builds once)."""
    with _CACHE_LOCK:
        if _WIND_MEMO["key"] == key:
            return _WIND_MEMO["payload"], _WIND_MEMO["etag"]
    with _WIND_BUILD_LOCK:
        with _CACHE_LOCK:
            if _WIND_MEMO["key"] == key:
                return _WIND_MEMO["payload"], _WIND_MEMO["etag"]
        t0 = time.monotonic()
        _wind_sync_extras()                       # stations found at run time first (plan section 69)
        lists = {p.source.lower(): (snap[0] if snap is not None else None) for p, snap in zip(providers, snaps)}
        newest = {p.source.lower(): p.newest_t() for p in providers if hasattr(p, "newest_t")}
        doc = wind_sources.build_latest(_winds()["stations"], lists, time.time(), newest)
        fed = {}
        for src in doc["fed_by"].values():
            fed[src] = fed.get(src, 0) + 1
        payload, etag = _json_payload_and_etag(doc)
        with _CACHE_LOCK:
            _WIND_MEMO.update(key=key, payload=payload, etag=etag, built_ts=time.time(), build_s=time.monotonic() - t0,
                              fed=fed)
    return payload, etag


def _wind_prebuild(providers):
    """Build the merged table when a feed published since the last build. True when a build happened."""
    snaps = [p.snapshot() for p in providers]
    key = _wind_memo_key(providers, snaps)
    with _CACHE_LOCK:
        if _WIND_MEMO["key"] == key:
            return False
    _wind_memo_bytes(key, providers, snaps)
    with _LIVE_BG_LOCK:
        _WIND_BG["prebuilds"] += 1
    return True


def _wind_tick(providers=None):
    """The wind part of a scheduler pass: queue the due feeds (cheap ones first) and prebuild the table. Nothing
    raised in here reaches the buoy part (the caller catches)."""
    providers = get_wind_providers() if providers is None else providers
    scheduled = []
    for p in _wind_providers_ordered(providers):
        try:
            if p.refresh_due() and p.schedule_refresh():
                scheduled.append(p.source)
        except Exception as exc:
            with _LIVE_BG_LOCK:
                _WIND_BG["errors"] += 1
                _WIND_BG["last_error"] = "%s: %s" % (p.source, exc)
            logger.warning("wind stations: scheduling %s failed: %s", p.source, exc)
    built = False
    try:
        built = _wind_prebuild(providers) if providers else False
    except Exception as exc:
        with _LIVE_BG_LOCK:
            _WIND_BG["errors"] += 1
            _WIND_BG["last_error"] = "prebuild: %s" % exc
        logger.warning("wind stations: table prebuild failed: %s", exc)
    with _LIVE_BG_LOCK:
        _WIND_BG["ticks"] += 1
        _WIND_BG["last_tick_ts"] = time.time()
    return {"scheduled": scheduled, "built": built}


def _wind_lists_inline(providers):
    """Every feed's (list, version, ts) asked inline (the pre-scheduler path: tests, the service off)."""
    snaps = []
    for p in providers:
        try:
            snaps.append(p.list_stations_versioned())
        except Exception as exc:
            logger.warning("wind provider %s failed: %s", p.source, exc)
            snaps.append(([], None, None))
    return snaps


def _wind_health(now):
    """The wind feeds' state for /healthz (no work, no waiting)."""
    if not WIND_ENABLED:
        return {"enabled": False}
    try:
        w = _winds()
    except Exception as exc:
        return {"enabled": True, "error": str(exc)}
    providers = w["providers"]
    statuses = [p.status() for p in providers]
    current = _wind_memo_key(providers, [p.snapshot() for p in providers])
    runner = wind_sources.get_wind_runner()
    workers = getattr(runner, "workers", 0) or 0
    stuck = sum(1 for st in statuses if (st.get("in_flight_s") or 0) > LIVE_FETCH_STUCK_SEC)
    with _CACHE_LOCK:
        memo = dict(_WIND_MEMO)
    with _LIVE_BG_LOCK:
        bg = dict(_WIND_BG)
    return {"enabled": True, "providers": statuses,
            "missing": [s["source"] for s in statuses if s["version"] is None],
            "memo": {"age_s": round(now - memo["built_ts"], 1) if memo.get("built_ts") else None,
                     "build_s": round(memo["build_s"], 3) if memo.get("build_s") is not None else None,
                     "bytes": len(memo.get("payload") or ""),
                     "sources": sum(1 for k in (memo.get("key") or ()) if k[1] is not None),
                     "current": memo.get("key") == current,
                     "complete": bool(memo.get("key")) and all(v is not None for _, v in memo["key"])},
            # the rows a relay gave in the table served (a gauge's NDBC copy, an NWS station's MADIS one: section 52 D)
            "fed_by": dict(memo.get("fed") or {}),
            "ticks": bg["ticks"], "prebuilds": bg["prebuilds"], "errors": bg["errors"], "last_error": bg["last_error"],
            "history_entries": w["svc"].entries(),
            # the wind feeds' own runner (G28 A-5): reported, never part of `ok` (the buoys do not wait for it)
            "runner": {"workers": workers, "running": getattr(runner, "running", None),
                       "waiting": getattr(runner, "waiting", None)},
            "fetch_stuck": bool(workers) and stuck >= workers}


def _wind_uncached(payload, status, retry=False):
    return _tide_uncached(payload, status, retry)


@app.route("/api/wind/stations")
def api_wind_stations():
    if not WIND_ENABLED:
        return _wind_uncached({"error": WIND_OFF}, 503)
    try:
        _wind_sync_extras()
        payload, etag = _winds()["list"]
    except Exception:
        return _wind_uncached({"error": WIND_OFF}, 503)
    return _station_list_answer(payload, etag)


# ---------------------------------------------------------------- Wave pools (plan section 119)
# Our own hand-curated list of surf pools and deep-water standing waves (wave_pools.py, wave_pools.json), drawn as small
# wave icons from zoom 5 (static_ui/pools.js). The list is read once; a row that breaks a rule is left out and logged
# (the rest are kept; the rules that depend on the day never apply here: G87 P1-1). A file that cannot be read at all is
# logged and answered 503 without being kept (the page says "unavailable" and asks again a minute later: G87 P2-6).
# WAVE_POOLS=0 switches the layer off (the route then answers 404).
WAVE_POOLS = os.environ.get("WAVE_POOLS", "1") != "0"
_POOLS = {"list": None}
_POOLS_LOCK = threading.Lock()


def _pool_list():
    """(payload, etag) of the page's list, made once per process; None when the file cannot be read (asked again)."""
    with _POOLS_LOCK:
        if _POOLS["list"] is None:
            try:
                doc = wave_pools.client_doc(wave_pools.load(log=logger.warning))
            except Exception as exc:                  # a broken file never takes the page down: logged, 503, read again
                logger.error("wave pools: %s", exc)
                return None
            _POOLS["list"] = _json_payload_and_etag(doc)
        return _POOLS["list"]


@app.route("/api/pools")
def api_pools():
    if not WAVE_POOLS:
        return _tide_uncached({"error": "Wave pools are switched off"}, 404)
    got = _pool_list()
    if got is None:
        return _tide_uncached({"error": "Wave pools are unavailable"}, 503)
    payload, etag = got
    return _station_list_answer(payload, etag)


@app.route("/api/wind/latest")
def api_wind_latest():
    """The merged table of latest readings. With the background service on: the table the scheduler built last,
    never a build or a wait in the request; feeds missing from it are named in X-Wind-Stations-Partial with
    Cache-Control: no-store, so the page asks again until the answer is complete. With the service off (tests):
    every feed asked inline."""
    if not WIND_ENABLED:
        return _wind_uncached({"error": WIND_OFF}, 503)
    try:
        providers = _winds()["providers"]
    except Exception:
        return _wind_uncached({"error": WIND_OFF}, 503)
    cdn = {"CDN-Cache-Control": "no-store"}
    if not LIVE_BACKGROUND:
        snaps = _wind_lists_inline(providers)
        payload, etag = _wind_memo_bytes(_wind_memo_key(providers, snaps), providers, snaps)
        return _json_cached_bytes(payload, etag, WIND_LATEST_MAX_AGE, cdn)
    snaps = [p.snapshot() for p in providers]
    cold = {p.source for p, snap in zip(providers, snaps) if snap is None}
    for p in _wind_providers_ordered(providers):
        if p.source in cold:                      # the scheduler does this too; a request may be first
            p.schedule_refresh()
    current = _wind_memo_key(providers, snaps)
    with _CACHE_LOCK:
        key, payload, etag = _WIND_MEMO["key"], _WIND_MEMO["payload"], _WIND_MEMO["etag"]
    if payload is None:                           # nothing built yet (the first moments after a start)
        payload, etag = _WIND_EMPTY
        built = {}
    else:
        built = dict(key or ())
    if key != current:
        _live_wake()                              # newer publishes: the scheduler builds them now
    missing = [p.source for p in providers if built.get(p.source) is None]
    resp = _json_cached_bytes(payload, etag, WIND_LATEST_MAX_AGE, cdn)
    if missing:
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["X-Wind-Stations-Partial"] = ",".join(missing)
    return resp


@app.route("/api/wind/<sid>/history")
def api_wind_history(sid):
    """A station's last 24 hours: 404 for an id not in the snapshot (never a proxy to the agencies); the tide
    routes' contract otherwise (ok cached; busy / unreachable = 503 + Retry-After 5, retry: true)."""
    if not WIND_ENABLED:
        return _wind_uncached({"error": WIND_OFF}, 503)
    try:
        w = _winds()
    except Exception:
        return _wind_uncached({"error": WIND_OFF}, 503)
    if not wind_sources.valid_id(sid) or sid not in w["stations"]:
        return _wind_uncached({"id": sid, "error": "Unknown wind station"}, 404)
    status, payload = w["svc"].history(sid, _refresh_s())
    if status == "ok":
        return _json_cached(payload, max_age=WIND_HISTORY_MAX_AGE)
    if status == "final":
        return _wind_uncached(dict(payload, final=True), 404)
    return _wind_uncached(dict(payload, retry=True), 503, retry=True)


def rank_rows(rows):
    """Every row's wave systems in rank order (point_forecast.rank_groups: height squared x peak period, the most
    powerful first), packed from the left. ONE rule for every forecast table of the site (owner, 2026-10-02): NOAA's
    bulletins list their systems by height, PacIOOS by its own order; the same swell must be "Swell 1" at a station
    and at a point beside it. The numbers of a row stay; the columns they sit in may change."""
    for row in rows or ():
        if len(row) < 2 + 3 * point_forecast.NCOL:
            continue
        groups = [(row[2 + 3 * g], row[3 + 3 * g], row[4 + 3 * g]) for g in range(point_forecast.NCOL)]
        ranked = point_forecast.rank_groups(groups)
        if ranked != groups:
            for g, (hs, tp, dr) in enumerate(ranked):
                row[2 + 3 * g], row[3 + 3 * g], row[4 + 3 * g] = hs, tp, dr
    return rows


# ---------------------- PacIOOS SWAN forecast bulletins -------------------------
# PacIOOS runs SWAN nearshore wave models for the main Hawaiian islands and
# publishes per-buoy swell-partition bulletins (same spirit as NOAA .bull files):
# 6 energy-sorted partitions (Hs/Tp/Dir) + bulk Hsig, hourly, ~7.5-day horizon,
# updated once daily ~13:00 HST. Use the "buoy.*" flavor (energy-sorted), NOT
# "P1_buoy.*" (event-tracked, 10 sparse slots).
SWAN_TABLE_BASE = "https://www.pacioos.hawaii.edu/ssi/wavebuoy/swan_bull/tables"

# NDBC station id -> PacIOOS CDIP table id (mapping from pacioos wavebuoy.js; the Pacific-island ids from the tables'
# own "% Run:... Table:<NDBC id>" header lines, plan section 64).
# The 12 Hawaii buoys and 5 Pacific-island buoys (Guam, Saipan, American Samoa, Palau) have SWAN partition bulletins;
# every other forecast point stays GFS-only. Left out: cdip273 (51214 King-Poloa, American Samoa: no NOAA forecast
# station, so no page) and cdip283 (a second Palau point with no NDBC id).
SWAN_STATIONS = {
    "51201": "cdip106",  # Waimea Bay, Oahu
    "51202": "cdip098",  # Mokapu, Oahu
    "51203": "cdip146",  # Kaumalapau, Lanai
    "51204": "cdip165",  # Kalaeloa (Barbers Point), Oahu
    "51205": "cdip187",  # Pauwela, Maui
    "51206": "cdip188",  # Hilo, Big Island
    "51207": "cdip198",  # Kaneohe Bay, Oahu
    "51208": "cdip202",  # Hanalei, Kauai
    "51210": "cdip225",  # Kaneohe Bay South, Oahu
    "51211": "cdip233",  # Pearl Harbor, Oahu
    "51212": "cdip238",  # Barbers Point Nearshore, Oahu
    "51213": "cdip239",  # Kaumalapau Southwest, Lanai
    "52200": "cdip121",  # Ipan, Guam (plan section 64)
    "52202": "cdip196",  # Ritidian Point, Guam
    "52211": "cdip197",  # Tanapag, Saipan
    "51209": "cdip189",  # Aunu'u, American Samoa
    "52212": "cdip219",  # Ngaraard, Palau
}

# The SWAN tables' freshness (plan section 64; the NWPS rule of section 59): PacIOOS publishes each region's tables
# once a day (~23:00 UTC) and skips some days; its whole export stalled for three days once (section 58). The tables
# of a region share one run and one publish time, so one representative table per region is asked (a HEAD, ~300 B)
# for its Last-Modified by the live scheduler, never on a request's path, and every successful table fetch records
# its own. Past _SWAN_NOTE_H the window says "· N h old"; past _SWAN_HIDE_H the station is served as one without
# SWAN (no button; a request for SWAN gets the GFS table) until PacIOOS publishes again.
SWAN_REGION = {"hawaii": "cdip106", "mariana": "cdip121", "samoa": "cdip189", "palau": "cdip219"}
SWAN_STATION_REGION = {sid: ("mariana" if sid in ("52200", "52202", "52211") else "samoa" if sid == "51209"
                             else "palau" if sid == "52212" else "hawaii") for sid in SWAN_STATIONS}
_SWAN_UPDATED = {r: {"updated": None, "ts": 0.0, "failed": 0.0, "error": None} for r in SWAN_REGION}
_SWAN_LOCK = threading.Lock()
_SWAN_PROBE_TTL = 5 * 60          # a region's record is asked again after this (the scheduler's pass runs every 30 s)
_SWAN_PROBE_NEG_TTL = 60          # a failed probe is tried again after this, not every pass
_SWAN_HELD_S = 6 * 3600           # a record older than this (nothing read since) decides nothing: SWAN is offered
_SWAN_NOTE_H = 36                 # the window says "· N h old" past this (a daily run reaches ~24-28 h before the next)
_SWAN_HIDE_H = 72                 # past this the station does not offer SWAN until PacIOOS publishes again
_SWAN_WIND_HEAL_H = 36            # an older table's early hours are older than every GFS winds run kept: 8 runs = 48 h
#                                   after the cycle covering the table's first shown row, ~11 h before its publish (G43)
_SWAN_PROBE_TIMEOUT = (3.05, 10)
_SWAN_CYCLE_RE = re.compile(r"PacIOOS SWAN updated (\d{8}) (\d{2}) UTC")
_SWAN_BG = {"thread": None, "started": 0}
SWAN_PROBE = os.environ.get("SWAN_PROBE", "1") != "0"   # the background HEADs (off in the tests: conftest)

VALID_MODELS = ("GFS", "SWAN", "GLWU", "NWPS", "GFSB", "ECMWF", "ICON", "AIFS", "NWS", "RRFS")
# GFSB = NOAA's own swell split (plan section 77); ECMWF / ICON / AIFS / NWS = the weather tables of a land forecast
# point (plan section 91): only point ids ask for them, and only a point on land answers with them
WEATHER_MODELS = weather_sources.MODELS

# The Great Lakes stations (plan section 50): NOAA's GLWU model publishes a bulletin for each (the 45xxx buoys, C-MAN / NOS
# sites, named beach points); the GLWU job stores them in the frames bucket (glwu/v1/<RUN>/bull/<id>.bull) with the
# NDFD winds at each station (winds.json). Names, positions and nearest civil zones in glwu_stations.json (built by
# tools/build_glwu_stations.py), kept OUT of station_list.json / station_coords.json / station_timezones.json: the
# forecast-point time-zone rule reads every coordinate there, as reviewed.
def _load_glwu_stations() -> dict:
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "glwu_stations.json"), encoding="utf-8") as f:
            data = json.load(f)
        return {str(k): v for k, v in data.items()
                if isinstance(v, dict) and isinstance(v.get("name"), str) and isinstance(v.get("tz"), str)
                and isinstance(v.get("lat"), (int, float)) and isinstance(v.get("lon"), (int, float))}
    except Exception:
        return {}


GLWU_STATIONS = _load_glwu_stations()


# The NWPS stations (plan section 59): the GFS forecast stations whose NWS office publishes CG1 point spectra within
# 25 km of the buoy (nwps_stations.json, built by tools/build_nwps_stations.py). The GFS-Wave table stays their first;
# "NWPS" is the model button's second choice, read from the job's files in the frames bucket (nwps/v1/).
def _load_nwps_stations(path: str | None = None) -> dict:
    try:
        with open(path or os.path.join(os.path.dirname(os.path.abspath(__file__)), "nwps_stations.json"),
                  encoding="utf-8") as f:
            data = json.load(f)
        return {str(k): v for k, v in (data.get("stations") or {}).items()
                if isinstance(v, dict) and isinstance(v.get("office"), str) and re.fullmatch(r"[a-z]{3}", v["office"])
                and isinstance(v.get("lat"), (int, float)) and isinstance(v.get("lon"), (int, float))}
    except Exception:
        return {}


NWPS_STATIONS = _load_nwps_stations()


# The forecast stations whose GFS-Wave bulletin is blank (sheltered water the 0.25-degree model has no sea for:
# Long Island Sound, Chesapeake Bay ...; plan section 52 C): taken off station_list.json by tools/build_station_blank.py
# (--apply), the ids kept here so an old link still answers, with a note, instead of a table of empty cells.
def _load_blank_stations(path: str | None = None) -> frozenset:
    try:
        with open(path or os.path.join(os.path.dirname(os.path.abspath(__file__)), "station_blank.json"), encoding="utf-8") as f:
            data = json.load(f)
        return frozenset(str(s) for s in data.get("removed", []) if isinstance(s, str))
    except Exception:
        return frozenset()


BLANK_STATIONS = _load_blank_stations()
BLANK_STATION_NOTE = "No model data at this point (sheltered water the wave model has no sea for)."


def resolve_model(station_id: str, requested: str | None, nwps_ok: bool | None = None,
                  swan_ok: bool | None = None) -> str:
    """Validate a requested forecast model for a station.

    A Great Lakes station is always "GLWU" (the only model with lake data). "SWAN" is honored only for stations with
    a PacIOOS bulletin whose table is not stale (plan section 64), "NWPS" only for the NWPS stations (plan section 59);
    anything else (unknown values, uncovered stations, absent param, "GLWU" off the lakes) silently resolves to "GFS"
    so stale ?model= URLs degrade gracefully. `nwps_ok` / `swan_ok`: nwps_offered / swan_offered as the caller already
    judged them, so one answer judges each once (the held record and the clock can change between two looks: G41
    re-check F-3).
    """
    if station_id in GLWU_STATIONS:
        return "GLWU"
    model = (requested or "GFS").strip().upper()
    if model not in VALID_MODELS or model == "GLWU":
        return "GFS"
    # the station's membership is checked here whatever the caller judged (a judgement can only withdraw a model)
    if model == "SWAN" and (station_id not in SWAN_STATIONS                                   # not a SWAN station, or
                            or not (swan_offered(station_id) if swan_ok is None else swan_ok)):   # its table is stale (§64)
        return "GFS"
    if model == "NWPS" and (station_id not in NWPS_STATIONS                                   # not an NWPS station, or
                            or not (nwps_offered(station_id) if nwps_ok is None else nwps_ok)):   # its office stopped (K-7)
        return "GFS"
    if model == "GFSB" and not gfsb_offered(station_id):     # NOAA's split as a choice: only where ours is the default (§77)
        return "GFS"
    if model in WEATHER_MODELS and not point_forecast.is_point_id(station_id):   # weather models: points only (§91)
        return "GFS"
    return model

# Timezones
HST = pytz.timezone("Pacific/Honolulu")
UTC = pytz.utc

# Curated list of major global timezones for the override dropdown (value, label),
# one representative per major UTC offset. The default is "(Buoy Local)" (value "");
# the backend still accepts any valid IANA tz via ?tz=, so old links keep working.
MAJOR_TIMEZONES = [
    ("UTC", "UTC (Coordinated Universal Time)"),
    ("Pacific/Honolulu", "Hawaii (UTC-10)"),
    ("America/Anchorage", "Alaska (UTC-9)"),
    ("America/Los_Angeles", "US Pacific (UTC-8)"),
    ("America/Denver", "US Mountain (UTC-7)"),
    ("America/Chicago", "US Central (UTC-6)"),
    ("America/New_York", "US Eastern (UTC-5)"),
    ("America/Halifax", "Atlantic (UTC-4)"),
    ("America/Sao_Paulo", "Brazil - Sao Paulo (UTC-3)"),
    ("Europe/London", "UK - London (UTC+0)"),
    ("Europe/Paris", "Central Europe (UTC+1)"),
    ("Europe/Athens", "Eastern Europe (UTC+2)"),
    ("Europe/Moscow", "Moscow / East Africa (UTC+3)"),
    ("Asia/Dubai", "Gulf - Dubai (UTC+4)"),
    ("Asia/Kolkata", "India (UTC+5:30)"),
    ("Asia/Bangkok", "Southeast Asia (UTC+7)"),
    ("Asia/Shanghai", "China / Singapore / W Australia (UTC+8)"),
    ("Asia/Tokyo", "Japan / Korea (UTC+9)"),
    ("Australia/Adelaide", "Central Australia (UTC+9:30)"),
    ("Australia/Sydney", "Eastern Australia (UTC+10)"),
    ("Pacific/Auckland", "New Zealand (UTC+12)"),
]

# Curated fallback stations
DEFAULT_STATIONS = {
    "51201": {"name": "Buoy 51201", "lat": 21.67, "lon": -158.12},
    "51202": {"name": "Buoy 51202", "lat": 21.45, "lon": -157.90},
    "51203": {"name": "Buoy 51203", "lat": 21.55, "lon": -157.95},
    "51211": {"name": "Buoy 51211", "lat": 21.32, "lon": -157.53},
    "51212": {"name": "Buoy 51212", "lat": 21.27, "lon": -157.47},
    "51213": {"name": "Buoy 51213", "lat": 21.17, "lon": -157.17},
    "51001": {"name": "Buoy 51001", "lat": 16.87, "lon": -156.47},
    "51002": {"name": "Buoy 51002", "lat": 12.38, "lon": -157.49},
    "51003": {"name": "Buoy 51003", "lat": 23.69, "lon": -162.25},
    "51004": {"name": "Buoy 51004", "lat": 25.84, "lon": -162.09},
}

# ----------------------------- Static station files -----------------------------

def load_station_coords() -> dict:
    """Load precomputed lat/lon from station_coords.json if present."""
    global STATION_COORDS
    if STATION_COORDS is not None:
        return STATION_COORDS
    base_dir = os.path.dirname(os.path.abspath(__file__))
    coord_path = os.path.join(base_dir, 'station_coords.json')
    coords = {}
    try:
        with open(coord_path, 'r') as f:
            data = json.load(f)
            for sid, info in data.items():
                try:
                    lat = float(info.get('lat'))
                    lon = float(info.get('lon'))
                    coords[str(sid).strip()] = {'lat': lat, 'lon': lon}
                except Exception:
                    continue
    except Exception:
        coords = {}
    STATION_COORDS = coords
    return STATION_COORDS

def load_station_timezones() -> dict:
    """Load precomputed per-buoy IANA timezone names from station_timezones.json.

    These are each buoy's *nearest civil (DST-aware) timezone* (computed offline from
    station_coords.json), which is more accurate for coastal forecasts than the
    longitude-banded nautical Etc/GMT zones TimezoneFinder returns for open water.
    Open-ocean buoys with no land nearby keep their nautical zone. Missing/invalid
    file -> empty map -> the app falls back to live TimezoneFinder lookup.
    """
    global STATION_TZ
    if STATION_TZ is not None:
        return STATION_TZ
    base_dir = os.path.dirname(os.path.abspath(__file__))
    tz_path = os.path.join(base_dir, 'station_timezones.json')
    tzs = {}
    try:
        with open(tz_path, 'r') as f:
            data = json.load(f)
        for sid, name in data.items():
            if isinstance(name, str) and name:
                tzs[str(sid).strip()] = name
    except Exception:
        tzs = {}
    STATION_TZ = tzs
    return STATION_TZ

def get_station_tz(station_id: str):
    """Return the precomputed timezone for a station id, or None if not mapped.

    Case-robust: some callers upper-case the id before lookup, so try the exact id
    first then its upper-cased form (no key collisions exist between the two).
    """
    if not station_id:
        return None
    m = load_station_timezones()
    k = str(station_id).strip()
    lake = GLWU_STATIONS.get(k)                       # a Great Lakes station's zone (plan section 50)
    return m.get(k) or m.get(k.upper()) or (lake["tz"] if lake else None)

def load_station_metadata():
    """Fetch NDBC station_table for names and coarse lat/lon; fallback to defaults."""
    global STATION_META
    if STATION_META is not None:
        return STATION_META
    station_url = "https://www.ndbc.noaa.gov/data/stations/station_table.txt"
    meta = {}
    try:
        res = HTTP.get(station_url, timeout=30)
        res.raise_for_status()
        for line in res.text.splitlines():
            if not line or line.startswith('#'):
                continue
            parts = line.split('|')
            if len(parts) < 7:
                continue
            station_id = parts[0].strip()
            if not station_id:
                continue
            name = parts[4].strip() or station_id
            location_field = parts[6].strip()
            tokens = location_field.split()
            if len(tokens) >= 4:
                try:
                    lat_val = float(tokens[0]); lat_dir = tokens[1].upper()
                    lon_val = float(tokens[2]); lon_dir = tokens[3].upper()
                    lat = lat_val if lat_dir == 'N' else -lat_val
                    lon = lon_val if lon_dir == 'E' else -lon_val
                    meta[station_id] = {'name': name, 'lat': lat, 'lon': lon}
                except Exception:
                    continue
        STATION_META = meta
    except Exception:
        STATION_META = DEFAULT_STATIONS.copy()
    return STATION_META

def get_station_list() -> list[tuple[str, str]]:
    """Read station_list.json; fallback to DEFAULT_STATIONS."""
    stations = []
    try:
        base_dir = os.path.dirname(os.path.abspath(__file__))
        json_path = os.path.join(base_dir, 'station_list.json')
        with open(json_path, 'r') as f:
            station_ids = json.load(f)
        meta = {}
        try:
            meta = load_station_metadata()
        except Exception:
            meta = {}
        for sid in station_ids:
            sid_str = str(sid).strip()
            if not sid_str:
                continue
            info = meta.get(sid_str)
            name = info['name'] if info and 'name' in info else sid_str
            stations.append((sid_str, name))
        listed = {sid for sid, _ in stations}
        for sid, info in GLWU_STATIONS.items():      # the Great Lakes stations follow (plan section 50)
            if sid not in listed:
                stations.append((sid, info["name"]))
        if stations:
            return stations
    except Exception:
        pass
    return [(sid, info.get('name', sid)) for sid, info in DEFAULT_STATIONS.items()]

def get_stations_data():
    """Return list of {id, name, lat, lon} used by /stations.json."""
    global stations_data_cache
    if stations_data_cache is not None:
        return stations_data_cache
    try:
        ids_with_names = get_station_list()
        id_list = [sid for sid, _ in ids_with_names]
    except Exception:
        id_list = []
    try:
        meta = load_station_metadata()
    except Exception:
        meta = {}
    coords_map = load_station_coords()
    data_list = []
    for sid in id_list:
        name = sid
        info = meta.get(sid)
        if info and 'name' in info:
            name = info['name']
        lat = lon = None
        if sid in coords_map:
            lat = coords_map[sid]['lat']
            lon = coords_map[sid]['lon']
        lake = GLWU_STATIONS.get(sid)
        if lake:                                     # a Great Lakes station: its own file's name and position
            name, lat, lon = lake["name"], lake["lat"], lake["lon"]
        if (lat is None or lon is None) and sid in DEFAULT_STATIONS:
            fallback_info = DEFAULT_STATIONS[sid]
            lat = fallback_info.get('lat')
            lon = fallback_info.get('lon')
        if lat is not None and lon is not None:
            data_list.append({'id': sid, 'name': name, 'lat': lat, 'lon': lon})
    stations_data_cache = data_list
    return stations_data_cache

@app.route('/stations.json')
def stations_json():
    # Station geometry is effectively static; allow client/CDN caching + 304s.
    payload, etag = _json_payload_and_etag(get_stations_data())
    return _json_cached_bytes(payload, etag, 3600, {"CDN-Cache-Control": "max-age=3600"})


# The site icon (owner 2026-09-27): the owner's "AS" monogram (static_icons/, trimmed and squared from the owner's
# file; the sharing card og-image.jpg is the wordmark on the site's navy). Stable URLs, because Google reads the icon
# from <link rel="icon"> and wants it to stay put; the page links them with ?v=ICON_VERSION only so browsers drop an
# older cached icon. A week in the cache, as before.
_ICON_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static_icons")
_ICONS = {"favicon.ico": "image/x-icon", "icon-192.png": "image/png", "apple-touch-icon.png": "image/png",
          "og-image.jpg": "image/jpeg"}
ICON_VERSION = "3"
SITE_ORIGIN = "https://allshoresurf.com"
SITE_TITLE = "Allshore Surf | Surf Forecast & Live Buoys"
SITE_DESCRIPTION = ("Surf forecasts from NOAA wave models: swell height, period and direction for thousands of points "
                    "worldwide, live readings from about 600 buoys, and animated wave and wind maps.")   # no "free" (owner)


def _site_icon(name):
    resp = send_file(os.path.join(_ICON_DIR, name), mimetype=_ICONS[name], conditional=True)
    resp.headers["Cache-Control"] = "public, max-age=604800"
    resp.headers["X-Content-Type-Options"] = "nosniff"
    return resp


@app.route('/favicon.ico')
def favicon():
    return _site_icon("favicon.ico")


@app.route('/icon-192.png')
def icon_192():
    return _site_icon("icon-192.png")


@app.route('/apple-touch-icon.png')
def apple_touch_icon():
    return _site_icon("apple-touch-icon.png")


@app.route('/og-image.jpg')
def og_image():
    return _site_icon("og-image.jpg")


def _is_public_host():
    return request.host.split(":")[0].lower() in ("allshoresurf.com", "www.allshoresurf.com")


@app.route('/robots.txt')
def robots_txt():
    """Search engines may crawl allshoresurf.com; the Render addresses (the test site and the production
    service's onrender.com name) are never indexed as copies of it."""
    if _is_public_host():
        body = "User-agent: *\nAllow: /\n\nSitemap: %s/sitemap.xml\n" % SITE_ORIGIN
    else:
        body = "User-agent: *\nDisallow: /\n"
    resp = app.response_class(body, mimetype="text/plain")
    resp.headers["Cache-Control"] = "public, max-age=86400"
    return resp


@app.route('/sitemap.xml')
def sitemap_xml():
    body = ('<?xml version="1.0" encoding="UTF-8"?>\n'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
            '  <url><loc>%s/</loc><changefreq>hourly</changefreq></url>\n'
            '</urlset>\n') % SITE_ORIGIN
    resp = app.response_class(body, mimetype="application/xml")
    resp.headers["Cache-Control"] = "public, max-age=86400"
    return resp

# ----------------------------- NOAA run detection ------------------------------

_PROBE_HTTP = requests.Session()       # the run probe: no retry adapter (app.HTTP's retries: 31 s on a silent host)
_PROBE_TIMEOUT = (3, 5)                # connect, read
_PROBE_BUDGET_S = 15                   # the whole probe; the real hosts answer it in 1-2 s (G36 re-check F-3)
_PROBE_RETRY_STATUS = (429, 500, 502, 503, 504)   # asked once more (re-check F-1; app.HTTP's adapter asks these twice more)
_RUN_MIN_AGE = 3 * 3600                # no cycle reaches NOAA's servers sooner (the bulletins come ~5.3 h after it)


def _probe_head(url: str, deadline: float):
    """(status, Content-Length) of a HEAD, or (None, the error's name) when the host did not answer. A connection the
    server dropped before answering (NOAA's bucket closes idle keep-alive ones: G36 B-1) and an answer in
    _PROBE_RETRY_STATUS (re-check F-1) are asked once more, while _RETRY_MIN_LEFT_S of the probe is left (fresh check
    F2). Each attempt's timeouts are clipped to the probe's `deadline`."""
    for attempt in (0, 1):
        timeout = _clip_timeout(_PROBE_TIMEOUT, deadline - time.monotonic())
        try:
            resp = _PROBE_HTTP.head(url, timeout=timeout)
        except Exception as exc:
            if not attempt and _dropped_connection(exc) and _time_left_to_retry(deadline):
                continue
            logger.debug("run probe failed for %s: %r", url, exc)
            return None, type(exc).__name__
        if not attempt and resp.status_code in _PROBE_RETRY_STATUS and _time_left_to_retry(deadline):
            continue
        try:
            length = int(resp.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            length = 0
        return resp.status_code, length


def _detect_latest_run():
    """
    Find the most recent available GFS wave run (G36 B-2): the run's bulletin archive on AWS is asked for each
    cycle, newest first (18/12/06/00Z of today, then yesterday; a cycle younger than _RUN_MIN_AGE is not asked:
    nothing is published that soon), until one is there; then NOMADS (51201's bulletin) only for the cycles NEWER
    than that archive (NOMADS has a cycle a minute or two before AWS). Each HEAD has a short timeout (a dropped
    connection and a 429 / 500 / 502 / 503 / 504 are asked once more while time is left), and the whole probe at
    most _PROBE_BUDGET_S (no HEAD is started past it, though one may end slightly after it). Only "not there"
    moves the scan on to an older cycle: a 404 from the archive, a 403 or 404 from NOMADS (which answers 403 for a
    cycle it has not written). Any other answer (no answer, a refusal, another status, a 5xx on its second ask)
    stops asking that host in this probe, so a hiccup on the newest archive never makes an older run look like the
    newest (re-check F-1). An archive of another length than the committed index's still counts: its members are
    still read and checked one by one (a member whose header no longer matches comes from NOMADS), and /healthz says
    the layout looks changed.
    Wrapped by the cached get_latest_run() below.
    """
    now = datetime.utcnow()
    cycles = []
    for delta_day in [0, 1]:
        day = now - timedelta(days=delta_day)
        for hour in [18, 12, 6, 0]:
            if day.replace(hour=hour, minute=0, second=0, microsecond=0) <= now - timedelta(seconds=_RUN_MIN_AGE):
                cycles.append((day.strftime("%Y%m%d"), f"{hour:02d}"))
    seen = {}                                     # host -> the last answer (a status or an error), for the log
    found = None                                  # the index in `cycles` of the newest archive
    deadline = time.monotonic() + _PROBE_BUDGET_S
    if BULL_ARCHIVE and gfs_bulletins.INDEX:
        for i, (ymd, hh) in enumerate(cycles):
            if time.monotonic() >= deadline:
                seen["probe"] = "out of time"
                break
            url = gfs_bulletins.archive_url(ymd, hh, NOAA_BUCKET)
            status, info = _probe_head(url, deadline)
            if status == 200:
                found = i
                if info != gfs_bulletins.ARCHIVE_BYTES:
                    detail = f"{ymd} {hh}Z archive is {info} B, the index {gfs_bulletins.ARCHIVE_BYTES} B"
                    gfs_bulletins.STATS.probe_layout(detail)
                    logger.warning("run probe: %s: its bulletins are checked one by one", detail)
                else:
                    gfs_bulletins.STATS.probe_layout(None)
                break
            seen[_host(url)] = info if status is None else f"HTTP {status}"
            # Only a 404 is "not there": NOAA's bucket lists publicly, so S3 answers 404 for a missing key (a 403 only
            # without public listing); a 403 here more likely refuses the site's address. The bulletin reader counts a
            # 403 as `missing`, a counter only: it asks NOMADS either way (fresh check F4).
            if status != 404:
                break                             # no answer, a refusal, a 5xx: not asked again, never "an older one"
    if not NOMADS_DISABLED:
        for ymd, hh in (cycles if found is None else cycles[:found]):
            if time.monotonic() >= deadline:
                seen["probe"] = "out of time"
                break
            url = f"{NOAA_BASE}/gfs.{ymd}/{hh}/wave/station/bulls.t{hh}z/gfswave.51201.bull"
            status, info = _probe_head(url, deadline)
            if status == 200:
                return ymd, hh
            seen[_host(url)] = info if status is None else f"HTTP {status}"
            if status not in (403, 404):
                break                             # no answer, a 5xx: NOMADS is not asked again in this probe
    if found is not None:
        return cycles[found]
    logger.warning("run probe: no GFS-wave run found (last answers: %s)",
                   ", ".join(f"{h} {a}" for h, a in seen.items()) or "none")
    return None, None


def _held_run():
    """The last run a probe found, while younger than _RUN_KEEP, else None. Under _CACHE_LOCK."""
    good = _RUN_CACHE["good"]
    return good if good is not None and time.time() - _RUN_CACHE["good_ts"] < _RUN_KEEP else None


def get_latest_run():
    """Cached wrapper around _detect_latest_run() — probe at most once per TTL, one probe at a time (G36 B-2). A
    caller that finds a probe running gets the run already held (younger than _RUN_KEEP) at once; only a process with
    no run waits for the probe (re-check F-3). A failed probe is asked again after _RUN_NEG_TTL; meanwhile the last
    run found is still served."""
    def fresh():
        cached = _RUN_CACHE["value"]
        ttl = _RUN_NEG_TTL if _RUN_CACHE["failed"] or not cached[0] else _RUN_CACHE_TTL
        return cached if _RUN_CACHE["ts"] > 0 and _fresh(_RUN_CACHE["ts"], ttl) else None

    with _CACHE_LOCK:
        cached = fresh()
        held = _held_run()
    if cached is not None:
        return cached
    lock = _RUN_PROBE_LOCK
    if not lock.acquire(blocking=held is None):
        return held                               # a probe is running: the run held meanwhile
    try:
        with _CACHE_LOCK:
            cached = fresh()                      # a probe that finished while this caller waited
        if cached is not None:
            return cached
        result = _detect_latest_run()
        with _CACHE_LOCK:
            now = time.time()
            _RUN_CACHE["ts"] = now
            if result and result[0]:
                _RUN_CACHE.update(value=result, failed=False, good=result, good_ts=now)
            else:
                good = _RUN_CACHE["good"]
                keep = good is not None and now - _RUN_CACHE["good_ts"] < _RUN_KEEP
                _RUN_CACHE.update(value=good if keep else (None, None), failed=True)
                logger.warning("get_latest_run: no recent GFS-wave run detected%s",
                               f"; still serving {good[0]} {good[1]}Z" if keep else "")
            return _RUN_CACHE["value"]
    finally:
        lock.release()


def _run_health():
    """The run probe for /healthz (re-check F-6): the run served, whether the last probe failed (the run then is the
    one kept from the last good probe), and the ages of the last probe and of the last good one."""
    with _CACHE_LOCK:
        now = time.time()
        value, good = _RUN_CACHE["value"], _RUN_CACHE["good"]
        return {"run": "".join(value) if value and value[0] else None, "failed": _RUN_CACHE["failed"],
                "probe_age_s": round(now - _RUN_CACHE["ts"]) if _RUN_CACHE["ts"] else None,
                "good_run": "".join(good) if good else None,
                "good_age_s": round(now - _RUN_CACHE["good_ts"]) if _RUN_CACHE["good_ts"] else None}


# ---------------------- GFS station wind (.spec bulletins) ----------------------
# NOAA publishes a gfswave.{id}.spec file alongside each .bull (same directory,
# same cycle, same 385 hourly timesteps). Each timestep carries ONE quoted
# station line whose 4th/5th floats are the GFS forcing wind at that point:
#   20260704 120000
#   '51201     '  21.67-158.12     472.7   8.09  71.6   0.05 139.8
#    name          lat lon         depth   U10    Udir   cur  curdir
# U10 is m/s; Udir is degrees FROM true north (verified vs live buoy obs) -- the
# same FROM convention as the wave directions, so NO flip is applied anywhere.
# The file is ~7.75MB (mostly spectra we skip); it is streamed and cached per
# (station, cycle), shared across tz/unit/model variants.
_WIND_CACHE = {}            # (station_id, date_str, run_str) -> {"ts", "data", "ttl"}
_WIND_CACHE_TTL = 30 * 60   # aligned with _FORECAST_CACHE / _RUN_CACHE
_WIND_NEG_TTL = 5 * 60      # failed/empty fetches retry sooner (spec can publish after bulls)
_WIND_CACHE_MAX = 256          # the 12 SWAN points and the 112 NWPS stations hold two runs each (the back-fill)
_WIND_PAST_RUN_TTL = 6 * 3600  # a past cycle's spec never changes (the SWAN back-fill, plan section 27)
_WIND_INFLIGHT = {}         # key -> Lock: collapse concurrent cold misses (singleflight)

# The stations' GFS winds published by the GFS winds job (plan section 53 B/C) under gfswave/winds/v1/<RUN>/ in the
# frames bucket: winds.bin (count x 385 x 2 uint16 LE: 0.01 m/s, 0.1 deg FROM; 65535 missing) + index.json (station ->
# slot, sha256). The values are the .spec's own (2 and 1 decimals), so a station read from here equals what the .spec
# parser gives. Asked FIRST; NOMADS's .spec stays the fallback (a run the job has not published yet, a station not in it,
# a damaged object). GFS_WINDS=0 skips it (a diagnostic).
GFS_WINDS = os.environ.get("GFS_WINDS", "1") != "0"
GFSWINDS_PREFIX = "gfswave/winds/v1"
_GFS_WINDS_STEPS = 385
_GFS_WINDS_RECORD = _GFS_WINDS_STEPS * 4
_GFS_WINDS_MAX = {"index": 512 * 1024, "winds": 8 * 1024 * 1024}
_GFS_WINDS_KEEP_RUNS = 8               # held here: the newest run and the SWAN / NWPS back-fills' (G41 B-5)
_GFS_WINDS_MISS_TTL = 120              # a run the job has not published yet (404): asked again after this
_GFS_WINDS_ERR_TTL = 60                # any other failure
_GFS_WINDS_LOCK = threading.Lock()
_GFS_WINDS_RUNS = OrderedDict()        # run -> {"stations": {sid: slot}, "body": bytes}
_GFS_WINDS_FAILED = {}                 # run -> monotonic time before which it is not asked again
_GFS_WINDS_INFLIGHT = {}               # run -> Lock (singleflight)
_GFS_WINDS_STATS = {"r2": 0, "nomads": 0, "not_in_run": 0, "run_missing": 0, "errors": 0, "last_error": None,
                    "last_run": None, "keep_last": 0, "keep_last_run": None}


def _gfs_winds_note(key, detail=None, run=None):
    """Count one outcome; `run` (an R2 read) moves last_run only forward: the newest run served (G36 B-3d)."""
    with _GFS_WINDS_LOCK:
        _GFS_WINDS_STATS[key] += 1
        if detail:
            _GFS_WINDS_STATS["last_error"] = detail
        if run and (_GFS_WINDS_STATS["last_run"] or "") < run:
            _GFS_WINDS_STATS["last_run"] = run


def _gfs_winds_check(index, body, run):
    """None when (index, body) are a whole gfswinds-v1 table of that run, else what is wrong."""
    if not isinstance(index, dict) or index.get("format") != "gfswinds-v1" or index.get("run") != run:
        return "not a gfswinds-v1 index of this run"
    st, count = index.get("stations"), index.get("count")
    if (index.get("steps") != list(range(_GFS_WINDS_STEPS)) or index.get("record_bytes") != _GFS_WINDS_RECORD
            or index.get("missing") != 65535):
        return "another layout"
    if not isinstance(st, dict) or not isinstance(count, int) or count != len(st):
        return "a bad station list"
    if sorted(v for v in st.values() if isinstance(v, int) and not isinstance(v, bool)) != list(range(count)):
        return "bad slots"
    if len(body) != count * _GFS_WINDS_RECORD:
        return f"winds.bin is {len(body)} B for {count} stations"
    if hashlib.sha256(body).hexdigest() != index.get("sha256"):
        return "winds.bin does not match its index"
    return None


def _gfs_winds_run(date_str: str, run_str: str):
    """The run's winds table from the bucket ({"stations", "body"}), or None (no bucket here, GFS_WINDS=0, not published
    yet, unreadable: the caller reads NOMADS). One read per run per process (the last _GFS_WINDS_KEEP_RUNS kept)."""
    root = _points_root()
    if not GFS_WINDS or not root:
        return None
    run = f"{date_str}{run_str}"
    with _GFS_WINDS_LOCK:
        table = _GFS_WINDS_RUNS.get(run)
        if table is not None:
            _GFS_WINDS_RUNS.move_to_end(run)
            return table
        if time.monotonic() < _GFS_WINDS_FAILED.get(run, 0):
            return None
        lock = _GFS_WINDS_INFLIGHT.setdefault(run, threading.Lock())
    with lock:
        with _GFS_WINDS_LOCK:
            table = _GFS_WINDS_RUNS.get(run)
            if table is not None or time.monotonic() < _GFS_WINDS_FAILED.get(run, 0):
                return table
        try:
            index = json.loads(_points_fetch(f"{root}/{GFSWINDS_PREFIX}/{run}/index.json",
                                             _GFS_WINDS_MAX["index"], retry_dropped=True).decode("utf-8"))
            body = _points_fetch(f"{root}/{GFSWINDS_PREFIX}/{run}/winds.bin", _GFS_WINDS_MAX["winds"],
                                 retry_dropped=True)
            bad = _gfs_winds_check(index, body, run)
            if bad:
                raise ValueError(bad)
        except Exception as exc:
            missing = getattr(exc, "status", None) == 404      # not published yet; a 403 is an error (G36 B-3c)
            wait = _GFS_WINDS_MISS_TTL if missing else _GFS_WINDS_ERR_TTL
            with _GFS_WINDS_LOCK:
                _GFS_WINDS_FAILED[run] = time.monotonic() + wait
                _GFS_WINDS_INFLIGHT.pop(run, None)
            if missing:
                _gfs_winds_note("run_missing")
            else:
                logger.warning("GFS winds %s unreadable: %r", run, exc)
                _gfs_winds_note("errors", f"{run}: {exc!r}"[:300])
            return None
        table = {"stations": dict(index["stations"]), "body": body}
        with _GFS_WINDS_LOCK:
            _GFS_WINDS_RUNS[run] = table
            while len(_GFS_WINDS_RUNS) > _GFS_WINDS_KEEP_RUNS:
                _GFS_WINDS_RUNS.popitem(last=False)
            _GFS_WINDS_FAILED.pop(run, None)
            _GFS_WINDS_INFLIGHT.pop(run, None)
        return table


def _gfs_winds_station(table, station_id: str, date_str: str, run_str: str):
    """{naive UTC datetime: (u10 m/s, dir FROM)} of the station from the run's table (the same floats the .spec parser
    gives: 809 / 100 == 8.09), or None when the station is not in it."""
    slot = table["stations"].get(station_id)
    if slot is None:
        return None
    vals = struct.unpack_from(f"<{_GFS_WINDS_STEPS * 2}H", table["body"], slot * _GFS_WINDS_RECORD)
    base = datetime.strptime(date_str + run_str, "%Y%m%d%H")
    return {base + timedelta(hours=h): (vals[2 * h] / 100, vals[2 * h + 1] / 10)
            for h in range(_GFS_WINDS_STEPS) if vals[2 * h] != 65535}


def _gfs_winds_health():
    with _GFS_WINDS_LOCK:
        return {"enabled": GFS_WINDS and bool(_points_root()), "runs_held": list(_GFS_WINDS_RUNS),
                **_GFS_WINDS_STATS}

# Bounds on the streaming .spec download so a stuck/corrupt/huge NOMADS response
# can never hold a worker indefinitely or exhaust memory. Real spec ~7.75MB.
_WIND_FETCH_MAX_S = 45              # total wall-clock for the whole download
_SPEC_MAX_BYTES = 32 * 1024 * 1024  # ~4x the real file; abort runaway bodies
_SPEC_MAX_LINE = 1 * 1024 * 1024    # no legit spec line approaches this

_SPEC_DT_RE = re.compile(r"^(\d{8})\s+(\d{6})\s*$")
_SPEC_FLOAT_RE = re.compile(r"-?\d+\.\d+")


def _bounded_spec_lines(resp, max_bytes=_SPEC_MAX_BYTES, max_line=_SPEC_MAX_LINE,
                        chunk_size=65536):
    """Yield decoded text lines from a streaming response under a hard byte
    budget, splitting on newlines ourselves.

    requests' iter_lines buffers a newline-free body entirely in RAM before
    yielding anything; iterating iter_content and splitting here caps both total
    bytes and per-line length, raising (-> caller's fail-soft {}) on breach.
    """
    total = 0
    buf = b""
    for chunk in resp.iter_content(chunk_size=chunk_size):
        if not chunk:
            continue
        total += len(chunk)
        if total > max_bytes:
            raise ValueError("spec exceeded byte budget")
        buf += chunk
        start = 0
        nl = buf.find(b"\n", start)
        while nl >= 0:
            yield buf[start:nl].decode("ascii", "replace")
            start = nl + 1
            nl = buf.find(b"\n", start)
        buf = buf[start:]
        if len(buf) > max_line:
            raise ValueError("spec line exceeded budget")
    if buf:
        yield buf.decode("ascii", "replace")


def _parse_spec_wind_text(lines):
    """Extract per-timestep wind from WW3 .spec lines (pure, no I/O).

    lines: iterable of str. Returns {naive UTC datetime: (u10_ms, udir_from_deg)}.
    Only the datetime line and the FIRST quoted station line of each block are
    read; the file header's own quoted title line is ignored (no datetime is
    pending yet) and spectra lines can match neither pattern.
    """
    out = {}
    pending_dt = None
    for raw in lines:
        # iter_lines can yield bytes even with decode_unicode=True when the
        # server (NOMADS) sends no charset -- normalize here so the parser
        # accepts either.
        if isinstance(raw, bytes):
            raw = raw.decode("ascii", "replace")
        s = (raw or "").strip()
        if not s:
            continue
        if pending_dt is not None and s[0] == "'":
            # '51201     '  21.67-158.12  472.7  8.09  71.6 ... -- lat/lon can
            # RUN TOGETHER when lon is negative, so split off the quoted name
            # and pull floats by regex instead of str.split().
            parts = s.split("'")
            rest = parts[2] if len(parts) >= 3 else ""
            vals = _SPEC_FLOAT_RE.findall(rest)
            if len(vals) >= 5:  # [lat, lon, depth, U10, Udir, ...]
                try:
                    u10, udir = float(vals[3]), float(vals[4])
                    # float() of a 300+-digit token returns inf (not an error);
                    # store only finite pairs so a corrupt line degrades to a
                    # blank cell instead of reaching int(round(inf)) downstream.
                    if math.isfinite(u10) and math.isfinite(udir):
                        out[pending_dt] = (u10, udir)
                except ValueError:
                    pass
            pending_dt = None
            continue
        if s[0].isdigit() and len(s) <= 20:  # cheap pre-filter before the regex
            m = _SPEC_DT_RE.match(s)
            if m:
                try:
                    pending_dt = datetime.strptime(m.group(1) + m.group(2), "%Y%m%d%H%M%S")
                except ValueError:
                    pending_dt = None
    return out


def get_station_wind(station_id: str, date_str: str | None = None,
                     run_str: str | None = None, keep_s: int | None = None) -> dict:
    """Cached GFS wind time series for a station: from the GFS winds job's table in the frames bucket (plan section 53),
    else from its gfswave .spec file on NOMADS.

    Pass (date_str, run_str) to pin the exact cycle (the GFS parser does, so
    bull and spec always come from the same run); omitted -> latest cycle.
    Returns {} on ANY failure -- the wave table must never break because wind
    failed; blank wind cells are the worst case. Empty results are cached with
    the shorter _WIND_NEG_TTL so a transient miss recovers quickly without
    re-attempting a 7.75MB download on every click.
    keep_s: how long a successful fetch stays cached (default _WIND_CACHE_TTL); a past run's spec never
    changes, so the SWAN back-fill keeps it for hours (plan section 27).
    """
    try:
        if not date_str or not run_str:
            date_str, run_str = get_latest_run()
        if not date_str or not run_str:
            return {}
        key = (station_id, date_str, run_str)

        def _read_cache():
            with _CACHE_LOCK:
                e = _WIND_CACHE.get(key)
                if e and _fresh(e["ts"], e.get("ttl", _WIND_CACHE_TTL)):
                    return e["data"]
            return None

        cached = _read_cache()
        if cached is not None:
            return cached

        # Singleflight: collapse concurrent cold misses for the same station so
        # a burst can't each download the 7.75MB spec.
        with _CACHE_LOCK:
            flock = _WIND_INFLIGHT.setdefault(key, threading.Lock())
        with flock:
            cached = _read_cache()  # double-checked: a peer may have filled it
            if cached is not None:
                return cached

            table = _gfs_winds_run(date_str, run_str)       # the GFS winds job's table first (plan section 53)
            wind = _gfs_winds_station(table, station_id, date_str, run_str) if table is not None else None
            if wind is not None:
                _gfs_winds_note("r2", run=f"{date_str}{run_str}")
                ttl = keep_s or _WIND_CACHE_TTL
                with _CACHE_LOCK:
                    _WIND_CACHE[key] = {"ts": time.time(), "data": wind, "ttl": ttl}
                    _evict_oldest(_WIND_CACHE, _WIND_CACHE_MAX)
                    _WIND_INFLIGHT.pop(key, None)
                return wind
            if table is not None:
                _gfs_winds_note("not_in_run")
            url = (f"{NOAA_BASE}/gfs.{date_str}/{run_str}/wave/station/"
                   f"bulls.t{run_str}z/gfswave.{station_id}.spec")
            wind = {}
            try:
                if NOMADS_DISABLED:
                    raise ConnectionError("NOMADS_DISABLED=1")
                with HTTP.get(url, stream=True, timeout=(10, 30)) as resp:
                    if resp.status_code == 200:
                        # Total wall-clock cap: read timeout is per-recv, so a
                        # slow drip could otherwise hold a worker forever. The
                        # timer force-closes the socket -> iter_content raises ->
                        # fail-soft below.
                        killer = threading.Timer(_WIND_FETCH_MAX_S, resp.close)
                        killer.daemon = True
                        killer.start()
                        try:
                            wind = _parse_spec_wind_text(_bounded_spec_lines(resp))
                        finally:
                            killer.cancel()
                    else:
                        # logged so a blank Wind column can be traced afterwards (plan section 27)
                        logger.warning("wind spec HTTP %s for %s (run %s %sZ)", resp.status_code,
                                       station_id, date_str, run_str)
            except Exception as exc:
                logger.warning("wind spec fetch failed for %s: %r", station_id, exc)
                wind = {}
            if wind:
                _gfs_winds_note("nomads")

            ttl = (keep_s or _WIND_CACHE_TTL) if wind else _WIND_NEG_TTL
            with _CACHE_LOCK:
                _WIND_CACHE[key] = {"ts": time.time(), "data": wind, "ttl": ttl}
                _evict_oldest(_WIND_CACHE, _WIND_CACHE_MAX)
                _WIND_INFLIGHT.pop(key, None)
            return wind
    except Exception as exc:
        logger.warning("get_station_wind failed for %s: %r", station_id, exc)
        return {}


def _wind_row_cells(wind_map: dict, dt_utc: datetime) -> list:
    """[u10_ms|None, dir_deg_int|None] for a forecast row, joined on the UTC hour. With RRFS_WIND on (plan section 99)
    four cells: + [gust m/s | None, source label | None] (a wind map value may carry them: (speed, dir, gust, label));
    wind stays at row[20]/row[21], gust row[22], the label row[23], combined row[-1]."""
    cells = _wind_row_cells_2(wind_map, dt_utc)
    if not _rrfs_wind_on():
        return cells
    hit = wind_map.get(dt_utc.replace(minute=0, second=0, microsecond=0)) if wind_map and dt_utc is not None else None
    gust = src = None
    if cells[0] is not None and hit and len(hit) >= 4:
        try:
            g = hit[2]
            gust = float(g) if g is not None and math.isfinite(float(g)) else None
        except (TypeError, ValueError):
            gust = None
        src = hit[3] if isinstance(hit[3], str) else None
    return cells + [gust, src]


def _wind_row_cells_2(wind_map: dict, dt_utc: datetime) -> list:
    """[u10_ms|None, dir_deg_int|None] for a forecast row, joined on the UTC hour."""
    if not wind_map or dt_utc is None:
        return [None, None]
    hit = wind_map.get(dt_utc.replace(minute=0, second=0, microsecond=0))
    if not hit:
        return [None, None]
    u10, udir = hit[0], hit[1]
    try:
        if u10 is None or not math.isfinite(float(u10)):
            return [None, None]
        # int(round(inf)) raises OverflowError (not ValueError) -- catch it so a
        # non-finite direction blanks the cell rather than breaking the table.
        d = None
        if udir is not None and math.isfinite(float(udir)):
            d = int(round(float(udir))) % 360
        return [float(u10), d]
    except (TypeError, ValueError, OverflowError):
        return [None, None]


# ----------------------------- Bulletin parser ---------------------------------

def _safe_tzname_for_latlon(lat, lon):
    try:
        finder = get_tz_finder()
        name = finder.timezone_at(lat=lat, lng=lon)
        return name or 'UTC'
    except Exception:
        return 'UTC'

def _parse_header_coords(location_str: str):
    """Parse '(21.67N 158.12W)' from the Location header."""
    import re
    lat = lon = None
    if not location_str:
        return None, None
    m = re.search(r"\(([-+]?\d+(?:\.\d+)?)\s*([NS])\s+([-+]?\d+(?:\.\d+)?)\s*([EW])\)", location_str)
    if m:
        try:
            lat_val = float(m.group(1)); lat_dir = m.group(2).upper()
            lon_val = float(m.group(3)); lon_dir = m.group(4).upper()
            lat = lat_val if lat_dir == 'N' else -lat_val
            lon = lon_val if lon_dir == 'E' else -lon_val
        except Exception:
            lat = lon = None
    return lat, lon

def _strip_header_prefix(line: str, key: str) -> str:
    """Remove leading 'Cycle :' or 'Location :' (case/space tolerant)."""
    import re
    if not line:
        return ""
    m = re.match(rf"^\s*{re.escape(key)}\s*:?\s*(.*)$", line, flags=re.IGNORECASE)
    return (m.group(1) if m else line).strip()

def _fmt_latlon(lat: float | None, lon: float | None) -> str | None:
    if lat is None or lon is None:
        return None
    lat_hemi = "N" if lat >= 0 else "S"
    lon_hemi = "E" if lon >= 0 else "W"
    return f"{abs(lat):.2f}{lat_hemi} {abs(lon):.2f}{lon_hemi}"

_COMPASS16 = ["N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE",
              "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW"]

def _compass16(deg) -> str:
    """16-point compass label; each sector spans 22.5 deg, N spans 348.75-11.25."""
    return _COMPASS16[int(((float(deg) % 360) + 11.25) // 22.5) % 16]

def _resolve_day_hour_ts(cycle_dt_utc: datetime, day_val: int, hour_val: int, last_dt_utc: datetime | None) -> datetime:
    """
    Build a *correct* UTC datetime for 'day & hour' rows.

    Rules:
    - If day < cycle_day -> roll to NEXT calendar month (with year rollover).
    - Validate day against month length.
    - If the result is before the cycle time (e.g., same day but earlier hour), add one day.
    - Guarantee strictly increasing timestamps: if <= last row, bump by 1 hour until monotonic.
    """
    y = cycle_dt_utc.year
    m = cycle_dt_utc.month
    # roll to next month if needed
    if day_val < cycle_dt_utc.day:
        if m == 12:
            y += 1
            m = 1
        else:
            m += 1
    # cap/validate day
    dim = monthrange(y, m)[1]
    d = min(max(1, day_val), dim)
    dt = datetime(y, m, d, int(hour_val))
    if dt < cycle_dt_utc:
        dt += timedelta(days=1)
    if last_dt_utc is not None and dt <= last_dt_utc:
        # rows are hourly; ensure strictly increasing
        delta_hours = int(((last_dt_utc - dt).total_seconds() // 3600) + 1)
        dt = dt + timedelta(hours=delta_hours)
    return dt

def parse_bull(station_id: str, target_tz_name: str | None = None):
    """Cached forecast retrieval (bounded, TTL'd) wrapping _parse_bull_uncached().

    Keyed by (station_id, tz, model). Only successful parses are cached. This is
    the single cached forecast path; a future JSON endpoint should call this too
    so both share one cache rather than re-fetching/parsing NOAA per request.
    """
    key = _bull_key(station_id, target_tz_name)
    return _forecast_singleflight(key, lambda: _parse_bull_uncached(station_id, target_tz_name))


def _bull_key(station_id, tz):
    """parse_bull's cache key (shared with _drop_old_bull); + the newest RRFS source with RRFS on (plan section 99)."""
    return (station_id, tz or "", "GFS") + _rrfs_key()


_FORECAST_INFLIGHT = {}     # key -> Lock: collapse concurrent cold misses (singleflight)


def _cached_forecast(key):
    with _CACHE_LOCK:
        entry = _FORECAST_CACHE.get(key)
        if entry and _fresh(entry["ts"], entry.get("ttl", _FORECAST_CACHE_TTL)):
            return entry["data"]
    return None


def _forecast_singleflight(key, build, ttl=None):
    """Cached forecast lookup with one build per key at a time.

    Two identical cold requests (a reload while the first is still fetching NOAA) used to
    run two full builds side by side -- two .bull fetches, two 7.75 MB .spec reads and two
    parses, ~40 MB of heap each. The second caller now waits for the first and reuses its
    cached result. Failed builds are not cached (as before), so a waiter that finds nothing
    cached simply builds itself, exactly as it would have -- just not simultaneously.
    Results are the same objects the cache holds; nothing about parsing changes."""
    data = _cached_forecast(key)
    if data is not None:
        return data
    with _CACHE_LOCK:
        flock = _FORECAST_INFLIGHT.setdefault(key, threading.Lock())
    with flock:
        data = _cached_forecast(key)          # built by the caller we waited on?
        if data is not None:
            return data
        try:
            _RRFS_BUILD.degraded = False
            data = build()
            # data[-1] is the error field; only cache clean results. A table missing an RRFS source it should have
            # had (a failed read) is kept only briefly, like a table with a wind gap (G66 P2-3).
            if data and not data[-1]:
                life = ttl or _forecast_entry_ttl(data)
                if _rrfs_degraded_build():
                    life = min(life, _WIND_NEG_TTL)
                with _CACHE_LOCK:
                    _FORECAST_CACHE[key] = {"ts": time.time(), "data": data, "ttl": life}
                    _evict_oldest(_FORECAST_CACHE, _FORECAST_CACHE_MAX)
            return data
        finally:
            with _CACHE_LOCK:
                _FORECAST_INFLIGHT.pop(key, None)


_BULL_HTTP = requests.Session()        # the archive reads: no retry adapter (a dropped connection: G36 B-1)
_BULL_RANGE_TIMEOUT = (3, 10)          # connect, read
_BULL_RANGE_MAX_S = 15                 # whole read of one bulletin (52.6 KB)
_BULL_NOMADS_TIMEOUT = (5, 15)
_BULL_NOMADS_MAX_S = 30
_BULL_MAX_BYTES = gfs_bulletins.MAX_SIZE


def _bull_range(url: str, start: int, end: int) -> bytes:
    return _capped_get(url, end - start + 1, None, _BULL_RANGE_TIMEOUT, _BULL_RANGE_MAX_S, session=_BULL_HTTP,
                       byte_range=(start, end), retry_dropped=True)


def _fetch_bulletin(date_str: str, run_str: str, station_id: str):
    """(text, None) of the station's bulletin for that run, or (None, the error text). The run's archive on AWS first
    (one byte-range read, its ustar header and the text checked: gfs_bulletins), NOMADS's per-station file second
    (at most 256 KB, the same text check). The errors as before: "Could not download" when nothing answered, "No .bull
    file found" when a server answered without the bulletin."""
    answered = False
    if BULL_ARCHIVE:
        text, reason, detail = gfs_bulletins.archive_bulletin(date_str, run_str, station_id, _bull_range,
                                                             base=NOAA_BUCKET)
        if text is not None:
            return text, None
        answered = reason in ("missing", "layout", "content")
        (logger.debug if reason == "unknown" else logger.warning)(
            ".bull for %s: not from the AWS archive (%s: %s)", station_id, reason, detail)
    if not NOMADS_DISABLED:
        url = f"{NOAA_BASE}/gfs.{date_str}/{run_str}/wave/station/bulls.t{run_str}z/gfswave.{station_id}.bull"
        try:
            body = _capped_get(url, _BULL_MAX_BYTES, None, _BULL_NOMADS_TIMEOUT, _BULL_NOMADS_MAX_S, session=HTTP)
        except HTTPStatusError as exc:
            answered = True
            logger.warning(".bull for %s: HTTP %s from %s (run %s %sZ)", station_id, exc.status, _host(url),
                           date_str, run_str)
        except Exception as exc:
            logger.warning("could not download .bull for %s from %s: %r", station_id, _host(url), exc)
        else:
            answered = True
            text = body.decode("ascii", errors="replace")
            bad = gfs_bulletins.check_text(text, station_id, date_str, run_str, min_rows=0)
            if bad is None:
                gfs_bulletins.STATS.nomads_used()
                return text, None
            logger.warning(".bull for %s from %s refused: %s (run %s %sZ)", station_id, _host(url), bad,
                           date_str, run_str)
    if not answered:
        return None, f"Could not download .bull for {station_id}"
    return None, f"No .bull file found for {station_id}"


def _bull_health():
    """The bulletin sources for /healthz (plan section 53): reported, never part of `ok`."""
    return {"archive": BULL_ARCHIVE, "nomads": not NOMADS_DISABLED,
            "index": {"members": len(gfs_bulletins.INDEX), "archive_bytes": gfs_bulletins.ARCHIVE_BYTES,
                      "error": gfs_bulletins.INDEX_ERROR},
            **gfs_bulletins.STATS.snapshot()}


def _parse_bull_uncached(station_id: str, target_tz_name: str | None = None):
    """
    Fetch and parse .bull for station. Returns:
    (cycle_str, location_str, model_run_str, rows, tz_name, error)
    rows (23 cols): [date_str, time_str, s1_hs, s1_tp, s1_dir, ..., s6_hs, s6_tp,
    s6_dir, wind_u10_ms, wind_dir_deg, combined_hs] -- wind at indices 20-21
    (raw m/s / deg-FROM or None); combined stays row[-1].
    """
    date_str, run_str = get_latest_run()
    if not date_str:
        return None, None, None, None, 'UTC', "No recent run found."

    text, error = _fetch_bulletin(date_str, run_str, station_id)
    if text is None:
        return None, None, None, None, 'UTC', error

    # GFS wind for the Wind table columns -- pinned to the SAME cycle as this
    # bull so the two can never skew across a run rollover. {} on failure.
    # The run's winds not published yet: the newest earlier run's (plan section 108).
    wind_map = _with_rrfs_station(station_id, _gfs_wind_kept(station_id, date_str, run_str))
    return _parse_bull_text(text, station_id, target_tz_name, date_str, run_str, wind_map)


def _parse_bull_text(text: str, station_id: str, target_tz_name: str | None, date_str: str, run_str: str,
                     wind_map: dict):
    """The text half of _parse_bull_uncached (a WAVEWATCH III station bulletin: GFS-Wave's, and the Great Lakes
    GLWU run's, plan section 50, which writes the same layout). date_str / run_str: the run's YYYYMMDD / HH when the
    Cycle line cannot be read; wind_map: {UTC hour: (m/s, deg FROM)}. Returns the parse_bull() 6-tuple."""
    lines = text.splitlines()
    # Headers
    cycle_line = next((l for l in lines if l.lower().strip().startswith("cycle")), lines[0] if lines else "")
    location_line = next((l for l in lines if l.lower().strip().startswith("location")), lines[1] if len(lines) > 1 else "")
    cycle_str = cycle_line.strip()
    location_str = location_line.strip()

    # coords -> timezone. Prefer the precomputed nearest-civil timezone for this buoy
    # (station_timezones.json); fall back to a live coordinate lookup if unmapped.
    lat, lon = _parse_header_coords(location_str)
    tz_name_from_loc = get_station_tz(station_id) or (
        _safe_tzname_for_latlon(lat, lon) if (lat is not None and lon is not None) else 'UTC')
    effective_tz_name = tz_name_from_loc
    if target_tz_name:
        try:
            _ = pytz.timezone(target_tz_name)
            effective_tz_name = target_tz_name
        except Exception:
            pass

    # detect 'day & hour' format
    uses_day_hour_format = any("day &" in line.lower() for line in lines[:10])

    rows = []
    model_run_str = None

    if uses_day_hour_format:
        # Cycle datetime
        import re
        m = re.search(r"(\d{8})\s*(\d{2})", cycle_str)
        cycle_date_str = date_str
        cycle_hour_str = run_str
        if m:
            cycle_date_str = m.group(1)
            cycle_hour_str = m.group(2)
        cycle_dt_utc = datetime.strptime(f"{cycle_date_str} {cycle_hour_str}", "%Y%m%d %H")
        model_run_local = cycle_dt_utc.replace(tzinfo=UTC).astimezone(pytz.timezone(effective_tz_name))
        try:
            model_run_str = "Model Run: " + model_run_local.strftime("%A, %B %-d, %Y %I:%M %p")
        except Exception:
            model_run_str = "Model Run: " + model_run_local.strftime("%A, %B %d, %Y %I:%M %p").lstrip('0')

        # iterate day/hour rows
        M_TO_FT = 3.28084
        last_dt_utc = None
        for line in lines:
            s = line.strip()
            if not s.startswith("|"):
                continue
            if "Hst" in s or "---" in s:
                continue
            parts = [p.strip() for p in line.split("|") if p.strip()]
            if not parts:
                continue

            # first cell: "day hour"
            day_hour = parts[0].split()
            if len(day_hour) < 2:
                continue
            try:
                day_val = int(day_hour[0])
                hour_val = int(day_hour[1])
            except ValueError:
                continue

            # Combined sea height (m) is in second cell
            combined_hs_m = None
            tok = parts[1].split()[0].replace('*', '') if parts[1].split() else None
            if tok:
                try:
                    combined_hs_m = float(tok)
                except ValueError:
                    combined_hs_m = None

            # swell groups in remaining cells
            swell_groups = []
            for f in parts[2:]:
                if not f:
                    swell_groups.append((None, None, None))
                    continue
                toks = [t.replace('*', '') for t in f.split() if t.replace('*', '') != ""]
                if len(toks) < 3:
                    swell_groups.append((None, None, None))
                else:
                    try:
                        hs = float(toks[0])
                        tp = float(toks[1])
                        dr = int(round((float(toks[2]) + 180) % 360))
                        swell_groups.append((hs, tp, dr))
                    except Exception:
                        swell_groups.append((None, None, None))

            while len(swell_groups) < 6:
                swell_groups.append((None, None, None))
            swell_groups = swell_groups[:6]

            # *** FIXED month transition ***
            forecast_dt_utc = _resolve_day_hour_ts(cycle_dt_utc, day_val, hour_val, last_dt_utc)
            last_dt_utc = forecast_dt_utc

            # localize
            try:
                local_tz = pytz.timezone(effective_tz_name)
            except Exception:
                local_tz = UTC
            local_dt = forecast_dt_utc.replace(tzinfo=UTC).astimezone(local_tz)

            try:
                date_str_local = local_dt.strftime("%A, %B %-d, %Y")
            except Exception:
                date_str_local = local_dt.strftime("%A, %B %d, %Y").lstrip('0')
            time_str_local = local_dt.strftime("%I:%M %p").lstrip('0')

            combined_hs_ft = None if combined_hs_m is None else combined_hs_m * M_TO_FT

            row = [date_str_local, time_str_local]
            for hs_m, tp_val, dir_val in swell_groups:
                if hs_m is None:
                    row.extend([None, None, None])
                else:
                    row.extend([hs_m * M_TO_FT, tp_val, dir_val])
            # Wind sits at indices 20-21 so combined STAYS row[-1] for its
            # three pre-existing consumers (rounding pass, table cell, graph).
            row.extend(_wind_row_cells(wind_map, forecast_dt_utc))
            row.append(combined_hs_ft)
            rows.append(row)

    else:
        # Older "Hr" format (already robust across months)
        start_idx = None
        for idx, line in enumerate(lines):
            if line.strip().startswith("Hr"):
                start_idx = idx + 1
                break
        if start_idx is None:
            return cycle_str, location_str, None, None, effective_tz_name, "Data section not found in .bull file."
        # The combined (significant) height is the header's "Hst" column, not the line's last number (that is the last
        # swell's direction).
        hdr_tokens = lines[start_idx - 1].split()
        hst_idx = hdr_tokens.index("Hst") if "Hst" in hdr_tokens else 1
        swell_idx = hdr_tokens.index("Hs") if "Hs" in hdr_tokens else 6       # swell 1's Hs column (G24 A-7)

        import re
        m_old = re.search(r"(\d{8})\s*(\d{2})", cycle_str)
        cycle_date_str_old = date_str
        cycle_hour_str_old = run_str
        if m_old:
            cycle_date_str_old = m_old.group(1)
            cycle_hour_str_old = m_old.group(2)
        cycle_dt_utc_old = datetime.strptime(f"{cycle_date_str_old} {cycle_hour_str_old}", "%Y%m%d %H")
        model_run_local_old = cycle_dt_utc_old.replace(tzinfo=UTC).astimezone(pytz.timezone(effective_tz_name))
        try:
            model_run_str = "Model Run: " + model_run_local_old.strftime("%A, %B %-d, %Y %I:%M %p")
        except Exception:
            model_run_str = "Model Run: " + model_run_local_old.strftime("%A, %B %d, %Y %I:%M %p").lstrip('0')

        for line in lines[start_idx:]:
            parts = line.split()
            if len(parts) < 20:
                continue
            try:
                hr_offset = float(parts[0])
            except ValueError:
                continue
            utc_dt = cycle_dt_utc_old + timedelta(hours=hr_offset)
            try:
                local_tz = pytz.timezone(effective_tz_name)
            except Exception:
                local_tz = UTC
            local_dt = utc_dt.replace(tzinfo=UTC).astimezone(local_tz)
            try:
                date_str_local = local_dt.strftime("%A, %B %-d, %Y")
            except Exception:
                date_str_local = local_dt.strftime("%A, %B %d, %Y").lstrip('0')
            time_str_local = local_dt.strftime("%I:%M %p").lstrip('0')
            row = [date_str_local, time_str_local]
            idx_base = swell_idx
            for _ in range(6):
                hs_val = tp_val = dir_val = None
                tokens_collected = 0
                while tokens_collected < 3 and idx_base < len(parts):
                    tok_clean = parts[idx_base].replace('*', '')
                    idx_base += 1
                    if tok_clean == '':
                        continue
                    if tokens_collected == 0:
                        try:
                            hs_val = float(tok_clean) * 3.28084
                            tokens_collected += 1
                            continue
                        except ValueError:
                            continue
                    if tokens_collected == 1:
                        try:
                            tp_val = float(tok_clean)
                            tokens_collected += 1
                            continue
                        except ValueError:
                            continue
                    if tokens_collected == 2:
                        try:
                            dir_val = int(round((float(tok_clean) + 180) % 360))
                            tokens_collected += 1
                            continue
                        except ValueError:
                            continue
                if tokens_collected < 3:
                    row.extend([None, None, None])
                else:
                    row.extend([hs_val, tp_val, dir_val])

            combined_hs_ft = None
            try:
                combined_hs_ft = float(parts[hst_idx].replace('*', '')) * 3.28084
            except (IndexError, ValueError):
                pass
            # Wind at indices 20-21; combined stays row[-1] (see modern-format
            # comment above).
            row.extend(_wind_row_cells(wind_map, utc_dt))
            row.append(combined_hs_ft)
            rows.append(row)

    # rounding
    for r in rows:
        idx_num = 2
        for _ in range(6):
            if r[idx_num] is not None:
                r[idx_num] = round(r[idx_num], 2)
            idx_num += 1
            if r[idx_num] is not None:
                r[idx_num] = round(r[idx_num], 1)
            idx_num += 1
            if r[idx_num] is not None:
                try:
                    r[idx_num] = int(round(r[idx_num]))
                except Exception:
                    pass
            idx_num += 1
        if r[-1] is not None:
            r[-1] = round(r[-1], 2)

    if not rows:
        return cycle_str, location_str, model_run_str, None, effective_tz_name, "No data rows parsed from .bull file."

    return cycle_str, location_str, model_run_str, rank_rows(rows), effective_tz_name, None

# ------------------------- Great Lakes (GLWU) bulletins -------------------------
# Plan section 50: the Great Lakes stations' tables come from NOAA's GLWU bulletins, which the GLWU job copies into the
# frames bucket for each run (the site never asks NOMADS): glwu/v1/latest.json -> the run's manifest (bulletins.ids,
# winds) -> glwu/v1/<RUN>/bull/<id>.bull and glwu/v1/<RUN>/winds.json (the NDFD wind at each station, every hour, m/s
# and degrees FROM). A station whose bulletin the newest run left out (missing or bad on NOMADS) is read from the
# newest kept run that has it (the cycle line says which). Objects through _points_fetch (one attempt, a wall clock).
GLWU_PREFIX = "glwu/v1"
_GLWU_RUN = {"ts": 0.0, "run": None, "manifest": None, "good": 0.0}
_GLWU_RUN_TTL = 5 * 60                # the pointer moves every 6 h (cycles 01/07/13/19Z, ~30 min after)
_GLWU_RUN_KEEP = 6 * 3600             # a pointer that cannot be read: the last good run serves this long
_GLWU_LOCK = threading.Lock()
_GLWU_WINDS = OrderedDict()           # run -> {station: [[m/s, deg] | None per step]}, the last few runs
_GLWU_KEPT_BACK = (6, 12, 18)         # the job keeps 4 runs: the newest and three cycles before it
_GLWU_MAX_BYTES = {"pointer": 64 * 1024, "manifest": 256 * 1024, "bull": 256 * 1024, "winds": 2 * 1024 * 1024}
GLWU_UNAVAILABLE = "Great Lakes forecasts are not available on this server"
_GLWU_CYCLE_RE = re.compile(r"Cycle\s*:\s*(?:NOAA GLWU\s+)?(\d{8})\s+(\d{1,2})\s*UTC")
_GLWU_RUN_RE = re.compile(r"^\d{10}$")


def _glwu_json(root, key, kind):
    return json.loads(_points_fetch(f"{root}/{key}", _GLWU_MAX_BYTES[kind]).decode("utf-8"))


def _glwu_latest(root):
    """(run, manifest) of the newest published lake run (cached _GLWU_RUN_TTL; a failed read keeps the last good one
    for _GLWU_RUN_KEEP), or (None, None)."""
    now = time.time()
    with _GLWU_LOCK:
        if _GLWU_RUN["run"] and now - _GLWU_RUN["ts"] < _GLWU_RUN_TTL:
            return _GLWU_RUN["run"], _GLWU_RUN["manifest"]
    try:
        ptr = _glwu_json(root, f"{GLWU_PREFIX}/latest.json?ts={int(now // _GLWU_RUN_TTL)}", "pointer")
        run, key = ptr.get("run"), ptr.get("manifest")
        if not (ptr.get("complete") is True and isinstance(run, str) and _GLWU_RUN_RE.match(run) and isinstance(key, str)
                and key.startswith(f"{GLWU_PREFIX}/{run}/") and ".." not in key):
            raise ValueError("unsupported GLWU pointer")
        with _GLWU_LOCK:
            if _GLWU_RUN["run"] == run and _GLWU_RUN["manifest"]:
                _GLWU_RUN.update(ts=now, good=now)
                return run, _GLWU_RUN["manifest"]
        man = _glwu_json(root, key, "manifest")
        # a manifest without a bulletins block lists no station (only a partial build lacks it): the kept runs are
        # tried for the tables (G33 N3), never "unreadable"
        if man.get("run") != run or not isinstance(man.get("bulletins", {}), dict):
            raise ValueError("unsupported GLWU manifest")
        with _GLWU_LOCK:
            _GLWU_RUN.update(ts=now, good=now, run=run, manifest=man)
        return run, man
    except Exception as exc:
        logger.warning("GLWU pointer / manifest unreadable: %r", exc)
        with _GLWU_LOCK:
            if _GLWU_RUN["run"] and now - _GLWU_RUN["good"] < _GLWU_RUN_KEEP:
                _GLWU_RUN["ts"] = now                 # asked again after the TTL, not on every request
                return _GLWU_RUN["run"], _GLWU_RUN["manifest"]
        return None, None


def _glwu_winds(root, run, station_id):
    """{naive UTC hour: (m/s, deg FROM)} for the station from the run's winds.json ({} without one: the Wind column
    stays blank, the waves never wait for it)."""
    with _GLWU_LOCK:
        doc = _GLWU_WINDS.get(run)
        if doc is not None:
            _GLWU_WINDS.move_to_end(run)
    if doc is None:
        try:
            doc = _glwu_json(root, f"{GLWU_PREFIX}/{run}/winds.json", "winds")
            if doc.get("run") != run or not isinstance(doc.get("steps"), list) or not isinstance(doc.get("stations"), dict):
                raise ValueError("unsupported GLWU winds")
        except Exception as exc:
            logger.warning("GLWU winds for %s unreadable: %r", run, exc)
            return {}
        with _GLWU_LOCK:
            _GLWU_WINDS[run] = doc
            while len(_GLWU_WINDS) > 4:
                _GLWU_WINDS.popitem(last=False)
    run_dt = datetime.strptime(run, "%Y%m%d%H")
    out = {}
    for step, cell in zip(doc["steps"], doc["stations"].get(station_id) or []):
        if isinstance(step, int) and isinstance(cell, list) and len(cell) == 2:
            out[run_dt + timedelta(hours=step)] = (cell[0], cell[1])
    return out


def _glwu_bulletin(root, run, station_id):
    """The station's bulletin of that run, its Cycle line rewritten "Cycle : NOAA GLWU YYYYMMDD HH UTC" (NOAA writes
    the 01Z / 07Z hours space-padded), or None when the run has none (404) or it is not the station's / the run's."""
    try:
        text = _points_fetch(f"{root}/{GLWU_PREFIX}/{run}/bull/{station_id}.bull", _GLWU_MAX_BYTES["bull"]).decode("ascii", "replace")
    except Exception as exc:
        if "HTTP 404" not in str(exc):
            logger.warning("GLWU bulletin %s / %s unreadable: %r", run, station_id, exc)
        return None
    loc = re.search(r"Location\s*:\s*(\S+)", text)
    cyc = _GLWU_CYCLE_RE.search(text)
    if not loc or loc.group(1) != station_id or not cyc or cyc.group(1) != run[:8] or int(cyc.group(2)) != int(run[8:]):
        logger.warning("GLWU bulletin %s / %s is not that station's or that run's", run, station_id)
        return None
    return text[:cyc.start()] + f"Cycle : NOAA GLWU {run[:8]} {run[8:]} UTC" + text[cyc.end():]


def parse_glwu(station_id: str, target_tz_name: str | None = None):
    """Cached Great Lakes forecast (the parse_bull() 6-tuple), keyed (station, tz, "GLWU"). A run's winds never change,
    so a gap in the Wind column does not shorten the cache (as the GFS .spec lagging its bulletin does)."""
    key = (station_id, target_tz_name or "", "GLWU")
    return _forecast_singleflight(key, lambda: _parse_glwu_uncached(station_id, target_tz_name),
                                  ttl=_FORECAST_CACHE_TTL)


def _parse_glwu_uncached(station_id: str, target_tz_name: str | None = None):
    if station_id not in GLWU_STATIONS:
        return None, None, None, None, 'UTC', f"No Great Lakes forecast for {station_id}"
    root = _points_root()
    if not root:
        return None, None, None, None, 'UTC', GLWU_UNAVAILABLE
    latest, man = _glwu_latest(root)
    if not latest:
        return None, None, None, None, 'UTC', "Could not reach the Great Lakes forecast (NOAA GLWU)"
    newest = datetime.strptime(latest, "%Y%m%d%H")
    ids = (man.get("bulletins") or {}).get("ids") or []
    # the newest run when it lists the station, then the kept runs before it
    runs = ([latest] if station_id in ids else []) + [(newest - timedelta(hours=h)).strftime("%Y%m%d%H") for h in _GLWU_KEPT_BACK]
    for run in runs:
        text = _glwu_bulletin(root, run, station_id)
        if text is None:
            continue
        return _parse_bull_text(text, station_id, target_tz_name, run[:8], run[8:], _glwu_winds(root, run, station_id))
    return None, None, None, None, 'UTC', f"No Great Lakes forecast found for {station_id}"

# --------------------------- NWPS forecast tables (plan section 59) ---------------------------------------------
# The NWPS job (tools/model_frames/nwps.py) publishes per office and run one file per station: nwps/v1/<office>/<run>/
# <sid>.json (hours 0..144, the whole spectrum's Hs and up to six partitions [Hs m, Tp s, FROM deg] per hour, null for
# an hour without a spectrum), the run's index, then nwps/v1/latest.json (per office: the run, its stations, the kept
# runs). The table's rows are the GFS-Wave table's (heights in feet, the site's swell rank), the Wind column the GFS
# station winds of section 53 (the latest run, plus the run before it for hours it does not cover).
NWPS_PREFIX = "nwps/v1"
NWPS_POINTER_FORMAT = "nwps-pointer-v1"
NWPS_FORMAT = "nwps-v1"
NWPS_UNAVAILABLE = "NWPS forecasts are not available on this server"
_NWPS_PTR = {"ts": 0.0, "good": 0.0, "doc": None, "error": None, "failed": 0.0}
_NWPS_PTR_TTL = 5 * 60                 # the job rewrites the pointer when an office publishes (and once an hour)
_NWPS_PTR_KEEP = 6 * 3600              # a pointer that cannot be read: the last good one serves this long
_NWPS_PTR_NEG_TTL = 60                 # nothing held and the read failed: asked again after this, not on every request
_NWPS_PTR_WAIT_S = 10                  # nothing held: a request waits this long for the read another thread is making
_NWPS_LOCK = threading.Lock()
_NWPS_FETCH_LOCK = threading.Lock()    # one pointer read at a time (G41 A P3-3)
_NWPS_MAX_BYTES = {"pointer": 256 * 1024, "station": 512 * 1024}
_NWPS_RUN_RE = re.compile(r"^\d{10}$")
_NWPS_MAX_HOURS = 145
_NWPS_MAX_RUNS = 8                     # the kept runs tried for one table (the job keeps 4; G41 A P3-2)
_NWPS_RUNS_BUDGET_S = 20               # the station files of one table: this long in all (each read has its own cap)
_NWPS_NOTE_H = 36                      # the page says "· N h old" past this (owner, G41 K-7; HFO's runs reach ~32 h)
_NWPS_HIDE_H = 72                      # past this the station does not offer NWPS until its office publishes again
_NWPS_WIND_HEAL_H = 48                 # an older run's early hours are older than every GFS winds run kept (8 x 6 h)
_NWPS_CYCLE_RE = re.compile(r"NOAA NWPS (\d{8}) (\d{2}) UTC")


def _nwps_run_ok(r):
    """A run name as the job writes it: YYYYMMDDHH, a real date (G41 A P3-1)."""
    if not (isinstance(r, str) and _NWPS_RUN_RE.match(r)):
        return False
    try:
        datetime.strptime(r, "%Y%m%d%H")
    except ValueError:
        return False
    return True


def _nwps_pointer_ok(ptr):
    if not isinstance(ptr, dict) or ptr.get("format") != NWPS_POINTER_FORMAT or not isinstance(ptr.get("offices"), dict):
        raise ValueError("unsupported NWPS pointer")
    for office, o in ptr["offices"].items():
        if not (isinstance(office, str) and re.fullmatch(r"[a-z]{3}", office) and isinstance(o, dict)
                and _nwps_run_ok(o.get("run"))
                and isinstance(o.get("runs"), list) and all(_nwps_run_ok(r) for r in o["runs"])
                and isinstance(o.get("stations"), list)):
            raise ValueError(f"unsupported NWPS pointer entry {office!r}")
    return ptr


def _nwps_held_doc(now):
    """The pointer this server holds, while its last good read is within _NWPS_PTR_KEEP; else None. The one rule for
    the reader's fast path, its re-check under the fetch lock and the model button (G41 re-check F-1, F-6). Call with
    _NWPS_LOCK held."""
    doc = _NWPS_PTR["doc"]
    return doc if doc is not None and now - _NWPS_PTR["good"] < _NWPS_PTR_KEEP else None


def _nwps_pointer(root):
    """The NWPS pointer (cached _NWPS_PTR_TTL; one that cannot be read keeps the last good one for _NWPS_PTR_KEEP), or
    None. One read at a time: while it runs, a request holding a good pointer gets that one at once; one holding
    nothing waits for the read (up to _NWPS_PTR_WAIT_S). A failed read with nothing usable held is asked again only
    after _NWPS_PTR_NEG_TTL."""
    now = time.time()
    with _NWPS_LOCK:
        held = _nwps_held_doc(now)
        if held is not None and now - _NWPS_PTR["ts"] < _NWPS_PTR_TTL:
            return held
        if held is None and now - _NWPS_PTR["failed"] < _NWPS_PTR_NEG_TTL:
            return None
    if not _NWPS_FETCH_LOCK.acquire(blocking=held is None, timeout=_NWPS_PTR_WAIT_S if held is None else -1):
        return held                                    # another thread is reading it
    try:
        with _NWPS_LOCK:                               # read by the thread before this one? (the fast path's rule)
            now = time.time()
            held = _nwps_held_doc(now)
            if held is not None and now - _NWPS_PTR["ts"] < _NWPS_PTR_TTL:
                return held
            if held is None and now - _NWPS_PTR["failed"] < _NWPS_PTR_NEG_TTL:
                return None
        try:
            raw = _points_fetch(f"{root}/{NWPS_PREFIX}/latest.json?ts={int(now // _NWPS_PTR_TTL)}", _NWPS_MAX_BYTES["pointer"])
            ptr = _nwps_pointer_ok(json.loads(raw.decode("utf-8")))
            with _NWPS_LOCK:
                _NWPS_PTR.update(ts=now, good=now, doc=ptr, error=None, failed=0.0)
            return ptr
        except Exception as exc:
            logger.warning("NWPS pointer unreadable: %r", exc)
            with _NWPS_LOCK:
                _NWPS_PTR["error"] = f"{exc.__class__.__name__}: {exc}"[:200]
                _NWPS_PTR["failed"] = now
                held = _nwps_held_doc(now)
                if held is not None:
                    _NWPS_PTR["ts"] = now                 # asked again after the TTL, not on every request
                    return held
            return None
    finally:
        _NWPS_FETCH_LOCK.release()


_NWPS_BG = {"thread": None, "started": 0}


def _nwps_refresh_due(now):
    """The held pointer is past its TTL (or nothing usable is held and the last failure is a minute old)."""
    with _NWPS_LOCK:
        held = _nwps_held_doc(now)
        if held is not None:
            return now - _NWPS_PTR["ts"] >= _NWPS_PTR_TTL
        return now - _NWPS_PTR["failed"] >= _NWPS_PTR_NEG_TTL


def _nwps_tick():
    """One pass of the live scheduler (plan section 59, G41 re-check F-1): keep the held pointer fresh in the
    background, so the 72-h rule follows the offices whether or not anyone builds an NWPS table (a hidden station never
    does). One read at a time, in its own thread: never on a request's path, never holding up the scheduler. True when
    a read was started."""
    if not NWPS_STATIONS:
        return False
    root = _points_root()
    if not root or not _nwps_refresh_due(time.time()):
        return False
    t = _NWPS_BG["thread"]
    if t is not None and t.is_alive():
        return False
    t = threading.Thread(target=_nwps_pointer, args=(root,), name="nwps-pointer", daemon=True)
    _NWPS_BG["thread"] = t
    _NWPS_BG["started"] += 1
    t.start()
    return True


def _nwps_utcnow():
    """The clock the NWPS age rules read (naive UTC; tests set it)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _nwps_monotonic():
    """The clock the station files' time budget reads (tests set it)."""
    return time.monotonic()


def _nwps_run_age_h(run, now=None):
    """Hours since a run's label (YYYYMMDDHH), or None."""
    try:
        t = datetime.strptime(run, "%Y%m%d%H")
    except (TypeError, ValueError):
        return None
    now = now or _nwps_utcnow()
    return (now - t).total_seconds() / 3600


def _nwps_cycle_run(cycle_str):
    """The run named in an NWPS table's cycle line ("Cycle : NOAA NWPS 20261028 06 UTC (NWS HFO)"), or None."""
    m = _NWPS_CYCLE_RE.search(cycle_str or "")
    return m.group(1) + m.group(2) if m else None


def _nwps_held_run(station_id):
    """The newest run of the station's office that can serve it, by the pointer this server HOLDS (never read here:
    the GFS path must not wait on the bucket), or None when nothing usable is held (a pointer last read more than
    _NWPS_PTR_KEEP ago counts as nothing: G41 re-check F-1; the live scheduler keeps it fresh, _nwps_tick)."""
    st = NWPS_STATIONS.get(station_id)
    with _NWPS_LOCK:
        doc = _nwps_held_doc(time.time())
    entry = doc["offices"].get(st["office"]) if (st and doc) else None
    if not entry:
        return None
    runs = sorted(set(entry["runs"]) | {entry["run"]}, reverse=True)
    return next((r for r in runs if not (r == entry["run"] and station_id not in entry["stations"])), None)


def nwps_offered(station_id) -> bool:
    """The model button offers NWPS at this station: an NWPS station whose newest run (by the held pointer) is not
    older than _NWPS_HIDE_H (owner, G41 K-7). Without a held pointer it is offered (the reader then decides)."""
    if station_id not in NWPS_STATIONS:
        return False
    run = _nwps_held_run(station_id)
    age = _nwps_run_age_h(run) if run else None
    return age is None or age <= _NWPS_HIDE_H


def _nwps_num(v, lo, hi):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and lo <= v <= hi


def _nwps_doc_ok(doc, office, run, station_id):
    """The station file, checked against what was asked for and the format (ValueError otherwise)."""
    if not (isinstance(doc, dict) and doc.get("format") == NWPS_FORMAT and doc.get("office") == office
            and doc.get("run") == run and doc.get("station") == station_id):
        raise ValueError("not the station's or the run's NWPS file")
    hours, hs, parts = doc.get("hours"), doc.get("hs"), doc.get("parts")
    if not (isinstance(hours, list) and isinstance(hs, list) and isinstance(parts, list)
            and 0 < len(hours) <= _NWPS_MAX_HOURS and len(hs) == len(hours) == len(parts)):
        raise ValueError("NWPS file lengths")
    if not all(isinstance(h, int) and not isinstance(h, bool) and 0 <= h < _NWPS_MAX_HOURS for h in hours) \
            or any(b <= a for a, b in zip(hours, hours[1:])):
        raise ValueError("NWPS file hours")
    for v, ps in zip(hs, parts):
        if v is None and ps is None:
            continue
        if not _nwps_num(v, 0, 50) or not isinstance(ps, list) or len(ps) > 6:
            raise ValueError("NWPS file values")
        for q in ps:
            if not (isinstance(q, list) and len(q) == 3 and _nwps_num(q[0], 0, 50) and _nwps_num(q[1], 0, 40)
                    and isinstance(q[2], int) and not isinstance(q[2], bool) and 0 <= q[2] < 360):
                raise ValueError("NWPS file partition")
    return doc


def _nwps_doc(root, office, run, station_id):
    """(the station's file of that run, checked, or None, why): "missing" (404: the run does not hold the station),
    "bad" (the file refused), "transport" (the bucket did not answer: the next run is not asked; G41 A P3-4)."""
    try:
        raw = _points_fetch(f"{root}/{NWPS_PREFIX}/{office}/{run}/{station_id}.json", _NWPS_MAX_BYTES["station"])
    except BodyTooLarge as exc:                          # the bucket answered: a damaged file, the older run is tried
        logger.warning("NWPS file %s / %s / %s refused: %r", office, run, station_id, exc)   # (G41 re-check F-5)
        return None, "bad"
    except Exception as exc:
        if "HTTP 404" in str(exc) or "HTTP 403" in str(exc):
            return None, "missing"
        logger.warning("NWPS file %s / %s / %s unreadable: %r", office, run, station_id, exc)
        return None, "transport"
    try:
        return _nwps_doc_ok(json.loads(raw.decode("utf-8")), office, run, station_id), None
    except Exception as exc:
        logger.warning("NWPS file %s / %s / %s refused: %r", office, run, station_id, exc)
        return None, "bad"


def _nwps_point_str(doc, st):
    """The NWPS point the numbers are for (the file's, else the station file's copy of NOAA's), "19.29N 160.57W"."""
    p = doc.get("point") if isinstance(doc, dict) else None
    if isinstance(p, dict) and _nwps_num(p.get("lat"), -90, 90) and _nwps_num(p.get("lon"), -180, 360):
        lat, lon = p["lat"], p["lon"]
    else:
        lat, lon = st["lat"], st["lon"]
    if lon > 180:
        lon -= 360
    return _fmt_latlon(lat, lon)


# Keep-last GFS winds (plan section 108): the run probe can find a new GFS run before the GFS winds job has put that run
# in the bucket (a 404, "run_missing") and NOMADS's .spec then often gives nothing either: the table used to get NO GFS
# wind at all (51201's SWAN table on 2026-11-22 showed only its RRFS hours). The newest EARLIER run the bucket holds
# stands in: its hours are joined on the UTC hour like any run's, labelled with its cycle ("GFS 06Z") so the window's
# source line says so, and the build is marked so the table is built again within minutes (when the new run lands).
# Bucket only: an outage of the bucket never turns into 4 x 7.75 MB of NOMADS downloads per station.
_WIND_KEEPLAST_STEPS = 4                # 6-h cycles back from the run asked (24 h; the job keeps more)


def _gfs_wind_kept(station_id, date_str=None, run_str=None):
    """get_station_wind() of the run asked (None, None = the latest), or, when that gives nothing, the newest of the
    _WIND_KEEPLAST_STEPS earlier cycles in the GFS winds bucket with the station, its values labelled "GFS HHZ"
    (speed, dir, None, label). {} when none has it."""
    wind = get_station_wind(station_id, date_str, run_str)
    if wind:
        return wind
    try:
        if not date_str or not run_str:
            date_str, run_str = get_latest_run()
        if not date_str or not run_str:
            return {}
        base = datetime.strptime(date_str + run_str, "%Y%m%d%H")
    except (TypeError, ValueError):
        return {}
    for k in range(1, _WIND_KEEPLAST_STEPS + 1):
        c = base - timedelta(hours=6 * k)
        d, r = c.strftime("%Y%m%d"), c.strftime("%H")
        table = _gfs_winds_run(d, r)
        older = _gfs_winds_station(table, station_id, d, r) if table is not None else None
        if older:
            label = f"GFS {r}Z"
            with _GFS_WINDS_LOCK:
                _GFS_WINDS_STATS["keep_last"] += 1
                first = _GFS_WINDS_STATS["keep_last_run"] != d + r
                _GFS_WINDS_STATS["keep_last_run"] = d + r
            if first:
                logger.warning("GFS winds %s%s give nothing for %s: run %s%s stands in (plan section 108)",
                               date_str, run_str, station_id, d, r)
            _rrfs_mark(True)                                  # built again soon: the asked run lands within minutes
            return {t: (v[0], v[1], None, label) for t, v in older.items()}
    return {}


def _gfs_wind_cover(station_id, first_utc):
    """The GFS station winds for a table starting at first_utc (naive UTC): the latest GFS run, plus the run whose
    cycle holds first_utc when the latest starts after it (the newest run wins where both cover an hour). {} on any
    failure: the waves never wait for the wind (plan sections 27 and 59). The latest run's winds not published yet:
    the newest earlier run in the bucket (plan section 108)."""
    wind_map = _gfs_wind_kept(station_id)
    if wind_map and first_utc is not None and first_utc < min(wind_map):
        cycle = first_utc - timedelta(hours=first_utc.hour % 6)
        older = get_station_wind(station_id, cycle.strftime("%Y%m%d"), cycle.strftime("%H"),
                                 keep_s=_WIND_PAST_RUN_TTL)
        if older:
            wind_map = {**older, **wind_map}
    return wind_map


def nwps_rows(doc, local_tz, wind):
    """The table's rows (the parse_bull() contract, heights in feet, FROM directions) of a checked NWPS file; an hour
    without a spectrum is left out."""
    M_TO_FT = 3.28084
    run_dt = datetime.strptime(doc["run"], "%Y%m%d%H")
    rows = []
    for h, hs, parts in zip(doc["hours"], doc["hs"], doc["parts"]):
        if hs is None:
            continue
        ts_utc = run_dt + timedelta(hours=h)
        local_dt = ts_utc.replace(tzinfo=UTC).astimezone(local_tz)
        try:
            date_str_local = local_dt.strftime("%A, %B %-d, %Y")
        except Exception:
            date_str_local = local_dt.strftime("%A, %B %d, %Y").lstrip('0')
        row = [date_str_local, local_dt.strftime("%I:%M %p").lstrip('0')]
        groups = [(round(q[0] * M_TO_FT, 2), round(float(q[1]), 1), int(q[2]) % 360) for q in parts[:6]]
        groups += [(None, None, None)] * (6 - len(groups))
        for g in groups:
            row.extend(g)
        row.extend(_wind_row_cells(wind or {}, ts_utc))
        row.append(round(hs * M_TO_FT, 2))
        rows.append(row)
    return rows


def parse_nwps(station_id: str, target_tz_name: str | None = None):
    """Cached NWPS forecast (the parse_bull() 6-tuple), keyed (station, tz, "NWPS", the run the held pointer names for
    the station): a new run, or an office coming back after the 72-h hide, is built at once rather than after the
    cache's 30 min (G41 re-check F-1, K-1)."""
    key = (station_id, target_tz_name or "", "NWPS", _nwps_held_run(station_id)) + _rrfs_key()
    return _forecast_singleflight(key, lambda: _parse_nwps_uncached(station_id, target_tz_name))


def _parse_nwps_uncached(station_id: str, target_tz_name: str | None = None):
    st = NWPS_STATIONS.get(station_id)
    if not st:
        return None, None, None, None, 'UTC', f"No NWPS forecast for {station_id}"
    root = _points_root()
    if not root:
        return None, None, None, None, 'UTC', NWPS_UNAVAILABLE
    ptr = _nwps_pointer(root)
    if ptr is None:
        return None, None, None, None, 'UTC', "Could not reach the NWPS forecast (NOAA NWPS)"
    office = st["office"]
    entry = ptr["offices"].get(office)
    if not entry:
        return None, None, None, None, 'UTC', f"No NWPS forecast found for {station_id}"
    # the office's newest run when it lists the station, then its kept runs (newest first; at most _NWPS_MAX_RUNS, and
    # no further once the bucket stops answering or the time is up)
    runs = sorted({r for r in entry["runs"]} | {entry["run"]}, reverse=True)[:_NWPS_MAX_RUNS]
    doc, why, deadline = None, None, _nwps_monotonic() + _NWPS_RUNS_BUDGET_S
    for run in runs:
        if run == entry["run"] and station_id not in entry["stations"]:
            continue
        if deadline - _nwps_monotonic() < _POINT_FETCH_MAX_S:   # a read starts only with a whole read's time left:
            why = "transport"                                    # the files take _NWPS_RUNS_BUDGET_S in all (G41 F-5)
            break
        doc, why = _nwps_doc(root, office, run, station_id)
        if doc is not None or why == "transport":
            break
    if doc is None:
        if why == "transport":
            return None, None, None, None, 'UTC', "Could not reach the NWPS forecast (NOAA NWPS)"
        return None, None, None, None, 'UTC', f"No NWPS forecast found for {station_id}"

    coords = load_station_coords().get(str(station_id).strip())
    lat, lon = (coords["lat"], coords["lon"]) if coords else (st["lat"], st["lon"])
    effective_tz_name = get_station_tz(station_id) or _safe_tzname_for_latlon(lat, lon) or 'UTC'
    if target_tz_name:
        try:
            pytz.timezone(target_tz_name)
            effective_tz_name = target_tz_name
        except Exception:
            pass
    try:
        local_tz = pytz.timezone(effective_tz_name)
    except Exception:
        local_tz = UTC
    run_dt = datetime.strptime(doc["run"], "%Y%m%d%H")
    first = next((run_dt + timedelta(hours=h) for h, v in zip(doc["hours"], doc["hs"]) if v is not None), None)
    rows = nwps_rows(doc, local_tz, _with_rrfs_station(station_id, _gfs_wind_cover(station_id, first)))
    if not rows:
        return None, None, None, None, effective_tz_name, f"No NWPS forecast found for {station_id}"
    location_str = f"Location : {station_id} ({_nwps_point_str(doc, st)})"    # the point the numbers are for (G41 B-3)
    cycle_str = f"Cycle : NOAA NWPS {doc['run'][:8]} {doc['run'][8:]} UTC (NWS {office.upper()})"
    return cycle_str, location_str, None, rank_rows(rows), effective_tz_name, None


def _nwps_health():
    """For /healthz (reported, never part of `ok`): the pointer's age as this server holds it, offices, stations."""
    with _NWPS_LOCK:
        doc, good, err = _NWPS_PTR["doc"], _NWPS_PTR["good"], _NWPS_PTR["error"]
    return {"stations": len(NWPS_STATIONS),
            "pointer_age_s": round(time.time() - good) if doc is not None else None,
            "offices": len(doc["offices"]) if doc else 0, "last_error": err,
            "reads_started": _NWPS_BG["started"]}   # background pointer reads since the start (fix2check)

# ---------------------- The GFS spectral table (plan section 77) ----------------------
# Our own swell split of NOAA's station spectra (tools/model_frames/partition2d.partition_v2), published per run by
# tools/model_frames/gfs_spectral.py as ONE binary: gfswave/spectral/v1/<RUN>/spectral.bin (+ index.json) and the
# pointer latest.json. With GFS_SPECTRAL=1 it IS the GFS table ("GFS"); NOAA's own split stays as "GFSB" (the
# "GFS (Bulletin)" button). The table is fetched in the BACKGROUND (the live scheduler's pass, _gspec_tick: never on
# a request thread) and the two newest runs are held in memory; a station's rows are sliced from memory. The spectral
# run S serves when S >= the site's run R (the bulletin probe can lag the job, and the job the probe; both lags are
# minutes). While S is behind R (the ~15 minutes after each run, or a job that is late) the prior run's spectral table
# keeps serving, with the note "<R hour> UTC run spectral analysis in progress" (one cycle behind) or "... delayed",
# for up to _GSPEC_PRIOR_MAX_H (owner, 2026-11-02, section 77c); past that, or with nothing held, NOAA's split of R
# is served, labelled (split_note), re-judged every minute.
GFS_SPECTRAL = os.environ.get("GFS_SPECTRAL", "0") == "1"
# The "Calibration" checkbox (owner, 2026-12-08): our spectral GFS table with each swell's height times a factor learned
# from past buoy readings (gfs_calib.py; gfs_calib.json lists the only stations that have it). GFS_CALIB=1 turns it on;
# a missing or damaged file means no checkbox anywhere, and the table as it is.
GFS_CALIB = os.environ.get("GFS_CALIB", "0") == "1"
try:
    _GFS_CALIB_DOC = gfs_calib.load(os.path.join(os.path.dirname(os.path.abspath(__file__)), "gfs_calib.json"))
except Exception as _exc:                    # noqa: BLE001 - the raw table stands without it
    _GFS_CALIB_DOC = None
    logging.getLogger(__name__).warning("GFS calibration: gfs_calib.json not used: %r", _exc)
# The factors belong to one major GFS version (the file's "gfs"). NOAA's version folder is read once a day in the
# background; a new major version takes the checkbox away by itself. Unreadable: the last answer stands.
_GFS_VERSION = {"now": None, "asked": 0.0, "read": 0.0, "error": None, "thread": None}
_GFS_VERSION_S, _GFS_VERSION_RETRY_S = 86400, 900
# The live part (gfs_calib_live.py): every 30 min, in the background, the heads of NDBC's spectral files of the upstream
# buoys and of the calibrated station's own. GFS_CALIB_LIVE=1 turns it on; without it, or with the buoys silent, the
# checkbox gives the factors alone.
GFS_CALIB_LIVE = os.environ.get("GFS_CALIB_LIVE", "0") == "1"
try:
    _GFS_LIVE_DOC = gfs_calib_live.load(os.path.join(os.path.dirname(os.path.abspath(__file__)), "gfs_calib_live.json"))
except (OSError, ValueError) as _exc:
    _GFS_LIVE_DOC = None
    logging.getLogger(__name__).warning("GFS calibration: gfs_calib_live.json not used: %r", _exc)
# The period part (gfs_calib_period.py): GFS's swells are about half a second short. GFS_CALIB_PERIOD=1 turns it on; its
# live half uses the readings above.
GFS_CALIB_PERIOD = os.environ.get("GFS_CALIB_PERIOD", "0") == "1"
try:
    _GFS_PERIOD_DOC = gfs_calib_period.load(os.path.join(os.path.dirname(os.path.abspath(__file__)), "gfs_calib_period.json"))
except (OSError, ValueError) as _exc:
    _GFS_PERIOD_DOC = None
    logging.getLogger(__name__).warning("GFS calibration: gfs_calib_period.json not used: %r", _exc)
_GFS_LIVE = {"snap": None, "asked": 0.0, "read": 0.0, "error": None, "thread": None, "soon": True,
             "records": OrderedDict()}         # soon: the last read gave nothing to use
_GFS_LIVE_S, _GFS_LIVE_RETRY_S = 1800, 300
_GFS_LIVE_HEAD = 48 * 1024                     # bytes: 30 h or more of readings (the files are newest first)
_GFS_LIVE_RUNS = 3                             # the newest run and the two before it: the errors of the last day
GFSSPEC_PREFIX = "gfswave/spectral/v1"
GFSSPEC_FORMAT = "gfsspec-v1"
_GSPEC_STEPS = 385
_GSPEC_PARTS = 6
_GSPEC_VALUES = 2 + _GSPEC_PARTS * 3           # per step: hs_total, n, then 6 x (hs, tp, dir | flags << 12)
_GSPEC_RECORD = _GSPEC_STEPS * _GSPEC_VALUES * 2
_GSPEC_MISSING = 65535
_GSPEC_FLAG_SHIFT = 12
_GSPEC_MAX = {"pointer": 64 * 1024, "index": 512 * 1024, "table": 16 * 1024 * 1024}
_GSPEC_TABLE_TIMEOUT = (5, 60)                 # connect, read: the ~11 MB body in one attempt (a dropped connection once more)
_GSPEC_TABLE_MAX_S = 120
_GSPEC_PTR_TTL = 300                           # the pointer re-read this often (the job rewrites it per run)
_GSPEC_PTR_NEG_TTL = 60                        # after a failed read: not asked again before this
_GSPEC_HELD = 2                                # runs held in memory (~11 MB each): the newest, and the one before it
_GSPEC_LAG_SHORTLY_H = 6                       # "ours arrives shortly" while the job is at most one cycle behind the site
_GSPEC_FAILING_SHORTLY_S = 30 * 60             # ... or nothing is held and the reads have failed for less than this
_GSPEC_FALLBACK_TTL = 60                       # NOAA's split served meanwhile: the run comparison is made again after this
_GSPEC_PRIOR_MAX_H = 18                        # the prior run's spectral table serves while the site's run is at most this
                                               # far ahead (three cycles: the job's own stale alarm); past it, NOAA's split
_GSPEC_WIND_HEAL_H = 48                        # a spectral run older than this: its early hours precede every winds run kept
_GSPEC_RUN_RE = re.compile(r"^\d{10}$")
_GFS_CYCLE_RE = re.compile(r"^Cycle\s*:\s*(\d{8})\s+(\d{1,2}) UTC$")  # the bulletin's own cycle line (the hour as %2d:
                                                                      # "20261102  0 UTC" at 00Z / 06Z), and the spectral table's


def _gfs_cycle_run(cycle_str):
    """The run of a GFS cycle line (either spelling) as YYYYMMDDHH, else None."""
    m = _GFS_CYCLE_RE.match(cycle_str.strip()) if isinstance(cycle_str, str) else None
    return m.group(1) + m.group(2).zfill(2) if m else None
_GSPEC_LOCK = threading.Lock()
_GSPEC = {"runs": OrderedDict(),               # run -> {"stations": {sid: slot}, "body": bytes, "index": dict, "held": ts}
          "ptr_run": None, "ptr_ts": 0.0,      # the pointer's run and when it was last read successfully
          "failed": 0.0, "failing_since": 0.0, "error": None,
          "thread": None, "started": 0, "fetched": 0,
          "spectral": 0, "fallback": 0,        # answers served from our split / from NOAA's split (the lag's measure)
          "prior": 0,                          # ... of which the prior run's table while the site's run is newer (77c)
          "listed": None}


def _gspec_root() -> str:
    return _points_root() if GFS_SPECTRAL else ""


def _gspec_listed() -> frozenset:
    """The stations the spectral product covers: station_list.json's GFS stations (the lake stations are GLWU's)."""
    with _GSPEC_LOCK:
        listed = _GSPEC["listed"]
    if listed is None:
        listed = frozenset(sid for sid, _ in get_station_list()) - set(GLWU_STATIONS)
        with _GSPEC_LOCK:
            _GSPEC["listed"] = listed
    return listed


def gfsb_offered(station_id) -> bool:
    """The model button offers "GFS (Bulletin)" here: the spectral table is on and this is a listed GFS station (a
    Great Lakes station is GLWU's, a forecast point has no spectra)."""
    return bool(GFS_SPECTRAL and _gspec_root()) and isinstance(station_id, str) and not point_forecast.is_point_id(station_id) \
        and station_id not in GLWU_STATIONS and station_id in _gspec_listed()


def gfs_calib_listed(station_id) -> bool:
    """True where the GFS table can be calibrated: the flag is on, the factors file holds the station, and NOAA still runs
    the GFS version the factors were learned from."""
    return station_id in _gfs_calib_stations()


def _gfs_calib_stations():
    now = _GFS_VERSION["now"]
    if not (GFS_CALIB and _GFS_CALIB_DOC) or (now and f"v{now[0]}" != _GFS_CALIB_DOC["gfs"]):
        return []
    return sorted(_GFS_CALIB_DOC["stations"])


def _gfs_version_refresh():
    """One read of NOAA's version folder (the background thread's work; tests call it)."""
    try:
        page = _capped_get(gfs_calib.VERSION_URL, 200_000, None, _FAR_FETCH_TIMEOUT, _FAR_FETCH_MAX_S)
        now = gfs_calib.newest_version(page.decode("utf-8", "replace"))
        if not now:
            raise ValueError("no version folder in NOAA's listing")
        if now != _GFS_VERSION["now"]:
            logger.info("GFS version v%d.%d (calibration factors: %s)", *now, (_GFS_CALIB_DOC or {}).get("gfs"))
        _GFS_VERSION.update(now=now, read=time.time(), error=None)
    except Exception as exc:                 # noqa: BLE001 - the last answer stands; /healthz says why
        _GFS_VERSION["error"] = f"{type(exc).__name__}: {exc}"[:300]
        logger.warning("GFS version: read failed: %r", exc)


def _gfs_version_tick() -> bool:
    """One pass of the live scheduler: the version read in its own daemon thread when due. True when one was started."""
    v, now = _GFS_VERSION, time.time()
    wait = _GFS_VERSION_RETRY_S if v["error"] or not v["now"] else _GFS_VERSION_S
    if not (GFS_CALIB and _GFS_CALIB_DOC) or NOMADS_DISABLED or now - v["asked"] < wait or (v["thread"] and v["thread"].is_alive()):
        return False
    v["asked"] = now
    v["thread"] = threading.Thread(target=_gfs_version_refresh, name="gfs-version", daemon=True)
    v["thread"].start()
    return True


def _gfs_version_health():
    v, doc = _GFS_VERSION, _GFS_CALIB_DOC or {}
    return {"factors": doc.get("gfs"), "trained_to": {s: t["last"] for s, t in doc.get("trained", {}).items()},
            "now": "v%d.%d" % v["now"] if v["now"] else None,
            "age_s": round(time.time() - v["read"]) if v["read"] else None, "error": v["error"]}


def _gfs_live_stations():
    """The stations whose calibrated table follows the buoys now (the factors' own rules come first)."""
    if not (GFS_CALIB_LIVE and _GFS_LIVE_DOC) or _GFS_LIVE_DOC["gfs"] != (_GFS_CALIB_DOC or {}).get("gfs"):
        return []
    return [s for s in _gfs_calib_stations() if s in _GFS_LIVE_DOC["stations"]]


def _gfs_period_stations():
    """The stations whose calibrated table has its periods corrected now."""
    if not (GFS_CALIB_PERIOD and _GFS_PERIOD_DOC) or _GFS_PERIOD_DOC["gfs"] != (_GFS_CALIB_DOC or {}).get("gfs"):
        return []
    return [s for s in _gfs_calib_stations() if s in _GFS_PERIOD_DOC["stations"]]


def _gfs_period_errors(steps, start, buoys, to):
    """{hour: s} GFS's main long NW swell is too short at the buoys (rows of readings)."""
    return gfs_calib_period.errors(steps, start, lambda h: [x for x in (gfs_calib_live.spectrum_at(r, h) for r in buoys) if x], to)


def _gfs_period_apply(station_id, run_dt, raw, dec, live, hold):
    """(the calibrated table with its periods corrected, the buoys its live part follows, the newest reading's hour or None);
    raw: GFS's own table (the errors are measured on it)."""
    doc, start, own, up, new_own, new_up, names, to = _GFS_PERIOD_DOC, 0, {}, {}, None, None, [], None
    if live and "live" in doc["stations"][station_id]:
        snap, start = live["snap"], int((run_dt - gfs_calib_live.EPOCH).total_seconds() // 3600)
        mine, ups = snap["rows"].get(station_id) or [], [snap["rows"][s] for s in _GFS_LIVE_DOC["upstream"]]
        new_own = gfs_calib_live.fresh(mine, live["now"])
        new_up = max((t for t in (gfs_calib_live.fresh(r, live["now"]) for r in ups) if t is not None), default=None)
        own = dict(snap["period_own"].get(station_id) or {})
        if new_own is not None:
            own.update(_gfs_period_errors(raw, start, [mine], math.floor(new_own)))
        own, up = gfs_calib_live.filled(own), gfs_calib_live.filled(snap["period_up"])
        mode = gfs_calib_period.side(doc, station_id, own, up, new_own, new_up)[0]
        if mode:
            names = [s for s in live["buoys"] if mode == "both" or (s == station_id) == (mode == "own")]
            to = min(t for t, ok in ((new_own, mode != "up"), (new_up, mode != "own")) if ok)
    return gfs_calib_period.correct(doc, station_id, dec, start, own, up, new_own, new_up, hold, raw), names, to


def _gfs_live_steps(root, run, station_id):
    """A station's decoded table of a run: held, else its record alone from the bucket (after a restart only the newest
    run is held). The few read that way are kept."""
    with _GSPEC_LOCK:
        table = _GSPEC["runs"].get(run)
    if table:
        slot = table["stations"][station_id]
        return _gspec_decode(table["body"][slot * _GSPEC_RECORD:(slot + 1) * _GSPEC_RECORD])
    kept = _GFS_LIVE["records"]
    if (run, station_id) not in kept:
        index = json.loads(_points_fetch(f"{root}/{GFSSPEC_PREFIX}/{run}/index.json", _GSPEC_MAX["index"]).decode("utf-8"))
        if index.get("format") != GFSSPEC_FORMAT or index.get("run") != run or index.get("record_bytes") != _GSPEC_RECORD:
            raise ValueError("not a gfsspec-v1 index of this run")
        a = index["stations"][station_id] * _GSPEC_RECORD
        kept[run, station_id] = _capped_get(f"{root}/{GFSSPEC_PREFIX}/{run}/spectral.bin", _GSPEC_RECORD, None, _POINT_FETCH_TIMEOUT,
                                            _POINT_FETCH_MAX_S, byte_range=(a, a + _GSPEC_RECORD - 1), retry_dropped=True)
        while len(kept) > 8:
            kept.popitem(last=False)
    return _gspec_decode(kept[run, station_id])


def _gfs_live_refresh():
    """One read of the buoys and the errors of GFS's last runs at them (the background thread's work; tests call it)."""
    doc, stations, errors = _GFS_LIVE_DOC, _gfs_live_stations(), []
    rows = {}
    for sid in doc["upstream"] + stations:
        try:
            ask = (f"{NDBC_REALTIME_DIR}{sid}.data_spec", _GFS_LIVE_HEAD, {"Accept-Encoding": "identity"}, _FAR_FETCH_TIMEOUT, _FAR_FETCH_MAX_S)
            try:
                head = _capped_get(*ask, byte_range=(0, _GFS_LIVE_HEAD - 1))
            except IOError as exc:
                if not str(exc).startswith("Content-Range"):
                    raise
                head = _capped_get(*ask)     # a buoy just back on the air: its whole file is shorter than the head
            rows[sid] = gfs_calib_live.read_spectra(head.decode("ascii", "replace"))
        except Exception as exc:             # noqa: BLE001 - the other buoys still count
            rows[sid] = []
            errors.append(f"{sid}: {type(exc).__name__}: {exc}"[:150])
    root = _gspec_root()
    with _GSPEC_LOCK:
        newest = max(_GSPEC["runs"]) if _GSPEC["runs"] else None
    up, own, period_up, period_own = {}, {s: {} for s in stations}, {}, {s: {} for s in stations}
    rest_own = {s: {} for s in stations if "rest" in doc["stations"][s]}      # the short part (own buoy only)
    if newest is None:
        errors.append("no GFS spectral run held yet")
    else:
        last = datetime.strptime(newest, "%Y%m%d%H")
        for back in range(_GFS_LIVE_RUNS - 1, -1, -1):                   # oldest first: an hour keeps its newest run's error
            run = last - timedelta(hours=6 * back)
            start = int((run - gfs_calib_live.EPOCH).total_seconds() // 3600)
            for sid in [doc["upstream"][0]] + stations:                  # the two upstream buoys lie 13 km apart: one table
                try:
                    steps = _gfs_live_steps(root, run.strftime("%Y%m%d%H"), sid)
                    buoys = [rows[s] for s in doc["upstream"]] if sid == doc["upstream"][0] else [rows[sid]]
                    raw = steps = steps[:48]
                    if sid in own:
                        steps = gfs_calib.calibrate(_GFS_CALIB_DOC, sid, steps, [])
                    (own[sid] if sid in own else up).update(gfs_calib_live.errors(doc, steps, start, buoys, start + 47))
                    if sid in rest_own:
                        rest_own[sid].update(gfs_calib_live.rest_errors(doc, steps, start, rows[sid], start + 47))
                    if GFS_CALIB_PERIOD:     # last: a failure here leaves the heights theirs
                        (period_own[sid] if sid in own else period_up).update(_gfs_period_errors(raw, start, buoys, start + 47))
                except Exception as exc:     # noqa: BLE001 - fewer hours; the rule falls back by itself
                    errors.append(f"{sid} {run:%Y%m%d%H}: {type(exc).__name__}: {exc}"[:150])
    version = "-".join([newest or ""] + [f"{r[-1][0]:.2f}" if r else "" for r in rows.values()])
    _GFS_LIVE["snap"] = {"version": version, "rows": rows, "up": up, "own": own, "period_up": period_up, "period_own": period_own,
                         "rest_own": rest_own}
    why = "; ".join(errors)[:600] or None
    if why and why != _GFS_LIVE["error"]:      # one buoy off the air for weeks: said once
        logger.warning("GFS calibration, live part: %s", why)
    _GFS_LIVE.update(read=time.time(), error=why, soon=newest is None or not any(rows.values()))


def _gfs_live_tick() -> bool:
    """One pass of the live scheduler: the buoys read in their own daemon thread when due. True when one was started."""
    v, now = _GFS_LIVE, time.time()
    if not _gfs_live_stations() or now - v["asked"] < (_GFS_LIVE_RETRY_S if v["soon"] else _GFS_LIVE_S) \
            or (v["thread"] and v["thread"].is_alive()):
        return False
    with _GSPEC_LOCK:
        if not _GSPEC["runs"]:                 # just started: wait for the first table
            return False
    v["asked"] = now
    v["thread"] = threading.Thread(target=_gfs_live_refresh, name="gfs-live", daemon=True)
    v["thread"].start()
    return True


def _gfs_live_for(station_id):
    """The readings a table of this station may use now, None without any: {"key": for the cache, "now", "snap"}. The key
    names the buoys still fresh, so a table built on a buoy that fell silent since is built again."""
    snap = _GFS_LIVE["snap"]
    if snap is None or station_id not in _gfs_live_stations():
        return None
    now = time.time() / 3600
    live = [s for s in _GFS_LIVE_DOC["upstream"] + [station_id] if gfs_calib_live.fresh(snap["rows"].get(s), now) is not None]
    return {"key": snap["version"] + "|" + ",".join(live), "now": now, "snap": snap, "buoys": live} if live else None


def _gfs_live_note(names, to, tz):
    """The note by the checkbox: the buoys the table follows and the newest reading used, in the table's zone."""
    at = (gfs_calib_live.EPOCH + timedelta(hours=to)).replace(tzinfo=UTC).astimezone(tz)
    return f"Live buoy{'s' if len(names) > 1 else ''} {', '.join(names)} to {at.strftime('%I:%M %p').lstrip('0')}"


def _gfs_live_apply(station_id, run_dt, dec, live, hold):
    """(the calibrated table following the buoys, the buoys used, the newest reading's hour), or (dec, [], None)."""
    snap, doc = live["snap"], _GFS_LIVE_DOC
    out, used = gfs_calib_live.correct(
        doc, station_id, dec, int((run_dt - gfs_calib_live.EPOCH).total_seconds() // 3600), snap["rows"].get(station_id) or [],
        [snap["rows"][s] for s in doc["upstream"]], snap["own"].get(station_id) or {}, snap["up"], live["now"], hold,
        snap.get("rest_own", {}).get(station_id) or {})
    if used is None:
        return dec, [], None
    return out, [s for s in live["buoys"] if used["mode"] == "both" or (s == station_id) == (used["mode"] == "own")], used["to"]


class _CalibratedTable(tuple):
    """parse_bull()'s 6-tuple of a calibrated table, with the note on the live buoys it follows."""
    live_note = None


def _gfs_live_health():
    v, snap, now = _GFS_LIVE, _GFS_LIVE["snap"], time.time()
    return {"enabled": GFS_CALIB_LIVE, "stations": _gfs_live_stations(), "age_s": round(now - v["read"]) if v["read"] else None,
            "error": v["error"], "reading_age_h": {s: round(now / 3600 - r[-1][0], 1) if r else None for s, r in (snap or {"rows": {}})["rows"].items()}}


def _gspec_run_ok(r) -> bool:
    if not (isinstance(r, str) and _GSPEC_RUN_RE.match(r)):
        return False
    try:
        datetime.strptime(r, "%Y%m%d%H")
    except ValueError:
        return False
    return True


def _gspec_check(index, body, run):
    """None when (index, body) are a whole gfsspec-v1 table of that run, else what is wrong (the winds reader's rule)."""
    if not isinstance(index, dict) or index.get("format") != GFSSPEC_FORMAT or index.get("run") != run:
        return "not a gfsspec-v1 index of this run"
    st, count = index.get("stations"), index.get("count")
    if (index.get("steps") != list(range(_GSPEC_STEPS)) or index.get("record_bytes") != _GSPEC_RECORD
            or index.get("missing") != _GSPEC_MISSING or index.get("parts") != _GSPEC_PARTS):
        return "another layout"
    if not isinstance(st, dict) or not isinstance(count, int) or isinstance(count, bool) or count != len(st) or not count:
        return "a bad station list"
    if sorted(v for v in st.values() if isinstance(v, int) and not isinstance(v, bool)) != list(range(count)):
        return "bad slots"
    if len(body) != count * _GSPEC_RECORD:
        return f"spectral.bin is {len(body)} B for {count} stations"
    if hashlib.sha256(body).hexdigest() != index.get("sha256"):
        return "spectral.bin does not match its index"
    return None


def _gspec_read_pointer(root) -> str:
    """The run the pointer names (ValueError when the pointer is not ours)."""
    ptr = json.loads(_points_fetch(f"{root}/{GFSSPEC_PREFIX}/latest.json", _GSPEC_MAX["pointer"]).decode("utf-8"))
    if not (isinstance(ptr, dict) and _gspec_run_ok(ptr.get("run"))):
        raise ValueError("unsupported GFS spectral pointer")
    return ptr["run"]


def _gspec_fetch(root, run):
    """The run's index and table from the bucket, checked ({"stations", "body", "index"}); raises on anything wrong."""
    index = json.loads(_points_fetch(f"{root}/{GFSSPEC_PREFIX}/{run}/index.json", _GSPEC_MAX["index"]).decode("utf-8"))
    body = _capped_get(f"{root}/{GFSSPEC_PREFIX}/{run}/spectral.bin", _GSPEC_MAX["table"], None, _GSPEC_TABLE_TIMEOUT,
                       _GSPEC_TABLE_MAX_S, retry_dropped=True)
    why = _gspec_check(index, body, run)
    if why:
        raise ValueError(why)
    return {"stations": dict(index["stations"]), "body": body, "index": index, "held": time.time()}


def _gspec_hold(run, table):
    """Hold the run (the _GSPEC_HELD newest by run name stay; an older one than those is dropped at once)."""
    with _GSPEC_LOCK:
        _GSPEC["runs"][run] = table
        for old in sorted(_GSPEC["runs"])[:-_GSPEC_HELD]:
            del _GSPEC["runs"][old]
        return run in _GSPEC["runs"]


def _gspec_refresh(root):
    """One pointer read and, for a run not held, one table fetch (the background thread's work; tests call it)."""
    now = time.time()
    try:
        run = _gspec_read_pointer(root)
        with _GSPEC_LOCK:
            held = run in _GSPEC["runs"]
            behind = len(_GSPEC["runs"]) >= _GSPEC_HELD and run < min(_GSPEC["runs"])
            _GSPEC["ptr_run"] = run
        if not held and behind:                  # a pointer that went back: _gspec_hold would drop it at once (G48 A P3-2)
            logger.info("GFS spectral: pointer run %s is behind the held runs: not fetched", run)
        elif not held:
            table = _gspec_fetch(root, run)
            kept = _gspec_hold(run, table)
            with _GSPEC_LOCK:
                _GSPEC["fetched"] += 1
            logger.info("GFS spectral: run %s %s (%d stations, %d B)", run, "held" if kept else "not kept",
                        len(table["stations"]), len(table["body"]))
        with _GSPEC_LOCK:
            _GSPEC["ptr_ts"], _GSPEC["error"], _GSPEC["failing_since"] = time.time(), None, 0.0
        return True
    except Exception as exc:                 # noqa: BLE001 - the site keeps serving NOAA's split; /healthz says why
        with _GSPEC_LOCK:
            _GSPEC["failed"], _GSPEC["error"] = time.time(), f"{type(exc).__name__}: {exc}"[:300]
            if not _GSPEC["failing_since"]:
                _GSPEC["failing_since"] = now
        logger.warning("GFS spectral: read failed: %r", exc)
        return False


def _gspec_due(now) -> bool:
    with _GSPEC_LOCK:
        last_ok, failed = _GSPEC["ptr_ts"], _GSPEC["failed"]
    if failed > last_ok:
        return now - failed >= _GSPEC_PTR_NEG_TTL
    return now - last_ok >= _GSPEC_PTR_TTL


def _gspec_tick() -> bool:
    """One pass of the live scheduler: the pointer re-read in its own daemon thread when due (one at a time; never on a
    request's path, never holding up the scheduler). True when a read was started."""
    root = _gspec_root()
    if not root or not _gspec_due(time.time()):
        return False
    with _GSPEC_LOCK:
        t = _GSPEC["thread"]
        if t is not None and t.is_alive():
            return False
        t = threading.Thread(target=_gspec_refresh, args=(root,), name="gspec-fetch", daemon=True)
        _GSPEC["thread"] = t
        _GSPEC["started"] += 1
    t.start()
    return True


def _gspec_held_for(station_id):
    """(the newest held run that holds the station, its record bytes) or (None, None)."""
    with _GSPEC_LOCK:
        for run in sorted(_GSPEC["runs"], reverse=True):
            table = _GSPEC["runs"][run]
            slot = table["stations"].get(station_id)
            if slot is not None:
                return run, table["body"][slot * _GSPEC_RECORD:(slot + 1) * _GSPEC_RECORD]
    return None, None


def _gspec_decode(rec):
    """[(hs_total m, [(hs m, tp s, dir FROM deg, wind_sea) ...]) or None] x 385 (the job's decode_record, pinned)."""
    vals = struct.unpack(f"<{_GSPEC_STEPS * _GSPEC_VALUES}H", rec)
    out = []
    dir_mask = (1 << _GSPEC_FLAG_SHIFT) - 1
    for s in range(_GSPEC_STEPS):
        i = s * _GSPEC_VALUES
        if vals[i] == _GSPEC_MISSING:
            out.append(None)
            continue
        parts = []
        for k in range(min(vals[i + 1], _GSPEC_PARTS)):
            j = i + 2 + 3 * k
            hs, tp, df = vals[j], vals[j + 1], vals[j + 2]
            if hs == _GSPEC_MISSING:
                break
            parts.append((hs / 100, tp / 10, df & dir_mask, bool((df >> _GSPEC_FLAG_SHIFT) & 1)))
        out.append((vals[i] / 100, parts))
    return out


def gspec_rows(dec, run_dt, local_tz, wind):
    """The table's rows (the parse_bull() contract: heights in feet, FROM directions, wind at 20-21, the combined height
    last) of a decoded station record; a step without a spectrum is left out."""
    M_TO_FT = 3.28084
    rows = []
    for h, step in enumerate(dec):
        if step is None:
            continue
        hs_total, parts = step
        ts_utc = run_dt + timedelta(hours=h)
        local_dt = ts_utc.replace(tzinfo=UTC).astimezone(local_tz)
        try:
            date_str_local = local_dt.strftime("%A, %B %-d, %Y")
        except Exception:
            date_str_local = local_dt.strftime("%A, %B %d, %Y").lstrip('0')
        row = [date_str_local, local_dt.strftime("%I:%M %p").lstrip('0')]
        groups = [(round(q[0] * M_TO_FT, 2), round(float(q[1]), 1), int(q[2]) % 360) for q in parts[:6]]
        groups += [(None, None, None)] * (6 - len(groups))
        for g in groups:
            row.extend(g)
        row.extend(_wind_row_cells(wind or {}, ts_utc))
        row.append(round(hs_total * M_TO_FT, 2))
        rows.append(row)
    return rows


def _gfs_wind_final(cycle_str) -> bool:
    """A GFS table (the spectral one, or the bulletin's) whose run is _GSPEC_WIND_HEAL_H or more old: its early hours
    precede every GFS winds run kept (8 x 6 h), so a wind gap there never heals by asking again."""
    run = _gfs_cycle_run(cycle_str)
    age = _nwps_run_age_h(run) if run else None
    return age is not None and age >= _GSPEC_WIND_HEAL_H


def _gspec_split_note(spectral_run, site_run) -> str:
    """The note on a table served with NOAA's split: "(ours arrives shortly)" while the job is at most one cycle behind
    the site (or nothing is held yet and the reads have not been failing long), else plain."""
    with _GSPEC_LOCK:
        since = _GSPEC["failing_since"]
        newest = max(_GSPEC["runs"]) if _GSPEC["runs"] else None
    if newest is not None and (spectral_run is None or spectral_run < newest):
        return "Swell split: NOAA's"             # the newest held run lacks this station: nothing is on its way (G48 A P3-5;
        #                                          any newer held run, the site's or not: the 77c review)
    if spectral_run is None:
        shortly = newest is None and (not since or time.time() - since < _GSPEC_FAILING_SHORTLY_S)
    else:
        lag_h = _gspec_lag_h(spectral_run, site_run)
        shortly = lag_h is not None and lag_h <= _GSPEC_LAG_SHORTLY_H
    return "Swell split: NOAA's (ours arrives shortly)" if shortly else "Swell split: NOAA's"


def _parse_gfs_spectral_uncached(station_id: str, target_tz_name: str | None, run: str, calib: bool = False, live=None):
    rec = _gspec_held_for(station_id)[1] if _gspec_held_for(station_id)[0] == run else None
    if rec is None:
        with _GSPEC_LOCK:                              # the run was let go between the choice and the build
            table = _GSPEC["runs"].get(run)
        slot = table["stations"].get(station_id) if table else None
        if slot is None:
            return None, None, None, None, 'UTC', f"No spectral forecast for {station_id} in run {run}"
        rec = table["body"][slot * _GSPEC_RECORD:(slot + 1) * _GSPEC_RECORD]
    try:
        dec = _gspec_decode(rec)
    except Exception as exc:                 # noqa: BLE001
        logger.warning("GFS spectral: record of %s in %s unreadable: %r", station_id, run, exc)
        return None, None, None, None, 'UTC', f"No spectral forecast for {station_id} in run {run}"
    coords = load_station_coords().get(str(station_id).strip())
    lat, lon = (coords["lat"], coords["lon"]) if coords else (None, None)
    effective_tz_name = get_station_tz(station_id) or (
        _safe_tzname_for_latlon(lat, lon) if lat is not None and lon is not None else None) or 'UTC'
    if target_tz_name:
        try:
            pytz.timezone(target_tz_name)
            effective_tz_name = target_tz_name
        except Exception:
            pass
    try:
        local_tz = pytz.timezone(effective_tz_name)
    except Exception:
        local_tz = UTC
    run_dt = datetime.strptime(run, "%Y%m%d%H")
    # the wind of THIS run (the winds product publishes it minutes before the spectral one); {} on failure
    gfs_wind = _gfs_wind_kept(station_id, run[:8], run[8:])                              # keep-last: section 108
    live_note = None
    if calib:                                              # GFS's own wind, as the factors were trained (never RRFS's)
        winds = [_wind_row_cells_2(gfs_wind, run_dt + timedelta(hours=h))[0] for h in range(len(dec))]
        raw, hold = dec, [gfs_calib.wind_hold(_GFS_CALIB_DOC, w) for w in winds]
        dec = gfs_calib.calibrate(_GFS_CALIB_DOC, station_id, dec, winds)
        names, tos = set(), []                             # the buoys the heights and the periods follow, for the note
        if live:
            try:
                dec, used, to = _gfs_live_apply(station_id, run_dt, dec, live, hold)
                names.update(used), tos.append(to)
            except Exception as exc:         # noqa: BLE001 - the factors alone stand
                logger.warning("GFS calibration, live part: %s not corrected: %r", station_id, exc)
        if station_id in _gfs_period_stations():           # last: every height above is read with GFS's own periods
            try:
                dec, used, to = _gfs_period_apply(station_id, run_dt, raw, dec, live, hold)
                names.update(used), tos.append(to)
            except Exception as exc:         # noqa: BLE001 - GFS's periods stand
                logger.warning("GFS calibration, periods: %s not corrected: %r", station_id, exc)
        if names:
            live_note = _gfs_live_note([s for s in live["buoys"] if s in names], min(t for t in tos if t is not None), local_tz)
    wind = _with_rrfs_station(station_id, gfs_wind)
    rows = gspec_rows(dec, run_dt, local_tz, wind)
    if not rows:
        return None, None, None, None, effective_tz_name, f"No spectral forecast for {station_id} in run {run}"
    location_str = (f"Location : {station_id} ({_fmt_latlon(lat, lon)})" if lat is not None and lon is not None
                    else f"Location : {station_id}")
    cycle_str = f"Cycle : {run[:8]} {run[8:]} UTC"          # the bulletin's own form (pageCycle, the overlay's run tail)
    data = _CalibratedTable((cycle_str, location_str, None, rank_rows(rows), effective_tz_name, None))
    data.live_note = live_note
    return data


def _drop_old_bull(station_id, tz, site_run):
    """parse_bull's own entry (sid, tz, "GFS") carries no run and lives 30 min: when its cycle run is behind the site's,
    drop it, so NOAA's split served meanwhile (and by the button) is the NEW run's (owner decision 2; G48 A P3-1)."""
    key = _bull_key(station_id, tz)
    with _CACHE_LOCK:
        entry = _FORECAST_CACHE.get(key)
        if not entry or not site_run:
            return False
        run = _gfs_cycle_run(entry["data"][0] or "")
        if run and run < site_run:
            del _FORECAST_CACHE[key]
            return True
    return False


def _gspec_lag_h(spectral_run, site_run):
    """Hours the site's run is ahead of the spectral run (None when either is unknown or unreadable)."""
    try:
        return (datetime.strptime(site_run, "%Y%m%d%H") - datetime.strptime(spectral_run, "%Y%m%d%H")).total_seconds() / 3600
    except (TypeError, ValueError):
        return None


def _gspec_prior_note(spectral_run, site_run):
    """The note on the prior run's spectral table served while the site's run R is newer: None when S >= R or the
    prior table should not serve (R more than _GSPEC_PRIOR_MAX_H ahead, or a newer held run than S lacks the station:
    the job left it out, so nothing of ours is on its way, G48 A P3-5 and the 77c review); else "<HH> UTC run spectral
    analysis in progress" (one cycle behind) or "... delayed"."""
    lag = _gspec_lag_h(spectral_run, site_run)
    if lag is None or lag <= 0 or lag > _GSPEC_PRIOR_MAX_H:
        return None
    with _GSPEC_LOCK:
        newest = max(_GSPEC["runs"]) if _GSPEC["runs"] else None
    if newest is not None and spectral_run < newest:
        return None
    word = "in progress" if lag <= _GSPEC_LAG_SHORTLY_H else "delayed"
    return f"{site_run[8:]} UTC run spectral analysis {word}"


def parse_gfs_spectral(station_id: str, target_tz_name: str | None = None, calib: bool = False):
    """The GFS table with the flag on: (the parse_bull() 6-tuple, split, note). Our split of the newest held spectral
    run S when S >= the site's run R (or the site has no run); while R is newer (the job finishing R, or late) S's table
    with the note "<R> UTC run spectral analysis in progress / delayed" for up to _GSPEC_PRIOR_MAX_H (section 77c);
    else NOAA's split of R through parse_bull's own cache, kept under its own key for _GSPEC_FALLBACK_TTL so the
    comparison is made again soon, with the note. calib: our table calibrated (a station of gfs_calib_listed only);
    NOAA's split is never calibrated: the factors belong to our split."""
    date_str, run_str = get_latest_run()
    site_run = (date_str + run_str) if date_str and run_str else None
    spectral_run, _ = _gspec_held_for(station_id)
    tz = target_tz_name or ""
    prior = _gspec_prior_note(spectral_run, site_run) if spectral_run is not None and site_run is not None else None
    if spectral_run is not None and (site_run is None or spectral_run >= site_run or prior):
        live = _gfs_live_for(station_id) if calib else None          # new readings: a new key, so a new table
        key = (station_id, tz, "GFSC" if calib else "GFSS", spectral_run, site_run or "") + ((live["key"],) if live else ()) + _rrfs_key()
        data = _forecast_singleflight(key, lambda: _parse_gfs_spectral_uncached(station_id, target_tz_name, spectral_run, calib, live))
        if live:                                                     # the tables of older readings: never asked for again
            with _CACHE_LOCK:
                for k in [k for k in _FORECAST_CACHE if k[:3] == key[:3] and k != key]:
                    del _FORECAST_CACHE[k]
        if data and not data[-1]:
            with _GSPEC_LOCK:
                _GSPEC["spectral"] += 1
                if prior:
                    _GSPEC["prior"] += 1
            return data, "spectral", prior
        if site_run is None:                           # nothing else to serve: the build's own error
            return data, "spectral", None
        logger.warning("GFS spectral: %s of %s not served (%s); NOAA's split instead", station_id, spectral_run, data[-1])
    if site_run is None:
        return parse_bull(station_id, target_tz_name), "noaa", None    # "No recent run found." from the bulletin path
    _drop_old_bull(station_id, tz, site_run)
    # The fallback's OWN key: never parse_bull's (sid, tz, "GFS"), whose build this build calls under the key's lock
    # (the same key would deadlock every GFS request thread; G48 A P4-3).
    key = (station_id, tz, "GFSN", spectral_run or "", site_run) + _rrfs_key()
    data = _forecast_singleflight(key, lambda: parse_bull(station_id, target_tz_name), ttl=_GSPEC_FALLBACK_TTL)
    with _GSPEC_LOCK:
        _GSPEC["fallback"] += 1
    return data, "noaa", _gspec_split_note(spectral_run, site_run)


def _gspec_health():
    """For /healthz (reported, never part of `ok`): what this server holds and how the reads go."""
    with _GSPEC_LOCK:
        runs = sorted(_GSPEC["runs"])
        return {"enabled": GFS_SPECTRAL and bool(_points_root()), "pointer_run": _GSPEC["ptr_run"],
                "held": runs, "stations": [len(_GSPEC["runs"][r]["stations"]) for r in runs],
                "pointer_age_s": round(time.time() - _GSPEC["ptr_ts"]) if _GSPEC["ptr_ts"] else None,
                "last_error": _GSPEC["error"], "reads_started": _GSPEC["started"], "fetched": _GSPEC["fetched"],
                "served": {"spectral": _GSPEC["spectral"], "fallback": _GSPEC["fallback"], "prior": _GSPEC["prior"]}}


# --------------------------- PacIOOS SWAN parser --------------------------------

def _swan_now():
    """The clock the SWAN freshness rules read (epoch seconds; tests set it)."""
    return time.time()


def _swan_region(station_id):
    return SWAN_STATION_REGION.get(station_id)


def _swan_record(region, updated):
    """A region's table was just read (a fetch or a probe) with this Last-Modified (epoch seconds, or None when the
    header was missing or unreadable: the read still counts as a good read of the region)."""
    rec = _SWAN_UPDATED.get(region)
    if rec is None:
        return
    with _SWAN_LOCK:
        rec["ts"] = _swan_now()
        rec["error"] = None
        if updated:                                          # a 1970 header (mtime 0) counts as none (G43 F5)
            rec["updated"] = max(rec["updated"] or 0, updated)   # a region's table never gets older: a fetch that
            #                                                    started before a probe saw the new table (G43 F3)


def _swan_failed(region, exc):
    rec = _SWAN_UPDATED.get(region)
    if rec is None:
        return
    with _SWAN_LOCK:
        rec["failed"] = _swan_now()
        rec["error"] = f"{exc.__class__.__name__}: {exc}"[:200]


def _swan_last_modified(headers):
    """The epoch of a Last-Modified header, or None."""
    lm = headers.get("Last-Modified") if headers else None
    if not lm:
        return None
    try:
        return calendar.timegm(datetime.strptime(lm, "%a, %d %b %Y %H:%M:%S %Z").timetuple())
    except Exception:
        return None


def _swan_held_updated(station_id):
    """The publish time (epoch) of the station's region as this server holds it, or None when nothing usable is held
    (never read: a record whose last good read is older than _SWAN_HELD_S decides nothing)."""
    rec = _SWAN_UPDATED.get(_swan_region(station_id))
    if rec is None:
        return None
    with _SWAN_LOCK:
        if rec["updated"] is None or _swan_now() - rec["ts"] >= _SWAN_HELD_S:
            return None
        return rec["updated"]


def swan_age_h(station_id):
    """Hours since the station's region published its tables, by the held record, or None when unknown."""
    upd = _swan_held_updated(station_id)
    return None if upd is None else (_swan_now() - upd) / 3600


def swan_offered(station_id) -> bool:
    """The model button offers SWAN at this station: a SWAN station whose region's tables (by the held record) are not
    older than _SWAN_HIDE_H (owner, plan section 64). Without a held record it is offered (the reader then decides)."""
    if station_id not in SWAN_STATIONS:
        return False
    age = swan_age_h(station_id)
    return age is None or age <= _SWAN_HIDE_H


def swan_offered_set() -> set:
    """The SWAN stations offered right now, judged from ONE reading of the held records (a page lists them all: a probe
    landing between two per-station looks must not give a list inconsistent with itself; G41 re-check F-3's rule)."""
    now = _swan_now()
    with _SWAN_LOCK:
        ages = {r: ((now - rec["updated"]) / 3600 if rec["updated"] is not None and now - rec["ts"] < _SWAN_HELD_S else None)
                for r, rec in _SWAN_UPDATED.items()}
    return {s for s, r in SWAN_STATION_REGION.items() if ages.get(r) is None or ages[r] <= _SWAN_HIDE_H}


def _swan_cycle_age_h(cycle_str):
    """Hours since the time named in a SWAN table's cycle line ("Cycle : PacIOOS SWAN updated 20261030 23 UTC"), or
    None (a table without a publish time, or another model's line)."""
    m = _SWAN_CYCLE_RE.search(cycle_str or "")
    if not m:
        return None
    try:
        t = datetime.strptime(m.group(1) + m.group(2), "%Y%m%d%H")
    except ValueError:
        return None
    return (_swan_now() - calendar.timegm(t.timetuple())) / 3600


def _swan_head(url):
    """One HEAD of a region's representative table (no retry adapter: a one-shot answer, as the run probe's)."""
    return _PROBE_HTTP.head(url, timeout=_SWAN_PROBE_TIMEOUT)


def _swan_probe(region):
    """Read one region's publish time (Last-Modified of its representative table) into the held record; a failure keeps
    the record and notes the error. Runs in the scheduler's background thread, never on a request's path."""
    url = f"{SWAN_TABLE_BASE}/buoy.{SWAN_REGION[region]}.table"
    try:
        resp = _swan_head(url)
        if resp.status_code != 200:
            raise RuntimeError(f"HTTP {resp.status_code}")
        _swan_record(region, _swan_last_modified(resp.headers))
    except Exception as exc:
        logger.warning("SWAN table probe (%s) failed: %r", region, exc)
        _swan_failed(region, exc)


def _swan_due_region(now):
    """The first region whose record is due a probe: nothing good within _SWAN_PROBE_TTL and no failure within
    _SWAN_PROBE_NEG_TTL (the oldest record first)."""
    with _SWAN_LOCK:
        due = [(rec["ts"], r) for r, rec in _SWAN_UPDATED.items()
               if now - rec["ts"] >= _SWAN_PROBE_TTL and now - rec["failed"] >= _SWAN_PROBE_NEG_TTL]
    return min(due)[1] if due else None


def _swan_tick():
    """One pass of the live scheduler (plan section 64): keep the regions' publish times fresh in the background, one
    region per pass in its own thread (four HEADs per 5 min at most), so the 72-h rule follows PacIOOS whether or not
    anyone opens a SWAN table. True when a probe was started."""
    if not SWAN_PROBE:
        return False
    region = _swan_due_region(_swan_now())
    if region is None:
        return False
    t = _SWAN_BG["thread"]
    if t is not None and t.is_alive():
        return False
    t = threading.Thread(target=_swan_probe, args=(region,), name="swan-probe", daemon=True)
    _SWAN_BG["thread"] = t
    _SWAN_BG["started"] += 1
    t.start()
    return True


def _swan_health():
    """For /healthz (reported, never part of `ok`): each region's publish time and age as this server holds them."""
    now = _swan_now()
    out = {"stations": len(SWAN_STATIONS), "probes_started": _SWAN_BG["started"], "regions": {}}
    with _SWAN_LOCK:
        for region, rec in _SWAN_UPDATED.items():
            upd = rec["updated"]
            out["regions"][region] = {
                "updated_utc": datetime.fromtimestamp(upd, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if upd else None,
                "age_h": round((now - upd) / 3600, 1) if upd else None,
                "read_age_s": round(now - rec["ts"]) if rec["ts"] else None,
                "last_error": rec["error"]}
    return out


# ---------------------------------------------------------------- Coastal hazards (plan section 90)
# NWS coastal products (High Surf, Rip Current, Beach Hazards, Coastal / Lakeshore Flood, Storm Surge) read in the
# background every two minutes (alert_sources.AlertService) and drawn on the map along each named zone's coastline
# (alert_coast.json, tools/alerts/build_alert_coast.py). COASTAL_ALERTS=0 switches the layer off.
COASTAL_ALERTS = os.environ.get("COASTAL_ALERTS", "1") != "0"
# COAST_SET=v2|v3|v4|v5 (plan sections 103-105) switches two things together: the overlay's land clip to static/coast/<set>
# (the shore = the bathymetry's MHHW edge: v2 Hawaii; v3 + Puerto Rico/USVI, Guam/CNMI, American Samoa; v4 + the US
# West Coast; v5 + the East and Gulf coasts; v6 + the island of Ireland from OpenStreetMap, section 118, its credit drawn by
# the overlay where it is used; v7-v9 kept for the later European sets) and the hazard lines to alert_coast_<set>.json, built from it. A set whose hazard file is not in this
# checkout, or any other value, is v1 (logged). COAST_V2=1 is the old name for COAST_SET=v2 (COAST_SET wins). Unset: v1
# and alert_coast.json, the page byte-identical. Forecast points, the exposure tool, the fill mask and the wind stations
# stay on v1.
COAST_SETS = ("v1", "v2", "v3", "v4", "v5", "v6", "v7", "v8", "v9")


def _coast_set(env=None):
    env = os.environ if env is None else env
    s = (env.get("COAST_SET") or "").strip()
    if not s and env.get("COAST_V2", "0") == "1":
        s = "v2"
    if not s or s == "v1":
        return "v1"
    if s not in COAST_SETS:
        logging.warning("COAST_SET=%r is not one of %s: coast set v1", s[:20], ", ".join(COAST_SETS))
        return "v1"
    if not os.path.exists(os.path.join(os.path.dirname(os.path.abspath(__file__)), "alert_coast_%s.json" % s)):
        logging.warning("COAST_SET=%s: alert_coast_%s.json is not in this release: coast set v1", s, s)
        return "v1"
    return s


COAST_SET = _coast_set()
ALERT_COAST_FILE = "alert_coast.json" if COAST_SET == "v1" else "alert_coast_%s.json" % COAST_SET
_ALERTS_HTTP = requests.Session()        # one attempt per read, no retry adapter (the next read is two minutes away)
ALERTS = alert_sources.AlertService(os.path.join(os.path.dirname(os.path.abspath(__file__)), ALERT_COAST_FILE))


def _alerts_fetch():
    """The NWS answer's bytes: at most 4 MB within 30 s, one attempt."""
    return _capped_get(alert_sources.URL, alert_sources.MAX_BYTES, alert_sources.HEADERS, (5, 20), 30,
                       session=_ALERTS_HTTP)


def _alerts_tick():
    """One pass of the live scheduler: a background read when the held list is due. True when one was started."""
    if not COASTAL_ALERTS:
        return False
    return ALERTS.start(_alerts_fetch)


def _alerts_health():
    """For /healthz (reported, never part of `ok`)."""
    if not COASTAL_ALERTS:
        return {"enabled": False}
    return dict(ALERTS.health(), enabled=True)


@app.route("/api/alerts/coastal")
def api_alerts_coastal():
    """The coastal hazards in force or pending and the coastlines of the zones they name (alert_sources.served). Never
    waits for NWS: right after a start the answer says "loading" and the page asks again."""
    if not COASTAL_ALERTS:
        abort(404)
    if LIVE_BACKGROUND:
        _alerts_tick()
    payload, etag = ALERTS.served()
    return _json_cached_bytes(payload, etag, 60, {"CDN-Cache-Control": "no-store"})


def parse_swan(station_id: str, target_tz_name: str | None = None):
    """Cached SWAN bulletin retrieval, mirroring parse_bull()'s contract.

    Same 6-tuple result and same _FORECAST_CACHE (keyed with model="SWAN" and the publish time the held record names
    for the station's region, so a new table is built at once rather than after the cache's 30 min: plan section 64).
    Only successful parses are cached.
    """
    held = _swan_held_updated(station_id)
    key = (station_id, target_tz_name or "", "SWAN", held) + _rrfs_key()
    data = _forecast_singleflight(key, lambda: _parse_swan_uncached(station_id, target_tz_name))
    if held is None and data and not data[-1]:
        now_held = _swan_held_updated(station_id)          # the build just recorded the region's publish time:
        if now_held is not None:                           # file the table under it too, so the next call hits
            with _CACHE_LOCK:
                entry = _FORECAST_CACHE.get(key)
                if entry is not None:
                    _FORECAST_CACHE[(station_id, target_tz_name or "", "SWAN", now_held) + _rrfs_key()] = entry   # G66 P3-1
    return data


def _parse_swan_uncached(station_id: str, target_tz_name: str | None = None):
    """Fetch a PacIOOS SWAN partition bulletin and parse it.

    Fetch-only wrapper: all parsing lives in _parse_swan_table_text() (pure,
    fixture-testable). Returns the parse_bull() 6-tuple:
    (cycle_str, location_str, model_run_str, rows, tz_name, error)
    """
    cdip_id = SWAN_STATIONS.get(station_id)
    if not cdip_id:
        return None, None, None, None, 'UTC', f"No SWAN forecast available for {station_id}"

    swan_url = f"{SWAN_TABLE_BASE}/buoy.{cdip_id}.table"
    try:
        resp = HTTP.get(swan_url, timeout=15)
    except Exception as exc:
        logger.warning("could not download SWAN table for %s: %r", station_id, exc)
        _swan_failed(_swan_region(station_id), exc)
        return None, None, None, None, 'UTC', f"Could not download SWAN forecast for {station_id}"
    if resp.status_code != 200 or not resp.text:
        return None, None, None, None, 'UTC', f"No SWAN forecast found for {station_id}"

    # Publication time (the run posts once daily ~13:00 HST). This is when the
    # file was updated, not a formal model cycle -- the label says "updated".
    # The fetch also records it for the station's region (the freshness rule, plan section 64).
    updated_epoch = _swan_last_modified(resp.headers)
    _swan_record(_swan_region(station_id), updated_epoch)
    updated_utc = datetime.fromtimestamp(updated_epoch, timezone.utc).replace(tzinfo=None) if updated_epoch else None

    # GFS wind for the Wind columns: the latest cycle, plus (plan section 27) the earlier cycle that covers the
    # SWAN rows predating it -- the PacIOOS table starts at 06Z of its publish day, up to ~30 h before the latest
    # GFS run, and those rows used to render blank. The newest run wins where both cover an hour. {} on any
    # failure -- never blocks waves; a failed back-fill leaves those early rows blank as before.
    wind_map = _with_rrfs_station(station_id, _gfs_wind_cover(station_id, _swan_first_row_utc(resp.text)))

    return _parse_swan_table_text(resp.text, station_id, target_tz_name, updated_utc,
                                  wind=wind_map)


def _swan_first_row_utc(text: str):
    """UTC time of the first row the SWAN table shows (its first data time + the 6 h spin-up it drops), or None."""
    for line in (text or "").splitlines():
        s = line.strip()
        if not s or s.startswith("%"):
            continue
        try:
            return datetime.strptime(s.split()[0], "%Y%m%d.%H%M%S") + timedelta(hours=6)
        except (ValueError, IndexError):
            continue
    return None


def _parse_swan_table_text(text: str, station_id: str,
                           target_tz_name: str | None = None,
                           updated_utc: datetime | None = None,
                           wind: dict | None = None):
    """Parse SWAN bulletin text into the parse_bull() row contract (pure, no I/O).

    Input columns (whitespace-separated; '%' lines are comments):
      Time(YYYYMMDD.HHMMSS, UTC)  Hsig[m]  Period[s]  Dir[deg]  RTpeak[s]  PkDir[deg]
      HsPT01..06[m]  TpPT01..06[s]  DrPT01..06[deg]
    Output rows (23 cols, heights in FEET -- identical to the GFS shape):
      [date_str, time_str, s1_hs_ft..s6_dir, wind_u10_ms, wind_dir_deg, combined_hs_ft]
    wind: optional {utc datetime: (u10_ms, udir_deg)} from get_station_wind() (the latest GFS cycle merged with
    the earlier one covering the first rows); an hour the dict does not cover renders blank wind cells.
    """
    M_TO_FT = 3.28084

    lines = text.splitlines()
    # Resolve column indices from the header line (tolerant to spacing drift).
    header_cols = None
    for line in lines:
        s = line.strip()
        if s.startswith("%") and "Hsig" in s and "HsPT01" in s:
            header_cols = s.lstrip("%").split()
            break
    data_lines = [l for l in lines if l.strip() and not l.strip().startswith("%")]
    if header_cols is None or not data_lines:
        return None, None, None, None, 'UTC', f"SWAN table for {station_id} has an unexpected format"

    ix = {name: i for i, name in enumerate(header_cols)}
    needed = ["Time", "Hsig"] + [f"{p}PT{n:02d}" for p in ("Hs", "Tp", "Dr") for n in range(1, 7)]
    if any(c not in ix for c in needed):
        return None, None, None, None, 'UTC', f"SWAN table for {station_id} is missing expected columns"

    # Buoy-local timezone: same resolution order as the GFS path.
    coords_map = load_station_coords()
    coords = coords_map.get(str(station_id).strip())
    lat = coords['lat'] if coords else None
    lon = coords['lon'] if coords else None
    tz_name_from_loc = get_station_tz(station_id) or (
        _safe_tzname_for_latlon(lat, lon) if (lat is not None and lon is not None) else 'UTC')
    effective_tz_name = tz_name_from_loc
    if target_tz_name:
        try:
            _ = pytz.timezone(target_tz_name)
            effective_tz_name = target_tz_name
        except Exception:
            pass
    try:
        local_tz = pytz.timezone(effective_tz_name)
    except Exception:
        local_tz = UTC

    def _num(tok):
        """Finite float, or None for NaN/inf/garbage.

        Rejecting non-finite values (not just NaN) keeps a malformed 'inf'
        token from reaching int(round()) below (which raises OverflowError) or
        leaking Infinity into the JSON payload -- a corrupt row degrades to a
        blank cell, exactly like NaN.
        """
        try:
            v = float(tok)
        except (TypeError, ValueError):
            return None
        return v if math.isfinite(v) else None

    # Parse (timestamp, values) pairs first so the spin-up skip is by TIMESTAMP,
    # not row count (robust to gaps/duplicated rows). PacIOOS README: "Ignore
    # first 6 hours of these table files to avoid forecast spin-up."
    parsed = []
    first_ts = None
    for line in data_lines:
        parts = line.split()
        if len(parts) < len(header_cols):
            continue
        try:
            ts_utc = datetime.strptime(parts[ix["Time"]], "%Y%m%d.%H%M%S")
        except (ValueError, IndexError):
            continue
        if first_ts is None:
            first_ts = ts_utc
        parsed.append((ts_utc, parts))

    rows = []
    for ts_utc, parts in parsed:
        if first_ts is not None and ts_utc < first_ts + timedelta(hours=6):
            continue  # model spin-up window

        local_dt = ts_utc.replace(tzinfo=UTC).astimezone(local_tz)
        try:
            date_str_local = local_dt.strftime("%A, %B %-d, %Y")
        except Exception:
            date_str_local = local_dt.strftime("%A, %B %d, %Y").lstrip('0')
        time_str_local = local_dt.strftime("%I:%M %p").lstrip('0')

        groups = []
        for n in range(1, 7):
            hs_m = _num(parts[ix[f"HsPT{n:02d}"]])
            tp = _num(parts[ix[f"TpPT{n:02d}"]])
            # SWAN bulletins report direction FROM true north (verified against
            # the PacIOOS gridded product's standard_name
            # sea_surface_wave_from_direction). GFS .bull reports direction TO
            # and gets (x+180)%360 at parse -- DO NOT "fix" SWAN by adding that
            # flip; it would silently reverse every arrow on the site.
            dr = _num(parts[ix[f"DrPT{n:02d}"]])
            # Empty partition slots come through as NaN, or as 0.0/0.0 for the
            # unused wind-sea slot (PT01) -- both are blanks, like absent GFS
            # swells.
            if hs_m is None or tp is None or (hs_m == 0.0 and tp == 0.0):
                groups.append((None, None, None))
            else:
                groups.append((
                    round(hs_m * M_TO_FT, 2),
                    round(tp, 1),
                    int(round(dr)) if dr is not None else None,
                ))
        # Compact non-empty partitions left so "Swell 1" is the dominant one
        # (PT01 is a reserved wind-sea slot that is usually empty; without
        # compaction the Swell 1 column would render permanently blank, unlike
        # the GFS .bull convention of energy-ordered groups from column 1).
        groups = [g for g in groups if g[0] is not None]
        groups += [(None, None, None)] * (6 - len(groups))

        row = [date_str_local, time_str_local]
        for g in groups:
            row.extend(g)
        # Wind at indices 20-21 so combined (Hsig) stays row[-1] for its
        # pre-existing consumers (table cell + graph packing).
        row.extend(_wind_row_cells(wind or {}, ts_utc))
        hsig_m = _num(parts[ix["Hsig"]])
        row.append(None if hsig_m is None else round(hsig_m * M_TO_FT, 2))
        rows.append(row)

    if not rows:
        return None, None, None, None, effective_tz_name, f"No data rows parsed from SWAN table for {station_id}"

    # Headers in the .bull style so _strip_header_prefix/_parse_header_coords
    # and the graph header path work unchanged. Hemisphere from the SIGN of the
    # stored coords (never print "-158.12W").
    if lat is not None and lon is not None:
        location_str = f"Location : {station_id} ({_fmt_latlon(lat, lon)})"
    else:
        location_str = f"Location : {station_id}"
    if updated_utc is not None:
        cycle_str = f"Cycle : PacIOOS SWAN updated {updated_utc:%Y%m%d %H} UTC"
    else:
        cycle_str = "Cycle : PacIOOS SWAN (latest run)"

    return cycle_str, location_str, None, rank_rows(rows), effective_tz_name, None

# -------------------------- Table HTML builder (safe) ---------------------------

def _short_date(s: str) -> str:
    """'Friday, September 26, 2026' -> 'Fri 9/26' for the compact table (display only: the rows, the graph
    labels and the parse cache keep the long form); anything else passes through unchanged."""
    try:
        return _short_date_of(s)
    except TypeError:                                          # unhashable: not a date string
        return s


@functools.lru_cache(maxsize=1024)
def _short_date_of(s):
    try:
        d = datetime.strptime(s, "%A, %B %d, %Y")
    except (TypeError, ValueError):
        return s
    return f"{d:%a} {d.month}/{d.day}"


def _dir_cell(deg) -> str:
    """'248&deg; WSW' plus an arrow pointing where the swell or wind GOES (it comes FROM deg): an up arrow rotated
    clockwise to (deg + 180) mod 360."""
    return (f'{deg}&deg; {_compass16(deg)} <span class="dir-arrow" style="transform:rotate({(int(deg) + 180) % 360}deg)"'
            f' aria-hidden="true">&#8593;</span>')


def _clock_state(time_str):
    """The fixed clock rule's state of a row without sky data: 'day' 6 AM - 7 PM, 'night' 8 PM - 5 AM, else None."""
    try:
        t = datetime.strptime(time_str, "%I:%M %p").time()
    except Exception:
        return None
    hm = (t.hour, t.minute)
    if (6, 0) <= hm <= (19, 0):
        return "day"
    if hm >= (20, 0) or hm <= (5, 0):
        return "night"
    return None


def _ascii(s: str) -> str:
    """s with every non-ASCII character as a numeric character reference (the browser shows the same text). The
    tables are built by `html +=`: once that string holds one non-ASCII character CPython stores it 2-4 bytes per
    character and every later append copies it (G24 A-1: 250 ms instead of 10 ms for a 385-row table)."""
    return s if s.isascii() else s.encode("ascii", "xmlcharrefreplace").decode("ascii")


def _sun_cell(info) -> str:
    """The Sun column: the moon's phase on the first row of a night, then the events in the row's slot (ASCII)."""
    parts = []
    if info.get("moon"):
        m = info["moon"]
        parts.append(f'<span class="moon-phase" title="{html_escape(m["name"])}, {m["pct"]}% illuminated">'
                     f'{m["glyph"]} {m["pct"]}%</span>')
    for e in info.get("events") or []:
        when = e["time"].strftime("%I:%M %p").lstrip("0")
        parts.append(f'<span class="sun-ev ev-{e["kind"]}" title="{html_escape(e["name"])} {when}">'
                     f'{html_escape(e["text"])}</span>')
    return _ascii("<br>".join(parts))


def _wind_label(row):
    """The source of a row's wind (plan section 99): the RRFS label, 'GFS' for a model hour, None without wind."""
    if row[20] is None:
        return None
    return (row[23] if len(row) >= 25 else None) or "GFS"


def _wind_handovers(rows):
    """Indices of the rows whose wind source differs from the previous row with wind."""
    out, prev = set(), None
    for i, r in enumerate(rows):
        lab = _wind_label(r)
        if lab is None:
            continue
        if prev is not None and lab != prev:
            out.add(i)
        prev = lab
    return out


def _wind_source_line(rows, tz_name=None, now=None):
    """'Wind: RRFS 15Z to Tue 11/18 9 AM · RRFS 12Z to Fri 11/21 12 AM · then GFS' (the sources in row order, each to
    its last row), from the current hour on when the rows' zone is known (the past rows' older sources are noise: test-site
    check, section 99)."""
    cut = None
    if tz_name:
        try:
            cut = (now or datetime.now(pytz.timezone(tz_name))).replace(minute=0, second=0, microsecond=0, tzinfo=None)
        except Exception:                                      # an unknown zone: every row
            cut = None
    segs = []
    for r in rows:
        if cut is not None:
            t = _row_datetime(r)
            if t is not None and t < cut:
                continue
        lab = _wind_label(r)
        if lab is None:
            continue
        if segs and segs[-1][0] == lab:
            segs[-1][1] = r
        else:
            segs.append([lab, r])
    if not segs:
        return _wind_source_line(rows) if cut is not None else ""   # a table wholly in the past: all its rows
    parts = [f"{lab} to {_short_date(r[0])} {r[1]}" for lab, r in segs[:-1]]
    parts.append(("then " if parts else "") + segs[-1][0])
    return "Wind: " + " · ".join(parts)


def build_html_table(cycle_str: str, location_str: str, model_run_str: str | None,
                     rows: list[list], tz_label: str, unit: str, *, compact: bool = False,
                     groups: list[int] | None = None, sky: list | None = None) -> str:
    """The forecast table. compact (the forecast window, plan section 25): no Cycle/Location/Time Zone
    rows (the window shows them in one line above the table), no inline padding (the page CSS sets it),
    short dates ('Fri 9/26', the full date in the cell's title), 'Dir (deg)' headers, directions with compass
    letters and an arrow, and the significant wave height first after Time (owner, plan section 35).
    groups: the swell groups (0-5) to show, each keeping its own colour and "Swell n" label (plan section 26:
    only the components the forecast contains); None = all six.
    sky (compact only; sky.annotate_rows, one entry per row; plan section 35): a Sun/Moon column, the last (first
    light, sunrise, sunset, last light, moonrise, moonset in each row's slot; the moon's phase on the first row of
    each night), and rows classed by the real sky (sky-day between first light and last light / sky-night, day-first,
    now-row). The window's rows carry no inline weight or border: the page CSS makes daylight rows bold with solid
    borders and night rows dashed; without sky data the classes come from the fixed 6 AM - 7 PM clock rule. The
    classic table keeps that rule inline, as always."""
    sky = sky if compact and sky and len(sky) == len(rows) else None
    # RRFS (plan section 99): rows of 25 cells carry gust (22) and the source (23); a table with any RRFS hour shows
    # Spd | Gust | Dir, a source line above it and a top border on each row where the wind's source changes
    rrfs = any(len(r) >= 25 and str(r[23] or "").startswith("RRFS") for r in rows)   # a "GFS 06Z" label alone: no Gust
    group_colors = [
        {"header": "#C00000", "subheader": "#F8B4B4", "data": "#F9DCDC"},
        {"header": "#ED7D31", "subheader": "#FBE5D6", "data": "#FDE7D4"},
        {"header": "#FFC000", "subheader": "#FFF2CC", "data": "#FFF9E5"},
        {"header": "#00B050", "subheader": "#D5E8D4", "data": "#EAF3E8"},
        {"header": "#00B0F0", "subheader": "#D9EAF6", "data": "#ECF5FB"},
        {"header": "#92D050", "subheader": "#E2F0D9", "data": "#F2F8EE"},
    ]
    combined_colors = {"header": "#7030A0", "subheader": "#D9D2E9", "data": "#EDE9F4"}
    # Material blue-gray for the Wind group: neutral "atmosphere" tones, clearly
    # distinct from the six saturated swell hues and the purple Combined.
    wind_colors = {"header": "#546E7A", "subheader": "#CFD8DC", "data": "#ECEFF1"}

    pad = '' if compact else ' padding:4px 8px;'
    html = ('<table class="table table-bordered table-sm forecast-compact">\n' if compact
            else '<table class="table table-bordered table-sm">\n')
    if rrfs and not compact:                                   # the window shows it on its meta line (wind_source)
        html += ('<caption class="wind-source" style="caption-side:top; text-align:left; font-size:0.85em; '
                 f'padding:2px 0;">{html_escape(_wind_source_line(rows, tz_label)).replace(chr(183), "&middot;")}</caption>\n')
    # Everything that should stay locked while the body scrolls lives in <thead>
    # (position: sticky): the Cycle/Location/TZ info rows first (not in the compact
    # table), then the two column-header rows.
    gs = list(range(len(group_colors))) if groups is None else [g for g in groups if 0 <= g < len(group_colors)]
    n_cols = 2 + len(gs) * 3 + 1 + 2 + (1 if rrfs else 0)  # + Combined + Wind (Spd, [Gust,] Dir)
    html += '<thead>\n'
    if not compact:
        html += f'<tr><td colspan="{n_cols}" class="forecast-info">{cycle_str}</td></tr>\n'
        html += f'<tr><td colspan="{n_cols}" class="forecast-info">{location_str}</td></tr>\n'
        html += f'<tr><td colspan="{n_cols}" class="forecast-info">Time Zone: {point_forecast.zone_label(tz_label)}</td></tr>\n'
    html += '<tr>'
    if compact:
        html += '<th rowspan="2" scope="col" class="col-date">Date</th><th rowspan="2" scope="col" class="col-time">Time</th>'
    else:
        html += '<th rowspan="2" scope="col">Date</th><th rowspan="2" scope="col">Time</th>'
    # The significant wave height of the combined seas: the bulletins' Hst, SWAN's Hsig, the points' HTSGW. In the
    # window's table it comes first after Time (owner, plan section 35); the classic table keeps it after the swells.
    comb = ('<abbr title="Significant wave height of the combined seas" aria-label="Significant wave height">'
            'Sig. Wave<br>Height</abbr>' if compact else 'Significant Wave Height')
    comb_th = f'<th scope="colgroup" style="background-color:{combined_colors["header"]}; color:white; text-align:center;">{comb}</th>'
    if compact:
        html += comb_th
    for g in gs:
        col = group_colors[g]
        html += f'<th colspan="3" scope="colgroup" style="background-color:{col["header"]}; color:white; text-align:center;">Swell {g + 1}</th>'
    if not compact:
        html += comb_th
    last = ' class="col-last"' if compact and not sky else ''  # the window table's right-edge cells draw that edge
    html += f'<th colspan="{3 if rrfs else 2}" scope="colgroup"{last} style="background-color:{wind_colors["header"]}; color:white; text-align:center;">Wind</th>'
    if sky:                                                    # the last column (owner, plan section 35)
        html += '<th rowspan="2" scope="col" class="col-sun col-last" title="Sun and moon">Sun/Moon</th>'
    html += '</tr>\n'

    # subheaders
    hs_unit_label = '(ft)' if unit == 'US' else '(m)'
    wind_spd_label = '(mph)' if unit == 'US' else '(km/h)'
    dir_label = '(&deg;)' if compact else '(d)'
    comb_sub = f'<th scope="col" style="background-color:{combined_colors["subheader"]}; text-align:center;">Hs<br>{hs_unit_label}</th>'
    html += '<tr>'
    if compact:
        html += comb_sub
    for g in gs:
        col = group_colors[g]
        html += f'<th scope="col" style="background-color:{col["subheader"]}; text-align:center;">Hs<br>{hs_unit_label}</th>'
        html += f'<th scope="col" style="background-color:{col["subheader"]}; text-align:center;">Tp<br>(s)</th>'
        html += f'<th scope="col" style="background-color:{col["subheader"]}; text-align:center;">Dir<br>{dir_label}</th>'
    if not compact:
        html += comb_sub
    html += f'<th scope="col" style="background-color:{wind_colors["subheader"]}; text-align:center;">Spd<br>{wind_spd_label}</th>'
    if rrfs:
        html += f'<th scope="col" style="background-color:{wind_colors["subheader"]}; text-align:center;">Gust<br>{wind_spd_label}</th>'
    html += f'<th scope="col"{last} style="background-color:{wind_colors["subheader"]}; text-align:center;">Dir</th>'
    html += '</tr>\n'
    html += '</thead>\n'

    # rows
    html += '<tbody>\n'
    handovers = _wind_handovers(rows) if rrfs else set()
    for ri, row in enumerate(rows):
        info = sky[ri] if sky else None
        border_style = ""
        fw = "normal"
        plain = compact                                        # the window's cells: no inline weight or border
        if compact:
            # the row's classes carry the look (plan section 35): the real sky when it is known, else the clock rule
            state = (info.get("state") if info else None) or _clock_state(row[1])
            classes = ([f"sky-{state}"] if state else []) + (["day-first"] if info and info.get("day_first") else []) + \
                (["now-row"] if info and info.get("now") else [])
            t = _row_datetime(row) if info and info.get("state") else None
            stamp = f' data-t="{t:%Y-%m-%dT%H:%M}"' if t else ""
            cls = f' class="{" ".join(classes)}"' if classes else ""
            html += (f'<tr{cls}{stamp}><td class="col-date" title="{html_escape(str(row[0]))}">'
                     f'{html_escape(str(_short_date(row[0])))}</td><td class="col-time">{row[1]}</td>')
        else:
            # the classic table: the fixed clock rule inline (6 AM - 7 PM bold with solid borders, 8 PM - 5 AM dashed)
            cs = _clock_state(row[1])
            if cs == "day":
                border_style = "border:1px solid #000;"
                fw = "bold"
            elif cs == "night":
                border_style = "border:1px dashed #999;"
                fw = "normal"
            html += f'<tr><td style="font-weight:bold; {border_style}{pad}">{row[0]}</td>'
            html += f'<td style="font-weight:{fw}; {border_style}{pad}">{row[1]}</td>'

        # Combined (the significant wave height): first after Time in the window's table, after the swells in the classic
        val = row[-1]
        display_comb = None if val is None else (val if unit == 'US' else (val / 3.28084))
        comb_str = "" if display_comb is None else f"{display_comb:.2f}"
        comb_style = (f'background-color:{combined_colors["data"]}; text-align:right;' if plain else
                      f'background-color:{combined_colors["data"]}; text-align:right; font-weight:{fw}; {border_style}{pad}')
        comb_td = f'<td style="{comb_style}">{comb_str}</td>'
        if compact:
            html += comb_td

        for g in gs:
            col = group_colors[g]
            idx = 2 + 3 * g
            # Hs
            val = row[idx]
            display_val = None if val is None else (val if unit == 'US' else (val / 3.28084))
            hs_str = "" if display_val is None else f"{display_val:.2f}"
            cell_style = (f'background-color:{col["data"]}; text-align:right;' if plain else
                          f'background-color:{col["data"]}; text-align:right; font-weight:{fw}; {border_style}{pad}')
            html += f'<td style="{cell_style}">{hs_str}</td>'
            idx += 1
            # Tp
            val = row[idx]
            tp_str = "" if val is None else f"{val:.1f}"
            html += f'<td style="{cell_style}">{tp_str}</td>'
            idx += 1
            # Dir
            val = row[idx]
            dir_str = "" if val is None else (_dir_cell(val) if compact else f"{val}")
            html += f'<td style="{cell_style}">{dir_str}</td>'
            idx += 1

        if not compact:
            html += comb_td

        # Wind. Storage order differs from display order ON PURPOSE: wind lives
        # at row[20]/row[21] so combined stayed row[-1] and its three
        # pre-existing consumers (rounding pass, the cell above, graph packing)
        # were untouched. Speed is stored raw m/s (cache keys carry no unit)
        # and converted here, like heights' /3.28084 above.
        wind_style = (f'background-color:{wind_colors["data"]}; text-align:right;' if plain else
                      f'background-color:{wind_colors["data"]}; text-align:right; font-weight:{fw}; {border_style}{pad}')
        if rrfs and ri in handovers:
            wind_style += f' border-top:2px solid {wind_colors["header"]};'

        def _wspd(v):
            if v is None:
                return ""
            return f"{int(round(v * 2.23694))}" if unit == 'US' else f"{int(round(v * 3.6))}"

        wspd = row[20]
        spd_str = _wspd(wspd)
        html += f'<td style="{wind_style}">{spd_str}</td>'
        if rrfs:
            html += f'<td style="{wind_style}">{_wspd(row[22] if len(row) >= 25 else None)}</td>'
        wdir = row[21]
        dir_str = "" if wdir is None else (_dir_cell(wdir) if compact else f"{wdir}&deg; {_compass16(wdir)}")
        html += f'<td{last} style="{wind_style} white-space:nowrap;">{dir_str}</td>'
        if sky:                                                # Sun/Moon: the last column
            html += f'<td class="col-sun col-last">{_sun_cell(info or {})}</td>'
        html += '</tr>\n'

    html += '</tbody>\n'
    html += '</table>'
    return html

def _circular_mean(dirs, weights):
    """The weighted mean of compass directions (degrees), or None."""
    x = y = 0.0
    for d, w in zip(dirs, weights):
        if d is None or not w:
            continue
        x += w * math.cos(math.radians(d))
        y += w * math.sin(math.radians(d))
    if abs(x) < 1e-12 and abs(y) < 1e-12:
        return None
    return int(round(math.degrees(math.atan2(y, x)))) % 360


def _short_clock(t) -> str:
    """'6:24 AM' from a datetime."""
    return t.strftime("%I:%M %p").lstrip("0")


def _trend(vals, times):
    """(kind, text) of a day's significant heights: 'rising' / 'falling' (the last third's mean 10 % above / below the
    first third's), 'peak' (a maximum inside the window 10 % above both ends; text names its hour) or 'steady'."""
    n = len(vals)
    if n < 2 or max(vals) <= 0:
        return "steady", "steady"
    k = max(1, n // 3)
    first, last = sum(vals[:k]) / k, sum(vals[-k:]) / k
    am = max(range(n), key=lambda i: vals[i])
    if 0 < am < n - 1 and vals[am] >= 1.10 * max(first, last):
        return "peak", "peak " + times[am].strftime("%I %p").lstrip("0")
    if last >= 1.10 * first:
        return "rising", "rising"
    if last <= 0.90 * first:
        return "falling", "falling"
    return "steady", "steady"


TREND_GLYPH = {"rising": "↗\ufe0e", "falling": "↘\ufe0e", "peak": "▲\ufe0e", "steady": "→\ufe0e"}   # U+FE0E: text, not emoji (G24 B-4)
SYSTEM_TP_FRAC, SYSTEM_TP_MIN, SYSTEM_DIR = 0.20, 1.5, 40.0


def _swell_systems(win, to_h):
    """The swell systems of a set of rows, most powerful first. The columns cannot be summarised one by one:
    rank_rows re-orders each HOUR's systems by power, so 'Swell 1' is a 6 s wind swell one hour and a 12 s groundswell
    the next. Every (height, period, direction) of every row is a sample; the most powerful sample not yet taken
    starts a system that takes every sample within 20 % (at least 1.5 s) of its period and 40 deg of its direction.
    Power = height^2 x period, summed."""
    samples = []
    for _, r in win:
        for g in range(6):
            hs, tp, dr = r[2 + 3 * g], r[3 + 3 * g], r[4 + 3 * g]
            if hs is not None and tp is not None and hs > 0 and tp > 0:
                samples.append((hs * hs * tp, hs, tp, dr))
    samples.sort(key=lambda s: -s[0])
    taken = [False] * len(samples)
    out = []
    for i, (p0, _, tp0, d0) in enumerate(samples):
        if taken[i]:
            continue
        members = []
        for j in range(i, len(samples)):
            if taken[j]:
                continue
            _, _, tp, dr = samples[j]
            near_dir = d0 is None or dr is None or abs((dr - d0 + 180) % 360 - 180) <= SYSTEM_DIR
            if abs(tp - tp0) <= max(SYSTEM_TP_MIN, SYSTEM_TP_FRAC * tp0) and near_dir:
                taken[j] = True
                members.append(samples[j])
        out.append({
            "power": sum(m[0] for m in members),
            "hs_max": to_h(max(m[1] for m in members)),
            "tp_min": min(m[2] for m in members), "tp_max": max(m[2] for m in members),
            "dir": _circular_mean([m[3] for m in members], [m[0] for m in members]),
        })
    out.sort(key=lambda s: -s["power"])
    return out


def summary_days(rows, ann, days, unit):
    """One entry per forecast day over its daylight samples - the rows whose OWN time lies between first light and
    last light (`lit`; a row only partly in daylight looks like daylight in the table, but its value is taken outside it;
    plan section 35): significant height range + trend, the two most powerful swell SYSTEMS of the day (_swell_systems:
    every hour's samples grouped by period and direction, summed Hs^2 x Tp), wind range + mean direction, sunrise /
    sunset and the moon (tonight's: the first badge from the date's noon to the next noon, the one the detailed table
    shows; else day_summary's, at tonight's last light). The forecast's first and last dates say when the forecast cuts
    them: "from 8:00 AM" when the first row comes more than an hour after sunrise (else first light; a midnight-sun date:
    midnight), "until 2:00 PM" when the last row comes more than an hour before sunset (else last light; a midnight-sun
    date: midnight); the dates between are whole. A first or last day with no daylight samples is left out; a polar
    night keeps its row with a note."""
    to_h = (lambda ft: ft) if unit == "US" else (lambda ft: ft / 3.28084)
    to_w = (lambda ms: ms * 2.23694) if unit == "US" else (lambda ms: ms * 3.6)
    order, by_date = [], {}
    for r, a in zip(rows, ann):
        t = _row_datetime(r)
        if t is None:
            continue
        if t.date() not in by_date:
            order.append(t.date())
            by_date[t.date()] = []
        by_date[t.date()].append((t, r, a))
    badges = [(t, a["moon"]) for d in order for t, r, a in by_date[d] if a and a.get("moon")]
    out = []
    for di, d in enumerate(order):
        info = (days or {}).get(d) or {}
        win = [(t, r) for t, r, a in by_date[d] if a and (a["lit"] if "lit" in a else a.get("state") == "day")]
        noon = datetime.combine(d, datetime.min.time()) + timedelta(hours=12)
        tonight = next((m for t, m in badges if noon <= t < noon + timedelta(hours=24)), None)
        day = {"date": d, "label": _short_date(by_date[d][0][1][0]), "long": by_date[d][0][1][0], "info": info,
               "note": None, "hs": None, "swells": [], "wind": None, "moon": tonight or info.get("moon")}
        if not win:
            if info.get("sky") == "polar night":
                day["note"] = "Polar night"
                out.append(day)
            continue                                   # a partial first or last day without daylight in the forecast
        notes = []
        midnight = datetime.combine(d, datetime.min.time())
        polar_day = info.get("sky") == "midnight sun"
        start_ref = info.get("sunrise") or info.get("dawn") or (midnight if polar_day else None)
        end_ref = info.get("sunset") or info.get("dusk") or (midnight + timedelta(days=1) if polar_day else None)
        if di == 0 and start_ref and by_date[d][0][0] > start_ref + timedelta(hours=1):
            notes.append("from " + _short_clock(win[0][0]))         # the forecast starts after this day's sunrise
        if di == len(order) - 1 and end_ref and by_date[d][-1][0] < end_ref - timedelta(hours=1):
            notes.append("until " + _short_clock(win[-1][0]))       # the forecast ends before this day's sunset
        day["note"] = " ".join(notes) or None
        hv = [(t, to_h(r[-1])) for t, r in win if r[-1] is not None]
        if hv:
            vals = [v for _, v in hv]
            kind, text = _trend(vals, [t for t, _ in hv])
            day["hs"] = {"min": min(vals), "max": max(vals), "trend": kind, "text": text}
        day["swells"] = _swell_systems(win, to_h)[:2]
        ws = [r for _, r in win if len(r) > 21 and r[20] is not None]
        if ws:
            sp = [to_w(r[20]) for r in ws]
            day["wind"] = {"min": int(round(min(sp))), "max": int(round(max(sp))),
                           "dir": _circular_mean([r[21] for r in ws], [1.0] * len(ws))}
            gu = [to_w(r[22]) for r in ws if len(r) >= 25 and r[22] is not None]     # RRFS hours (plan section 99)
            if gu and len(gu) == len(ws):                  # only a day with a gust at every wind hour (G66 P3-2: a
                day["wind"]["gust"] = int(round(max(gu)))  # handover day's GFS hours have none)
        out.append(day)
    return out


def build_summary_html(rows, ann, days, unit, tz_label=None) -> str:
    """The window's Summary view (plan section 35): one row per day, daylight hours only."""
    h_unit = "ft" if unit == "US" else "m"
    w_unit = "mph" if unit == "US" else "km/h"
    html = ('<table class="table table-bordered table-sm forecast-summary">\n<thead><tr>'
            '<th scope="col" class="col-date">Day</th>'
            '<th scope="col" title="Significant wave height, first light to last light">Sig. Wave Height</th>'
            '<th scope="col" title="The most powerful swell of the daylight hours (height squared x period)">'
            'Dominant Swell</th><th scope="col">Second Swell</th><th scope="col">Wind</th>'
            '<th scope="col">Sunrise</th><th scope="col">Sunset</th><th scope="col">Moon</th>'
            '</tr></thead>\n<tbody>\n')

    def num(v):
        return f"{v:.1f}"

    def swell(s):
        if not s:
            return ""
        tp = (f"{s['tp_min']:.0f}" if round(s["tp_min"]) == round(s["tp_max"])
              else f"{s['tp_min']:.0f}&ndash;{s['tp_max']:.0f}")
        dirs = _dir_cell(s["dir"]) if s["dir"] is not None else ""
        return (f'<span class="sum-hs">{num(s["hs_max"])} {h_unit}</span> &middot; {tp} s &middot; '
                f'<span class="sum-dir">{dirs}</span>')

    for day in summary_days(rows, ann, days, unit):
        info = day["info"]
        cls = "sum-day" + (" sum-note" if day["note"] else "")
        note = f'<br><span class="sum-sub">{html_escape(day["note"])}</span>' if day["note"] else ""
        html += (f'<tr class="{cls}" data-date="{day["date"]:%Y-%m-%d}"><td class="col-date" '
                 f'title="{html_escape(str(day["long"]))}">{html_escape(str(day["label"]))}{note}</td>')
        hs = day["hs"]
        if hs:
            rng = num(hs["min"]) if num(hs["min"]) == num(hs["max"]) else f'{num(hs["min"])}&ndash;{num(hs["max"])}'
            html += (f'<td><span class="sum-range">{rng} {h_unit}</span> '
                     f'<span class="trend trend-{hs["trend"]}">{TREND_GLYPH[hs["trend"]]} {html_escape(hs["text"])}</span></td>')
        else:
            html += "<td></td>"
        sw = day["swells"]
        html += f'<td>{swell(sw[0] if sw else None)}</td><td>{swell(sw[1] if len(sw) > 1 else None)}</td>'
        w = day["wind"]
        if w:
            spd = f"{w['min']}" if w["min"] == w["max"] else f"{w['min']}&ndash;{w['max']}"
            gust = f' &middot; gusts {w["gust"]}' if w.get("gust") is not None else ""
            html += f'<td>{spd} {w_unit}{gust} &middot; {_dir_cell(w["dir"]) if w["dir"] is not None else ""}</td>'
        else:
            html += "<td></td>"
        for k in ("sunrise", "sunset"):
            t = info.get(k)
            html += f'<td class="sum-sun">{sky.EVENT_GLYPH[k]} {_short_clock(t)}</td>' if t else '<td class="sum-sun">&mdash;</td>'
        m = day.get("moon")
        html += (f'<td class="sum-moon"><span class="moon-phase" title="{html_escape(m["name"])}, {m["pct"]}% illuminated">'
                 f'{m["glyph"]} {m["pct"]}%</span></td>' if m else "<td></td>")
        html += "</tr>\n"
    html += "</tbody>\n</table>"
    return _ascii(html)


# ------------------------------ Weather at land points (plan section 91) ------------------------------------

WEATHER_COLORS = {"temp": ("#B23A48", "#F4D6DA", "#FBEDEF"), "air": ("#6A5ACD", "#E2DEF7", "#F2F0FC"),
                  "prec": ("#1565C0", "#D3E3F7", "#EAF2FB"), "wind": ("#546E7A", "#CFD8DC", "#ECEFF1")}


def _wx_temp(c, unit):
    if c is None:
        return ""
    return f"{round(c * 9 / 5 + 32)}" if unit == "US" else f"{round(c)}"


def _wx_precip(mm, unit):
    if mm is None:
        return ""
    if unit == "US":
        v = mm / 25.4
        return "0" if v < 0.005 else f"{v:.2f}"
    return "0" if mm < 0.05 else f"{mm:.1f}"


def _wx_wind(ms, unit):
    if ms is None:
        return ""
    return f"{int(round(ms * 2.23694))}" if unit == "US" else f"{int(round(ms * 3.6))}"


def _wx_pct(v):
    return "" if v is None else f"{int(round(v))}"


def _weather_local(rows, zone):
    """The weather rows with their local labels: [(row, date text, time text, naive local datetime)]."""
    out = []
    for r in rows:
        local = UTC.localize(r["t"]).astimezone(zone)
        out.append((r, f"{local:%A, %B} {local.day}, {local.year}", local.strftime("%I:%M %p").lstrip("0"),
                    local.replace(tzinfo=None)))
    return out


def build_weather_table(lrows, sky_rows, unit, show_gust=True) -> str:
    """The weather table of a land point (plan section 91), in the window's compact look: rows classed by the real
    sky (the swell tables' CSS), the Sun/Moon column last."""
    t_u, p_u, w_u = ("&deg;F", "in", "mph") if unit == "US" else ("&deg;C", "mm", "km/h")
    sky_rows = sky_rows if sky_rows and len(sky_rows) == len(lrows) else None
    C = WEATHER_COLORS
    groups = [("Temperature", "temp", [f"Temp<br>({t_u})", f"Dew pt<br>({t_u})"]),
              ("Air", "air", ["Humidity<br>(%)", "Cloud<br>(%)"]),
              ("Precipitation", "prec", [f"Step<br>({p_u})", f"24 h<br>({p_u})", "Type"]),
              ("Wind", "wind", [f"Speed<br>({w_u})"] + ([f"Gust<br>({w_u})"] if show_gust else []) + ["Dir"])]
    html = '<table class="table table-bordered table-sm forecast-compact wx-table">\n<thead>\n<tr>'
    html += ('<th rowspan="2" scope="col" class="col-date">Date</th>'
             '<th rowspan="2" scope="col" class="col-time">Time</th>')
    for title, key, subs in groups:
        html += (f'<th colspan="{len(subs)}" scope="colgroup" style="background-color:{C[key][0]}; color:#fff; '
                 f'text-align:center;">{title}</th>')
    if sky_rows:
        html += '<th rowspan="2" scope="col" class="col-sun col-last" title="Sun and moon">Sun/Moon</th>'
    html += '</tr>\n<tr>'
    for title, key, subs in groups:
        for sub in subs:
            html += f'<th scope="col" style="background-color:{C[key][1]}; text-align:center;">{sub}</th>'
    html += '</tr>\n</thead>\n<tbody>\n'
    last = '' if sky_rows else ' class="col-last"'

    def td(v, key):
        return f'<td style="background-color:{C[key][2]}; text-align:right;">{v}</td>'

    for i, (r, dstr, tstr, local) in enumerate(lrows):
        info = sky_rows[i] if sky_rows else None
        state = (info.get("state") if info else None) or _clock_state(tstr)
        classes = ([f"sky-{state}"] if state else []) + (["day-first"] if info and info.get("day_first") else []) + \
            (["now-row"] if info and info.get("now") else [])
        cls = f' class="{" ".join(classes)}"' if classes else ""
        html += (f'<tr{cls} data-t="{local:%Y-%m-%dT%H:%M}"><td class="col-date" title="{html_escape(dstr)}">'
                 f'{html_escape(_short_date(dstr))}</td><td class="col-time">{tstr}</td>')
        html += td(_wx_temp(r["temp"], unit), "temp") + td(_wx_temp(r["dew"], unit), "temp")
        html += td(_wx_pct(r["rh"]), "air") + td(_wx_pct(r["cloud"]), "air")
        step_title = f' title="{r["step"]} h"' if r.get("step") else ""
        html += (f'<td{step_title} style="background-color:{C["prec"][2]}; text-align:right;">'
                 f'{_wx_precip(r["p"], unit)}</td>')
        html += td(_wx_precip(r["p24"], unit), "prec")
        typ = r.get("type") or ""
        tcls = "wx-type" + (" wx-" + typ.lower() if typ else "")
        html += f'<td class="{tcls}" style="background-color:{C["prec"][2]};">{typ}</td>'
        html += td(_wx_wind(r["wind"], unit), "wind")
        if show_gust:
            html += td(_wx_wind(r["gust"], unit), "wind")
        d = r.get("dir")
        dir_str = "" if d is None else _dir_cell(int(round(d)) % 360)
        html += (f'<td{last} style="background-color:{C["wind"][2]}; text-align:left; white-space:nowrap;">'
                 f'{dir_str}</td>')
        if sky_rows:
            html += f'<td class="col-sun col-last">{_sun_cell(info or {})}</td>'
        html += '</tr>\n'
    html += '</tbody>\n</table>'
    return _ascii(html)


def weather_days(lrows, sky_rows, days):
    """One entry per local date of the weather rows: high / low, the date's precipitation (the steps ending on that
    date), its type with the most precipitation, peak wind and gust, mean cloud, sun and moon (sky.day_summary)."""
    order, by = [], {}
    for i, (r, dstr, tstr, local) in enumerate(lrows):
        d = local.date()
        if d not in by:
            order.append(d)
            by[d] = []
        by[d].append((r, dstr, local, (sky_rows[i] if sky_rows and i < len(sky_rows) else None)))
    out = []
    for di, d in enumerate(order):
        items = by[d]
        rs = [x[0] for x in items]
        temps = [r["temp"] for r in rs if r["temp"] is not None]
        ps = [r["p"] for r in rs if r["p"] is not None]
        kinds = {}
        for r in rs:
            if r.get("type") and r["p"]:
                kinds[r["type"]] = kinds.get(r["type"], 0) + r["p"]
        winds = [r["wind"] for r in rs if r["wind"] is not None]
        gusts = [r["gust"] for r in rs if r.get("gust") is not None]
        clouds = [r["cloud"] for r in rs if r["cloud"] is not None]
        info = (days or {}).get(d) or {}
        notes = []
        if di == 0 and items[0][2].hour > 1:
            notes.append("from " + _short_clock(items[0][2]))
        if di == len(order) - 1 and items[-1][2].hour < 22:
            notes.append("until " + _short_clock(items[-1][2]))
        out.append({"date": d, "label": _short_date(items[0][1]), "long": items[0][1], "note": " ".join(notes) or None,
                    "hi": max(temps) if temps else None, "lo": min(temps) if temps else None,
                    "p": sum(ps) if ps else None, "type": max(kinds, key=kinds.get) if kinds else "",
                    "wind": max(winds) if winds else None, "gust": max(gusts) if gusts else None,
                    "cloud": sum(clouds) / len(clouds) if clouds else None, "info": info,
                    "moon": info.get("moon")})
    return out


def build_weather_summary(lrows, sky_rows, days, unit) -> str:
    """The Summary view of a land point's weather: one row per date."""
    t_u, p_u, w_u = ("&deg;F", "in", "mph") if unit == "US" else ("&deg;C", "mm", "km/h")
    html = ('<table class="table table-bordered table-sm forecast-summary wx-summary">\n<thead><tr>'
            '<th scope="col" class="col-date">Day</th><th scope="col">High / Low</th>'
            '<th scope="col" title="The steps ending that day">Precipitation</th>'
            '<th scope="col" title="Peak wind and peak gust">Wind</th>'
            '<th scope="col" title="Mean cloud cover">Cloud</th>'
            '<th scope="col">Sunrise</th><th scope="col">Sunset</th><th scope="col">Moon</th></tr></thead>\n<tbody>\n')
    for day in weather_days(lrows, sky_rows, days):
        note = f'<br><span class="sum-sub">{html_escape(day["note"])}</span>' if day["note"] else ""
        cls = "sum-day" + (" sum-note" if day["note"] else "")
        html += (f'<tr class="{cls}" data-date="{day["date"]:%Y-%m-%d}"><td class="col-date" '
                 f'title="{html_escape(str(day["long"]))}">{html_escape(str(day["label"]))}{note}</td>')
        hl = ("" if day["hi"] is None else
              f'<span class="wx-hi">{_wx_temp(day["hi"], unit)}</span> / {_wx_temp(day["lo"], unit)} {t_u}')
        html += f"<td>{hl}</td>"
        if day["p"] is None:
            html += "<td></td>"
        else:
            typ = f' &middot; {day["type"]}' if day["type"] else ""
            html += f'<td>{_wx_precip(day["p"], unit)} {p_u}{typ}</td>'
        if day["wind"] is None:
            html += "<td></td>"
        else:
            g = f' &middot; gusts {_wx_wind(day["gust"], unit)}' if day["gust"] is not None else ""
            html += f'<td>{_wx_wind(day["wind"], unit)} {w_u}{g}</td>'
        html += f'<td>{"" if day["cloud"] is None else _wx_pct(day["cloud"]) + "%"}</td>'
        info = day["info"]
        for k in ("sunrise", "sunset"):
            t = info.get(k)
            html += (f'<td class="sum-sun">{sky.EVENT_GLYPH[k]} {_short_clock(t)}</td>' if t
                     else '<td class="sum-sun">&mdash;</td>')
        m = day.get("moon")
        html += (f'<td class="sum-moon"><span class="moon-phase" title="{html_escape(m["name"])}, {m["pct"]}% '
                 f'illuminated">{m["glyph"]} {m["pct"]}%</span></td>' if m else "<td></td>")
        html += "</tr>\n"
    html += "</tbody>\n</table>"
    return _ascii(html)


def _weather_zone(tz, lat, lon):
    """(zone name, pytz zone) for a land point: a valid ?tz first, else the point's own rule (_point_tz)."""
    name = None
    if tz:
        try:
            name = pytz.timezone(tz).zone
        except Exception:
            name = None
    name = name or _point_tz(lat, lon)
    try:
        return name, pytz.timezone(name)
    except Exception:
        return "UTC", UTC


def _weather_graph(lrows, unit, lat, lon, tz_name, show_gust):
    """The weather graphs' data (plan section 91): one slot an HOUR from the first row to the last (empty between a
    model's coarser steps, as a sea point's), so a day is as wide on day 10 as on day 1."""
    t0, t1 = lrows[0][0]["t"], lrows[-1][0]["t"]
    at = {x[0]["t"]: x[0] for x in lrows}
    zone = pytz.timezone(tz_name)
    us = unit == "US"
    labels, times = [], []
    temp, dew, prec, p24, wind, gust, wdir = [], [], [], [], [], [], []
    t = t0
    while t <= t1:
        local = UTC.localize(t).astimezone(zone)
        labels.append(f"{local:%A, %B} {local.day}, {local.year} {local.strftime('%I:%M %p').lstrip('0')}")
        times.append(local.replace(tzinfo=None))
        r = at.get(t)
        temp.append(None if not r or r["temp"] is None else round(r["temp"] * 9 / 5 + 32 if us else r["temp"], 1))
        dew.append(None if not r or r["dew"] is None else round(r["dew"] * 9 / 5 + 32 if us else r["dew"], 1))
        prec.append(None if not r or r["p"] is None else round(r["p"] / 25.4 if us else r["p"], 3 if us else 2))
        p24.append(None if not r or r["p24"] is None else round(r["p24"] / 25.4 if us else r["p24"], 3 if us else 2))
        wind.append(None if not r or r["wind"] is None else round(r["wind"] * (2.23694 if us else 3.6), 1))
        gust.append(None if not r or not show_gust or r.get("gust") is None
                    else round(r["gust"] * (2.23694 if us else 3.6), 1))
        wdir.append(None if not r or r["dir"] is None else int(round(r["dir"])) % 360)
        t += timedelta(hours=1)
    gd = {"kind": "weather", "labels": labels, "temp": temp, "dew": dew, "precip": prec, "p24": p24,
          "wind": wind, "gust": gust if show_gust else None, "dir": wdir,
          "units": {"temp": "°F" if us else "°C", "precip": "in" if us else "mm",
                    "wind": "mph" if us else "km/h"},
          "tz": tz_name, "sky": None}
    try:
        gsky = sky.annotate_rows(times, lat, lon, tz_name)
        if gsky:
            gd["sky"] = [a["state"] for a in gsky]
    except Exception:
        pass
    return gd


def _weather_payload(out, station, tz, unit, model, om=None):
    """The answer for a forecast point on land (plan section 91): the weather table of `model` (GFS, ECMWF, ICON,
    AIFS from Open-Meteo; NWS at US points), its Summary, graphs and the model bar's choices. Failing to read the
    weather is a passing error (Retry), never final.

    Open-Meteo's models (section 91c): its free limit is per IP and the server's address is shared on Render, so the
    visitor's browser asks it. Without `om` the answer carries no rows but `om_url` (the request to make) and `om_key`
    (the models' runs: the browser keeps an answer while it stays); the browser then POSTs Open-Meteo's answer text as
    `om` (/api/forecast/weather), checked here before anything is built from it. Never cached: it is the visitor's."""
    lat, lon = point_forecast.parse_point_id(station)
    tz_name, zone = _weather_zone(tz, lat, lon)
    rrfs_here = _rrfs_weather_here(lat, lon)
    offered = [m for m in WEATHER_MODELS if (m != "NWS" or weather_sources.nws_box(lat, lon))
               and (m != "RRFS" or rrfs_here)]
    if model not in offered:
        model = "GFS"
    out.update({"kind": "weather", "model": model, "weather_models": offered, "lat": lat, "lon": lon,
                "point": {"id": station, "lat": lat, "lon": lon, "land": True}, "tz_label": tz_name,
                "swan_available": False, "nwps_available": False, "gfsb_available": False, "error": None})
    for k in ("split", "split_note", "final", "reason"):
        out.pop(k, None)
    doc = None
    if model not in ("NWS", "RRFS"):                           # RRFS: our own bucket, the server reads it (section 99)
        if om is None:                                         # the browser asks Open-Meteo, then POSTs it back
            out["om_url"] = weather_sources.om_url(lat, lon)
            out["om_key"] = WEATHER.om_key()
            return out
        try:
            doc = weather_sources.check_open_meteo(weather_sources.parse_open_meteo(om), lat, lon)
        except Exception as exc:                               # not Open-Meteo's answer for this point: nothing built
            WEATHER.refused(str(exc))
            out["error"] = WEATHER_DOWN
            return out
    if _POINT_BUILDS.stuck(_POINT_BUILD_WAIT_S) or not _POINT_BUILDS.acquire(timeout=_POINT_BUILD_WAIT_S):
        out["error"], out["busy"] = WEATHER_BUSY, True
        return out
    try:
        table = _rrfs_weather_table(lat, lon) if model == "RRFS" else WEATHER.table(model, lat, lon, om=doc)
        if table is None and model == "NWS":                  # the NWS has no grid here after all: GFS, from the browser
            out["weather_models"] = [m for m in offered if m != "NWS"]
            out["model"] = "GFS"
            out["om_url"] = weather_sources.om_url(lat, lon)
            out["om_key"] = WEATHER.om_key()
            return out
    except weather_sources.WeatherBusy:
        out["error"], out["busy"] = WEATHER_BUSY, True
        return out
    except weather_sources.WeatherError as exc:
        app.logger.warning("weather %s %s: %s", station, model, exc)
        out["error"] = WEATHER_DOWN
        return out
    finally:
        _POINT_BUILDS.release()
    rows = (table or {}).get("rows") or []
    if not rows:
        out["error"] = WEATHER_DOWN
        return out
    lrows = _weather_local(rows, zone)
    sky_rows = None
    try:
        sky_rows = sky.annotate_rows([x[3] for x in lrows], lat, lon, tz_name)
    except Exception as exc:                                   # never let the sky cost the weather
        app.logger.warning("weather sky %s: %s", station, exc)
    show_gust = any(r.get("gust") is not None for r in rows)
    out["table_html"] = build_weather_table(lrows, sky_rows, unit, show_gust)
    try:
        days = sky.day_summary(lat, lon, tz_name, sorted({x[3].date() for x in lrows}))
        out["summary_html"] = build_weather_summary(lrows, sky_rows, days, unit)
    except Exception as exc:
        app.logger.warning("weather summary %s: %s", station, exc)
    total = sum(r["p"] for r in rows if r["p"] is not None)
    run = table.get("run")
    run_txt = f"{run:%Y-%m-%d %H} UTC" if run else "latest"
    label = weather_sources.LABEL[model]
    cycle = (f"Weather · NWS grid forecast updated {run_txt}" if model == "NWS"
             else f"Weather · NOAA {_rrfs_sources_text(lrows)}" if model == "RRFS"
             else f"Weather · {label} run {run_txt}")
    elev = table.get("elev")
    elev_txt = ""                                               # the ground height the temperatures are for
    if isinstance(elev, (int, float)):
        elev_txt = f" (elevation {round(elev * 3.28084):,} ft)" if unit == "US" else f" (elevation {round(elev):,} m)"
    out["weather"] = {"model": model, "label": label, "run_utc": run.strftime("%Y-%m-%dT%H:%MZ") if run else None,
                      "total": _wx_precip(total, unit), "total_unit": "in" if unit == "US" else "mm",
                      "credit": WEATHER_CREDIT[table["source"]], "elev_m": elev,
                      "first": f"{lrows[0][1]} {lrows[0][2]}", "last": f"{lrows[-1][1]} {lrows[-1][2]}"}
    out["wind_complete"] = True
    # the clicked point's coordinates, as a swell point's Location line shows them (section 31), then the elevation
    out["graph_header"] = {"cycle": cycle, "location": point_forecast.fmt_coord(lat, lon) + elev_txt, "tz": tz_name}
    out["graph_data"] = _weather_graph(lrows, unit, lat, lon, tz_name, show_gust)
    return out


# ------------------------------ Flask routes -----------------------------------

# NDBC / GFS station ids are short and alphanumeric, with hyphens/underscores
# for some grid points (e.g. "NW-HFO60"). Validate before the value is ever
# interpolated into an outbound NOAA URL, to block path-traversal characters.
_STATION_RE = re.compile(r"[A-Za-z0-9_-]{1,32}")


@functools.lru_cache(maxsize=4096)
def _parse_row_time(date_str, time_str):
    try:
        return datetime.strptime(f"{date_str} {time_str}", "%A, %B %d, %Y %I:%M %p")
    except Exception:
        return None


def _row_datetime(row):
    """The local datetime of a parsed row ('Saturday, September 26, 2026', '2:00 PM'), or None. Cached by the two
    strings: a window payload reads each row's time five times (strptime was most of the sky's cost)."""
    try:
        return _parse_row_time(row[0], row[1])
    except Exception:                                          # an unhashable or short row
        return None


def _swell_groups(rows, days=None):
    """The swell groups (0-5) with a height in any row; with days, only rows within that many days of the first
    row (by the rows' own date and time; rows whose time cannot be read count by position, hourly)."""
    if days is not None and rows:
        t0 = _row_datetime(rows[0])
        limit = days * 24
        def inside(i, r):
            t = _row_datetime(r) if t0 is not None else None
            return (t - t0).total_seconds() < limit * 3600 if t is not None else i < limit
        rows = [r for i, r in enumerate(rows) if inside(i, r)]
    return [g for g in range(6) if any(len(r) > 4 + 3 * g and r[2 + 3 * g] is not None for r in rows)]


def _sky_for(rows, lat, lon, tz_name):
    """sky.annotate_rows for the parsed rows, or None (no coordinates, no ephem, or any error: the table then keeps
    its clock rule and the graphs their fixed night hours)."""
    if lat is None or lon is None or not tz_name or not rows:
        return None
    try:
        return sky.annotate_rows([_row_datetime(r) for r in rows], lat, lon, tz_name)
    except Exception as exc:                                  # never let the sky cost a forecast
        app.logger.warning("sky for %s,%s failed: %s", lat, lon, exc)
        return None


def compute_forecast_payload(station: str, tz: str | None, unit: str, model: str = "GFS", *,
                             compact: bool = False, om: bytes | None = None, calib: bool = False) -> dict:
    """Shared, cached forecast computation for both the homepage and /api/forecast.

    The parser underneath (parse_bull for GFS, parse_swan for the PacIOOS SWAN
    bulletins) is cached, so on a warm cache this only re-runs the cheap
    HTML/graph packing. Returns a JSON-serializable dict.
    """
    nwps_ok = nwps_offered(station)                            # judged once for the whole answer (G41 re-check F-3)
    swan_ok = swan_offered(station)                            # likewise the SWAN choice (plan section 64)
    gfsb_ok = gfsb_offered(station)                            # and NOAA's own split beside our spectral one (section 77)
    out = {
        "station": station,
        "error": None,
        "table_html": None,
        "tz_label": "",
        "lat": None,
        "lon": None,
        "graph_data": None,
        "graph_header": None,
        "model": resolve_model(station, model, nwps_ok, swan_ok),   # the model actually used (SWAN falls back to GFS)
        "swan_available": swan_ok,                             # the model button's SWAN choice (a stale table withdraws it)
        "nwps_available": nwps_ok,                             # the model button's NWPS choice (plan section 59; G41 K-7)
        "gfsb_available": gfsb_ok,                             # the "GFS (Bulletin)" choice (plan section 77)
        "summary_html": None,                                  # the window's Summary view (plan section 35)
    }
    if GFS_CALIB:                                              # the Calibration checkbox: drawn only when available
        out["calib_available"] = out["calib_on"] = False
    if not station:
        return out
    if not _STATION_RE.fullmatch(station):
        out["error"] = "Invalid station id"
        out["final"] = True                                    # asking again gives the same answer: no Retry
        return out

    if station in BLANK_STATIONS:                              # a station taken off the list for its blank bulletin
        out["error"] = BLANK_STATION_NOTE                      # (section 52 C): an old link gets the note, no Retry
        out["final"] = True
        out["reason"] = "sheltered"
        pos = load_station_coords().get(station)               # where it was: the page offers its live buoy (G35 B-8)
        if pos:
            out["lat"], out["lon"] = pos["lat"], pos["lon"]
        return out

    model = out["model"]
    point = None
    if point_forecast.is_point_id(station):                    # a forecast point (plan section 31): the model's own cell
        (cycle_str, location_str, model_run_str, rows, effective_tz_name, parse_error), point = point_forecast_data(
            station, tz or None)
        slots = (point or {}).get("_slots")
        if rows is None and point and point.get("reason") == "land" and _land_weather_on():
            return _weather_payload(out, station, tz, unit, model, om)   # land: the weather (plan section 91)
        if rows is None:
            out["point"] = None
            if parse_error == POINT_BUSY:
                out["busy"] = True
            elif point and point.get("reason"):                # land, sheltered water, no model data, a bad id, no bucket:
                out["final"] = True                            # asking again gives the same answer: the page offers no Retry
                out["reason"] = point["reason"]
            point = None
        else:
            point = out["point"] = {k: v for k, v in point.items() if not k.startswith("_")}
        if model in WEATHER_MODELS and model != "GFS":         # a weather tab asked at a point on the sea: its swell table
            model = out["model"] = "GFS"
    else:
        def gfs_table():
            """The GFS table: our spectral split where it is the default (section 77; the answer says which split it
            carries), else NOAA's bulletin."""
            if gfsb_ok:
                listed, done = gfs_calib_listed(station), None
                if listed and calib:
                    try:
                        done = parse_gfs_spectral(station, tz or None, calib=True)
                    except Exception as exc:                   # noqa: BLE001 - the raw table stands, with no checkbox
                        listed = False
                        logger.warning("GFS calibration: %s not calibrated: %r", station, exc)
                data, split, note = done or parse_gfs_spectral(station, tz or None)
                out["split"] = split
                if GFS_CALIB:                                  # our split only: the factors belong to it
                    out["calib_available"] = listed and split == "spectral" and data[3] is not None
                    out["calib_on"] = out["calib_available"] and calib
                    out.pop("calib_live", None)
                    if out["calib_on"] and station in _gfs_live_stations():       # the note, "" while no buoy can be used
                        out["calib_live"] = getattr(data, "live_note", None) or ""
                if note:
                    out["split_note"] = note
                else:
                    out.pop("split_note", None)
                return data
            return parse_bull(station, tz or None)
        if model == "GFS":
            cycle_str, location_str, model_run_str, rows, effective_tz_name, parse_error = gfs_table()
        else:
            if model == "GFSB":                        # NOAA's split of the run the site is on (G48 A P3-1)
                d_, r_ = get_latest_run()
                _drop_old_bull(station, tz, (d_ + r_) if d_ and r_ else None)
            parser = {"SWAN": parse_swan, "GLWU": parse_glwu, "NWPS": parse_nwps, "GFSB": parse_bull}[model]
            cycle_str, location_str, model_run_str, rows, effective_tz_name, parse_error = parser(
                station, tz or None
            )
            if model == "GFSB":
                out["split"] = "noaa"                      # NOAA's own split, asked for by the button
        if model == "NWPS" and rows is not None:
            age = _nwps_run_age_h(_nwps_cycle_run(cycle_str))
            if age is not None and age > _NWPS_HIDE_H:      # its office stopped publishing (a pointer read just now
                model = "GFS"                              # said so): the station is served as without NWPS (G41 K-7)
                out["model"], out["nwps_available"] = model, False
                cycle_str, location_str, model_run_str, rows, effective_tz_name, parse_error = gfs_table()
            elif age is not None:
                out["nwps_age_hours"] = round(age, 1)      # the page says "· N h old" past _NWPS_NOTE_H
        if model == "SWAN" and rows is not None:               # the same rule for a PacIOOS table (plan section 64)
            age = _swan_cycle_age_h(cycle_str)
            if age is not None and age > _SWAN_HIDE_H:        # PacIOOS stopped publishing: served as without SWAN
                model = "GFS"
                out["model"], out["swan_available"] = model, False
                cycle_str, location_str, model_run_str, rows, effective_tz_name, parse_error = gfs_table()
            elif age is not None:
                out["swan_age_hours"] = round(age, 1)      # the page says "· N h old" past _SWAN_NOTE_H
    out["error"] = parse_error
    if rows is None:
        return out

    tz_label = effective_tz_name
    out["tz_label"] = tz_label
    # The swell groups worth a column or a series (plan section 26): the window's TABLE shows the groups present in
    # the first 7 days (owner: later components alone do not earn a column); the GRAPHS draw every group present
    # anywhere in the run (a series costs no width). The classic (non-compact) table keeps all six for old clients.
    present = _swell_groups(rows) or [0]
    week = _swell_groups(rows, days=7) or present
    # every row has wind (a transient NOAA miss leaves gaps: the page keeps such a forecast for a minute only); a Great
    # Lakes run's winds are fixed with the run (a gap never heals by asking again: 45195 on Lake Champlain has none)
    out["wind_complete"] = (model == "GLWU" or (model in ("NWPS", "SWAN", "GFS", "GFSB") and _old_run_wind_final(cycle_str))
                            or all(len(r) > 21 and r[20] is not None for r in rows))

    # single map marker if coords JSON has it
    coords_map = load_station_coords()
    sid_str = str(station).strip()
    if point:
        out["lat"], out["lon"] = point["lat"], point["lon"]
        # how old the run is: a run NOAA stopped feeding shows only as an old cycle, so the page can say so
        point = out["point"] = dict(point, age_hours=round(
            (datetime.now(timezone.utc).replace(tzinfo=None) - datetime.strptime(point["run"], "%Y%m%d%H")).total_seconds() / 3600, 1))
    elif sid_str in coords_map:
        out["lat"] = coords_map[sid_str]['lat']
        out["lon"] = coords_map[sid_str]['lon']
    elif sid_str in GLWU_STATIONS:
        out["lat"], out["lon"] = GLWU_STATIONS[sid_str]["lat"], GLWU_STATIONS[sid_str]["lon"]
    sky_lat, sky_lon = out["lat"], out["lon"]
    if sky_lat is None:
        sky_lat, sky_lon = _parse_header_coords(location_str)        # the bulletin's own "(21.67N 158.12W)"

    # The real sky for the window's table and graphs (plan section 35); the classic table keeps the clock rule.
    sky_rows = _sky_for(rows, sky_lat, sky_lon, tz_label) if compact else None
    out["table_html"] = build_html_table(cycle_str, location_str, model_run_str, rows, tz_label, unit, compact=compact,
                                         groups=week if compact else None, sky=sky_rows)
    if any(len(r) >= 25 and r[23] for r in rows):              # RRFS hours (plan section 99): the window's meta line
        out["wind_source"] = _wind_source_line(rows, tz_label)
    if sky_rows:                                               # the window's Summary view (plan section 35)
        try:
            dates = sorted({t.date() for t in (_row_datetime(r) for r in rows) if t is not None})
            out["summary_html"] = build_summary_html(rows, sky_rows, sky.day_summary(sky_lat, sky_lon, tz_label, dates),
                                                     unit)
        except Exception as exc:                               # the detailed table stands without it
            app.logger.warning("summary for %s failed: %s", station, exc)

    # ----- pack graph data -----
    # A point's rows are hourly to +120 h and 3-hourly after; its graphs get one slot per HOUR (empty between the
    # 3-hourly rows) so a day is as wide on day 10 as on day 1, as a station's (G22 B-1). The table keeps its rows.
    grows = rows
    if point and slots:
        blank = [None] * (len(rows[0]) - 2)
        grows = [rows[i] if i is not None else [d, t] + blank for d, t, i in slots]
    labels = [f"{r[0]} {r[1]}" for r in grows]
    def pick(array_index):
        return [r[array_index] for r in grows]
    def hs_idx(g): return 2 + g*3
    def tp_idx(g): return 3 + g*3
    def dr_idx(g): return 4 + g*3

    # Feet from the parsed table rows (rows are feet already)
    height_ft = {
        "s1": pick(hs_idx(0)), "s2": pick(hs_idx(1)), "s3": pick(hs_idx(2)),
        "s4": pick(hs_idx(3)), "s5": pick(hs_idx(4)), "s6": pick(hs_idx(5)),
        "combined": [r[-1] for r in grows],
    }
    period = {
        "s1": pick(tp_idx(0)), "s2": pick(tp_idx(1)), "s3": pick(tp_idx(2)),
        "s4": pick(tp_idx(3)), "s5": pick(tp_idx(4)), "s6": pick(tp_idx(5)),
    }
    direction = {
        "s1": pick(dr_idx(0)), "s2": pick(dr_idx(1)), "s3": pick(dr_idx(2)),
        "s4": pick(dr_idx(3)), "s5": pick(dr_idx(4)), "s6": pick(dr_idx(5)),
    }

    if unit == "Metric":
        FT_TO_M = 0.3048
        height = {
            k: [None if v is None else round(v * FT_TO_M, 2) for v in arr]
            for k, arr in height_ft.items()
        }
        graph_units = "m"
    else:
        height = height_ft
        graph_units = "ft"

    out["graph_data"] = {
        "labels": labels, "height": height, "period": period, "direction": direction,
        "units": graph_units,
        "cycle": cycle_str or "", "location": location_str or "", "tz": tz_label or "",
        "swells": ["s%d" % (g + 1) for g in present],          # the series worth drawing (plan section 26)
        "sky": None,
    }
    if sky_rows:
        # the charts' day / night shading: one state per graph slot (a point's hourly slots included)
        gsky = sky_rows if grows is rows else _sky_for(grows, sky_lat, sky_lon, tz_label)
        if gsky:
            out["graph_data"]["sky"] = [a["state"] for a in gsky]

    cycle_clean = _strip_header_prefix(cycle_str, "Cycle")
    loc_clean   = _strip_header_prefix(location_str, "Location")
    lat, lon = _parse_header_coords(location_str)
    latlon_fmt = _fmt_latlon(lat, lon)
    loc_display = f"{station} ({latlon_fmt})" if latlon_fmt else loc_clean
    out["graph_header"] = {"cycle": cycle_clean, "location": loc_display, "tz": tz_label or ""}
    return out


def _forecast_is_cached(station: str, tz: str | None, model: str = "GFS") -> bool:
    """True if the parser already has this (station, tz, model) cached and fresh."""
    key = (station, tz or "", model)
    with _CACHE_LOCK:
        entry = _FORECAST_CACHE.get(key)
        return bool(entry and _fresh(entry["ts"], entry.get("ttl", _FORECAST_CACHE_TTL)))


@app.route("/api/forecast")
def api_forecast():
    """JSON forecast for one station — same cached path the homepage uses."""
    station = (request.args.get("station") or "51201").strip()
    tz = request.args.get("tz", "")
    unit = request.args.get("unit", "US") or "US"
    model = request.args.get("model", "")
    compact = request.args.get("compact") == "1"              # the forecast window's table (plan section 25)
    try:
        return jsonify(compute_forecast_payload(station, tz or None, unit, model, compact=compact,
                                                calib=request.args.get("calib") == "1"))
    except Exception as exc:  # always return JSON the client can render
        logger.warning("forecast payload failed for %s: %r", station, exc)
        nwps_ok = nwps_offered(station)                        # judged once (G41 re-check F-3)
        swan_ok = swan_offered(station)
        return jsonify({
            "station": station, "error": "Forecast temporarily unavailable",
            "table_html": None, "tz_label": "", "lat": None, "lon": None,
            "graph_data": None, "graph_header": None,
            "model": resolve_model(station, model, nwps_ok, swan_ok), "swan_available": swan_ok,
            "nwps_available": nwps_ok, "gfsb_available": gfsb_offered(station), "summary_html": None,
        })


# Open-Meteo's answer for a land point, fetched by the visitor's browser (plan section 91c), at most this many bytes
WEATHER_POST_MAX = weather_sources.OM_MAX_BYTES


@app.route("/api/weather-fail", methods=["POST"])
def api_weather_fail():
    """A visitor's browser could not load Open-Meteo for a land point, after its one automatic retry (plan section 99):
    the reason is counted for /healthz (weather.browser_om_fails) and logged; nothing else is kept."""
    reason = (request.args.get("reason") or "").strip().lower()[:16]
    if not OM_FAIL_REASONS.match(reason):
        return ("", 400)
    now = time.monotonic()
    with _OM_FAILS_LOCK:
        if reason in _OM_FAILS or len(_OM_FAILS) < 64:
            _OM_FAILS[reason] = _OM_FAILS.get(reason, 0) + 1
        log = now - _OM_FAILS_LOGGED.get(reason, -1e9) >= 60       # one log line per reason a minute (G66 P3-4)
        if log:
            _OM_FAILS_LOGGED[reason] = now
    if log:
        logger.info("Open-Meteo failed in a browser: %s (%d so far)", reason, _OM_FAILS.get(reason, 0))
    return ("", 204)


@app.route("/api/forecast/weather", methods=["POST"])
def api_forecast_weather():
    """A land point's weather built from the Open-Meteo answer the visitor's browser fetched (plan section 91c): the
    query is /api/forecast's, the body Open-Meteo's answer text. The point must be a forecast point on land with an
    Open-Meteo model; the answer is checked (its place, hours, values) and never cached or logged (it is the
    visitor's own). Anything else answers as the GET would, without rows."""
    station = (request.args.get("station") or "").strip()
    tz = request.args.get("tz", "")
    unit = request.args.get("unit", "US") or "US"
    model = (request.args.get("model", "") or "GFS").strip().upper()   # as the GET resolves it (G60 A-2)
    compact = request.args.get("compact") == "1"
    length = request.content_length
    if not point_forecast.is_point_id(station) or model not in weather_sources.OM_MODELS or not _land_weather_on():
        return jsonify({"station": station, "error": "Not a land forecast point", "final": True}), 400
    if length is None or length > WEATHER_POST_MAX:
        return jsonify({"station": station, "error": WEATHER_DOWN}), 413
    body = request.stream.read(WEATHER_POST_MAX + 1)
    if len(body) > WEATHER_POST_MAX:
        return jsonify({"station": station, "error": WEATHER_DOWN}), 413
    try:
        out = compute_forecast_payload(station, tz or None, unit, model, compact=compact, om=body)
    except Exception as exc:  # always return JSON the client can render
        logger.warning("weather build failed for %s: %r", station, exc)
        return jsonify({"station": station, "error": WEATHER_DOWN, "table_html": None})
    if out.get("kind") != "weather":                           # the sea after all: the swell answer, as the GET's
        return jsonify(out)
    resp = jsonify(out)
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/", methods=["GET", "POST"])
def index():
    stations = get_station_list()
    timezones = list(MAJOR_TIMEZONES)
    unit_options = ["US", "Metric"]

    selected_view = (request.values.get("view") or "Table")
    if request.method == "POST":
        selected_station = (request.form.get("station") or "").strip()
        selected_tz = request.form.get("tz") or ""
        selected_unit = request.form.get("unit") or "US"
        selected_model = request.form.get("model") or ""
    else:
        selected_station = (request.args.get("station", "") or "").strip()
        selected_tz = request.args.get("tz", "")
        selected_unit = request.args.get("unit", "US") or "US"
        selected_model = request.args.get("model", "")

    if not selected_station:
        selected_station = "51201"

    # Model dropdown only exists for the stations with SWAN bulletins; a stale
    # ?model=SWAN on any other station silently resolves back to GFS.
    swan_now = swan_offered_set()                               # the SWAN choices, judged once for the page (section 64)
    swan_available = selected_station in swan_now               # the model button's SWAN choice
    nwps_available = nwps_offered(selected_station)             # the model button's NWPS choice (plan section 59)
    gfsb_available = gfsb_offered(selected_station)             # the "GFS (Bulletin)" choice (plan section 77)
    selected_model = resolve_model(selected_station, selected_model, nwps_available, swan_available)   # judged once

    # If an active override (?tz=) isn't one of the curated majors, keep it in the
    # dropdown so it still shows as selected (back-compat with older links).
    if selected_tz and selected_tz not in {tzv for tzv, _ in timezones}:
        timezones.append((selected_tz, selected_tz))

    # The forecast window (plan section 25) fetches /api/forecast itself, so the page is a shell that
    # never blocks on NOAA; only ?render=full (the no-JS path, reached by the <noscript> meta refresh)
    # renders the forecast inline, in the window's compact form.
    force_render = request.values.get("render") == "full"
    defer_forecast = not force_render

    payload = None
    if force_render:
        payload = compute_forecast_payload(selected_station, selected_tz or None, selected_unit,
                                           selected_model, compact=True)
        # the inline answer read the NWPS pointer: the page's bar, select and lists follow ITS judgement, never the one
        # made before the read (G41 re-check F-2)
        # a land point: the browser asks Open-Meteo (section 91c), so the no-script page cannot; not final: with
        # scripts on, Retry takes the browser's path
        if payload.get("om_url") and not payload.get("table_html"):
            payload["error"] = WEATHER_NEEDS_JS
        selected_model = payload.get("model", selected_model)
        nwps_available = payload.get("nwps_available", nwps_available)
        gfsb_available = payload.get("gfsb_available", gfsb_available)
        if "swan_available" in payload and bool(payload["swan_available"]) != swan_available:
            # the read's judgement differs from the held set's (a probe landed between, or the table's own cycle line
            # withdrew it): judge the page's list again, and a withdrawal takes the whole region with it, since its
            # tables share one run (G43 F2)
            swan_available = bool(payload["swan_available"])
            swan_now = swan_offered_set()
            if not swan_available:
                region = SWAN_STATION_REGION.get(selected_station)
                swan_now -= {s for s in swan_now if SWAN_STATION_REGION.get(s) == region}
    # the run's age on the no-script meta line, the page's rule (forecast.js: Math.round, >= 36 h): an NWS office or
    # PacIOOS that stopped publishing (G41 re-check F-2; plan section 64)
    old_age = (payload.get("nwps_age_hours") if payload.get("model") == "NWPS" else
               payload.get("swan_age_hours") if payload.get("model") == "SWAN" else None) if payload else None
    old_run_note = (f" · {int(old_age + 0.5)} h old"
                    if isinstance(old_age, (int, float))
                    and old_age >= (_SWAN_NOTE_H if payload.get("model") == "SWAN" else _NWPS_NOTE_H) else "")
    if payload and payload.get("split_note"):                  # NOAA's split, or the prior run's spectral table, served
        #                                                       meanwhile (plan sections 77 and 77c)
        old_run_note += f" · {payload['split_note']}"

    # The forecast window's starting state (plan section 25): what this request asked for, resolved. The page's NWPS
    # and SWAN lists hold the station on screen exactly when its own judgement offers it (one rule for both fields).
    nwps_list = {s for s in NWPS_STATIONS if s != selected_station and nwps_offered(s)}
    if nwps_available:
        nwps_list.add(selected_station)
    swan_list = swan_now - {selected_station}
    if swan_available:
        swan_list.add(selected_station)
    initial_state = {
        "station": selected_station, "tz": selected_tz, "unit": selected_unit if selected_unit in unit_options else "US",
        "model": selected_model, "view": "Graph" if selected_view == "Graph" else "Table",
        "swan_available": swan_available, "swan_stations": sorted(swan_list),
        "nwps_available": nwps_available, "nwps_stations": sorted(nwps_list),
        "gfsb_on": GFS_SPECTRAL, "gfsb_available": gfsb_available,   # the "GFS (Bulletin)" choice (plan section 77)
        "land_weather": _land_weather_on(),                    # land points answer the weather (plan section 91)
        "inline": bool(payload),
    }
    if payload:                                                # render=full: the window shows this without a fetch
        initial_state.update({"graph_data": payload["graph_data"], "graph_header": payload["graph_header"],
                              "error": payload["error"], "model": payload["model"],
                              "wind_complete": payload.get("wind_complete", True)})
        for k in ("point", "final", "busy", "reason", "summary_html", "nwps_age_hours", "swan_age_hours",
                  "split", "split_note", "calib_available", "kind", "weather_models", "weather", "om_url"):                   # a point's
                                            # own keys (a refusal is final: no Retry), the Summary view, the run's age
            if payload.get(k) is not None:
                initial_state[k] = payload[k]

    return render_template(
        "index.html",
        stations=stations,
        selected_station=selected_station,
        # a point is no option of the stations' select: the no-script page names it itself (G22 B-5)
        selected_point_label=(point_forecast.fmt_coord(*point_forecast.parse_point_id(selected_station))
                              if point_forecast.parse_point_id(selected_station) else None),
        # an id that is neither a station nor a point keeps its own option (no-script: not the first station; G22 R-B12)
        selected_unknown=bool(selected_station) and not point_forecast.parse_point_id(selected_station)
                         and all(sid != selected_station for sid, _name in stations),
        points_enabled=bool(_points_root()),
        weather_models=(payload.get("weather_models") if payload else None),   # a land point's tabs (section 91)
        weather_info=(payload.get("weather") if payload else None),       # its total and credit, no-script (section 91)
        old_run_note=old_run_note,                # " · N h old" on the no-script meta line (G41 re-check F-2; §64)
        timezones=timezones,
        selected_tz=selected_tz,
        units=unit_options,
        selected_unit=selected_unit,
        table_html=(payload["table_html"] if payload else None),
        summary_html=(payload.get("summary_html") if payload else None),
        error=(payload["error"] if payload else None),
        selected_view=selected_view,
        graph_header=(payload["graph_header"] if payload else None),
        defer_forecast=defer_forecast,
        swan_available=swan_available,
        nwps_available=nwps_available,
        gfsb_on=GFS_SPECTRAL,
        gfsb_available=gfsb_available,
        selected_model=selected_model,
        initial_state=initial_state,
        ui_asset_version=UI_ASSET_VERSION,
        icon_version=ICON_VERSION,
        coast_base=_coast_base(),
        places_base=_places_base(),
        coastal_alerts=COASTAL_ALERTS,              # the coastal hazards layer (plan section 90)
        wave_pools=WAVE_POOLS,                      # the wave pools layer (plan section 119)
        coast_set=(None if COAST_SET == "v1" else COAST_SET),   # the overlay's coast set (COAST_SET, plan sections 103-104; None = v1)
        geo_base=_geo_base(),
        retired_stations=sorted(BLANK_STATIONS),            # a stored default among them opens like none (G35 B-8)
        site_origin=SITE_ORIGIN,
        site_title=SITE_TITLE,
        site_description=SITE_DESCRIPTION,
        **_overlay_context(selected_station, selected_tz, payload),
    )


def _effective_tz_name(station_id: str, requested_tz: str | None) -> str:
    """The zone the forecast table will use, by the parsers' rule (parse_bull / parse_swan): a valid
    explicit ?tz wins, else the station's precomputed zone, else a coordinate lookup, else UTC."""
    if requested_tz:
        try:
            return pytz.timezone(requested_tz).zone            # the canonical IANA name (pytz accepts legacy spellings)
        except Exception:
            pass
    point = point_forecast.parse_point_id(station_id)
    if point:
        return _point_tz(*point)
    tz_name = get_station_tz(station_id)
    if tz_name:
        return tz_name
    coords = load_station_coords().get(str(station_id).strip())
    if coords:
        return _safe_tzname_for_latlon(coords["lat"], coords["lon"]) or "UTC"
    return "UTC"


def _glwu_overlay_enabled() -> bool:
    """GLWU_OVERLAY=1: the overlay draws the Great Lakes waves (NOAA GLWU, plan section 50: glwu/v1/ frames under the
    GFS model's wave height and period). Off by default: the client ships first, the setting goes on after the test site."""
    return os.environ.get("GLWU_OVERLAY", "0") == "1"


def _overlay_context(selected_station, selected_tz, payload):
    """Template variables for the optional overlays; empty (and no work) when the feature is off.
    Off means the flag unset OR no frames base configured (nothing to point the browser at)."""
    base = _model_frames_base()
    if not _model_overlays_enabled() or not base:
        return {"model_overlays": False}
    tz_name = (payload.get("tz_label") if payload else None) or _effective_tz_name(selected_station, selected_tz)
    return {"model_overlays": True, "model_frames_base": base, "overlay_models": _overlay_models(),
            "overlay_sst": _sst_overlay_enabled(), "overlay_sst_anomaly": _sst_anomaly_enabled(), "overlay_radar": _radar_overlay_enabled(), "overlay_bathy": _bathy_overlay_enabled(), "overlay_rrfs_precip": _rrfs_precip_enabled(), "overlay_rrfs_precip_total": _rrfs_precip_total_enabled(), "overlay_sat": _sat_overlay_enabled(), "overlay_swell": _swell_overlay_enabled(), "overlay_grid": _grid_overlay_enabled(), "overlay_glwu": _glwu_overlay_enabled(), "overlay_jet": _jet_overlay_enabled(),
            "overlay_asset_version": OVERLAY_ASSET_VERSION, "forecast_tz_name": tz_name}


# -------------------------- NDBC live buoy overlay ------------------------------
import re
import math
import time
import xml.etree.ElementTree as ET

NDBC_ACTIVE_XML = "https://www.ndbc.noaa.gov/activestations.xml"
NDBC_REALTIME_DIR = "https://www.ndbc.noaa.gov/data/realtime2/"
NDBC_CACHE_TTL_SECONDS = 30 * 60
NDBC_COMPONENT_TTL_SECONDS = 30 * 60
NDBC_COMPONENT_CACHE_MAX = 100

# Observations older than this are NOT shown as current readings. A buoy that stops
# reporting keeps its last rows in the NDBC realtime file for weeks, so any window
# anchored to "the newest row in the file" happily renders days-old data as if it
# were live. Every NDBC observation window is therefore anchored to NOW.
NDBC_MAX_AGE_HOURS = 24


def _ndbc_row_is_recent(dt_utc, now_utc=None, max_age_hours: int = NDBC_MAX_AGE_HOURS) -> bool:
    """True if an observation timestamp falls inside the trailing max_age window."""
    if dt_utc is None:
        return False
    now_utc = now_utc or datetime.now(pytz.utc)
    return dt_utc >= now_utc - timedelta(hours=max_age_hours)

NDBC_STATIONS_CACHE = {
    "timestamp": 0,
    "data": []
}

NDBC_COMPONENT_CACHE = {}

def _cache_valid(cache_timestamp: float, ttl: int = NDBC_CACHE_TTL_SECONDS) -> bool:
    return (time.time() - cache_timestamp) < ttl

def _fetch_text(url: str, timeout: int = 25) -> str:
    resp = HTTP.get(url, timeout=timeout)
    resp.raise_for_status()
    return resp.text

def _parse_active_ndbc_stations() -> dict:
    xml_text = _fetch_text(NDBC_ACTIVE_XML)
    root = ET.fromstring(xml_text)
    stations = {}
    for st in root.iter("station"):
        sid = st.attrib.get("id")
        if not sid:
            continue
        try:
            lat = float(st.attrib.get("lat"))
            lon = float(st.attrib.get("lon"))
        except Exception:
            continue
        stations[sid] = {
            "id": sid,
            "name": st.attrib.get("name", sid),
            "lat": lat,
            "lon": lon,
            "owner": st.attrib.get("owner", ""),
            "pgm": st.attrib.get("pgm", ""),
            "type": st.attrib.get("type", ""),
        }
    return stations

def _stations_with_live_spectral_wave_data() -> set:
    html = _fetch_text(NDBC_REALTIME_DIR)
    return set(re.findall(r'href="([A-Za-z0-9]+)\.data_spec"', html))

NDBC_ACTIVE_NAMES = {"data": None}     # activestations.xml names, kept by the spectral-list build


def _ndbc_spectral_ids() -> set:
    """Ids the NDBC provider lists (stations with a spectral file): the bulk feed leaves them out."""
    return {s["id"] for s in get_live_ndbc_wave_stations()}


def _ndbc_active_names() -> dict:
    """{id: name} of every NDBC station (activestations.xml), from the spectral-list build."""
    get_live_ndbc_wave_stations()
    with _CACHE_LOCK:
        return dict(NDBC_ACTIVE_NAMES["data"] or {})


def get_live_ndbc_wave_stations() -> list:
    with _CACHE_LOCK:
        if NDBC_STATIONS_CACHE["data"] and _cache_valid(NDBC_STATIONS_CACHE["timestamp"]):
            return NDBC_STATIONS_CACHE["data"]
    # Fetch/parse outside the lock so concurrent requests don't serialize on NOAA.
    active = _parse_active_ndbc_stations()
    live_ids = _stations_with_live_spectral_wave_data()
    with _CACHE_LOCK:
        NDBC_ACTIVE_NAMES["data"] = {sid: info.get("name") or sid for sid, info in active.items()}
    stations = []
    for sid in sorted(live_ids):
        info = active.get(sid)
        if not info:
            continue
        stations.append({
            **info,
            "has_live_wave_components": True,
            "source": "NDBC realtime spectral wave data"
        })
    with _CACHE_LOCK:
        NDBC_STATIONS_CACHE["timestamp"] = time.time()
        NDBC_STATIONS_CACHE["data"] = stations
    return stations

@app.route("/api/ndbc/live-wave-stations")
def api_ndbc_live_wave_stations():
    return _json_cached(get_live_ndbc_wave_stations(), max_age=900)

# ----------------------- NDBC spectral component parser -------------------------

def _parse_ndbc_spectral_file(text: str) -> list:
    rows = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 7:
            continue
        try:
            yy = int(parts[0])
            mm = int(parts[1])
            dd = int(parts[2])
            hh = int(parts[3])
            minute = int(parts[4])
        except Exception:
            continue
        year = 2000 + yy if yy < 100 else yy
        timestamp = datetime(year, mm, dd, hh, minute, tzinfo=pytz.utc)
        pairs = re.findall(r"([-+]?\d+(?:\.\d+)?|MM)\s*\(([-+]?\d+(?:\.\d+)?)\)", line)
        freqs = []
        vals = []
        for value, freq in pairs:
            if value == "MM":
                continue
            try:
                vals.append(float(value))
                freqs.append(float(freq))
            except Exception:
                continue
        if freqs and vals:
            rows.append({
                "timestamp_utc": timestamp,
                "freqs": freqs,
                "values": vals
            })
    return rows

def _latest_spectral_row(rows: list) -> dict | None:
    return max(rows, key=lambda r: r["timestamp_utc"]) if rows else None


# ---- newest-row access without parsing the whole file -------------------------------------
# The realtime spectral files are ~1.4 MB / ~2,000 rows each and the components route needs one
# row from each of six of them. Parsing every row into floats cost ~45 MB of heap per buoy tap
# (and stacked under concurrent taps). These helpers reproduce EXACTLY what
# _parse_ndbc_spectral_file + _latest_spectral_row / _match_direction_row return, but only fully
# parse the candidate line(s): timestamps are read from the first five fields, and "valid row"
# (a line that yields at least one numeric pair) is checked lazily, newest first.

def _spectral_line_timestamp(line: str):
    """Timestamp of one spectral line under _parse_ndbc_spectral_file's own rejection rules
    (blank / '#' header / fewer than 7 fields / non-integer date fields -> None). A calendar-
    invalid date raises ValueError exactly as the full parser does."""
    s = line.strip()
    if not s or s.startswith("#"):
        return None
    parts = s.split(None, 7)
    if len(parts) < 7:
        return None
    try:
        yy = int(parts[0]); mm = int(parts[1]); dd = int(parts[2])
        hh = int(parts[3]); minute = int(parts[4])
    except Exception:
        return None
    year = 2000 + yy if yy < 100 else yy
    return datetime(year, mm, dd, hh, minute, tzinfo=pytz.utc)


def _stamped_spectral_lines(text: str) -> list:
    """[(timestamp, file_index, line)] for every line that carries a parseable timestamp."""
    out = []
    for i, line in enumerate(text.splitlines()):
        ts = _spectral_line_timestamp(line)
        if ts is not None:
            out.append((ts, i, line))
    return out


def _parse_one_spectral_line(line: str) -> dict | None:
    rows = _parse_ndbc_spectral_file(line)
    return rows[0] if rows else None


def _latest_valid_from_stamped(stamped: list) -> dict | None:
    # max() over the full row list returns the FIRST row holding the maximum timestamp, so ties
    # are broken by file order: newest timestamp first, then lowest file index.
    for _ts, _i, line in sorted(stamped, key=lambda t: (-t[0].timestamp(), t[1])):
        row = _parse_one_spectral_line(line)
        if row is not None:
            return row
    return None


def _latest_spectral_row_from_text(text: str) -> dict | None:
    """== _latest_spectral_row(_parse_ndbc_spectral_file(text)) without parsing every row."""
    return _latest_valid_from_stamped(_stamped_spectral_lines(text or ""))


def _match_direction_row_from_text(text: str, timestamp_utc) -> dict | None:
    """== _match_direction_row(density_row, _parse_ndbc_spectral_file(text)): the first VALID row
    in file order with the same timestamp, else the latest valid row, else None."""
    stamped = _stamped_spectral_lines(text or "")
    for ts, _i, line in stamped:
        if ts == timestamp_utc:
            row = _parse_one_spectral_line(line)
            if row is not None:
                return row
    return _latest_valid_from_stamped(stamped)

def _bin_widths(freqs: list) -> list:
    if len(freqs) == 1:
        return [0.01]
    edges = []
    for i, f in enumerate(freqs):
        if i == 0:
            first_mid = (freqs[0] + freqs[1]) / 2.0
            edges.append(freqs[0] - (first_mid - freqs[0]))
        else:
            edges.append((freqs[i - 1] + freqs[i]) / 2.0)
    last_mid = (freqs[-2] + freqs[-1]) / 2.0
    edges.append(freqs[-1] + (freqs[-1] - last_mid))
    return [max(edges[i + 1] - edges[i], 0.0) for i in range(len(freqs))]

def _smooth3(values: list) -> list:
    if len(values) < 3:
        return values[:]
    out = []
    for i in range(len(values)):
        left = values[i - 1] if i > 0 else values[i]
        mid = values[i]
        right = values[i + 1] if i < len(values) - 1 else values[i]
        out.append((left + mid + right) / 3.0)
    return out

def _circular_mean_deg(degrees: list, weights: list) -> float | None:
    x = 0.0
    y = 0.0
    for deg, w in zip(degrees, weights):
        if deg is None or not (math.isfinite(deg) and math.isfinite(w)):
            continue
        rad = math.radians(deg)
        x += w * math.cos(rad)
        y += w * math.sin(rad)
    if abs(x) < 1e-12 and abs(y) < 1e-12:
        return None
    return (math.degrees(math.atan2(y, x)) + 360.0) % 360.0

def _compass_from_degrees(deg: float | None) -> str | None:
    if deg is None:
        return None
    points = ["N","NNE","NE","ENE","E","ESE","SE","SSE","S","SSW","SW","WSW","W","WNW","NW","NNW"]
    return points[int((deg + 11.25) / 22.5) % 16]


def _smooth5(values: list) -> list:
    """Five-point weighted smoothing that preserves broad shoulders better than a 3-point average."""
    if len(values) < 5:
        return _smooth3(values)
    out = []
    weights = [1, 2, 3, 2, 1]
    half = 2
    for i in range(len(values)):
        num = 0.0
        den = 0.0
        for offset, w in zip(range(-half, half + 1), weights):
            j = min(max(i + offset, 0), len(values) - 1)
            num += values[j] * w
            den += w
        out.append(num / den if den else values[i])
    return out

def _angular_diff_deg(a: float | None, b: float | None) -> float | None:
    """Smallest absolute angular difference between two directions."""
    if a is None or b is None:
        return None
    try:
        if not (math.isfinite(float(a)) and math.isfinite(float(b))):
            return None
        return abs((float(a) - float(b) + 180.0) % 360.0 - 180.0)
    except Exception:
        return None

def _weighted_mean(values: list, weights: list) -> float | None:
    num = 0.0
    den = 0.0
    for v, w in zip(values, weights):
        try:
            if v is None:
                continue
            v = float(v)
            w = float(w)
            if not (math.isfinite(v) and math.isfinite(w)):
                continue
            num += v * w
            den += w
        except Exception:
            continue
    return None if den <= 0 else num / den

def _directional_spread_deg(degrees: list, weights: list) -> float | None:
    """
    Approximate circular directional spread from weighted resultant length.
    Smaller values mean a cleaner/directionally consistent component.
    """
    x = 0.0
    y = 0.0
    total = 0.0
    for deg, w in zip(degrees, weights):
        if deg is None:
            continue
        try:
            deg = float(deg)
            w = float(w)
            if not (math.isfinite(deg) and math.isfinite(w)) or w <= 0:
                continue
        except Exception:
            continue
        rad = math.radians(deg)
        x += w * math.cos(rad)
        y += w * math.sin(rad)
        total += w
    if total <= 0:
        return None
    r = min(1.0, max(0.0, math.hypot(x, y) / total))
    if r <= 0:
        return 180.0
    try:
        return math.degrees(math.sqrt(max(0.0, -2.0 * math.log(r))))
    except Exception:
        return None

def _align_spectral_values(source_row: dict | None, target_freqs: list, tolerance: float = 0.00075) -> list:
    """
    Align values from a directional/realtime file onto the density frequencies.
    Most NDBC files use matching frequency bins, but this tolerates small differences.
    """
    if not source_row:
        return [None] * len(target_freqs)

    src_freqs = source_row.get("freqs") or []
    src_vals = source_row.get("values") or []
    if not src_freqs or not src_vals:
        return [None] * len(target_freqs)

    exact = {round(float(f), 5): v for f, v in zip(src_freqs, src_vals)}
    aligned = []

    for f in target_freqs:
        key = round(float(f), 5)
        if key in exact:
            aligned.append(exact[key])
            continue

        nearest_i = min(range(len(src_freqs)), key=lambda i: abs(float(src_freqs[i]) - float(f)))
        if abs(float(src_freqs[nearest_i]) - float(f)) <= tolerance:
            aligned.append(src_vals[nearest_i])
        else:
            aligned.append(None)

    return aligned

def _parse_ndbc_spec_summary_rows(text: str) -> list:
    """
    Parse NDBC realtime .spec rows.

    Expected columns commonly include:
    YY MM DD hh mm WVHT SwH SwP WWH WWP SwD WWD STEEPNESS APD MWD

    Heights in this file are meters. Periods are seconds.
    """
    rows = []
    if not text:
        return rows

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue

        parts = line.split()
        if len(parts) < 14:
            continue

        try:
            yy = int(parts[0])
            month = int(parts[1])
            day = int(parts[2])
            hour = int(parts[3])
            minute = int(parts[4])
            year = 2000 + yy if yy < 100 else yy
            dt_utc = datetime(year, month, day, hour, minute, tzinfo=pytz.utc)
        except Exception:
            continue

        def num_or_none(idx):
            try:
                val = parts[idx]
                if val in {"MM", "-", "--", "---"}:
                    return None
                return float(val)
            except Exception:
                return None

        def str_or_none(idx):
            try:
                val = parts[idx]
                if val in {"MM", "-", "--", "---"}:
                    return None
                return val
            except Exception:
                return None

        rows.append({
            "timestamp_utc": dt_utc,
            "wvht_m": num_or_none(5),
            "swh_m": num_or_none(6),
            "swp_sec": num_or_none(7),
            "wwh_m": num_or_none(8),
            "wwp_sec": num_or_none(9),
            "swd": str_or_none(10),
            "wwd": str_or_none(11),
            "steepness": str_or_none(12),
            "apd_sec": num_or_none(13),
            "mwd": str_or_none(14) if len(parts) > 14 else None,
        })

    rows.sort(key=lambda r: r["timestamp_utc"], reverse=True)
    return rows

def _estimate_separation_frequency(summary_row: dict | None) -> tuple[float, str]:
    """
    Estimate the swell/wind-wave separation frequency.

    NDBC's station-page Wave Summary is a simplified swell/wind-wave product.
    The public realtime .spec rows do not consistently expose Sep_Freq, so we
    use the midpoint between NOAA SwP and WWP when available, otherwise 0.125 Hz
    (8 seconds) as a practical default.
    """
    default_sep = 1.0 / 8.0

    if summary_row:
        swp = summary_row.get("swp_sec")
        wwp = summary_row.get("wwp_sec")
        try:
            if swp and wwp and float(swp) > 0 and float(wwp) > 0:
                swell_f = 1.0 / float(swp)
                wind_f = 1.0 / float(wwp)
                if wind_f > swell_f:
                    return ((swell_f + wind_f) / 2.0, "midpoint of NOAA SwP and WWP")
        except Exception:
            pass

    return (default_sep, "default 8-second separation")

def _find_spectral_peaks_v2(freqs: list, density: list, sep_freq: float | None = None) -> list:
    """
    More sensitive peak finder:
    - uses 5-point smoothing,
    - allows lower prominence for smaller shoulder peaks,
    - forces a representative peak on each side of the swell/wind-sea separation when energy exists.
    """
    smooth = _smooth5(density)
    if not smooth:
        return []

    max_val = max(smooth)
    if max_val <= 0:
        return []

    peaks = []
    min_density = max_val * 0.018
    min_prominence = max_val * 0.018

    for i in range(1, len(smooth) - 1):
        is_peak = smooth[i] >= smooth[i - 1] and smooth[i] >= smooth[i + 1]
        if not is_peak or smooth[i] < min_density:
            continue

        left_window = smooth[max(0, i - 5): i + 1]
        right_window = smooth[i: min(len(smooth), i + 6)]
        left_min = min(left_window) if left_window else smooth[i]
        right_min = min(right_window) if right_window else smooth[i]
        prominence = smooth[i] - max(left_min, right_min)

        if prominence >= min_prominence or smooth[i] >= max_val * 0.12:
            peaks.append(i)

    # If there are no local peaks, use the dominant bin.
    if not peaks:
        peaks = [smooth.index(max_val)]

    # Force sub-band peaks so wind sea and swell are both represented if they have meaningful energy.
    if sep_freq is not None:
        df = _bin_widths(freqs)
        total_m0 = sum(e * w for e, w in zip(density, df))
        for selector in [
            lambda f: f <= sep_freq,
            lambda f: f > sep_freq,
        ]:
            idxs = [i for i, f in enumerate(freqs) if selector(f)]
            if not idxs:
                continue
            band_m0 = sum(density[i] * df[i] for i in idxs)
            if total_m0 > 0 and band_m0 / total_m0 >= 0.035:
                best = max(idxs, key=lambda i: smooth[i])
                peaks.append(best)

    # De-duplicate and keep close peaks only if the valley between them is meaningful.
    peaks = sorted(set(peaks))
    filtered = []

    for p in sorted(peaks, key=lambda idx: smooth[idx], reverse=True):
        keep = True
        for existing in filtered:
            lo = min(p, existing)
            hi = max(p, existing)
            if hi - lo <= 2:
                keep = False
                break
            valley = min(smooth[lo: hi + 1])
            smaller_peak = min(smooth[p], smooth[existing])
            if smaller_peak > 0 and valley / smaller_peak > 0.82 and abs(hi - lo) <= 4:
                keep = False
                break
        if keep:
            filtered.append(p)

    return sorted(filtered)

def _candidate_direction_splits(freqs: list, density: list, dirs: list | None, total_m0: float) -> dict:
    """
    Identify split points where adjacent or neighboring frequency bins have a large directional change.
    The return dict maps split index -> reason.
    """
    if not dirs or total_m0 <= 0:
        return {}

    df = _bin_widths(freqs)
    splits = {}
    max_density = max(density) if density else 0.0

    for i in range(1, len(freqs) - 2):
        left_dir = dirs[i]
        right_dir = dirs[i + 1]
        diff = _angular_diff_deg(left_dir, right_dir)

        if diff is None or diff < 48:
            continue

        local_energy = (density[i] * df[i]) + (density[i + 1] * df[i + 1])
        if max_density > 0 and max(density[i], density[i + 1]) < max_density * 0.025:
            continue
        if local_energy / total_m0 < 0.006:
            continue

        # Check that there is at least some energy on both sides of the split.
        left_start = max(0, i - 3)
        right_end = min(len(freqs), i + 5)
        left_m0 = sum(density[j] * df[j] for j in range(left_start, i + 1))
        right_m0 = sum(density[j] * df[j] for j in range(i + 1, right_end))
        if left_m0 / total_m0 < 0.006 or right_m0 / total_m0 < 0.006:
            continue

        splits[i] = "direction shift"

    return splits

def _broad_band_directional_split(start: int, end: int, freqs: list, density: list,
                                  dirs: list | None, total_m0: float) -> tuple[int, str] | None:
    """
    Split a broad spectral band if its two halves have enough energy and clearly different directions.
    This catches cases where two swell trains overlap in period and do not form a strong valley.
    """
    if not dirs or end - start < 5 or total_m0 <= 0:
        return None

    df = _bin_widths(freqs)
    best = None

    for split in range(start + 2, end - 2):
        left_idxs = list(range(start, split + 1))
        right_idxs = list(range(split + 1, end + 1))

        left_w = [density[i] * df[i] for i in left_idxs]
        right_w = [density[i] * df[i] for i in right_idxs]

        left_m0 = sum(left_w)
        right_m0 = sum(right_w)

        if left_m0 / total_m0 < 0.025 or right_m0 / total_m0 < 0.025:
            continue

        left_dir = _circular_mean_deg([dirs[i] for i in left_idxs], left_w)
        right_dir = _circular_mean_deg([dirs[i] for i in right_idxs], right_w)
        diff = _angular_diff_deg(left_dir, right_dir)

        if diff is None or diff < 42:
            continue

        balance = min(left_m0, right_m0) / max(left_m0, right_m0)
        score = diff * balance

        if best is None or score > best[0]:
            best = (score, split, diff)

    if best:
        return (best[1], f"broad-band directional split ({best[2]:.0f}°)")

    return None

def _make_segments_from_splits(n: int, split_reasons: dict) -> list:
    split_points = sorted(i for i in split_reasons.keys() if 0 <= i < n - 1)
    segments = []
    start = 0
    for split in split_points:
        if split >= start:
            segments.append((start, split))
            start = split + 1
    if start <= n - 1:
        segments.append((start, n - 1))
    return [(s, e) for s, e in segments if e >= s]

def _partition_spectrum_v2(freqs: list, density: list,
                           directions: list | None = None,
                           directions2: list | None = None,
                           r1_values: list | None = None,
                           r2_values: list | None = None,
                           sep_freq: float | None = None) -> list:
    """
    Direction-assisted spectral partitioning.

    Improvements over the original frequency-only partition:
    - lower-threshold peak/shoulder detection,
    - forced swell/wind-sea separation when energy exists on both sides,
    - extra split points where wave direction changes strongly across the spectrum,
    - broad-band directional splits where two systems overlap in period,
    - confidence/method/energy fields for frontend display.
    """
    paired = []
    for i, (f, e) in enumerate(zip(freqs, density)):
        try:
            f = float(f)
            e = float(e)
            if not (math.isfinite(f) and math.isfinite(e)) or f <= 0 or e < 0:
                continue
        except Exception:
            continue

        d1 = directions[i] if directions and i < len(directions) else None
        d2 = directions2[i] if directions2 and i < len(directions2) else None
        r1 = r1_values[i] if r1_values and i < len(r1_values) else None
        r2 = r2_values[i] if r2_values and i < len(r2_values) else None
        paired.append((f, e, d1, d2, r1, r2))

    paired.sort(key=lambda x: x[0])

    if len(paired) < 5:
        return []

    freqs = [p[0] for p in paired]
    density = [p[1] for p in paired]
    dirs = [p[2] for p in paired]
    dirs2 = [p[3] for p in paired]
    r1s = [p[4] for p in paired]
    r2s = [p[5] for p in paired]

    # Prefer alpha1/mean direction; fall back to alpha2 where alpha1 is missing.
    effective_dirs = [
        d1 if d1 is not None else d2
        for d1, d2 in zip(dirs, dirs2)
    ]

    df = _bin_widths(freqs)
    total_m0 = sum(e * w for e, w in zip(density, df))
    if total_m0 <= 0:
        return []

    smooth = _smooth5(density)
    peaks = _find_spectral_peaks_v2(freqs, density, sep_freq)

    split_reasons = {}

    # Split at valleys between spectral peaks.
    for p1, p2 in zip(peaks[:-1], peaks[1:]):
        valley = min(range(p1, p2 + 1), key=lambda i: smooth[i])
        if 0 <= valley < len(freqs) - 1:
            split_reasons[valley] = "peak-valley split"

    # Split at swell/wind-sea separation if both sides contain meaningful energy.
    if sep_freq is not None:
        sep_candidates = [i for i, f in enumerate(freqs[:-1]) if f <= sep_freq < freqs[i + 1]]
        if sep_candidates:
            sep_i = sep_candidates[0]
            left_m0 = sum(density[i] * df[i] for i in range(0, sep_i + 1))
            right_m0 = sum(density[i] * df[i] for i in range(sep_i + 1, len(freqs)))
            if left_m0 / total_m0 >= 0.025 and right_m0 / total_m0 >= 0.025:
                split_reasons[sep_i] = "NOAA swell/wind separation"

    # Add strong adjacent direction shifts.
    for split_i, reason in _candidate_direction_splits(freqs, density, effective_dirs, total_m0).items():
        # Do not overcrowd split points.
        if all(abs(split_i - existing) > 1 for existing in split_reasons):
            split_reasons[split_i] = reason

    # Add broad-band direction splits iteratively.
    for _ in range(2):
        added = False
        for start, end in _make_segments_from_splits(len(freqs), split_reasons):
            candidate = _broad_band_directional_split(start, end, freqs, density, effective_dirs, total_m0)
            if candidate:
                split_i, reason = candidate
                if all(abs(split_i - existing) > 1 for existing in split_reasons):
                    split_reasons[split_i] = reason
                    added = True
        if not added:
            break

    segments = _make_segments_from_splits(len(freqs), split_reasons)

    components = []

    for start, end in segments:
        f_part = freqs[start: end + 1]
        e_part = density[start: end + 1]
        df_part = df[start: end + 1]
        dir_part = effective_dirs[start: end + 1]
        r1_part = r1s[start: end + 1]
        r2_part = r2s[start: end + 1]

        m0 = sum(e * w for e, w in zip(e_part, df_part))
        energy_pct = (m0 / total_m0) * 100.0 if total_m0 > 0 else 0.0
        hs_m = 4.0 * math.sqrt(max(m0, 0.0))
        hs_ft = hs_m * 3.28084

        # Keep smaller components than before, but screen out tiny/noisy partitions.
        if hs_ft < 0.20 and energy_pct < 1.0:
            continue

        local_peak_rel = max(range(len(e_part)), key=lambda i: smooth[start + i])
        peak_idx = start + local_peak_rel
        peak_f = freqs[peak_idx]
        peak_period = 1.0 / peak_f if peak_f else None

        weights = [e * w for e, w in zip(e_part, df_part)]
        mean_dir = _circular_mean_deg(dir_part, weights)
        spread = _directional_spread_deg(dir_part, weights)
        mean_r1 = _weighted_mean(r1_part, weights)
        mean_r2 = _weighted_mean(r2_part, weights)

        if sep_freq is not None:
            comp_type = "swell" if peak_f <= sep_freq else "wind sea"
        else:
            comp_type = "swell" if (peak_period and peak_period >= 8.0) else "wind sea"

        boundary_methods = []
        if start > 0 and (start - 1) in split_reasons:
            boundary_methods.append(split_reasons[start - 1])
        if end in split_reasons:
            boundary_methods.append(split_reasons[end])

        if any("direction" in m.lower() for m in boundary_methods):
            method = "Direction-assisted split"
        elif any("NOAA" in m for m in boundary_methods):
            method = "Swell/wind separation"
        elif any("peak-valley" in m for m in boundary_methods):
            method = "Peak + valley"
        else:
            method = "Dominant spectral peak"

        # Confidence score based on energy share, direction consistency, and directional moment quality.
        confidence_score = 0
        if energy_pct >= 8:
            confidence_score += 2
        elif energy_pct >= 2.5:
            confidence_score += 1

        if spread is not None:
            if spread <= 35:
                confidence_score += 2
            elif spread <= 60:
                confidence_score += 1

        if mean_r1 is not None:
            if mean_r1 >= 0.45:
                confidence_score += 2
            elif mean_r1 >= 0.25:
                confidence_score += 1

        if method == "Direction-assisted split":
            confidence_score += 1

        if confidence_score >= 5:
            confidence = "High"
        elif confidence_score >= 3:
            confidence = "Medium"
        else:
            confidence = "Low"

        components.append({
            "component": len(components) + 1,
            "type": comp_type,
            "height_ft": round(hs_ft, 1),
            "height_m": round(hs_m, 2),
            "peak_period_sec": round(peak_period, 1) if peak_period else None,
            "peak_frequency_hz": round(peak_f, 4),
            "direction_deg": round(mean_dir) if mean_dir is not None else None,
            "direction_compass": _compass_from_degrees(mean_dir),
            "energy_m0": round(m0, 5),
            "energy_percent": round(energy_pct, 1),
            "frequency_min_hz": round(min(f_part), 4),
            "frequency_max_hz": round(max(f_part), 4),
            "confidence": confidence,
            "method": method,
            "directional_spread_deg": round(spread, 1) if spread is not None else None,
            "mean_r1": round(mean_r1, 2) if mean_r1 is not None else None,
            "mean_r2": round(mean_r2, 2) if mean_r2 is not None else None,
        })

    # The site's one rank (owner, 2026-10-02): height squared x peak period, the most powerful first, as the
    # forecast tables (point_forecast.rank_groups). A wind sea is ranked among the swells.
    components.sort(key=lambda c: (-point_forecast.swell_power(c["height_ft"], c["peak_period_sec"]), -c["height_ft"]))

    # Keep the list readable, but allow more than the old algorithm.
    components = components[:8]

    for idx, c in enumerate(components, start=1):
        c["component"] = idx

    return components

def _match_direction_row(density_row: dict, direction_rows: list) -> dict | None:
    for row in direction_rows:
        if row["timestamp_utc"] == density_row["timestamp_utc"]:
            return row
    return _latest_spectral_row(direction_rows)

_NDBC_OPTIONAL_SUFFIXES = ("swdir", "swdir2", "swr1", "swr2", "spec")


def _fetch_ndbc_optional_files(station_id: str) -> dict:
    """The five optional NDBC files, downloaded CONCURRENTLY instead of one after another.

    Semantics are exactly the serial loop's: each file keeps its own timeout=20 and maps any
    exception to None; the caller waits for all five (no overall deadline, so a download that
    would have succeeded serially still succeeds). A per-request executor inside `with` means
    the threads end with the request -- nothing is abandoned and no shared queue can make one
    buoy tap wait behind another's slow files."""
    from concurrent.futures import ThreadPoolExecutor

    def _one(suffix):
        try:
            return _fetch_text(f"{NDBC_REALTIME_DIR}{station_id}.{suffix}", timeout=20)
        except Exception:
            return None
    with ThreadPoolExecutor(max_workers=len(_NDBC_OPTIONAL_SUFFIXES),
                            thread_name_prefix="ndbc-opt") as ex:
        texts = list(ex.map(_one, _NDBC_OPTIONAL_SUFFIXES))
    return dict(zip(_NDBC_OPTIONAL_SUFFIXES, texts))


@app.route("/api/ndbc/station/<station_id>/components")
def api_ndbc_station_components(station_id):
    station_id = station_id.strip().upper()

    fresh_s = _refresh_s()
    with _CACHE_LOCK:
        cached = NDBC_COMPONENT_CACHE.get(station_id)
        if cached and _cache_valid(cached["timestamp"], ttl=NDBC_COMPONENT_TTL_SECONDS):
            asked = max(cached["timestamp"], cached.get("asked", 0.0))
            if fresh_s is None or time.time() - asked < fresh_s:
                return jsonify(cached["data"])
            cached["asked"] = time.time()       # a refresh (plan section 56): NDBC asked again, at most once a minute

    station_meta = {
        s["id"]: s for s in get_live_ndbc_wave_stations()
    }.get(station_id, {"id": station_id, "name": station_id})

    try:
        density_text = _fetch_text(f"{NDBC_REALTIME_DIR}{station_id}.data_spec")
    except Exception as exc:
        return jsonify({"station": station_id, "error": f"NDBC file not available: {exc}"}), 404

    # Directional moments. These are optional because not every station has every file.
    optional_files = _fetch_ndbc_optional_files(station_id)

    # Only the newest valid row is used; parse just that (see _latest_spectral_row_from_text).
    density_row = _latest_spectral_row_from_text(density_text)

    if density_row is None:
        return jsonify({"station": station_id, "error": "No spectral rows parsed"}), 404

    # Same now-anchored freshness gate as the wave summary: never render a spectral
    # snapshot from a buoy that stopped reporting. Cached like any other result so a
    # dead buoy doesn't re-fetch the NDBC files on every click.
    if not _ndbc_row_is_recent(density_row["timestamp_utc"]):
        stale_result = {
            "station": station_id,
            "name": station_meta.get("name", station_id),
            "no_recent_reports": True,
            "max_age_hours": NDBC_MAX_AGE_HOURS,
            "last_report_gmt": density_row["timestamp_utc"].strftime("%H%M GMT on %m/%d/%Y"),
            "components": [],
        }
        with _CACHE_LOCK:
            NDBC_COMPONENT_CACHE[station_id] = {"timestamp": time.time(), "data": stale_result}
            _evict_oldest(NDBC_COMPONENT_CACHE, NDBC_COMPONENT_CACHE_MAX)
        return jsonify(stale_result)

    def latest_matching_row(file_key: str) -> dict | None:
        txt = optional_files.get(file_key)
        if not txt:
            return None
        return _match_direction_row_from_text(txt, density_row["timestamp_utc"])

    swdir_row = latest_matching_row("swdir")
    swdir2_row = latest_matching_row("swdir2")
    swr1_row = latest_matching_row("swr1")
    swr2_row = latest_matching_row("swr2")

    summary_rows = _parse_ndbc_spec_summary_rows(optional_files.get("spec") or "")
    summary_row = None

    for row in summary_rows:
        if row["timestamp_utc"] == density_row["timestamp_utc"]:
            summary_row = row
            break

    if summary_row is None and summary_rows:
        summary_row = summary_rows[0]

    sep_freq, sep_source = _estimate_separation_frequency(summary_row)

    freqs = density_row["freqs"]
    density_vals = density_row["values"]

    directions = _align_spectral_values(swdir_row, freqs)
    directions2 = _align_spectral_values(swdir2_row, freqs)
    r1_values = _align_spectral_values(swr1_row, freqs)
    r2_values = _align_spectral_values(swr2_row, freqs)

    # If the main direction file is missing, fall back to the second direction file.
    if not any(v is not None for v in directions):
        directions = directions2

    components = _partition_spectrum_v2(
        freqs,
        density_vals,
        directions=directions,
        directions2=directions2,
        r1_values=r1_values,
        r2_values=r2_values,
        sep_freq=sep_freq,
    )

    df = _bin_widths(freqs)
    total_m0 = sum(e * w for e, w in zip(density_vals, df))
    total_hs_m = 4.0 * math.sqrt(max(total_m0, 0.0))

    # Buoy-local observation time using the SAME per-buoy timezone as the forecast
    # (was previously hard-coded to Honolulu/"HST" for every buoy).
    try:
        tz_name = get_station_tz(station_id)
        if not tz_name:
            _lat = station_meta.get("lat"); _lon = station_meta.get("lon")
            tz_name = _safe_tzname_for_latlon(_lat, _lon) if (_lat is not None and _lon is not None) else "UTC"
        local_dt = density_row["timestamp_utc"].astimezone(pytz.timezone(tz_name))
        timestamp_local = local_dt.strftime("%Y-%m-%d %I:%M %p ") + (local_dt.tzname() or tz_name)
    except Exception:
        timestamp_local = None

    noaa_summary = None
    if summary_row:
        noaa_summary = {
            "wvht_ft": round(summary_row["wvht_m"] * 3.28084, 1) if summary_row.get("wvht_m") is not None else None,
            "swh_ft": round(summary_row["swh_m"] * 3.28084, 1) if summary_row.get("swh_m") is not None else None,
            "swp_sec": summary_row.get("swp_sec"),
            "swd": summary_row.get("swd"),
            "wwh_ft": round(summary_row["wwh_m"] * 3.28084, 1) if summary_row.get("wwh_m") is not None else None,
            "wwp_sec": summary_row.get("wwp_sec"),
            "wwd": summary_row.get("wwd"),
            "steepness": summary_row.get("steepness"),
            "apd_sec": summary_row.get("apd_sec"),
        }

    result = {
        "station": station_id,
        "name": station_meta.get("name", station_id),
        "lat": station_meta.get("lat"),
        "lon": station_meta.get("lon"),
        "timestamp_utc": density_row["timestamp_utc"].isoformat().replace("+00:00", "Z"),
        "timestamp_local": timestamp_local,
        "total_height_ft": round(total_hs_m * 3.28084, 1),
        "total_height_m": round(total_hs_m, 2),
        "sep_frequency_hz": round(sep_freq, 4) if sep_freq else None,
        "sep_period_sec": round(1.0 / sep_freq, 1) if sep_freq else None,
        "separation_source": sep_source,
        "algorithm": "direction-assisted spectral partition v2",
        "algorithm_note": (
            "Experimental components are derived from NDBC spectral density plus directional moment files "
            "(.swdir, .swdir2, .swr1, .swr2). They may reveal additional wave systems beyond NOAA's simplified "
            "swell/wind-wave summary and are not intended to exactly duplicate NOAA SwH/SwP/WWH/WWP."
        ),
        "noaa_summary": noaa_summary,
        "components": components,
        "spectrum": [
            {
                "frequency_hz": round(f, 4),
                "period_sec": round(1.0 / f, 2) if f else None,
                "density_m2_per_hz": round(e, 5),
                "direction_deg": round(directions[i]) if i < len(directions) and directions[i] is not None else None,
                "direction2_deg": round(directions2[i]) if i < len(directions2) and directions2[i] is not None else None,
                "r1": round(r1_values[i], 3) if i < len(r1_values) and r1_values[i] is not None else None,
                "r2": round(r2_values[i], 3) if i < len(r2_values) and r2_values[i] is not None else None,
            }
            for i, (f, e) in enumerate(zip(freqs, density_vals))
        ]
    }

    with _CACHE_LOCK:
        NDBC_COMPONENT_CACHE[station_id] = {"timestamp": time.time(), "data": result}
        _evict_oldest(NDBC_COMPONENT_CACHE, NDBC_COMPONENT_CACHE_MAX)
    return jsonify(result)

NDBC_STATION_PAGE = "https://www.ndbc.noaa.gov/station_page.php?station={station_id}"
NDBC_SPEC_SUMMARY_URL = "https://www.ndbc.noaa.gov/data/realtime2/{station_id}.spec"


def _parse_noaa_station_wave_summary(station_id: str, hours: int = 24, now_utc=None) -> dict:
    """
    Read the NDBC realtime .spec wave-summary file and return the same basic
    Wave Summary values shown on the NDBC station page.

    NDBC .spec heights are in meters. The NDBC station page displays English
    units, so heights are converted to feet and rounded to 1 decimal place.
    """
    station_id = station_id.strip().upper()

    station_page_url = NDBC_STATION_PAGE.format(station_id=station_id)
    spec_url = NDBC_SPEC_SUMMARY_URL.format(station_id=station_id)

    spec_text = _fetch_text(spec_url, timeout=30)

    # Try to get station name/coordinates for title and local time conversion.
    station_name = station_id
    lat = None
    lon = None

    try:
        meta = load_station_metadata().get(station_id, {})
        station_name = meta.get("name", station_id)
        lat = meta.get("lat")
        lon = meta.get("lon")
    except Exception:
        pass

    if (lat is None or lon is None) and station_id in DEFAULT_STATIONS:
        fallback = DEFAULT_STATIONS[station_id]
        station_name = fallback.get("name", station_name)
        lat = fallback.get("lat")
        lon = fallback.get("lon")

    # Same corrected nearest-civil timezone as the forecast table (keeps the live-buoy
    # observation panel consistent); fall back to a live lookup for NDBC-only ids.
    tz_name = get_station_tz(station_id)
    if not tz_name:
        tz_name = _safe_tzname_for_latlon(lat, lon) if (lat is not None and lon is not None) else "UTC"

    try:
        local_tz = pytz.timezone(tz_name)
    except Exception:
        local_tz = pytz.utc

    def height_m_to_ft_str(value: str) -> str:
        value = str(value).strip()
        if value in {"MM", "-", "--", "---", ""}:
            return ""
        try:
            return f"{float(value) * 3.28084:.1f}"
        except Exception:
            return ""

    def passthrough(value: str) -> str:
        value = str(value).strip()
        if value in {"MM", "-", "--", "---"}:
            return ""
        return value

    rows = []

    for raw_line in spec_text.splitlines():
        line = raw_line.strip()

        if not line or line.startswith("#"):
            continue

        parts = line.split()

        # Expected .spec columns:
        # YY MM DD hh mm WVHT SwH SwP WWH WWP SwD WWD STEEPNESS APD MWD
        if len(parts) < 14:
            continue

        try:
            yy = int(parts[0])
            month = int(parts[1])
            day = int(parts[2])
            hour = int(parts[3])
            minute = int(parts[4])
        except Exception:
            continue

        year = 2000 + yy if yy < 100 else yy

        try:
            dt_utc = datetime(year, month, day, hour, minute, tzinfo=pytz.utc)
        except Exception:
            continue

        dt_local = dt_utc.astimezone(local_tz)

        date_local = dt_local.strftime("%Y-%m-%d")
        time_local = dt_local.strftime("%I:%M %p").lower()

        row = {
            "_dt_utc": dt_utc,
            "_dt_local": dt_local,
            "date": date_local,
            "time": time_local,

            # Convert meter heights to ft to match the NDBC station-page display.
            "wvht": height_m_to_ft_str(parts[5]),
            "swh": height_m_to_ft_str(parts[6]),
            "swp": passthrough(parts[7]),
            "wwh": height_m_to_ft_str(parts[8]),
            "wwp": passthrough(parts[9]),
            "swd": passthrough(parts[10]),
            "wwd": passthrough(parts[11]),
            "steepness": passthrough(parts[12]),
            "apd": passthrough(parts[13]),
        }

        rows.append(row)

    # NDBC realtime files are usually newest-first, but sort just to be safe.
    rows.sort(key=lambda r: r["_dt_utc"], reverse=True)

    # Freshness gate. The window is anchored to NOW -- NOT to the newest row in the
    # file. NDBC keeps a dead buoy's last observations in realtime2 for weeks, so
    # anchoring to rows[0] returned a full 24h of stale readings that looked current
    # (e.g. 51213 served 2026-07-13 data on 2026-07-25).
    now_utc = now_utc or datetime.now(pytz.utc)   # injectable so tests are deterministic
    last_report_utc = rows[0]["_dt_utc"] if rows else None

    cutoff = now_utc - timedelta(hours=hours)
    rows = [r for r in rows if r["_dt_utc"] >= cutoff]

    no_recent_reports = not rows
    last_report_age_hours = (
        round((now_utc - last_report_utc).total_seconds() / 3600.0, 1)
        if last_report_utc else None
    )
    last_report_gmt = (
        last_report_utc.strftime("%H%M GMT on %m/%d/%Y") if last_report_utc else None
    )

    latest = {}

    if rows:
        latest_row = rows[0]
        latest = {
            "wvht": latest_row.get("wvht"),
            "swh": latest_row.get("swh"),
            "swp": latest_row.get("swp"),
            "swd": latest_row.get("swd"),
            "wwh": latest_row.get("wwh"),
            "wwp": latest_row.get("wwp"),
            "wwd": latest_row.get("wwd"),
            "steepness": latest_row.get("steepness"),
            "apd": latest_row.get("apd"),
        }

        latest_local = latest_row["_dt_local"]
        latest_utc = latest_row["_dt_utc"]

        local_time = latest_local.strftime("%I:%M %p").lstrip("0").lower()
        local_tz_abbr = latest_local.tzname() or tz_name
        as_of_local = f"as of ({local_time} {local_tz_abbr})"
        as_of_gmt = latest_utc.strftime("%H%M GMT on %m/%d/%Y")
    else:
        as_of_local = None
        as_of_gmt = None

    # Remove internal datetime objects before jsonify.
    for r in rows:
        r.pop("_dt_utc", None)
        r.pop("_dt_local", None)

    return {
        "station": station_id,
        "title": f"Station {station_id} - {station_name}",
        "source_url": station_page_url,
        "data_source_url": spec_url,
        "as_of_local": as_of_local,
        "as_of_gmt": as_of_gmt,
        "unit_system": "Imperial",
        # True when the buoy has published nothing within max_age_hours -> the UI
        # shows "No Recent Reports" instead of stale values. latest/rows are empty.
        "no_recent_reports": no_recent_reports,
        "max_age_hours": hours,
        "last_report_gmt": last_report_gmt,
        "last_report_age_hours": last_report_age_hours,
        "latest": latest,
        "rows": rows,
        "row_count": len(rows),
        "columns": [
            {"key": "date", "label": "Date"},
            {"key": "time", "label": "Time"},
            {"key": "wvht", "label": "WVHT", "unit": "ft"},
            {"key": "swh", "label": "SwH", "unit": "ft"},
            {"key": "swp", "label": "SwP", "unit": "sec"},
            {"key": "swd", "label": "SwD"},
            {"key": "wwh", "label": "WWH", "unit": "ft"},
            {"key": "wwp", "label": "WWP", "unit": "sec"},
            {"key": "wwd", "label": "WWD"},
            {"key": "steepness", "label": "Steepness"},
            {"key": "apd", "label": "APD", "unit": "sec"},
        ]
    }

@app.route("/api/ndbc/station/<station_id>/wave-summary")
def api_ndbc_station_wave_summary(station_id):
    try:
        return jsonify(_parse_noaa_station_wave_summary(station_id, hours=24))
    except requests.HTTPError as exc:
        # NDBC has no realtime .spec for this station (buoy retired / not a wave buoy /
        # dropped out of the realtime set since the layer was built). That is a normal
        # "not available" answer, like the components route's, not a server fault.
        if exc.response is not None and exc.response.status_code == 404:
            return jsonify({
                "station": station_id,
                "error": f"NDBC wave summary not available: {exc}"
            }), 404
        return jsonify({"station": station_id, "error": str(exc)}), 500
    except Exception as exc:
        return jsonify({
            "station": station_id,
            "error": str(exc)
        }), 500

# ----------------------- Multi-source live-buoy layer -------------------------
# Generalizes the NDBC live-buoy layer into a provider registry so the map can show
# worldwide buoys (the merged "Live buoys" layer). The NDBC provider wraps the existing
# NDBC code; other providers (CDIP, ...) live in buoy_sources.py. Legacy /api/ndbc/*
# routes are kept (the rich NDBC detail panel still uses them).

class NDBCBuoyProvider(buoy_sources.BuoyProvider):
    source = "NDBC"
    source_name = "NOAA NDBC"
    source_url = "https://www.ndbc.noaa.gov"
    license_label = "Public domain (US Govt)"
    attribution_text = "Source: NOAA National Data Buoy Center"
    stale_after_sec = 6 * 3600
    capabilities = buoy_sources._caps(bulk=True, recent_history=True, directional=True,
                                      spectra=True, partitions=True)

    def _fetch_stations(self):
        out = []
        for s in get_live_ndbc_wave_stations():
            out.append({"local_id": s["id"], "name": s.get("name") or s["id"],
                        "lat": s.get("lat"), "lon": s.get("lon")})
        return out

    def latest(self, local_id):
        # NDBC buoys use their rich /api/ndbc/* detail routes in the UI; bulk latest not needed here.
        return None


_BUOY_PROVIDERS = None
_BUOY_PROVIDERS_LOCK = threading.Lock()

def get_buoy_providers():
    """All live-buoy sources. Cross-source dedup is by buoy_sources._station_priority
    (richest wins), NOT list order, so order here is not significant. US: NDBC, CDIP.
    Australia: QLD, AODN, AusWaves. Europe: Marine Institute (Ireland), CEFAS WaveNet.
    Built once (a lock: the first request and the scheduler thread arrive together)."""
    global _BUOY_PROVIDERS
    if _BUOY_PROVIDERS is not None:
        return _BUOY_PROVIDERS
    with _BUOY_PROVIDERS_LOCK:
        return _build_buoy_providers()


def _build_buoy_providers():
    global _BUOY_PROVIDERS
    if _BUOY_PROVIDERS is None:
        _BUOY_PROVIDERS = [
            NDBCBuoyProvider(http=HTTP),
            buoy_sources.CDIPProvider(http=HTTP),
            buoy_sources.QLDProvider(http=HTTP),
            buoy_sources.AODNProvider(http=HTTP),
            buoy_sources.AusWavesProvider(http=HTTP),
            buoy_sources.IrishMarineProvider(http=HTTP),     # Europe
            buoy_sources.CefasWaveNetProvider(http=HTTP),
            buoy_sources.SmhiProvider(http=HTTP),
            buoy_sources.RwsProvider(http=HTTP),
            buoy_sources.CopernicusProvider(http=HTTP),      # pan-EU/global open aggregator
            # US widen (plan section 63): NDBC's wave-only stations, the Great Lakes, IOOS's regional sets
            buoy_sources.NdbcBulkProvider(http=HTTP, spectral_ids=_ndbc_spectral_ids,
                                          names=_ndbc_active_names),
            buoy_sources.GlosProvider(http=HTTP, covered_ids=_ndbc_spectral_ids),
            buoy_sources.IoosSensorsProvider(http=HTTP, covered_ids=_ndbc_spectral_ids),
            # the data-poor regions (plan section 72): Brazil's SiMCosta, Korea's KMA through WMO WIS2
            buoy_sources.SimcostaProvider(http=HTTP),
            buoy_sources.KmaBuoyProvider(http=HTTP),
            # plan section 110: New Zealand (council Hilltop servers, Environment Canterbury), the Pacific Community
            # (SPC) through WMO WIS2's global cache, Puerto Arica (Chile)
            buoy_sources.HilltopWaveProvider(http=HTTP),
            buoy_sources.EcanWaveProvider(http=HTTP),
            buoy_sources.SpcWis2Provider(http=HTTP),
            buoy_sources.PuertoAricaProvider(http=HTTP),
        ]
        # plan section 69: the feeds that need a key, only when it is set (CCO_API_KEY, CWA_API_KEY); not in
        # LIVE_WARM_ORDER, so they warm after the anonymous feeds
        if os.environ.get("CCO_API_KEY", "").strip():
            _BUOY_PROVIDERS.append(buoy_sources.CcoProvider(os.environ["CCO_API_KEY"].strip(), http=HTTP))
        if os.environ.get("CWA_API_KEY", "").strip():
            _BUOY_PROVIDERS.append(buoy_sources.CwaBuoyProvider(os.environ["CWA_API_KEY"].strip(), http=HTTP))
        # plan section 121: South Island Waves (University of Canterbury), the Sofar token UC gave the site
        if os.environ.get("SIW_SOFAR_TOKEN", "").strip():
            _BUOY_PROVIDERS.append(buoy_sources.SouthIslandWavesProvider(os.environ["SIW_SOFAR_TOKEN"].strip(),
                                                                         http=HTTP))
        _break_providers(_BUOY_PROVIDERS)
    return _BUOY_PROVIDERS


def _break_providers(providers, names=None):
    """Diagnostic knob (test site): LIVE_BREAK_PROVIDERS=AODN,CMEMS makes those providers' list
    fetches raise, to watch keep-last, the retries and /healthz under a feed outage."""
    raw = os.environ.get("LIVE_BREAK_PROVIDERS", "") if names is None else names
    broken = {n.strip().lower() for n in raw.split(",") if n.strip()}
    for p in providers:
        if p.source.lower() in broken:
            def _raise(_src=p.source):
                raise RuntimeError("LIVE_BREAK_PROVIDERS: %s is switched off" % _src)
            p._fetch_stations = _raise
            logger.warning("live buoys: provider %s broken on purpose (LIVE_BREAK_PROVIDERS)", p.source)
    return broken


_BUOY_TZ_CACHE = OrderedDict()     # (lat, lon to 0.01) -> zone; bounded: any visitor can ask for any point (G22 A-9)
_POINT_TZ_CACHE = OrderedDict()
_TZ_CACHE_MAX = 4096
POINT_TZ_STATION_KM = 1000.0       # a point this close to a forecast station takes the station's time zone

def _nearest_civil_tz(lat, lon):
    """timezonefinder returns nautical 'Etc/GMT+-N' zones (DST-unaware, off by the DST hour)
    for open-water points, which is confusing for an offshore buoy near a coast. When the
    direct lookup yields such a zone, snap to the nearest CIVIL (land) timezone via a small
    expanding ring search so e.g. an Irish offshore buoy shows Europe/Dublin, not Etc/GMT+1."""
    tz = _safe_tzname_for_latlon(lat, lon)
    if tz and not tz.startswith("Etc/"):
        return tz
    try:
        finder = get_tz_finder()
    except Exception:
        return tz or "UTC"
    coslat = max(0.2, math.cos(math.radians(lat)))
    for radius in (0.4, 0.8, 1.2, 1.8, 2.5, 3.5):
        for ang in range(0, 360, 45):
            try:
                cand = finder.timezone_at(
                    lat=lat + radius * math.cos(math.radians(ang)),
                    lng=lon + radius * math.sin(math.radians(ang)) / coslat)
            except Exception:
                cand = None
            if cand and not cand.startswith("Etc/"):
                return cand
    return tz or "UTC"

def _buoy_tz_cached(lat, lon):
    """IANA tz for a buoy position (memoized by rounded lat/lon). Used so the non-NDBC
    'Live buoys' panel can show observation times in the buoy's own local zone."""
    if lat is None or lon is None:
        return "UTC"
    key = (round(float(lat), 2), round(float(lon), 2))
    with _CACHE_LOCK:
        tz = _BUOY_TZ_CACHE.get(key)
    if tz is None:
        tz = _nearest_civil_tz(float(lat), float(lon))
        with _CACHE_LOCK:
            _BUOY_TZ_CACHE[key] = tz
            while len(_BUOY_TZ_CACHE) > _TZ_CACHE_MAX:
                _BUOY_TZ_CACHE.popitem(last=False)
    return tz


def _nearest_station_tz(lat, lon, reach_km=POINT_TZ_STATION_KM):
    """The time zone of the nearest forecast station within reach_km, or None (no station, or none with a zone)."""
    best, best_km = None, reach_km
    coslat = math.cos(math.radians(lat))
    for sid, c in load_station_coords().items():
        dlat = c["lat"] - lat
        if abs(dlat) * 111.2 > best_km:
            continue
        dlon = (c["lon"] - lon + 180.0) % 360.0 - 180.0
        if abs(dlon) * 111.2 * min(coslat, math.cos(math.radians(c["lat"]))) > best_km:
            continue
        km = point_forecast._km(lat, lon, c["lat"], c["lon"])
        if km < best_km:
            best, best_km = sid, km
    return get_station_tz(best) if best else None


POINT_TZ_DATE_LINE_H = 12.0         # a station zone this far from the point's own sun time lies across the date line


def _zone_across_date_line(tz_name, lon):
    """Whether a station's zone lies across the date line from the point: its offset 12 hours or more from the
    point's nautical offset in January AND in July (so the season cannot change the answer). Such a zone keeps its
    calendar, a day away from the point's (G22 R-A3: America/Adak off the Commander Islands); a zone on the same side
    stays, however many hours off (Nome time in the Bering Sea, G22 R2-2). An unknown zone counts as across."""
    try:
        zone = pytz.timezone(tz_name)
        year = datetime.now(timezone.utc).year
        offs = [datetime(year, m, 15, 12, tzinfo=timezone.utc).astimezone(zone).utcoffset().total_seconds() / 3600.0
                for m in (1, 7)]
    except Exception:
        return True
    naut = round(float(lon) / 15.0)
    return all(abs(o - naut) >= POINT_TZ_DATE_LINE_H for o in offs)


def _point_tz(lat, lon):
    """The zone a forecast point's times are shown in (owner, 2026-10-02: the nearest station's): the civil zone of
    the point's own waters when it has one; else the zone of the nearest forecast station within
    POINT_TZ_STATION_KM, so a point reads like the stations round it (340 km north of Oahu: Hawaii time, not the
    nautical zone an hour off); else the nearest land's zone; else the nautical zone."""
    key = (round(float(lat), 2), round(float(lon), 2))
    with _CACHE_LOCK:
        tz = _POINT_TZ_CACHE.get(key)
    if tz is None:
        tz = _safe_tzname_for_latlon(lat, lon)
        if not tz or tz.startswith("Etc/") or tz == "UTC":
            near = _nearest_station_tz(lat, lon)
            if near and (near.startswith("Etc/") or _zone_across_date_line(near, lon)):
                near = None                                          # e.g. America/Adak for the Commander Islands (G22 R-A3)
            tz = near or _nearest_civil_tz(float(lat), float(lon))
        with _CACHE_LOCK:
            _POINT_TZ_CACHE[key] = tz
            while len(_POINT_TZ_CACHE) > _TZ_CACHE_MAX:
                _POINT_TZ_CACHE.popitem(last=False)
    return tz


# Memo of the last serialized /api/buoys/live-stations response, keyed on the exact provider
# publishes it was built from. Valid precisely as long as no provider has re-published (no
# time-based TTL of its own), so the served bytes are identical to a fresh build. Guarded by
# _CACHE_LOCK; _LIVE_BUILD_LOCK makes a burst of same-key misses build once. The background
# scheduler PREBUILDS it whenever a provider publishes, so a request normally finds its bytes.
_LIVE_STATIONS_MEMO = {"key": None, "payload": None, "etag": None}
_LIVE_BUILD_LOCK = threading.Lock()


def _live_memo_key(providers, snaps):
    """One key per combination of provider publishes; a provider with no list yet is None."""
    return tuple((p.source, snap[1] if snap is not None else None) for p, snap in zip(providers, snaps))


def _live_memo_bytes(key, snaps):
    """(payload, etag) for these snapshots: the memo's when it was built from exactly them,
    else one build (a burst of same-key misses builds once)."""
    with _CACHE_LOCK:
        if _LIVE_STATIONS_MEMO["key"] == key:
            return _LIVE_STATIONS_MEMO["payload"], _LIVE_STATIONS_MEMO["etag"]
    with _LIVE_BUILD_LOCK:
        with _CACHE_LOCK:                     # built by the caller we waited on?
            if _LIVE_STATIONS_MEMO["key"] == key:
                return _LIVE_STATIONS_MEMO["payload"], _LIVE_STATIONS_MEMO["etag"]
        t0 = time.monotonic()
        payload, etag = _build_live_stations_payload([snap[0] for snap in snaps if snap is not None])
        with _CACHE_LOCK:
            _LIVE_STATIONS_MEMO.update(key=key, payload=payload, etag=etag,
                                       built_ts=time.time(), build_s=time.monotonic() - t0)
    return payload, etag


def _build_live_stations_payload(lists):
    """Merge + tz-tag + serialize provider snapshots -> (payload, etag).

    Works on DEEP copies: merge_stations appends to the kept marker's `also_sources` list and
    the tz pass writes `tz` into the marker, both of which would otherwise land in the provider
    caches (idempotently, but the snapshots must stay pristine so a memo key can stand for
    exactly one output)."""
    lists = [[copy.deepcopy(s) for s in lst] for lst in lists]
    merged = buoy_sources.merge_stations(lists, radius_km=1.0)
    for s in merged:
        # NDBC keeps its own tz handling; tag the rest with their buoy-local zone.
        if s.get("source") != "NDBC" and not s.get("tz"):
            s["tz"] = _buoy_tz_cached(s.get("lat"), s.get("lon"))
    return _json_payload_and_etag(merged)


@app.route("/api/buoys/live-stations")
def api_buoys_live_stations():
    """The merged live-buoy marker list.

    With the background service on (production): NEVER builds and NEVER waits. It serves the
    merged list the scheduler built last (the merge and the per-buoy time zones cost seconds of
    CPU on a small instance; built inside requests, the requests that queued behind one build
    held every server thread and the whole site stopped answering: found on the test site).
    When the providers have published since that build, the scheduler is woken and the next
    request gets the new one. Providers missing from the served build (no list yet, the first
    seconds or minutes after a start) are named in X-Live-Stations-Partial, with
    Cache-Control: no-store, so the page asks again until the answer is complete.

    With the service off (tests, the start-up import check): the pre-section-36 behaviour,
    every provider asked inline and concurrently (the golden replay pins those bytes)."""
    providers = get_buoy_providers()
    if not LIVE_BACKGROUND:
        snaps = _live_lists_inline(providers)
        payload, etag = _live_memo_bytes(_live_memo_key(providers, snaps), snaps)
        return _json_cached_bytes(payload, etag, LIVE_STATIONS_BROWSER_MAX_AGE, _live_stations_cdn_headers())
    snaps = [p.snapshot() for p in providers]
    cold = {p.source for p, snap in zip(providers, snaps) if snap is None}
    for p in _live_providers_ordered(providers):
        if p.source in cold:                  # the scheduler does this too; a request may be first
            p.schedule_refresh()
    current = _live_memo_key(providers, snaps)
    with _CACHE_LOCK:
        key, payload, etag = _LIVE_STATIONS_MEMO["key"], _LIVE_STATIONS_MEMO["payload"], _LIVE_STATIONS_MEMO["etag"]
    if payload is None:                       # nothing built yet (the first moments after a start)
        payload, etag = _LIVE_EMPTY
        built = {}
    else:
        built = dict(key or ())
    if key != current:
        _live_wake()                          # newer publishes: the scheduler builds them now
    missing = [p.source for p in providers if built.get(p.source) is None]
    cdn = _live_stations_cdn_headers(partial=bool(missing))     # 200 and 304 alike
    resp = _json_cached_bytes(payload, etag, LIVE_STATIONS_BROWSER_MAX_AGE, cdn)
    if missing:
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["X-Live-Stations-Partial"] = ",".join(missing)
    return resp


def _live_lists_inline(providers):
    """Every provider's (list, version, ts) fetched CONCURRENTLY and inline (each cached +
    fail-soft), the route's own behaviour before the background service."""
    from concurrent.futures import ThreadPoolExecutor
    snaps = [([], None, None) for _ in providers]

    def _fetch(i):
        p = providers[i]
        try:
            lst, version, ts = p.list_stations_versioned()
            if not lst:                       # surface silent feed outages (provider failed soft)
                app.logger.warning("buoy provider %s returned 0 stations", p.source)
            return i, (lst, version, ts)
        except Exception as exc:
            app.logger.warning("buoy provider %s failed in live-stations: %s", p.source, exc)
            return i, ([], None, None)
    with ThreadPoolExecutor(max_workers=min(8, len(providers))) as ex:
        for i, snap in ex.map(_fetch, range(len(providers))):
            snaps[i] = snap
    return snaps


# ---------------------------------------------------------------------------------------------
# Live-buoy background service (plan section 36): one daemon scheduler thread keeps every
# provider's list fresh regardless of traffic and prebuilds the live-stations memo, so a
# visitor's request never waits for an agency's feed. Off with LIVE_BACKGROUND=0 (tests, the
# start-up import check). /healthz reports it (Render's health check path: the old instance
# keeps serving until the new one has warmed up).
# ---------------------------------------------------------------------------------------------
def _env_number(name, default, lo, hi):
    """A numeric env knob: the default when unset or not a finite number, clamped to [lo, hi] (a bad
    value must never break the import, a route or the scheduler: G25 A-5)."""
    try:
        v = float(os.environ.get(name, default))
    except (TypeError, ValueError, OverflowError):
        return float(default)
    if v != v or v in (float("inf"), float("-inf")):
        return float(default)
    return float(max(lo, min(hi, v)))


LIVE_BACKGROUND = os.environ.get("LIVE_BACKGROUND", "1") != "0"
LIVE_TICK_SEC = _env_number("LIVE_TICK_SEC", 30, 1, 120)              # between scheduler passes
LIVE_WARM_TICK_SEC = 2.0                                               # while providers are still missing
# Render stops routing to an instance that fails its health check for 15 s and RESTARTS it after 60 s,
# also a running or just restarted one (render.com/docs/health-checks): /healthz may wait for the full
# list only this long after a start, always under 15 s (G25 A-2).
LIVE_WARM_DEADLINE_SEC = _env_number("LIVE_WARM_DEADLINE_SEC", 10, 0, 14)
LIVE_STALL_SEC = 180.0                       # no scheduler pass for max(this, 3 x LIVE_TICK_SEC): stuck (/healthz 503)
LIVE_BUILD_FAIL_MAX = 3                      # this many failed builds in a row: /healthz reports build_failing
LIVE_FETCH_STUCK_SEC = 900.0                 # a list fetch in flight this long is hung (no overall socket deadline)
# Cheap and quick feeds first, the big ones (AODN's WFS, CMEMS's 43 MB index) last, so the
# first partial answers carry the most markers soonest. Unknown sources go last.
LIVE_WARM_ORDER = ["NDBC", "NDBCW", "CDIP", "SMHI", "MI-IE", "CEFAS", "KMA", "SIMCOSTA", "ECAN", "EPA", "HILLTOP",
                   "SPC", "GLOS", "RWS", "QLD", "AusWaves", "AODN", "IOOS", "CMEMS"]
_LIVE_BG = {"started": False, "thread": None, "started_ts": None, "warm_ts": None, "ticks": 0,
            "last_tick_ts": None, "last_tick_s": None, "prebuilds": 0, "errors": 0, "last_error": None,
            "tz_loaded": False, "build_failures": 0}
_LIVE_BG_LOCK = threading.Lock()
_LIVE_STOP = threading.Event()
_LIVE_WAKE = threading.Event()               # set by a provider publish or a request that saw newer lists
_LIVE_EMPTY = _json_payload_and_etag([])     # the answer before anything was built


def _live_wake(*_args):
    _LIVE_WAKE.set()


buoy_sources.add_publish_listener(_live_wake)


def _live_providers_ordered(providers=None):
    providers = get_buoy_providers() if providers is None else providers
    rank = {s: i for i, s in enumerate(LIVE_WARM_ORDER)}
    return sorted(providers, key=lambda p: rank.get(p.source, len(rank)))


def _live_schedule(providers):
    """Queue a refresh for every provider that is due, in LIVE_WARM_ORDER (at boot every provider
    is due, so the first pass is the warm-up; after a scheduler restart fresh lists are left
    alone). A provider whose check raises is skipped and counted, never the others."""
    scheduled = []
    for p in _live_providers_ordered(providers):
        try:
            if p.refresh_due():
                if p.schedule_refresh():
                    scheduled.append(p.source)
        except Exception as exc:
            with _LIVE_BG_LOCK:
                _LIVE_BG["errors"] += 1
                _LIVE_BG["last_error"] = "%s: %s" % (p.source, exc)
            logger.warning("live buoys: scheduling %s failed: %s", p.source, exc)
    return scheduled


def _live_prebuild(providers):
    """Build the live-stations memo for the providers' current snapshots when any of them
    published since the last build. Returns True when a build happened."""
    snaps = [p.snapshot() for p in providers]
    key = _live_memo_key(providers, snaps)
    with _CACHE_LOCK:
        if _LIVE_STATIONS_MEMO["key"] == key:
            return False
    _live_memo_bytes(key, snaps)
    with _LIVE_BG_LOCK:
        _LIVE_BG["prebuilds"] += 1
    return True


def _live_warm(providers):
    """True once every provider has published a list (a failed first fetch counts: it
    published [] and keep-last/retry take over from there)."""
    return all(p.snapshot() is not None for p in providers)


def _live_tick(providers=None):
    """One scheduler pass: schedule due refreshes, prebuild the memo, note the warm-up."""
    providers = get_buoy_providers() if providers is None else providers
    t0 = time.monotonic()
    scheduled = _live_schedule(providers)
    built = False
    try:
        built = _live_prebuild(providers)
        with _LIVE_BG_LOCK:
            _LIVE_BG["build_failures"] = 0
    except Exception as exc:
        with _LIVE_BG_LOCK:
            _LIVE_BG["errors"] += 1
            _LIVE_BG["build_failures"] = _LIVE_BG.get("build_failures", 0) + 1
            _LIVE_BG["last_error"] = "prebuild: %s" % exc
        logger.warning("live buoys: memo prebuild failed: %s", exc)
    if WIND_ENABLED:                              # the wind feeds ride on the same pass (plan section 39)
        try:
            _wind_tick()
        except Exception as exc:
            with _LIVE_BG_LOCK:
                _WIND_BG["errors"] += 1
                _WIND_BG["last_error"] = "tick: %s" % exc
            logger.warning("wind stations: scheduler pass failed: %s", exc)
    try:
        _nwps_tick()                              # the NWPS pointer kept fresh (plan section 59, G41 re-check F-1)
    except Exception as exc:
        logger.warning("NWPS pointer: scheduler pass failed: %s", exc)
    try:
        _swan_tick()                              # the SWAN tables' publish times kept fresh (plan section 64)
    except Exception as exc:
        logger.warning("SWAN probe: scheduler pass failed: %s", exc)
    try:
        _gspec_tick()                             # the GFS spectral table fetched in the background (plan section 77)
    except Exception as exc:
        logger.warning("GFS spectral: scheduler pass failed: %s", exc)
    try:
        _gfs_version_tick()                       # the GFS version behind the calibration factors, once a day
    except Exception as exc:
        logger.warning("GFS version: scheduler pass failed: %s", exc)
    try:
        _gfs_live_tick()                          # the buoys the calibrated table follows, every 30 min
    except Exception as exc:
        logger.warning("GFS calibration, live part: scheduler pass failed: %s", exc)
    try:
        _alerts_tick()                            # the NWS coastal hazards read in the background (plan section 90)
    except Exception as exc:
        logger.warning("coastal alerts: scheduler pass failed: %s", exc)
    warm = _live_warm(providers)
    with _LIVE_BG_LOCK:
        _LIVE_BG["ticks"] += 1
        _LIVE_BG["last_tick_ts"] = time.time()
        _LIVE_BG["last_tick_s"] = time.monotonic() - t0
        if warm and _LIVE_BG["warm_ts"] is None:
            _LIVE_BG["warm_ts"] = time.time()
            if _LIVE_BG["started_ts"] is not None:
                logger.info("live buoys: warm-up complete %.1fs after start (%s)",
                            _LIVE_BG["warm_ts"] - _LIVE_BG["started_ts"],
                            ", ".join("%s %s" % (p.source, len((p.snapshot() or ([],))[0])) for p in providers))
    return {"scheduled": scheduled, "built": built, "warm": warm}


def _live_load_tz():
    """TimezoneFinder, loaded off the request path (the merged list's builds need it)."""
    try:
        get_tz_finder()
        with _LIVE_BG_LOCK:
            _LIVE_BG["tz_loaded"] = True
    except Exception as exc:                    # a build then loads it lazily, as before
        logger.warning("live buoys: TimezoneFinder did not load in the warm-up: %s", exc)


def _live_scheduler_loop():
    """The scheduler thread: the first pass queues every provider's refresh (cheap ones first)
    at once, then TimezoneFinder is loaded while they download; after that a pass runs whenever
    a provider publishes (the wake event) and at least every LIVE_TICK_SEC (LIVE_WARM_TICK_SEC
    until every provider has answered once): it queues the due refreshes and rebuilds the
    merged list. The route only ever serves what this thread built. Nothing raised in here
    ends the loop."""
    tz_loaded = False
    me = threading.current_thread()
    while not _LIVE_STOP.is_set():
        with _LIVE_BG_LOCK:
            if _LIVE_BG["thread"] is not me:     # replaced by a restart (stop + start overlapping a pass)
                return
        _LIVE_WAKE.clear()                      # a publish from here on wakes the next wait
        try:
            out = _live_tick()
        except Exception as exc:
            out = {"warm": False}
            with _LIVE_BG_LOCK:
                _LIVE_BG["errors"] += 1
                _LIVE_BG["last_error"] = "tick: %s" % exc
            logger.exception("live buoys: scheduler tick failed")
        if not tz_loaded:                       # lists published while it loads set the wake event
            _live_load_tz()
            tz_loaded = True
        if _LIVE_STOP.is_set():
            break
        _LIVE_WAKE.wait(LIVE_TICK_SEC if out.get("warm") else LIVE_WARM_TICK_SEC)


def start_live_background():
    """Start the scheduler thread once (idempotent; a dead thread is restarted). Returns
    whether the service is running. No-op when LIVE_BACKGROUND=0."""
    if not LIVE_BACKGROUND:
        return False
    with _LIVE_BG_LOCK:
        t = _LIVE_BG["thread"]
        if t is not None and t.is_alive():
            return True
        _LIVE_STOP.clear()
        t = threading.Thread(target=_live_scheduler_loop, name="live-scheduler", daemon=True)
        _LIVE_BG["thread"] = t
        _LIVE_BG["started"] = True
        if _LIVE_BG["started_ts"] is None:
            _LIVE_BG["started_ts"] = time.time()
        buoy_sources.set_nonblocking(True)
        t.start()
        logger.info("live buoys: background scheduler started (tick %.0fs, workers %s)",
                    LIVE_TICK_SEC, buoy_sources.get_refresh_runner().workers
                    if hasattr(buoy_sources.get_refresh_runner(), "workers") else "?")
    return True


def stop_live_background(timeout=5.0):
    """Tests: stop the scheduler thread and wait for it."""
    _LIVE_STOP.set()
    _LIVE_WAKE.set()
    with _LIVE_BG_LOCK:
        t = _LIVE_BG["thread"]
    if t is not None:
        t.join(timeout)
    with _LIVE_BG_LOCK:
        _LIVE_BG["thread"] = None
        _LIVE_BG["started"] = False
        buoy_sources.set_nonblocking(False)


@app.before_request
def _live_background_start():
    """The service starts with the first request the process serves (Render's health check makes
    that the first seconds after a start) and restarts should its thread ever die. Never at
    import: a gunicorn master that preloads the app forks its workers AFTER the import, and a
    worker inherits the locks the master's threads held but none of the threads (found on the
    test site: the refreshes never ran and the time-zone finder's lock was held forever)."""
    if LIVE_BACKGROUND and not _live_scheduler_alive():
        start_live_background()


def _live_after_fork():
    """In a forked child: none of the parent's background threads exist here, so every lock and
    flag of the service starts clean (buoy_sources resets the providers and the runner itself)."""
    global _LIVE_BG_LOCK, _LIVE_BUILD_LOCK, _TZ_FINDER_LOCK, _CACHE_LOCK, _LIVE_STOP, _LIVE_WAKE, _BUOY_PROVIDERS_LOCK
    global _TIDES_LOCK, _WINDS_LOCK, _WIND_BUILD_LOCK
    gfs_bulletins.STATS.lock = threading.Lock()   # the bulletin counters (plan section 53)
    global _GFS_WINDS_LOCK, _RUN_PROBE_LOCK
    _GFS_WINDS_LOCK = threading.Lock()            # the GFS winds tables (plan section 53)
    _GFS_WINDS_INFLIGHT.clear()
    _RUN_PROBE_LOCK = threading.Lock()            # the run probe's singleflight (G36 B-2)
    _TIDES_LOCK = threading.Lock()                # the tide service resets its own locks (tide_sources)
    global _NWPS_LOCK, _NWPS_FETCH_LOCK
    _NWPS_LOCK = threading.Lock()                 # the NWPS pointer (plan section 59)
    _NWPS_FETCH_LOCK = threading.Lock()           # its one read at a time (G41 A P3-3)
    _NWPS_BG["thread"] = None                     # the parent's background read does not exist here (G41 re-check F-1)
    global _SWAN_LOCK
    _SWAN_LOCK = threading.Lock()                 # the SWAN tables' publish times (plan section 64)
    _SWAN_BG["thread"] = None
    global _GSPEC_LOCK
    _GSPEC_LOCK = threading.Lock()                # the GFS spectral table (plan section 77)
    _GSPEC["thread"] = None
    ALERTS.after_fork()                           # the coastal hazards' lock and reader (plan section 90)
    WEATHER.reset_after_fork()                    # the land weather's locks (plan section 91)
    global _OM_FAILS_LOCK
    _OM_FAILS_LOCK = threading.Lock()             # the browsers' Open-Meteo failure counts (plan section 99)
    _WINDS_LOCK = threading.Lock()              # the wind history service and providers reset their own
    _WIND_BUILD_LOCK = threading.Lock()
    _LIVE_BG_LOCK = threading.Lock()
    _LIVE_BUILD_LOCK = threading.Lock()
    _TZ_FINDER_LOCK = threading.Lock()
    _CACHE_LOCK = threading.Lock()
    _BUOY_PROVIDERS_LOCK = threading.Lock()
    _LIVE_STOP = threading.Event()
    _LIVE_WAKE = threading.Event()
    _LIVE_BG.update(thread=None, started=False, started_ts=None, warm_ts=None, ticks=0, last_tick_ts=None,
                    last_tick_s=None, build_failures=0)


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_live_after_fork)


def _live_scheduler_alive():
    with _LIVE_BG_LOCK:
        t = _LIVE_BG["thread"]
    return t is not None and t.is_alive()


def _rss_kb():
    """Resident set size (and its high-water mark) in KB from /proc, where there is one."""
    out = {}
    try:
        with open("/proc/self/status", encoding="ascii", errors="replace") as fh:
            for line in fh:
                if line.startswith(("VmRSS:", "VmHWM:")):
                    out[line.split(":")[0]] = int(line.split()[1])
    except OSError:
        return None
    return out or None


@app.route("/healthz")
def healthz():
    """Health of the live-buoy service for Render's health check and for diagnosis: per-provider
    state, the memo, the scheduler and the refresh runner. Never cached; triggers no work (the
    first request a process serves starts the service, whichever route it is).

    Render (render.com/docs/health-checks): a deploy's new instance gets traffic once its checks pass;
    a RUNNING instance -- a just restarted one too -- whose checks fail for 15 s gets no traffic and
    after 60 s is restarted. So this answers 200 as soon as the process serves pages and the
    scheduler has completed a pass (partial buoy lists are a normal state: the page polls and shows
    the list it remembers). 503 only: before the first pass; within LIVE_WARM_DEADLINE_SEC (<= 14 s)
    of the start while the served list is still incomplete (a deploy keeps the old instance a little
    longer when the feeds answer fast); when the scheduler has not completed a pass for
    max(LIVE_STALL_SEC, 3 x LIVE_TICK_SEC) ("stalled"); when every refresh worker has been held by one
    fetch for LIVE_FETCH_STUCK_SEC ("fetch_stuck"). Those two are process faults a restart cures.
    "build_failing" (builds failing in a row) is reported but never a 503: its cause is in the data,
    which a restart would meet again."""
    now = time.time()
    providers = get_buoy_providers()
    statuses = [p.status() for p in providers]        # on the providers' own clock
    with _LIVE_BG_LOCK:
        bg = dict(_LIVE_BG)
    current_key = _live_memo_key(providers, [p.snapshot() for p in providers])
    with _CACHE_LOCK:
        memo_key = _LIVE_STATIONS_MEMO.get("key")
        memo_built = _LIVE_STATIONS_MEMO.get("built_ts")
        memo_build_s = _LIVE_STATIONS_MEMO.get("build_s")
        memo_bytes = len(_LIVE_STATIONS_MEMO.get("payload") or "")
    missing = [s["source"] for s in statuses if s["version"] is None]
    warm = not missing
    served_complete = bool(memo_key) and all(v is not None for _, v in memo_key)
    started_ts = bg.get("started_ts")
    deadline_passed = started_ts is not None and (now - started_ts) >= LIVE_WARM_DEADLINE_SEC
    # A scheduler that has not completed a pass for LIVE_STALL_SEC is stuck (passes run at least every
    # LIVE_TICK_SEC): the lists freeze while the route keeps answering, so say so.
    last_pass = bg.get("last_tick_ts") or started_ts
    stall_sec = max(LIVE_STALL_SEC, 3 * LIVE_TICK_SEC)
    stalled = bool(LIVE_BACKGROUND and last_pass is not None and (now - last_pass) > stall_sec)
    # Reported, never a 503: a build that keeps failing comes from the DATA (a feed's odd record); a restart
    # meets the same data, so Render would restart the whole site in a loop (G25 re-check N-1).
    build_failing = bg.get("build_failures", 0) >= LIVE_BUILD_FAIL_MAX
    runner = buoy_sources.get_refresh_runner()
    # Every refresh worker held by a fetch that has run for LIVE_FETCH_STUCK_SEC (a slow-drip feed: the read
    # timeout is per read, not overall): no list can refresh any more; a restart frees them (re-check N-7).
    workers = getattr(runner, "workers", 0) or 0
    stuck = sum(1 for s in statuses if (s.get("in_flight_s") or 0) > LIVE_FETCH_STUCK_SEC)
    fetch_stuck = bool(workers) and stuck >= workers
    passed_once = bool(bg.get("ticks"))
    if not LIVE_BACKGROUND:
        ok = True
    else:
        ok = (passed_once and not stalled and not fetch_stuck
              and ((warm and served_complete) or deadline_passed))
    body = {
        "ok": ok,
        "warm": warm,
        "missing": missing,
        "background": LIVE_BACKGROUND,
        "scheduler_alive": _live_scheduler_alive(),
        "stalled": stalled,
        "build_failing": build_failing,
        "fetch_stuck": fetch_stuck,
        "build_failures": bg.get("build_failures", 0),
        "uptime_s": round(now - started_ts, 1) if started_ts else None,
        "warm_after_s": (round(bg["warm_ts"] - started_ts, 1) if bg.get("warm_ts") and started_ts else None),
        "ticks": bg.get("ticks"), "last_tick_age_s": (round(now - bg["last_tick_ts"], 1) if bg.get("last_tick_ts") else None),
        "last_tick_s": (round(bg["last_tick_s"], 3) if bg.get("last_tick_s") is not None else None),
        "prebuilds": bg.get("prebuilds"), "errors": bg.get("errors"), "last_error": bg.get("last_error"),
        "tz_loaded": tz_finder is not None,
        "providers": statuses,
        "memo": {"age_s": round(now - memo_built, 1) if memo_built else None,
                 "build_s": round(memo_build_s, 3) if memo_build_s is not None else None,
                 "bytes": memo_bytes,
                 "sources": sum(1 for k in (memo_key or ()) if k[1] is not None),
                 "current": memo_key == current_key, "complete": served_complete},
        "runner": {"waiting": getattr(runner, "waiting", None), "running": getattr(runner, "running", None),
                   "workers": getattr(runner, "workers", None)},
        "rss_kb": _rss_kb(),
        "time": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "gfs": {"bulletins": _bull_health(), "winds": _gfs_winds_health(), "run": _run_health(),
                "spectral": _gspec_health(),      # sections 53 and 77: reported only
                "calib": _gfs_calib_stations(), "version": _gfs_version_health(), "live": _gfs_live_health(),
                "period": _gfs_period_stations()},
        "wind": _wind_health(now),                # the wind feeds (section 39): reported, never part of `ok`
        "tls": _tls_health(),                     # section 57: the trust list in use; reported only
        "nwps": _nwps_health(),                   # section 59: the NWPS tables' pointer; reported only
        "swan": _swan_health(),                   # section 64: the SWAN tables' publish times; reported only
        "alerts": _alerts_health(),               # section 90: the NWS coastal hazards; reported only
        "rrfs": (dict(RRFS.health(), enabled=True) if _rrfs_wind_on() else {"enabled": False}),  # section 99
        "weather": _weather_health(),             # section 91: land weather (Open-Meteo, NWS); reported only
    }
    resp = jsonify(body)
    resp.status_code = 200 if ok else 503
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["CDN-Cache-Control"] = "no-store"
    return resp


@app.route("/api/buoys/<path:bid>/latest")
def api_buoys_latest(bid):
    src = (bid.split(":", 1)[0] or "").lower() if ":" in bid else ""
    local = bid.split(":", 1)[1] if ":" in bid else bid
    for p in get_buoy_providers():
        if p.source.lower() == src:
            if LIVE_BACKGROUND and p.snapshot() is None:
                # Its list is still loading after a start: the page drew this marker from the list it
                # remembers. Never hold a request thread for the feed (G25 A-1): the page retries.
                p.schedule_refresh()
                resp = jsonify({"id": bid, "source": p.source, "error": "The buoy list is still loading.",
                                "retry": True})
                resp.status_code = 503
                resp.headers["Retry-After"] = "5"
                resp.headers["Cache-Control"] = "no-store"
                resp.headers["CDN-Cache-Control"] = "no-store"
                return resp
            try:
                # a provider that keeps its windows' answers a few minutes takes the refresh button's
                # "ask again" (section 63: NDBCW, GLOS, IOOS); the others answer from their list
                d = p.detail(local, fresh_s=_refresh_s()) if getattr(p, "detail_fresh", False) else p.detail(local)
            except Exception:
                d = {"latest": None, "recent": []}
            return _json_cached({"id": bid, "source": p.source,
                                 # a provider may name the data's own operator (IOOS: the regional association)
                                 "attribution_text": d.get("attribution_text") or p.attribution_text,
                                 "capabilities": dict(p.capabilities),
                                 "latest": d.get("latest"),
                                 "recent": d.get("recent", [])}, max_age=300)
    return jsonify({"id": bid, "error": "unknown source"}), 404


@app.route("/api/buoys/<path:bid>/components")
def api_buoys_components(bid):
    """Directional-spectrum partitions + spectrum for spectra-capable buoys (AODN).
    Reuses the NDBC partition algorithm so the frontend can render it identically."""
    src = (bid.split(":", 1)[0] or "").lower() if ":" in bid else ""
    local = bid.split(":", 1)[1] if ":" in bid else bid
    for p in get_buoy_providers():
        if p.source.lower() == src:
            spec = None
            if hasattr(p, "spectrum"):
                fresh_s = _refresh_s()
                if fresh_s is not None and not _SPECTRA_REFRESH.acquire(False):
                    return _spectra_busy(bid)
                try:
                    spec = p.spectrum(local, fresh_s=fresh_s)
                except Exception:
                    spec = None
                finally:
                    if fresh_s is not None:
                        _SPECTRA_REFRESH.release()
            if not spec or not spec.get("steps"):
                return jsonify({"id": bid, "error": "no spectra for this buoy"}), 404
            freqs = spec["freqs"]
            steps = spec["steps"]
            df = _bin_widths(freqs)

            def partition(step):
                return _partition_spectrum_v2(
                    freqs, step["energy"],
                    directions=step["alpha1"], directions2=step["alpha2"],
                    r1_values=step["r1"], r2_values=step["r2"], sep_freq=None,
                )

            def part_obj(c):
                return {"hs_m": c["height_m"], "period_s": c["peak_period_sec"],
                        "dir_deg": c["direction_deg"]} if c else None

            # Over-time NDBC-style summary: dominant swell + dominant wind-sea per step.
            summary = []
            for step in steps:
                comps = partition(step)
                sw = next((c for c in comps if c["type"] == "swell"), None)
                ws = next((c for c in comps if c["type"] == "wind sea"), None)
                m0 = sum(e * w for e, w in zip(step["energy"], df))
                summary.append({
                    "time_utc": step["time_utc"],
                    "hs_m": round(4.0 * math.sqrt(max(m0, 0.0)), 2),
                    "swell": part_obj(sw),
                    "windsea": part_obj(ws),
                })

            latest = steps[-1]
            a1 = latest["alpha1"]
            density = latest["energy"]
            components = partition(latest)
            total_m0 = sum(e * w for e, w in zip(density, df))
            total_hs_m = 4.0 * math.sqrt(max(total_m0, 0.0))
            result = {
                "id": bid,
                "source": p.source,
                "attribution_text": p.attribution_text,
                "timestamp_utc": latest["time_utc"],
                "total_height_ft": round(total_hs_m * 3.28084, 1),
                "total_height_m": round(total_hs_m, 2),
                "components": components,
                "summary": list(reversed(summary)),         # newest first
                "spectrum": [
                    {
                        "frequency_hz": round(f, 4),
                        "period_sec": round(1.0 / f, 2) if f else None,
                        "density_m2_per_hz": round(e, 5),
                        "direction_deg": (round(a1[i]) if i < len(a1) and a1[i] is not None else None),
                    }
                    for i, (f, e) in enumerate(zip(freqs, density))
                ],
            }
            return _json_cached(result, max_age=900)
    return jsonify({"id": bid, "error": "unknown source"}), 404


if __name__ == "__main__":
    # Honor $PORT when set (dev tooling / managed runners); default to 5000 locally.
    # Production uses gunicorn, so this block is dev-only.
    port = int(os.environ.get("PORT", 5000))
    app.run(debug=True, port=port, use_reloader=False)
