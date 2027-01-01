"""Sea surface temperature tiles job (plan section 44): the newest NASA JPL MUR SST v4.1 day -> R2 under sst/v1/.

Source: MUR v4.1 (GHRSST L4, doi:10.5067/GHGMR-4FJ04), one NetCDF-4 file per day (~700-750 MB, nominal 09Z, out ~26 h
after it), from NASA PO.DAAC (section 107): the day list from CMR (public), the file from PO.DAAC's archive behind a
NASA Earthdata login (EARTHDATA_USERNAME / EARTHDATA_PASSWORD), its public .md5 checked. Fallback: NOAA CoastWatch's
ERDDAP /files/ mirror (anonymous; switched off for jplMURSST41 since 2026-11-18, kept in case it returns). Free and
redistributable; credit "NASA JPL MUR SST v4.1 via NASA PO.DAAC". The tiles (sst_tiles.py) and the layout:
  sst/v1/<YYYYMMDD>/<BUILD>/t0.png               the whole globe at 0.25 deg (1440 x 721)        (immutable)
  sst/v1/<YYYYMMDD>/<BUILD>/t1/<lat0>_<lon0>.png 0.05 deg, 20-deg cells (402 x 402)               (immutable)
  sst/v1/<YYYYMMDD>/<BUILD>/t2/<lat0>_<lon0>.png 0.01 deg, 5-deg cells (502 x 502)                (immutable)
  (BUILD = the build's start time, YYYYMMDDTHHMMSSZ: a tile's bytes depend on its cell's lo / hi in the manifest that
  names it, so a day built again (--force, a code fix, ERDDAP's revision of the day) never reuses a cached key; G31a F2)
  sst/v1/<YYYYMMDD>/stats-<published>.json, manifest-<published>.json                       (immutable)
  sst/v1/latest.json  -> {format, day, run, manifest, published_utc, complete}   (max-age=300, written LAST)
  sst/v1/failed/<YYYYMMDD>.json, sst/v1/stale-alarm.json, sst/v1/source-alarm.json
Exit codes: 0 published / nothing new / a passing outage while the live day is fresh; 1 failure (a download or build
error, recorded with a back-off; a stale live day; a structural PO.DAAC error - 401/403/404, "not accessible", no
credentials - even when the fallback carried the run; each alarm at most once in STALE_ALARM_EVERY_H); 2 bad arguments.
"""
import argparse
import base64
import hashlib
import http.cookiejar
import json
import math
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import encode as E       # noqa: E402  (PNG writer)
import publish as P      # noqa: E402  (Store, R2 client, cache policies, redact)
import sst_tiles as T    # noqa: E402
import sst_shift as SH   # noqa: E402  (the anomaly's 1991-2020 baseline shift)
import sst_qc as Q        # noqa: E402  (the anomaly's checks: MUR jumps vs. OISST, the freezing cap; G103)

PREFIX = "sst/v1"
FORMAT = "sst-v1"
COLLECTION = "MUR-JPL-L4-GLOB-v4.1"
CMR = ("https://cmr.earthdata.nasa.gov/search/granules.json?short_name=" + COLLECTION +
       "&sort_key=-start_date&page_size=10")
PODAAC = "https://archive.podaac.earthdata.nasa.gov/podaac-ops-cumulus-protected/" + COLLECTION
PODAAC_MD5 = "https://archive.podaac.earthdata.nasa.gov/podaac-ops-cumulus-public/" + COLLECTION
URS = "https://urs.earthdata.nasa.gov"   # the only host ever sent the Earthdata login
ERDDAP = "https://coastwatch.pfeg.noaa.gov/erddap/files/jplMURSST41"
LISTING = ERDDAP + "/.csv"
FILE_RE = re.compile(r"^(\d{8})090000-JPL-L4_GHRSST-SSTfnd-MUR-GLOB-v02\.0-fv04\.1\.nc$")
FILE_TAIL = "090000-JPL-L4_GHRSST-SSTfnd-MUR-GLOB-v02.0-fv04.1.nc"     # a day's file: <YYYYMMDD> + FILE_TAIL
UA = "allshoresurf.com sst tiles (https://allshoresurf.com)"
SOURCE = {"name": "NASA JPL MUR SST v4.1 (GHRSST L4)", "doi": "10.5067/GHGMR-4FJ04",
          "url": "https://podaac.jpl.nasa.gov/dataset/MUR-JPL-L4-GLOB-v4.1",
          "via": "NASA PO.DAAC (" + COLLECTION + ")",
          "credit": "SST: NASA JPL MUR v4.1 (doi:10.5067/GHGMR-4FJ04) via NASA PO.DAAC; tiled by Allshore Surf"}
SOURCE_ERDDAP = dict(SOURCE, via="NOAA CoastWatch ERDDAP (jplMURSST41)",
                     credit="SST: NASA JPL MUR v4.1 (doi:10.5067/GHGMR-4FJ04) via NOAA CoastWatch ERDDAP; tiled by Allshore Surf")
MAX_FILE_BYTES = 1_500_000_000          # a day is ~750 MB; anything far larger is not a MUR day
MIN_FILE_BYTES = 300_000_000
SIZE_SLACK = 0.10                       # CMR's granule_size (MiB, rounded) vs the archive's Content-Length
DOWNLOAD_TRIES = 4
DOWNLOAD_DEADLINE_S = 40 * 60           # well inside the workflow's 60 minutes: a slow mirror is a recorded failure (G31a F3)
CELL_WORKERS = 4
UPLOAD_WORKERS = 8
UPLOAD_BACKLOG = 64
KEEP_DAYS = 3
STALE_DAYS = 3                          # a live day older than this is an outage (MUR or its source); section 107: 4 -> 3
STALE_ALARM_EVERY_H = 12
FAILED_RETRY_AFTER_S = 50 * 60         # under the hourly tick: a failure at hh:05:54 is tried again at the next hh:05:31
                                        # (3600 s skipped it by seconds and cost two hours: 2026-11-27, section 108c)
FAILED_MAX_ATTEMPTS = 6
NOTREADY_WARN = 6                       # hourly ticks in a row of a day PO.DAAC lists but will not serve: one mail (~6 h)
LOGIN_WARN = 4                          # ... when the live day is refused too (all of PO.DAAC, or the login): one mail (~2-3 h).
                                        # 2 mailed for outages that the third tick found over (2026-11-29, 12-04, 2027-01-01)
PNG = "image/png"
JSON = "application/json"


def _summary(line):
    print(line)
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")


# ---------------------------------------------------------------- keys
def day_dir(day):
    return f"{PREFIX}/{day}"


def latest_key():
    return f"{PREFIX}/latest.json"


def build_dir(day, build_id):
    return f"{day_dir(day)}/{build_id}"


def tile_key(day, tier, name=None, build_id=None, product=None):
    """product None: the temperature; "anom": the anomaly, in its own folder beside it (pruned with its day)."""
    base = build_dir(day, build_id) + (f"/{product}" if product else "")
    return f"{base}/t0.png" if tier == "t0" else f"{base}/{tier}/{name}.png"


def manifest_key(day, published):
    return f"{day_dir(day)}/manifest-{published.replace('-', '').replace(':', '')}.json"


def stats_key(day, published):
    return f"{day_dir(day)}/stats-{published.replace('-', '').replace(':', '')}.json"


def notready_key(day):
    return P.notready_key(day, PREFIX)


def failed_key(day):
    return f"{PREFIX}/failed/{day}.json"


def stale_key():
    return f"{PREFIX}/stale-alarm.json"


def iso_day(day):
    return f"{day[:4]}-{day[4:6]}-{day[6:]}"


# ---------------------------------------------------------------- the source
def _get(url, headers=None, timeout=120):
    req = urllib.request.Request(url, headers=dict({"User-Agent": UA}, **(headers or {})))
    return urllib.request.urlopen(req, timeout=timeout)


def parse_listing(text):
    """ERDDAP's files/.csv listing -> [(day YYYYMMDD, file name, bytes)] for MUR day files, oldest first."""
    out = []
    for line in text.splitlines():
        parts = line.split(",")
        if len(parts) < 3:
            continue
        m = FILE_RE.match(parts[0].strip())
        if not m:
            continue
        try:
            size = int(parts[2])
        except ValueError:
            continue
        out.append((m.group(1), parts[0].strip(), size))
    return sorted(out)


def listing(get=_get):
    """ERDDAP's day files (the fallback source)."""
    with get(LISTING, timeout=90) as r:
        return parse_listing(r.read().decode("utf-8", "replace"))


class SourceError(Exception):
    """A source problem; `structural` = it will not pass by itself (a moved or switched-off file, a refused login)."""

    def __init__(self, message, structural=False):
        super().__init__(message)
        self.structural = structural


def is_structural(exc):
    """401 / 403 / 404 / 410 from any URL of a source, ERDDAP's "not accessible via /files/", missing credentials or a
    listing with no MUR day: the source changed (section 107: ERDDAP's /files/ 404 went unnoticed for 4 days)."""
    if getattr(exc, "structural", False):
        return True
    if isinstance(exc, urllib.error.HTTPError) and exc.code in (401, 403, 404, 410):
        return True
    return "not accessible" in str(exc).lower()


_QUERY_RE = re.compile(r"\?[^\s'\"<>]*")


def clean(exc, secrets=()):
    """Error text safe to print and store: no query strings (PO.DAAC's S3 links carry signed tokens, URS's carry the
    OAuth state) and never a credential."""
    s = _QUERY_RE.sub("?...", f"{exc.__class__.__name__}: {exc}")
    for v in secrets:
        if v:
            s = s.replace(v, "<redacted>")
    return s


def parse_cmr(text):
    """CMR's granules.json -> [(day YYYYMMDD, file name, approximate bytes)] for MUR day files, oldest first. CMR's
    granule_size is in MiB and rounded; the exact size is the archive's Content-Length at download time."""
    try:
        entries = json.loads(text)["feed"]["entry"]
    except (ValueError, KeyError, TypeError) as exc:
        raise SourceError(f"CMR answer is not a granule list ({exc.__class__.__name__})")
    out = []
    for e in entries:
        name = str(e.get("title") or e.get("producer_granule_id") or "") + ".nc"
        m = FILE_RE.match(name)
        if not m:
            continue
        try:
            size = int(float(e["granule_size"]) * 1024 * 1024)
        except (KeyError, TypeError, ValueError):
            continue
        out.append((m.group(1), name, size))
    if not out:
        raise SourceError(f"CMR lists {len(entries)} granules of {COLLECTION}, none a MUR day file", structural=True)
    return sorted(set(out))


def cmr_listing(get=_get):
    """PO.DAAC's newest MUR days from CMR (public, no login)."""
    with get(CMR, timeout=90) as r:
        return parse_cmr(r.read().decode("utf-8", "replace"))


class _UrsLogin(urllib.request.BaseHandler):
    """Adds the Earthdata login to requests for URS itself (https, exact host) and to nothing else. As an UNREDIRECTED
    header it is never copied onto the redirect that follows (to the archive, or to S3, which refuses a second
    authorization next to its signed URL)."""
    handler_order = 400

    def __init__(self, user, password):
        self._auth = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()

    def https_request(self, req):
        u = urllib.parse.urlsplit(req.full_url)
        if u.scheme == "https" and u.hostname == urllib.parse.urlsplit(URS).hostname and u.port in (None, 443):
            req.add_unredirected_header("Authorization", self._auth)
        return req


def earthdata_get(user, password, handlers=()):
    """-> get(url, headers=None, timeout=...) through one urllib opener for PO.DAAC's login chain: archive -> 302 URS
    (Basic login, app_type=401) -> 302 archive /login (sets the session cookie) -> archive -> 307 S3 (signed URL).
    The login goes to URS only (_UrsLogin); the cookie jar carries the session; a refused login is URS's 401
    (structural). `handlers`: tests' fake HTTPS."""
    if not user or not password:
        raise SourceError("EARTHDATA_USERNAME / EARTHDATA_PASSWORD not set", structural=True)
    opener = urllib.request.build_opener(_UrsLogin(user, password),
                                         urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()), *handlers)

    def get(url, headers=None, timeout=120):
        req = urllib.request.Request(url, headers=dict({"User-Agent": UA}, **(headers or {})))
        return opener.open(req, timeout=timeout)
    return get


def earthdata_from_env(env=None):
    env = os.environ if env is None else env
    return earthdata_get(env.get("EARTHDATA_USERNAME", "").strip(), env.get("EARTHDATA_PASSWORD", ""))


def podaac_md5(name, get=_get, log=print):
    """The day's MD5 from PO.DAAC's public bucket, or None (best effort: Content-Length still checks the transfer)."""
    try:
        with get(f"{PODAAC_MD5}/{name}.md5", timeout=60) as r:
            text = r.read(4096).decode("ascii", "replace")
    except Exception as exc:                                           # noqa: BLE001
        log(f"no MD5 for {name}: {clean(exc)}")
        return None
    m = re.match(r"\s*([0-9a-fA-F]{32})\b", text)
    return m.group(1).lower() if m else None


class DeadlineExceeded(Exception):
    pass


def _content_length(r):
    headers = getattr(r, "headers", None)
    v = headers.get("Content-Length") if headers is not None else None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def download(name, size, dest, get=_get, tries=DOWNLOAD_TRIES, log=print, deadline_s=None, clock=time.monotonic,
             url=None, exact=True, md5=None, start=None):
    """Stream the day's file to `dest`, one whole request per try: ERDDAP answers every Range request on /files/ with
    416 ("Don't try to connect to .nc files as if they were local files", G31a F1), so a cut transfer starts again from
    byte 0 (a day takes ~10 s on GitHub's runner). `exact`: the result must be exactly the listed `size` (ERDDAP);
    else (PO.DAAC, whose CMR size is approximate) exactly the response's Content-Length, which must be a MUR-day size
    within SIZE_SLACK of `size`. With `md5` the bytes must hash to it. Past `deadline_s` (counted from `start`, so a
    fallback shares the first source's time) the download is given up: a recorded failure with its back-off, never
    the workflow's 60-minute kill (G31a F3). A structural HTTP error (401/403/404) is not retried."""
    if not (MIN_FILE_BYTES <= size <= MAX_FILE_BYTES):
        raise ValueError(f"{name}: listed size {size} is not a MUR day")
    deadline_s = DOWNLOAD_DEADLINE_S if deadline_s is None else deadline_s
    url = url or f"{ERDDAP}/{name}"
    start = clock() if start is None else start
    last, have, want = None, 0, size
    for attempt in range(1, tries + 1):
        have = 0
        try:
            if clock() - start > deadline_s:
                raise DeadlineExceeded(f"{name}: not downloaded within {deadline_s} s")
            with get(url, timeout=300) as r, open(dest, "wb") as fh:
                if not exact:
                    want = _content_length(r)
                    if want is None:
                        raise IOError("no Content-Length")
                    if not (MIN_FILE_BYTES <= want <= MAX_FILE_BYTES) or abs(want - size) > SIZE_SLACK * size:
                        raise ValueError(f"{name}: Content-Length {want} is not a MUR day near the listed {size}")
                h = hashlib.md5(usedforsecurity=False) if md5 else None
                while True:
                    if clock() - start > deadline_s:
                        raise DeadlineExceeded(f"{name}: not downloaded within {deadline_s} s ({have} of {want} bytes)")
                    chunk = r.read(1 << 22)
                    if not chunk:
                        break
                    fh.write(chunk)
                    if h is not None:
                        h.update(chunk)
                    have += len(chunk)
                    if have > want:
                        raise ValueError(f"{name}: more bytes than {'listed' if exact else 'its Content-Length'}")
            if have != want:
                last = IOError(f"ended at {have} of {want} bytes")
            elif h is not None and h.hexdigest() != md5:
                last = IOError(f"MD5 {h.hexdigest()} is not PO.DAAC's {md5}")
            else:
                return dest
        except (DeadlineExceeded, ValueError):
            raise
        except Exception as exc:                                       # noqa: BLE001 - resets, timeouts, HTTP errors
            if is_structural(exc):
                raise
            last = exc
        log(f"download attempt {attempt} stopped at {have} of {want} bytes: {clean(last)}")
        if attempt < tries:
            time.sleep(min(30, 5 * attempt))
    raise IOError(f"{name}: {have} of {want} bytes after {tries} tries ({clean(last)})")


def read_mur(path, day, geo=None, anomaly=False, log=print):
    """-> (sst raw int16, mask int8), both north-up, after checking the file is the expected MUR day on `geo`'s lattice
    (MUR: 100 pixels per degree; tests write smaller files). anomaly: a third array, MUR's sst_anomaly (raw int16,
    deg C = raw / 1000; vs. MUR's 2003-2014 day-of-year average), or None when the file has none usable (logged: the
    day is then published without its anomaly)."""
    import h5py                                                        # the job env only (pinned)
    geo = geo or T.Geo()
    d = 1.0 / geo.px
    with h5py.File(path, "r") as f:
        sst_v, mask_v, lat, lon = f["analysed_sst"], f["mask"], f["lat"][:], f["lon"][:]
        if sst_v.shape != (1, geo.rows, geo.cols) or mask_v.shape != sst_v.shape:
            raise ValueError(f"unexpected shape {sst_v.shape}")
        if not (abs(lat[0] + 90 - d) < 1e-4 and abs(lat[-1] - 90 + d) < 1e-4 and abs(lon[0] + 180 - d) < 1e-4 and abs(lon[-1] - 180.0) < 1e-4):
            raise ValueError("unexpected lat/lon axes")
        a = sst_v.attrs
        if not (abs(float(a["scale_factor"][0]) - 0.001) < 1e-12 and abs(float(a["add_offset"][0]) - 298.15) < 1e-9 and int(a["_FillValue"][0]) == T.NONE):
            raise ValueError("unexpected analysed_sst scaling")
        t = int(f["time"][0])
        when = datetime(1981, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=t)
        if when.strftime("%Y%m%d%H") != day + "09":
            raise ValueError(f"file time {when.isoformat()} is not {day} 09Z")
        sst = np.ascontiguousarray(sst_v[0][::-1])
        mask = np.ascontiguousarray(mask_v[0][::-1])
        if not anomaly:
            return sst, mask
        anom = None
        why = anomaly_problem(f, sst_v.shape)
        if why:
            log(f"no anomaly for {day}: {why}")
        else:
            anom = np.ascontiguousarray(f["sst_anomaly"][0][::-1])
    return sst, mask, anom


def anomaly_problem(f, shape):
    """Why the file's sst_anomaly cannot be used (None: it can): MUR documents it as int16, scale 0.001, offset 0, fill
    -32768, on the analysed_sst grid."""
    if "sst_anomaly" not in f:
        return "the file has no sst_anomaly"
    v = f["sst_anomaly"]
    a = v.attrs
    try:
        scale = float(np.ravel(a["scale_factor"])[0])
        off = float(np.ravel(a.get("add_offset", [0.0]))[0])
        fill = int(np.ravel(a["_FillValue"])[0])
    except (KeyError, TypeError, ValueError) as exc:
        return f"sst_anomaly attributes unreadable ({exc.__class__.__name__})"
    if v.shape != shape or v.dtype != np.int16:
        return f"sst_anomaly is {v.dtype} {v.shape}"
    if abs(scale - 0.001) > 1e-12 or abs(off) > 1e-9 or fill != T.NONE:
        return f"sst_anomaly scale {scale}, offset {off}, fill {fill}"
    return None


def read_day(path, day):
    """The job's reader: the temperature, the mask and the anomaly; when the file has no usable anomaly, a 4th item
    says why (main hands it to build, which records it in the stats and the run summary)."""
    said = []
    out = read_mur(path, day, anomaly=True, log=said.append)
    for m in said:
        print(m)
    return out + ("; ".join(said),) if out[2] is None else out


# ---------------------------------------------------------------- the build
class Uploads:
    """PUTs running behind the build (the frames job's rule: each future asked done() ONCE; the first failure stops the
    build; at most `backlog` trail it). With store None nothing is sent (a dry run); `local` writes files instead."""

    def __init__(self, store=None, local=None, workers=UPLOAD_WORKERS, backlog=UPLOAD_BACKLOG):
        self.store, self.local, self.backlog, self.pending = store, local, backlog, []
        self.pool = ThreadPoolExecutor(workers) if store is not None else None
        self.count = self.bytes = 0

    def put(self, key, body, ctype=PNG, cache=P.IMMUTABLE):
        self.count += 1
        self.bytes += len(body)
        if self.local is not None:
            path = os.path.join(self.local, *key.split("/"))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as fh:
                fh.write(body)
        if self.pool is not None:
            self.pending.append(self.pool.submit(self.store.put, key, body, ctype, cache))
            self.drain(self.backlog)

    def drain(self, limit=0):
        keep = []
        for f in self.pending:
            if f.done():
                f.result()
            else:
                keep.append(f)
        self.pending[:] = keep
        while len(self.pending) > limit:
            self.pending.pop(0).result()

    def close(self):
        for f in self.pending:
            f.cancel()
        if self.pool is not None:
            self.pool.shutdown(wait=False, cancel_futures=True)


def t0_grid(geo):
    """t0's geometry: at MUR's 100 pixels per degree, the overlay frames' grid (run.GRID_FULL) exactly."""
    res = geo.res(T.T0_STEP)
    return {"cols": 360 * geo.px // T.T0_STEP, "rows": 180 * geo.px // T.T0_STEP + 1, "lon0": -180.0, "lat0": 90.0,
            "dlon": res, "dlat": -res, "registration": "center", "lon_periodic": True}


def _cut(val, geo, day, build_id, uploads, pool, off, rng, product=None, keep_t1=False, log=print, t0=None):
    """The three tiers of one value grid (raw int16 after value_grid / mask_like; `off` deg C at raw 0) -> (tiers,
    tier0 entry, stats, t1 nodes before their fill when keep_t1). Cells go up as they are made; t0 last."""
    tiers, stats, kept = [], {}, None
    for tier in T.TIERS:
        name, step, cell = tier["name"], tier["step"], tier["cell"]
        nodes = None
        if step > 1:
            nodes, land = T.node_means(val, geo, step, off)
            if keep_t1 and step == 5:
                kept = nodes.copy()
            nfilled = T.node_fill(nodes, land)

        def one(c, step=step, cell=cell, nodes=nodes):
            lat0, lon0 = c
            if nodes is None:
                v, filled = T.t2_cell(val, geo, lat0, lon0, cell, off)
            else:
                v, filled = T.node_cell(nodes, geo, step, lat0, lon0, cell), 0
            if not np.isfinite(v).any():
                return None
            lo, hi = T.cell_range(v)
            return c, lo, hi, E.to_png(T.quantize(v, lo, hi)), filled

        cells, nbytes, filled_px, steps_ = {}, 0, 0, []
        for r in pool.map(one, T.cell_names(cell)):
            if r is None:
                continue
            (lat0, lon0), lo, hi, png, filled = r
            cname = T.cell_name(lat0, lon0)
            uploads.put(tile_key(day, name, cname, build_id, product), png)
            cells[cname] = [lo, hi, len(png)]
            nbytes += len(png)
            filled_px += filled
            steps_.append((hi - lo) / 254.0)
        if not cells:
            raise ValueError(f"{product or 'sst'} {name}: no cell has a value")
        n = cell * geo.px // step
        tiers.append({"name": name, "cell": cell, "res": geo.res(step), "px": n, "apron": 1,
                      "dir": f"{build_dir(day, build_id)}/{product + '/' if product else ''}{name}", "cells": cells})
        stats[name] = {"cells": len(cells), "bytes": nbytes, "max_step_c": round(max(steps_), 4),
                       "mean_step_c": round(float(np.mean(steps_)), 4),
                       "filled": filled_px if step == 1 else nfilled}
        log(f"{product or 'sst'} {name}: {len(cells)} cells, {nbytes / 1e6:.1f} MB, max step {max(steps_):.4f} C"
            f"{' (%.0f s)' % (time.time() - t0) if t0 else ''}")
    n0, l0 = T.node_means(val, geo, T.T0_STEP, off)
    f0 = T.node_fill(n0, l0)
    lo, hi = rng
    png0 = E.to_png(T.quantize(n0, lo, hi))
    key0 = tile_key(day, "t0", build_id=build_id, product=product)
    uploads.put(key0, png0)
    fin = np.isfinite(n0)
    stats["t0"] = {"bytes": len(png0), "filled": f0, "nodes": int(fin.sum()),
                   "clamped_low": int((n0[fin] < lo).sum()), "clamped_high": int((n0[fin] > hi).sum()),
                   "min_c": round(float(np.nanmin(n0)), 3), "max_c": round(float(np.nanmax(n0)), 3)}
    log(f"{product or 'sst'} t0: {len(png0) / 1e3:.0f} KB{' (%.0f s)' % (time.time() - t0) if t0 else ''}")
    grid = t0_grid(geo)
    if (grid["rows"], grid["cols"]) != n0.shape:
        raise ValueError("t0 grid does not match its nodes")
    return tiers, {"key": key0, "lo": lo, "hi": hi, "grid": grid}, stats, kept


def build(day, arrays, uploads, geo=None, file_name=None, log=print, build_id=None, source=None, shift=None,
          shift_required=False, shift_why=None, anomaly_note=None, qc=None):
    """Tiles of one day from its north-up [sst, mask] or [sst, mask, anomaly] -> the manifest (pointer not written).
    The list is emptied (the caller keeps no reference, so the mask's ~650 MB go once the value grid is made: G31a F8)
    and the arrays are turned into value grids in place. The lattice follows the arrays (MUR: 100 pixels per degree).
    Tiles go under their own build directory (see the layout).
    The anomaly (the SST layer's "Anomalies" box), when the day has one: MUR's sst_anomaly on the temperature's own
    pixels, moved onto NOAA's 1991-2020 normal by `shift` (sst_shift.Shift); the manifest's "anomaly" block lists its
    tiers. Without a shift it is left out when `shift_required` (a live run: the site shows one baseline only), else
    built against MUR's own 2003-2014 average and labelled so (dry runs, tests). The anomaly is optional: any failure
    on its side leaves it out with a note (stats["notes"], stats["anomaly_missing"]) and the temperature is published.
    `shift_why`: why there is no shift (sst_shift.load_status); `anomaly_note`: why the file has no anomaly.
    The anomaly's checks (sst_qc, G103): the freezing cap always; the jump check when `qc` (a dict: "ref" an
    sst_qc.Ref or None, "oisst" an OISST field or None, "oisst_day", "why" when either is missing) has both. The check
    runs on the temperature's t0 nodes whether or not the day has an anomaly; stats["anomaly_qc"] says what it did.
    qc["next_ref"]: the reference to store for the next day, or None to keep the stored one (the check did not run
    although a reference exists: a skipped day must not become the reference)."""
    sst, mask = arrays[0], arrays[1]
    anom = arrays[2] if len(arrays) > 2 else None
    arrays.clear()
    build_id = build_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    px = sst.shape[1] // 360
    geo = geo or T.Geo(px)
    if sst.shape != (geo.rows, geo.cols):
        raise ValueError(f"grid {sst.shape} is not a {geo.px}-per-degree lattice")
    t0 = time.time()
    counts = T.value_grid(sst, mask)
    del mask
    stats = {"day": day, "pixels": counts, "tiers": {}}
    notes = []
    flag, aq = None, {}
    if qc is not None:
        qc["next_ref"] = None
        try:
            today = T.node_means(sst, geo, T.T0_STEP)[0]
            ref, oisst = qc.get("ref"), qc.get("oisst")
            if ref is not None and ref.shape != today.shape:
                qc["why"] = "; ".join(filter(None, [qc.get("why"), f"reference grid {ref.shape} is not t0's {today.shape}"]))
                ref = qc["ref"] = None
            if ref is None:
                qc["next_ref"] = Q.Ref(today, day)                     # the first reference: today, unchecked
            if ref is None or oisst is None:
                aq["jump_check"] = "skipped: " + (qc.get("why") or "no reference or OISST")
                notes.append("anomaly jump check " + aq["jump_check"])
            else:
                flag, qc["next_ref"], js = Q.step(today, ref, Q.oisst_on_nodes(oisst, *today.shape), day)
                aq.update(js, jump_check="done", ref_day=ref.day, ref_source=qc.get("ref_source"),
                          oisst_day=qc.get("oisst_day"))
        except Exception as exc:                                       # noqa: BLE001  (unchecked, as before G103)
            flag, qc["next_ref"] = None, None
            aq["jump_check"] = f"failed: {exc.__class__.__name__}: {str(exc)[:160]}"
            notes.append("anomaly jump check " + aq["jump_check"])
        stats["anomaly_qc"] = aq

    def leave_out(why, kind):
        notes.append("anomaly left out: " + why)
        stats["anomaly_missing"] = kind

    if anomaly_note:
        leave_out(anomaly_note, "file")
    if anom is not None and shift is None and shift_required:
        if shift_why and shift_why != "absent":
            leave_out(f"the 1991-2020 baseline shift could not be read ({shift_why}); the next run tries again", "shift")
        else:
            leave_out("no 1991-2020 baseline shift in the bucket (run the sst-shift workflow)", "shift")
        anom = None
    if anom is not None:
        try:
            missing = T.mask_like(anom, sst)
            if shift is not None:
                d, slat0, slon0, sres, zeroed = shift.at(day)
                smin, smax = T.apply_shift(anom, geo, d, slat0, slon0, sres)
                stats["anomaly_shift"] = {"min_c": None if smin is None else round(smin, 3),
                                          "max_c": None if smax is None else round(smax, 3), "zeroed_cells": zeroed}
                baseline = dict(shift.baseline)
            else:
                baseline = {"years": [2003, 2014], "name": "2003-2014",
                            "source": "MUR's own day-of-year average (sst_anomaly)", "credit": "Baseline: MUR 2003-2014 average"}
            stats["anomaly_gap_px"] = missing
            aq["freeze_capped_px"] = Q.freeze_cap(anom, sst)
            stats["anomaly_qc"] = aq
            if flag is not None:
                wide = Q.ring(flag)
                aq["blanked_nodes"] = int(wide.sum())
                aq["blanked_px"] = Q.blank(anom, geo, wide)
        except Exception as exc:                                       # noqa: BLE001  (the anomaly is optional)
            leave_out(f"{exc.__class__.__name__}: {str(exc)[:200]}", "build")
            anom = None
    pool = ThreadPoolExecutor(CELL_WORKERS)
    try:
        tiers, tier0, st, _ = _cut(sst, geo, day, build_id, uploads, pool, T.SST_OFF, T.RANGE, log=log, t0=t0)
        stats["tiers"] = st
        del sst
        anomaly = atiers = None
        if anom is not None:
            try:
                atiers, atier0, ast, _ = _cut(anom, geo, day, build_id, uploads, pool, T.ANOM_OFF, T.ANOM_RANGE,
                                              product="anom", log=log, t0=t0)
            except Exception as exc:                                   # noqa: BLE001  (the anomaly is optional)
                leave_out(f"{exc.__class__.__name__}: {str(exc)[:200]}", "build")
                atiers = None
            del anom
        if atiers is not None:
            stats["anomaly"] = ast
            anomaly = {"units": "degC", "range": list(T.ANOM_RANGE), "baseline": baseline,
                       "values": "MUR's sst_anomaly on the temperature's own pixels" +
                                 (", + the 1991-2020 shift (NOAA OISST 2003-2014 mean minus its 1991-2020 normal)"
                                  if shift is not None else "") +
                                 "; at most SST + 1.8 C (never a normal under freezing); empty where MUR jumped "
                                 "and NOAA OISST did not follow (G103)",
                       "tier0": atier0, "tiers": atiers}
        uploads.drain(0)                                              # every tile stored before the manifest
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
    published = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    manifest = {
        "format": FORMAT, "day": iso_day(day), "run": day, "build": build_id, "complete": True, "published_utc": published,
        "build_seconds": round(time.time() - t0, 1), "units": "degC", "range": list(T.RANGE),
        "source": dict(source or SOURCE, file=file_name, time_utc=f"{iso_day(day)}T09:00:00Z"),
        "encoding": "u8: code 0 = no value, else v = lo + (code - 1) / 254 * (hi - lo) deg C",
        "geometry": "cell '<lat0>_<lon0>' covers lat0 <= lat < lat0 + cell, lon0 <= lon < lon0 + cell; its PNG is "
                    "(px + 2) x (px + 2): row r / column c centred at lat = lat0 + cell - r * res, "
                    "lon = lon0 + (c - 1) * res (rows north to south; a one-node apron shared with the neighbours)",
        "values": "open sea; MUR's own coastal values within 3 km of open sea; a 2-pixel mean fill over other land "
                  "(t2), a 1-node fill (t1, t0); lakes and ice-covered water left empty",
        "tier0": tier0,
        "tiers": tiers,
    }
    if anomaly is not None:
        manifest["anomaly"] = anomaly
    stats["build_seconds"] = manifest["build_seconds"]
    stats["notes"] = notes
    for n_ in notes:
        log(n_)
    return manifest, stats


def publish_manifest(store, day, manifest, stats):
    """Stats sidecar, the immutable manifest, then the pointer (last)."""
    skey = stats_key(day, manifest["published_utc"])
    store.put(skey, json.dumps(stats, separators=(",", ":"), sort_keys=True, allow_nan=False).encode(), JSON, P.IMMUTABLE)
    body = dict(manifest, stats=skey)
    mkey = manifest_key(day, manifest["published_utc"])
    store.put(mkey, json.dumps(body, separators=(",", ":"), sort_keys=True, allow_nan=False).encode(), JSON, P.IMMUTABLE)
    pointer = {"format": FORMAT, "day": manifest["day"], "run": day, "manifest": mkey, "complete": True,
               "published_utc": manifest["published_utc"]}
    if stats.get("anomaly_missing") == "shift":
        pointer["anomaly_retry"] = True                                # main builds the day again once the shift reads
    store.put(latest_key(), json.dumps(pointer, separators=(",", ":"), sort_keys=True).encode(), JSON, P.POINTER)
    return mkey, pointer


def list_days(store):
    """{day: has_manifest} for every day directory under the prefix."""
    days = {}
    for k in store.list_keys(PREFIX + "/"):
        rest = k[len(PREFIX) + 1:]
        name = rest.split("/", 1)[0]
        if name.isdigit() and len(name) == 8:
            days.setdefault(name, False)
            if rest.startswith(f"{name}/manifest-"):
                days[name] = True
    return days


def prune(store, keep=KEEP_DAYS):
    """Keep the newest `keep` complete days and the one the pointer names; never a manifest-less day newer than the
    newest complete one (a build in progress). Only under sst/v1/<8 digits>/."""
    if keep < 1:
        raise ValueError("keep must be >= 1")
    latest = store.get_json(latest_key()) or {}
    days = list_days(store)
    complete = sorted(d for d, ok in days.items() if ok)
    protect = set(complete[-keep:]) | ({latest["run"]} if latest.get("run") else set())
    newest = complete[-1] if complete else None
    deleted = []
    for d in sorted(days):
        if d in protect or (not days[d] and newest and d >= newest):
            continue
        store.delete_prefix(f"{day_dir(d)}/")
        deleted.append(d)
    oldest = min(protect) if protect else None
    if oldest:                                                        # failure / not-served records of days older than every kept one
        for kind in ("failed", "notready"):
            old = [k for k in store.list_keys(f"{PREFIX}/{kind}/")
                   if k.rsplit("/", 1)[-1][:8].isdigit() and k.rsplit("/", 1)[-1][:8] < oldest]
            if old:
                store.delete_keys(old, f"{kind} records")
    return deleted


def record_failure(store, day, message):
    prev = store.get_json(failed_key(day)) or {"day": day, "attempts": 0}
    prev["attempts"] += 1
    prev["last_attempt_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    prev["last_error"] = P.redact(message, store.bucket)
    store.put(failed_key(day), json.dumps(prev, sort_keys=True).encode(), JSON, P.POINTER)
    return prev


def skip_failed(store, day, now=None):
    rec = store.get_json(failed_key(day))
    if not rec:
        return False
    if rec.get("attempts", 0) >= FAILED_MAX_ATTEMPTS:
        return True
    last = datetime.strptime(rec["last_attempt_utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    return ((now or datetime.now(timezone.utc)) - last).total_seconds() < FAILED_RETRY_AFTER_S


def stale_check(store, live_day, now=None, why=""):
    """1 when the LIVE day (what the site shows; None = nothing published yet) is older than STALE_DAYS and no alarm
    went out in STALE_ALARM_EVERY_H (GitHub mails a failed run), else None. Every quiet path ends here: nothing newer on
    its source, a listing outage, a day that keeps failing (G31a F4, F6)."""
    now = now or datetime.now(timezone.utc)
    age_d = math.inf if not live_day else (now - datetime.strptime(live_day, "%Y%m%d").replace(tzinfo=timezone.utc)).total_seconds() / 86400
    if age_d <= STALE_DAYS:
        return None
    rec = store.get_json(stale_key()) or {}
    last = rec.get("last_alarm_utc")
    if last and (now - datetime.strptime(last, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)).total_seconds() < STALE_ALARM_EVERY_H * 3600:
        print(f"live day {live_day} is {age_d:.1f} days old (alarm already sent)")
        return None
    store.put(stale_key(), json.dumps({"last_alarm_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "live_day": live_day}).encode(), JSON, P.POINTER)
    _summary(f"STALE: the live SST day is {live_day or 'none'} ({age_d:.1f} days old){': ' + why if why else ''}")
    return 1


def source_alarm_key():
    return f"{PREFIX}/source-alarm.json"


def source_alarm(store, reason, now=None):
    """1 when PO.DAAC (the primary source) failed STRUCTURALLY this run and no such alarm went out in
    STALE_ALARM_EVERY_H, else None. Unlike the stale alarm it does not wait for the live day to age: section 107 found
    ERDDAP's /files/ switched off for 4 days before the stale alarm mailed. It also mails when the fallback carried
    the run (the overlay is fresh, but the primary needs a look)."""
    now = now or datetime.now(timezone.utc)
    rec = store.get_json(source_alarm_key()) or {}
    last = rec.get("last_alarm_utc")
    if last and (now - datetime.strptime(last, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)).total_seconds() < STALE_ALARM_EVERY_H * 3600:
        print(f"source problem (alarm already sent): {reason}")
        return None
    reason = P.redact(reason, store.bucket)
    store.put(source_alarm_key(), json.dumps({"last_alarm_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "reason": reason}).encode(), JSON, P.POINTER)
    _summary(f"SOURCE: NASA PO.DAAC failed structurally: {reason}")
    return 1


def published_t0(store, day):
    """The newest published day before `day` (within the kept days) -> (its t0 temperature nodes, deg C, its day) or
    None: the jump check's reference when none is stored (sst_qc.load_ref)."""
    from PIL import Image
    import io
    for d in sorted((d for d, ok in list_days(store).items() if ok and d < day), reverse=True):
        if not Q.age_ok(d, day):
            break
        mkeys = sorted(k for k in store.list_keys(f"{day_dir(d)}/manifest-"))
        if not mkeys:
            continue
        man = store.get_json(mkeys[-1]) or {}
        t0 = man.get("tier0") or {}
        if not t0.get("key"):
            continue
        png = store.client.get_object(Bucket=store.bucket, Key=t0["key"])["Body"].read()
        return T.dequantize(np.asarray(Image.open(io.BytesIO(png))), t0["lo"], t0["hi"]), d
    return None


def _qc_inputs(store, day, get=_get, log=print):
    """The jump check's inputs for `day`: the OISST field and the reference (sst_qc) -> the dict build takes."""
    qc, why = {}, []
    qc["oisst"], od = Q.fetch_oisst(day, get=get, log=log)
    if qc["oisst"] is None:
        why.append(od)
    else:
        qc["oisst_day"] = od
    if store is None:
        qc["ref"] = None
        why.append("no bucket (dry run without R2 settings): no reference")
    else:
        qc["ref"], src, qc["stored_day"] = Q.load_ref(store, day, published=published_t0, log=log)
        if qc["ref"] is None:
            why.append(src)
        else:
            qc["ref_day"], qc["ref_source"] = qc["ref"].day, src
    if why:
        qc["why"] = "; ".join(why)
    log(f"anomaly qc inputs: OISST {qc.get('oisst_day')}, reference {qc.get('ref_day')} ({qc.get('ref_source')})"
        + (f"; {qc['why']}" if why else ""))
    return qc


def _load_shift(path, store):
    """The baseline shift: from a file (--shift), from the bucket (a live run's `store`, or a dry run's read-only view
    of the bucket when the R2 settings are present, so dry runs measure the real shifted anomaly) -> (Shift or None,
    why or None)."""
    if path:
        with open(path, "rb") as fh:
            return SH.Shift(fh.read()), None
    if store is None:
        env = os.environ
        if not all(env.get(k) for k in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET")):
            return None, "absent"
        try:
            store = _store_from_env()
        except Exception as exc:                                       # noqa: BLE001
            return None, f"unreadable: {exc.__class__.__name__}"
    return SH.load_status(store)


def _ro_store():
    """A dry run's read-only view of the bucket when the R2 settings are present (for the qc reference), else None."""
    env = os.environ
    if not all(env.get(k) for k in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET")):
        return None
    try:
        return _store_from_env()
    except Exception:                                                  # noqa: BLE001
        return None


def _store_from_env():
    env = os.environ
    client = P.r2_client(env["R2_ACCOUNT_ID"], env["R2_ACCESS_KEY_ID"], env["R2_SECRET_ACCESS_KEY"])
    return P.Store(client, env["R2_BUCKET"])


PRIMARY, FALLBACK = "PO.DAAC", "ERDDAP"


class NotServedYet(Exception):
    """PO.DAAC lists the day (CMR) but answers 403 / 404 for its file (section 108c: 2026-11-27 18:05Z, a 403 for
    20261125 minutes after NASA re-ingested 11-23..11-25; 20:05Z, a 403 for EVERY day, the live one too, while PO.DAAC
    moved its downloads to CloudFront; 40 min later all six days answered 206). Tried again next tick, no failure record
    or back-off; one mail per day once it has lasted NOTREADY_WARN ticks in a row, or LOGIN_WARN when the live day is
    refused too (the whole archive, or this login: a refused login itself is URS's 401, which mails at once)."""

    def __init__(self, message, login_ok):
        super().__init__(message)
        self.login_ok = login_ok
        self.warn_at = NOTREADY_WARN if login_ok else LOGIN_WARN


def podaac_login_ok(eget, live_day, log=print):
    """True when PO.DAAC serves the LIVE day's file (already downloaded once with this login) to this login: one byte
    by Range. Then a 403 / 404 for the new day is about that day, not the account (structural)."""
    if not live_day or not re.fullmatch(r"\d{8}", str(live_day)):
        return False
    name = f"{live_day}{FILE_TAIL}"
    try:
        with eget(f"{PODAAC}/{name}", headers={"Range": "bytes=0-0"}, timeout=60) as r:
            r.read(16)
        return True
    except Exception as exc:                                           # noqa: BLE001
        log(f"PO.DAAC login check on the live day {name}: {clean(exc)}")
        return False


def main(argv=None, get=_get, store=None, reader=read_day, earthdata=None):
    """`get`: anonymous HTTPS (CMR, PO.DAAC's public MD5, ERDDAP); `earthdata`: the logged-in get for PO.DAAC's
    archive (default: earthdata_from_env())."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="build, upload nothing")
    ap.add_argument("--local", default=None, help="also write every object under this folder")
    ap.add_argument("--file", default=None, help="a MUR file already on disk (with --day)")
    ap.add_argument("--day", default=None, help="YYYYMMDD (default: the newest MUR day)")
    ap.add_argument("--force", action="store_true", help="publish even if the day is live")
    ap.add_argument("--keep", type=int, default=KEEP_DAYS)
    ap.add_argument("--shift", default=None, help="a baseline shift .npz on disk (dry runs; a live run reads the bucket's)")
    ap.add_argument("--no-qc", action="store_true", help="skip the anomaly's jump check (sst_qc; the freezing cap stays)")
    a = ap.parse_args(argv)
    if a.keep < 1 or (a.day and not re.fullmatch(r"\d{8}", a.day)) or (a.file and not a.day):
        print("bad arguments (--keep >= 1; --day YYYYMMDD; --file needs --day)")
        return 2

    live = a.dry_run is False and a.local is None
    latest = {}
    if live:
        if store is None:
            store = _store_from_env()
        latest = store.get_json(latest_key()) or {}
    scheduled = live and not a.day
    # the stale alarm watches the LIVE day on every quiet path, and only on scheduled runs (a manual --day is not a
    # statement about freshness: G31a F5)
    stale = (lambda why: (stale_check(store, latest.get("run"), why=why) or 0)) if scheduled else (lambda why: 0)
    secret = os.environ.get("EARTHDATA_PASSWORD", "")
    problems = []                                                      # (source, text, structural)

    def note(src, what, exc):
        text, st = f"{what}: {clean(exc, (secret,) if len(secret) >= 4 else ())}", is_structural(exc)
        problems.append((src, text, st))
        print(f"{src} {text}{' [structural]' if st else ''}")

    def finish(rc):
        """Every exit of a scheduled run: a structural PO.DAAC problem mails now (once per STALE_ALARM_EVERY_H)."""
        bad = [t for s, t, st in problems if s == PRIMARY and st]
        if scheduled and bad:
            rc = max(rc, source_alarm(store, "; ".join(bad)) or 0)
        return rc

    lister = None
    if a.file:
        day, name, size = a.day, os.path.basename(a.file), os.path.getsize(a.file)
    else:
        days = None
        for src, fn in ((PRIMARY, cmr_listing), (FALLBACK, listing)):
            try:
                found = fn(get)
            except Exception as exc:                                   # noqa: BLE001
                note(src, "listing", exc)
                continue
            if a.day:
                found = [d for d in found if d[0] == a.day]
            if found:
                days, lister = found, src
                break
            print(f"{src}: no MUR day file in the listing" + (f" for {a.day}" if a.day else ""))
        if not days:
            why = "; ".join(f"{s} {t}" for s, t, _ in problems) or "no MUR day in any listing"
            return finish(stale(f"no source lists a MUR day ({why})")) if scheduled else 1
        day, name, size = days[-1]

    shift, shift_why = None, None
    if live:
        if latest.get("run") and latest["run"] >= day and not a.force:
            healed = False
            if latest.get("anomaly_retry") and latest["run"] == day:
                # the live day went out without its anomaly because the shift was missing or unreadable: build it
                # again once the shift can be read (one GET an hour until then)
                shift, shift_why = SH.load_status(store)
                healed = shift is not None
            if not healed:
                print(f"day {latest['run']} is live; nothing newer ({day}, listed by {lister})")
                return finish(stale(f"nothing newer from {lister}"))
            print(f"day {day} is live without its anomaly and the baseline shift is now readable: building it again")
        if not a.force and skip_failed(store, day):
            print(f"day {day} failed recently; waiting before retrying")
            return finish(stale(f"day {day} keeps failing"))
    print(f"building MUR day {day} ({name}, ~{size / 1e6:.0f} MB, listed by {lister or 'a local file'})"
          f"{' [dry-run]' if not live else ''}")

    uploads = Uploads(store if live else None, local=a.local)
    tmp, via = None, None
    try:
        path = a.file
        if not path:
            tmp = tempfile.TemporaryDirectory()
            dest = os.path.join(tmp.name, name)
            started = time.monotonic()
            not_served = None
            for src in (PRIMARY, FALLBACK):                            # the download falls back too, same deadline
                try:
                    if src == PRIMARY:
                        eget = earthdata if earthdata is not None else earthdata_from_env()
                        try:
                            path = download(name, size, dest, get=eget, url=f"{PODAAC}/{name}", exact=False,
                                            md5=podaac_md5(name, get), start=started)
                        except urllib.error.HTTPError as exc:
                            # a listed day refused: not served yet, tried again next tick (section 108c)
                            if exc.code in (403, 404) and live:
                                ok = podaac_login_ok(eget, latest.get("run"))
                                not_served = NotServedYet(
                                    f"PO.DAAC lists {name} but answers {exc.code}; the live day {latest.get('run')} "
                                    + ("still downloads, so the login is fine" if ok else "is refused too"), ok)
                                raise SourceError(str(not_served)) from None
                            raise
                    else:
                        exact = size if lister == FALLBACK else dict((n, b) for _, n, b in listing(get)).get(name)
                        if exact is None:
                            raise SourceError(f"ERDDAP does not list {name}")
                        path = download(name, exact, dest, get=get, start=started)
                    via = src
                    break
                except DeadlineExceeded:
                    raise
                except Exception as exc:                               # noqa: BLE001
                    note(src, "download", exc)
            if path is None:
                if not_served is not None:
                    raise not_served
                raise IOError("no source delivered " + name + ": " + "; ".join(f"{s} {t}" for s, t, _ in problems))
            print(f"downloaded {os.path.getsize(path) / 1e6:.0f} MB from {via} in {time.monotonic() - started:.0f} s")
        source = SOURCE_ERDDAP if via == FALLBACK else SOURCE
        if shift is None and not shift_why:
            shift, shift_why = _load_shift(a.shift, store if live else None)
        qc = _qc_inputs(store if live else _ro_store(), day, get=get) if not a.no_qc else None
        arrays = list(reader(path, day))
        file_note = arrays.pop() if len(arrays) == 4 else None
        manifest, stats = build(day, arrays, uploads, file_name=name, source=source, shift=shift,
                                shift_required=live, shift_why=shift_why, anomaly_note=file_note, qc=qc)
        if live:
            stored = qc.get("stored_day") if qc else None
            if qc is not None and qc.get("next_ref") is not None and (stored is None or day >= stored):
                # before the pointer (written last); a day that then fails to publish is rebuilt against the stored
                # state's previous reference (sst_qc.load_ref). Never over a newer day's state (--force --day older).
                try:
                    Q.save_ref(store, qc["next_ref"], qc.get("ref"))
                except Exception as exc:                               # noqa: BLE001
                    _summary(f"WARNING: the anomaly qc reference was not saved ({exc.__class__.__name__}); the next day "
                             "uses the stored one if it is recent, else the newest published t0")
            mkey, _ = publish_manifest(store, day, manifest, stats)
        elif a.local is not None:
            for key, obj in ((stats_key(day, manifest["published_utc"]), stats), (manifest_key(day, manifest["published_utc"]), manifest)):
                uploads.put(key, json.dumps(obj, separators=(",", ":"), sort_keys=True, allow_nan=False).encode(), JSON)
            pointer = {"format": FORMAT, "day": manifest["day"], "run": day, "complete": True,
                       "manifest": manifest_key(day, manifest["published_utc"]), "published_utc": manifest["published_utc"]}
            uploads.put(latest_key(), json.dumps(pointer, sort_keys=True).encode(), JSON, P.POINTER)
    except NotServedYet as exc:
        if not live:
            raise
        rec = P.record_notready(store, day, str(exc), PREFIX)
        print(f"day {day} not served yet ({rec['count']} in a row): {exc}; the next tick tries again")
        rc = 0
        if rec["count"] >= exc.warn_at and not rec.get("warned"):     # one mail per day
            rec["warned"] = True
            store.put(notready_key(day), json.dumps(rec, sort_keys=True).encode(), JSON, P.POINTER)
            _summary(f"WARNING: PO.DAAC has listed {day} but not served it {rec['count']} ticks in a row: {exc}")
            rc = 1
        return finish(max(rc, stale(f"day {day} not served by PO.DAAC yet")))
    except Exception as exc:                                           # noqa: BLE001
        if live:
            rec = record_failure(store, day, exc)
            print(f"build failed (attempt {rec['attempts']}): {exc!r}")
            finish(1)                                                  # the run fails (mails) anyway; keeps the reason
        raise
    finally:
        uploads.close()
        if tmp is not None:
            tmp.cleanup()
    if live:
        # the day is live: a storage error while deleting old days is a warning, the next run prunes again
        print("pruned:", P.safe_prune(lambda: prune(store, keep=a.keep), store.bucket, _summary))
    tt = stats["tiers"]
    _summary(f"### MUR day {day} via {via or 'a local file'}: t2 {tt['t2']['cells']} cells, t1 {tt['t1']['cells']} cells, "
             f"{uploads.bytes / 1e6:.1f} MB, {manifest['build_seconds']} s, steps <= {max(tt['t2']['max_step_c'], tt['t1']['max_step_c']):.3f} C")
    _summary(f"pixels: {stats['pixels']}; coastal fill t2 {tt['t2']['filled']}, t1 {tt['t1']['filled']} nodes, t0 {tt['t0']['filled']} nodes; "
             f"t0 {tt['t0']['min_c']}..{tt['t0']['max_c']} C (clamped {tt['t0']['clamped_low']} low / {tt['t0']['clamped_high']} high)")
    an = manifest.get("anomaly")
    if an:
        at = stats["anomaly"]
        _summary(f"anomaly vs. {an['baseline']['name']}: t2 {at['t2']['cells']} cells, t1 {at['t1']['cells']} cells; "
                 f"t0 {at['t0']['min_c']}..{at['t0']['max_c']} C (clamped {at['t0']['clamped_low']} low / {at['t0']['clamped_high']} high)"
                 + (f"; shift {stats['anomaly_shift']}" if "anomaly_shift" in stats else ""))
    aq = stats.get("anomaly_qc")
    if aq:
        _summary("anomaly qc: " + json.dumps(aq, sort_keys=True))
    for n_ in stats.get("notes", []):
        _summary("WARNING: " + n_)
    if via == FALLBACK:
        _summary("published from the ERDDAP fallback: " + "; ".join(f"{s} {t}" for s, t, _ in problems))
    return finish(0)


if __name__ == "__main__":
    sys.exit(main())
