"""The SST anomaly's baseline shift: MUR's anomaly (vs. MUR's own 2003-2014 day-of-year average) moved onto NOAA's
1991-2020 normal (the owner's pick, 2026-12-17).

    anomaly vs. 1991-2020 = MUR sst_anomaly + D(t),   D = OISST mean 2003-2014 - OISST normal 1991-2020

Both averages come from one product (NOAA OISST v2.1, 0.25 deg, daily), so its own biases cancel in D and MUR's 1 km
detail stays; subtracting a 25 km normal from 1 km MUR directly would draw coastal upwelling and fronts as anomalies.
D is smooth in time: each average is fitted with a mean and three annual harmonics (phase = the fraction of the year,
so leap years line up), and D's seven coefficients per OISST cell are kept in R2 (~18 MB compressed) by a one-time build:

    python tools/model_frames/sst_shift.py build [--local DIR] [--dry-run]

Source: NOAA PSL's copy of OISST v2.1 (https://psl.noaa.gov/data/gridded/data.noaa.oisst.v2.highres.html): the
1991-2020 daily long-term mean (sst.day.mean.ltm.1991-2020.nc, ~1.4 GB) and the daily files of 2003..2014
(sst.day.mean.<YYYY>.nc, ~0.47 GB each). Public domain; credit "NOAA OISST v2.1 1991-2020 normal (NOAA PSL)".
Grid: 720 x 1440, cell centres lat -89.875..89.875 (south first), lon 0.125..359.875.
"""
import argparse
import io
import json
import math
import os
import sys
import tempfile
import time
import urllib.request
from datetime import date, datetime, timezone

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

FORMAT = "sst-shift-v1"
KEY = "sst/shift-v1/oisst-1991-2020.npz"       # outside sst/v1/<day>/: the SST job's pruning never touches it
BASE = "https://downloads.psl.noaa.gov/Datasets/noaa.oisst.v2.highres"
LTM = "sst.day.mean.ltm.1991-2020.nc"
YEARS = tuple(range(2003, 2015))                # MUR's own climatology years (doi:10.5067/GHGMR-4FJ04, sst_anomaly)
HARMONICS = 3
NB = 1 + 2 * HARMONICS
ROWS, COLS, RES, LAT0, LON0 = 720, 1440, 0.25, -89.875, 0.125
FILL_RINGS = 8                                  # cells without D (land in OISST, MUR's coast beside it): rings of neighbour means
UA = "allshoresurf.com sst baseline shift (https://allshoresurf.com)"
MAX_BYTES = 3_000_000_000
MIN_FITTED = 0.5                                # share of cells with a fitted shift (OISST's ocean is ~0.67): less = refused
PROBES = {"Hawaii": (21.0, -158.5), "Nino3.4": (0.0, -170.0), "Gulf Stream": (38.0, -70.0), "Kuroshio": (35.0, 145.0),
          "California": (34.0, -121.0), "S. Ocean": (-55.0, 0.0), "Arabian Sea": (15.0, 65.0)}   # the summary's checks
BASELINE = {"years": [1991, 2020], "name": "1991-2020",
            "source": "NOAA OISST v2.1 1991-2020 normal (NOAA PSL), applied as a shift to MUR's 2003-2014 anomaly",
            "credit": "Baseline: NOAA OISST v2.1 1991-2020 normal (NOAA PSL)"}


# ---------------------------------------------------------------- the annual harmonics
def phase(day_of_year, year_len, hour=12.0):
    """Fraction of the year (0..1) at `hour` UTC of the 1-based day `day_of_year`."""
    return (day_of_year - 1 + hour / 24.0) / year_len


def basis(p):
    """[1, cos 2pi p, sin 2pi p, cos 4pi p, ...] for year fractions p (scalar or 1-D) -> (len, NB) or (NB,)."""
    p = np.asarray(p, dtype=np.float64)
    out = [np.ones_like(p)]
    for k in range(1, HARMONICS + 1):
        out += [np.cos(2 * math.pi * k * p), np.sin(2 * math.pi * k * p)]
    return np.stack(out, axis=-1)


def year_len(y):
    return 366 if (y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)) else 365


def day_phase(day, hour=9.0):
    """Year fraction of a MUR day ('YYYYMMDD', nominal 09Z)."""
    d = datetime.strptime(day, "%Y%m%d").date()
    return phase(d.timetuple().tm_yday, year_len(d.year), hour)


class Fit:
    """Least squares of the harmonics over daily grids added one by one. A cell counts only if it has a value on every
    day added (OISST has one on all open water, ice included), so every counted cell shares one normal matrix."""

    def __init__(self, shape=None):
        shape = shape or (ROWS, COLS)
        self.s = np.zeros((NB,) + shape)
        self.n = np.zeros(shape, dtype=np.int32)
        self.g = np.zeros((NB, NB))
        self.days = 0

    def add(self, grid, p):
        b = basis(p)
        ok = np.isfinite(grid)
        v = np.where(ok, grid, 0.0)
        for k in range(NB):
            self.s[k] += v * b[k]
        self.n += ok
        self.g += np.outer(b, b)
        self.days += 1

    def solve(self):
        """(NB, rows, cols) coefficients, NaN where a cell missed a day."""
        if self.days < NB:
            raise ValueError(f"{self.days} days cannot fit {NB} coefficients")
        c = np.linalg.solve(self.g, self.s.reshape(NB, -1)).reshape(self.s.shape)
        c[:, self.n != self.days] = np.nan
        return c


def evaluate(coef, p):
    """The fitted field at year fraction p: (rows, cols)."""
    return np.tensordot(basis(p), coef, axes=1)


def fill(grid, rings=FILL_RINGS):
    """NaN cells next to values take the mean of their valued 8-neighbours, `rings` times (columns periodic, rows
    clamp); what is still NaN becomes 0 (no shift: MUR's own baseline there, far from any OISST water). -> (grid, zeroed)."""
    g = grid.astype(np.float64).copy()
    h, w = g.shape
    for _ in range(rings):
        have = np.isfinite(g)
        if have.all():
            break
        acc = np.zeros((h, w))
        cnt = np.zeros((h, w), dtype=np.int32)
        v = np.where(have, g, 0.0)
        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                if dy == 0 and dx == 0:
                    continue
                vs = np.roll(v, -dx, axis=1)
                hs = np.roll(have, -dx, axis=1)
                if dy > 0:
                    acc[:-dy] += vs[dy:]
                    cnt[:-dy] += hs[dy:]
                elif dy < 0:
                    acc[-dy:] += vs[:dy]
                    cnt[-dy:] += hs[:dy]
                else:
                    acc += vs
                    cnt += hs
        t = ~have & (cnt > 0)
        g[t] = acc[t] / cnt[t]
    zeroed = int((~np.isfinite(g)).sum())
    g[~np.isfinite(g)] = 0.0
    return g, zeroed


# ---------------------------------------------------------------- the stored shift
def pack(coef, built_utc, days):
    """The object stored in R2: the coefficients (float32) and their description, one .npz."""
    meta = {"format": FORMAT, "baseline": BASELINE, "harmonics": HARMONICS, "built_utc": built_utc,
            "grid": {"rows": ROWS, "cols": COLS, "res": RES, "lat0": LAT0, "lon0": LON0},
            "fit": {"mean_years": list(YEARS[::len(YEARS) - 1]), "mean_days": days[0], "normal_days": days[1]},
            "units": "degC", "rule": "anomaly vs. 1991-2020 = MUR sst_anomaly + sum(coef[k] * basis_k(year fraction))"}
    buf = io.BytesIO()
    np.savez_compressed(buf, coef=coef.astype(np.float32), meta=np.array(json.dumps(meta, sort_keys=True)))
    return buf.getvalue()


class Shift:
    """The stored shift, loaded: `at(day)` -> (grid deg C without NaN, lat0, lon0, res, zeroed cells)."""

    def __init__(self, body):
        with np.load(io.BytesIO(body), allow_pickle=False) as z:
            self.meta = json.loads(str(z["meta"]))
            self.coef = z["coef"].astype(np.float64)
        g = self.meta.get("grid") or {}
        num = lambda v: isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)   # noqa: E731
        if (self.meta.get("format") != FORMAT or self.meta.get("harmonics") != HARMONICS or
                not all(num(g.get(k)) for k in ("rows", "cols", "res", "lat0", "lon0")) or
                self.coef.shape != (NB, g.get("rows"), g.get("cols")) or abs(g["cols"] * g["res"] - 360) > 1e-9 or
                not (-90 < g["lat0"] < 90) or not isinstance(self.meta.get("baseline"), dict) or
                not isinstance(self.meta["baseline"].get("name"), str)):
            raise ValueError("not a usable SST baseline shift")
        fitted = fitted_share(self.coef)
        if fitted < MIN_FITTED:
            raise ValueError(f"the SST baseline shift has values in only {fitted:.0%} of its cells")
        self.grid = g
        self.baseline = self.meta["baseline"]

    def at(self, day):
        d, zeroed = fill(evaluate(self.coef, day_phase(day)))
        return d, self.grid["lat0"], self.grid["lon0"], self.grid["res"], zeroed


def fitted_share(coef):
    """The share of the grid's cells with a fitted (finite) shift: the ocean, ~0.67 for OISST."""
    return float(np.isfinite(coef).all(axis=0).mean()) if coef.size else 0.0


def load_status(store, log=print, tries=3, pause=5.0):
    """The shift from R2 -> (Shift or None, why). why: None (loaded), "absent" (no object: the sst-shift workflow has
    not stored one), "unreadable: ..." (the bucket kept failing over `tries` attempts: a transient outage, worth a
    retry later) or "unusable: ..." (an object that is not a good shift)."""
    import publish as P
    for attempt in range(1, tries + 1):
        try:
            body = store.client.get_object(Bucket=store.bucket, Key=KEY)["Body"].read()
            break
        except Exception as exc:                                       # noqa: BLE001
            if P._is_missing(exc):
                log(f"no SST baseline shift at {KEY}")
                return None, "absent"
            if attempt == tries:
                why = f"unreadable: {exc.__class__.__name__}: {str(exc)[:160]}"
                log(f"SST baseline shift at {KEY} {why}")
                return None, why
            time.sleep(pause * attempt)
    try:
        return Shift(body), None
    except Exception as exc:                                           # noqa: BLE001
        why = f"unusable: {exc.__class__.__name__}: {str(exc)[:160]}"
        log(f"SST baseline shift at {KEY} {why}")
        return None, why


def load(store, log=print):
    """The shift from R2, or None (with the reason logged) when it is missing, unreadable or unusable."""
    return load_status(store, log=log)[0]


# ---------------------------------------------------------------- the one-time build
def _get(url, timeout=120):
    return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout)


def fetch(name, dest, get=_get, tries=4, log=print):
    url = f"{BASE}/{name}"
    for attempt in range(1, tries + 1):
        try:
            with get(url, timeout=300) as r, open(dest, "wb") as fh:
                want = int(r.headers.get("Content-Length") or 0)
                if want > MAX_BYTES:
                    raise IOError(f"{name}: {want} bytes is not an OISST file")
                have = 0
                while True:
                    chunk = r.read(1 << 20)
                    if not chunk:
                        break
                    fh.write(chunk)
                    have += len(chunk)
                if want and have != want:
                    raise IOError(f"{name}: {have} of {want} bytes")
            log(f"{name}: {have / 1e6:.0f} MB")
            return dest
        except Exception as exc:                                       # noqa: BLE001
            if attempt == tries or getattr(exc, "code", None) in (403, 404, 410):
                raise
            log(f"{name}: try {attempt} failed ({exc.__class__.__name__}: {str(exc)[:120]}); again")
            time.sleep(10 * attempt)


class Oisst:
    """One OISST file opened for reading day by day (a year of float64 grids would be ~3 GB): `len()` days, `day(i)`
    -> (720, 1440) deg C with NaN, south-first rows, lon 0.125.. columns. Checks the grid on open."""

    def __init__(self, path):
        import h5py                                                    # the job env only (pinned)
        self.name = os.path.basename(path)
        self.f = h5py.File(path, "r")
        f = self.f
        lat, lon, self.v = f["lat"][:], f["lon"][:], f["sst"]
        if self.v.ndim != 3 or self.v.shape[1:] != (ROWS, COLS) or lat.size != ROWS or lon.size != COLS:
            raise ValueError(f"{self.name}: unexpected shape {self.v.shape}")
        self.flip = bool(lat[0] > lat[-1])
        if not (abs(min(lat[0], lat[-1]) - LAT0) < 1e-4 and abs(lon[0] - LON0) < 1e-4 and abs(lon[1] - lon[0] - RES) < 1e-6):
            raise ValueError(f"{self.name}: unexpected lat/lon axes")
        a = self.v.attrs
        units = a.get("units", "")
        if isinstance(units, np.ndarray):
            units = units.ravel()[0] if units.size else ""
        units = units.decode(errors="replace") if isinstance(units, bytes) else str(units)
        if units.strip().lower().replace(" ", "").replace("_", "") not in ("degc", "degreesc", "celsius", "degreecelsius"):
            raise ValueError(f"{self.name}: sst units {units!r}, not deg C")
        if "time" in f:
            t = np.asarray(f["time"][:], dtype=np.float64)
            if t.size != self.v.shape[0] or (t.size > 1 and not np.all(np.diff(t) > 0)):
                raise ValueError(f"{self.name}: the time axis is not {self.v.shape[0]} increasing days")
        self.scale = float(np.ravel(a.get("scale_factor", [1.0]))[0])
        self.off = float(np.ravel(a.get("add_offset", [0.0]))[0])
        fv = a.get("_FillValue", a.get("missing_value"))
        self.fill = None if fv is None else np.ravel(fv)[0]

    def __len__(self):
        return self.v.shape[0]

    def day(self, i):
        raw = self.v[i]
        out = raw.astype(np.float64) * self.scale + self.off
        if self.fill is not None:
            out[raw == self.fill] = np.nan
        out[~np.isfinite(out) | (np.abs(out) > 100)] = np.nan
        return out[::-1] if self.flip else out

    def close(self):
        self.f.close()


def fit_file(path, n_expected, year_length, fit=None):
    """Every day of one file into `fit` (a new one by default): day i at year fraction phase(i + 1, year_length)."""
    fit = fit or Fit()
    o = Oisst(path)
    try:
        if len(o) != n_expected:
            raise ValueError(f"{o.name}: {len(o)} days, not {n_expected}")
        for i in range(len(o)):
            fit.add(o.day(i), phase(i + 1, year_length))
    finally:
        o.close()
    return fit


def build(tmp, get=_get, log=print):
    """Downloads one file at a time (deleted after use) -> (coef D, (days of 2003-2014, days of the normal))."""
    started = time.time()
    dest = fetch(LTM, os.path.join(tmp, LTM), get=get, log=log)
    normal = fit_file(dest, 365, 365)
    os.remove(dest)
    c30 = normal.solve()
    mean = Fit()
    for y in YEARS:
        name = f"sst.day.mean.{y}.nc"
        dest = fetch(name, os.path.join(tmp, name), get=get, log=log)
        fit_file(dest, year_len(y), year_len(y), mean)
        os.remove(dest)
        log(f"{y}: done, {mean.days} days so far ({time.time() - started:.0f} s)")
    c12 = mean.solve()
    d = c12 - c30
    share = fitted_share(d)
    if share < MIN_FITTED:
        raise ValueError(f"the shift has values in only {share:.0%} of its cells (expected ~67 %): not stored")
    log(f"fits: normal {normal.days} days, 2003-2014 {mean.days} days; {int(np.isfinite(d[0]).sum())} ocean cells")
    return d, (mean.days, normal.days)


def summary(coef):
    """Stats of D over a year (for the run summary and the owner): mean / percentiles of the annual mean and the range."""
    ann = coef[0]
    fin = np.isfinite(ann)
    lat = (LAT0 + RES * np.arange(ROWS))[:, None] * np.ones((1, COLS))
    w = np.cos(np.radians(lat))[fin]
    a = ann[fin]
    lo = hi = None
    for p in np.linspace(0, 1, 24, endpoint=False):
        g = evaluate(coef, p)
        g[~fin] = np.nan
        i, j = np.nanargmin(g), np.nanargmax(g)
        if lo is None or g.flat[i] < lo[0]:
            lo = (float(g.flat[i]), i, p)
        if hi is None or g.flat[j] > hi[0]:
            hi = (float(g.flat[j]), j, p)
    where = lambda i: [round(float(LAT0 + RES * (i // COLS)), 3), round(float(_lon180(LON0 + RES * (i % COLS))), 3)]  # noqa: E731
    points = {}
    for name, (la, lo_) in PROBES.items():
        r = int(round((la - LAT0) / RES))
        c = int(round(((lo_ - LON0) % 360) / RES)) % COLS
        v = ann[min(max(r, 0), ROWS - 1), c]
        points[name] = None if not np.isfinite(v) else round(float(v), 3)
    return {"annual_mean_c": round(float((a * w).sum() / w.sum()), 3),
            "annual_p05_c": round(float(np.percentile(a, 5)), 3), "annual_p95_c": round(float(np.percentile(a, 95)), 3),
            "daily_min_c": round(lo[0], 3), "daily_min_at": where(lo[1]), "daily_min_month": int(lo[2] * 12) + 1,
            "daily_max_c": round(hi[0], 3), "daily_max_at": where(hi[1]), "daily_max_month": int(hi[2] * 12) + 1,
            "fitted_share": round(fitted_share(coef), 3), "annual_mean_at": points}


def _lon180(lon):
    return (lon + 180.0) % 360.0 - 180.0


def main(argv=None, get=_get, store=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["build"])
    ap.add_argument("--dry-run", action="store_true", help="build, upload nothing")
    ap.add_argument("--local", default=None, help="also write the .npz into this folder")
    a = ap.parse_args(argv)
    with tempfile.TemporaryDirectory() as tmp:
        coef, days = build(tmp, get=get)
    built = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    body = pack(coef, built, days)
    st = summary(coef)
    line = (f"### SST baseline shift (OISST 2003-2014 minus 1991-2020): {len(body) / 1e6:.1f} MB; annual mean "
            f"{st['annual_mean_c']:+.3f} C (5-95 %: {st['annual_p05_c']:+.3f}..{st['annual_p95_c']:+.3f}), "
            f"daily {st['daily_min_c']:+.2f}..{st['daily_max_c']:+.2f} C")
    geo = (f"fitted {st['fitted_share']:.0%} of cells; daily min at {st['daily_min_at']} (month {st['daily_min_month']}), "
           f"max at {st['daily_max_at']} (month {st['daily_max_month']}); annual mean at: " +
           ", ".join(f"{k} {'-' if v is None else format(v, '+.2f')}" for k, v in st["annual_mean_at"].items()))
    print(line)
    print(geo)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as fh:
            fh.write(line + "\n\n" + geo + "\n")
    if a.local:
        os.makedirs(a.local, exist_ok=True)
        with open(os.path.join(a.local, os.path.basename(KEY)), "wb") as fh:
            fh.write(body)
    if not a.dry_run:
        import publish as P
        if store is None:
            env = os.environ
            store = P.Store(P.r2_client(env["R2_ACCOUNT_ID"], env["R2_ACCESS_KEY_ID"], env["R2_SECRET_ACCESS_KEY"]), env["R2_BUCKET"])
        store.put(KEY, body, "application/octet-stream", P.POINTER)
        print(f"stored {KEY}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
