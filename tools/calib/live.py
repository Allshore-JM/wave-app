"""The live part of the GFS calibration: train and judge the weights that let the next hours' NW swells follow the buoys.

  python tools/calib/live.py collect --out DIR [--workers 10]     # 3-hourly GFS tables and the buoys' spectra
  python tools/calib/live.py judge --data DIR --factors DIR2 [--write gfs_calib_live.json]
                                                                  # held-out tests and the gate; DIR2: collect.py's files
  python tools/calib/live.py check --data DIR --calib gfs_calib.json --weights gfs_calib_live.json
                                                                  # do the committed weights still help? (exit 0 = yes)

GFS's error in the long NW swell at 51101 / 51001 reaches Oahu and Maui half a day later; the error at the target buoy
itself lasts a few hours. Both are read as x = share x ln(buoy height / table height) of the energy over 12.5 s: the
buoy's from its spectrum, the table's as each swell's energy x the share of it that usually lies there (SHARE, by its
period); `share` is the part of the table's that comes from the NW (270 over N to 40 deg, whole from 290 to 10). The long
NW energy of the calibrated table is then multiplied by exp(2 weights . x). Weights belong to an "age": hours from the
newest usable readings' centre to the forecast hour. Buoy values are means over 3 h: that centre is about CLOCK h behind
the clock. The site's side is gfs_calib_live.py. The quarterly job runs `check` on the last 12 months (collect --days 365).
"""
import argparse
import gzip
import json
import math
import os
import sys
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import numpy as np
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.dirname(os.path.dirname(HERE))]
import collect as C  # noqa: E402
import fit as F  # noqa: E402
import gfs_calib_live  # noqa: E402

NDBC = "https://www.ndbc.noaa.gov/data"
UP, UP2 = "51101", "51001"                               # 13 km apart: 51001's readings count as 51101's
TARGETS = ("51201", "51202", "51205")
CLOCK = 2
AGES = (0, 3, 6, 9, 12, 15, 18)
LOW, HIGH = 0.75, 1.45                                   # the live height factor is held in here
FLOOR = 0.3                                              # m: long waves below this count as this
RIDGE = 0.002
GATE, GATE_AGES = 0.85, (3, 6, 9)                       # 1.5+ m swells: the error falls to this share at these ages
REST_LOW, REST_HIGH = 0.75, 1.35                         # the short part's height factor is held in here (plan 2026-12-09)
REST_GATE, REST_GATE_AGES = 0.90, (3, 6)                 # all hours: the error falls to this share at these ages
REST_TARGETS = ("51201", "51202")                        # 51205's buoy is off the air since 2026-10-13: added when it returns
SHARE_T = (8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19)
SHARE = (0, .01, .03, .10, .23, .45, .63, .73, .82, .88, .95, .97)
FIRST = datetime(2021, 4, 1)
EDGES = np.r_[0, np.arange(.04, .1001, .005), .6]         # Hz: the buoys' spectra are kept in these bands


# ---- collecting ----
def run_rows(job):
    sid, run, hours = job
    url = f"{C.AWS}/gfs.{run:%Y%m%d}/00/wave/station/bulls.t00z/gfswave.{sid}.spec"
    out = []
    with requests.Session() as s, ThreadPoolExecutor(6) as ex:
        s.mount("https://", requests.adapters.HTTPAdapter(pool_maxsize=6))
        head = C.get(s, url, {"Range": f"bytes=0-{C.HEAD - 1}"})
        if not head:
            return out
        for h, b in zip(hours, ex.map(lambda h: C.get(s, url, {"Range": f"bytes={C.HEAD + C.STEP * h}-{C.HEAD + C.STEP * (h + 1) - 1}"}), hours)):
            try:
                sp = C.ww3spec.read(head + b)
                when, E, u, ud = sp.steps[0]
            except (TypeError, ValueError):
                continue
            if when == run + timedelta(hours=h):
                r = C.hour_record(sp.freqs, sp.dirs, E, u, ud)
                out.append((h, (when - C.EPOCH).total_seconds() / 3600, np.r_[r[:2], r[2:].reshape(C.PARTS, C.PART_W)[:, :4].ravel()]))
    return out


def widths(f):
    mid = (f[1:] + f[:-1]) / 2
    return f[0] - (mid[0] - f[0]), mid, f[-1] + (f[-1] - mid[-1])


def bands(f, e, kept={}):
    """One spectrum (density at the frequencies f) as energy per band, None when it is not a sound one."""
    if f not in kept:
        lo, mid, hi = widths(np.array(f))
        kept[f] = C.shares(np.r_[lo, mid], np.r_[mid, hi], EDGES) * (np.r_[mid, hi] - np.r_[lo, mid])
    e = np.array(e, float)
    return kept[f] @ e if e.min() >= 0 and e.max() < 900 else None


def lines_swden(text, rec):
    """NDBC's history and monthly files: a header of frequencies, one spectrum a line."""
    L = text.splitlines()
    if not L or not L[0].startswith("#"):
        return
    f = tuple(float(x) for x in L[0].split()[5:])
    for line in L[1:]:
        p = line.split()
        if len(p) == 5 + len(f):
            rec[datetime(*map(int, p[:5]))] = bands(f, p[5:])


def lines_data_spec(text, rec):
    """The realtime file: 'YY MM DD hh mm sep e (f) e (f) ...'."""
    for line in text.splitlines():
        p = line.replace("(", " ").replace(")", " ").split()
        if not line.startswith("#") and len(p) >= 60 and len(p) % 2 == 0:
            rec[datetime(*map(int, p[:5]))] = bands(tuple(float(x) for x in p[7::2]), p[6::2])


def ndbc_buoy(sid, first):
    """(hours since 1970, energy per band) from NDBC: the year files, the months of a year without one (this year; last
    year too until NDBC has made its file), the last 45 days."""
    rec, now = {}, datetime.now(timezone.utc).replace(tzinfo=None)
    with requests.Session() as s:
        for y in range(first.year, now.year):
            b = C.get(s, f"{NDBC}/historical/swden/{sid}w{y}.txt.gz", tries=3)
            lines_swden(gzip.decompress(b).decode() if b else "", rec)
            late = y == now.year - 1 and not b
        for y, m in [(now.year - 1, m) for m in range(1, 13) if first.year < now.year and late] + [(now.year, m) for m in range(1, now.month)]:
            name = datetime(2000, m, 1).strftime("%b")
            b = (C.get(s, f"{NDBC}/swden/{name}/{sid}{m if m < 10 else 'abc'[m - 10]}{y}.txt.gz", tries=2)
                 or C.get(s, f"{NDBC}/swden/{name}/{sid}.txt", tries=2) or b"")
            lines_swden((gzip.decompress(b) if b[:2] == bytes((31, 139)) else b).decode(), rec)
        lines_data_spec((C.get(s, f"{NDBC}/realtime2/{sid}.data_spec", tries=3) or b"").decode(), rec)
    keep = sorted((t, e) for t, e in rec.items() if e is not None)
    return np.array([(t - C.EPOCH).total_seconds() / 3600 for t, _ in keep]), np.array([e for _, e in keep], np.float32)


def cdip_buoy(sid):
    t, m = C.buoy(C.STATIONS[sid], EDGES)
    return t / 3600.0, m[:, 0].astype(np.float32)


def collect(out, workers, targets=TARGETS, days_back=None):
    now = datetime.now(timezone.utc).replace(tzinfo=None, minute=0, second=0, microsecond=0)
    first = FIRST if not days_back else (now - timedelta(days=days_back)).replace(hour=0)
    for sid in (UP, UP2) + tuple(targets):
        t, e = cdip_buoy(sid) if sid in C.STATIONS else ndbc_buoy(sid, first)
        np.savez_compressed(os.path.join(out, f"buoy_{sid}.npz"), t=t, e=e)
        print(f"{sid}: {len(t)} spectra" + (f" to {C.EPOCH + timedelta(hours=float(t[-1]))}, last Hs {4 * math.sqrt(e[-1].sum()):.1f} m" if len(t) else ""), flush=True)
    days, d, i = [], first, 0
    while d <= now - timedelta(hours=7):
        if d.month >= 10 or d.month <= 4 or i % 2 == 0:
            days.append(d)
        d, i = d + timedelta(days=1), i + 1
    with ProcessPoolExecutor(workers) as ex:
        for sid in (UP,) + tuple(targets):
            hours = list(range(0, 24 if sid == UP else 42, 3))
            rows = [r for rs in ex.map(run_rows, [(sid, d, hours) for d in days], chunksize=4) for r in rs]
            np.savez_compressed(os.path.join(out, f"table_{sid}.npz"), lead=[r[0] for r in rows], hour=[r[1] for r in rows],
                                rec=np.array([r[2] for r in rows], np.float32))
            print(f"{sid}: {len(rows)} table hours", flush=True)


# ---- the rule ----
def long_share(tp):
    """The usual share of a table swell's energy over 12.5 s, by its peak period (collect.py's files; alike at all four)."""
    return np.interp(tp, SHARE_T, SHARE)


def over_12_5(band_periods):
    return (band_periods > 12.5).astype(float)


def ramp_d(d):
    """1 from 290 over N to 10 deg, 0 from 40 to 270."""
    x = (np.asarray(d, float) - 270.0) % 360
    return np.where(x <= 130, np.clip(np.minimum(x / 20, (130 - x) / 30), 0, 1), 0.0)


class Buoy:
    """3-hour means of a buoy's long and whole energy (m2) at any hour."""

    def __init__(self, files, bands):
        self.parts, self.width = [], len(bands) + 1
        for path in files:
            z = np.load(path)
            if not len(z["t"]):                          # a buoy off the air: the other one counts
                continue
            e = z["e"].astype(float)
            cols = np.stack([e @ b(1 / np.r_[.0375, (EDGES[1:-2] + EDGES[2:-1]) / 2, .3]) for b in bands] + [e.sum(1)], 1)
            self.parts.append((z["t"], np.concatenate([np.zeros((1, cols.shape[1])), np.cumsum(cols, 0)])))

    def at(self, hours):
        """[hour, band..., whole]: the mean of the buoys that have at least 2 spectra in the 3 h."""
        tot, n = np.zeros((len(hours), self.width)), np.zeros(len(hours))
        for t, c in self.parts:
            a, b = np.searchsorted(t, hours - 1.5), np.searchsorted(t, hours + 1.5, "right")
            ok = (b - a >= 2).astype(float)
            tot = tot + ((c[b] - c[a]) / np.maximum(b - a, 1)[:, None]) * ok[:, None]
            n = n + ok
        return np.where(n[:, None] > 0, tot / np.maximum(n, 1)[:, None], np.nan)


class Table:
    def __init__(self, path):
        z = np.load(path)
        self.lead, self.hour = z["lead"].astype(int), z["hour"].astype(int)
        self.run = self.hour - self.lead
        self.hs, self.u = z["rec"][:, 0].astype(float), z["rec"][:, 1].astype(float)
        p = z["rec"][:, 2:].reshape(-1, C.PARTS, 4).astype(float)
        self.phs, self.tp, self.dir, self.ws = p[:, :, 0], p[:, :, 1], p[:, :, 2], p[:, :, 3] > 0
        self.w8 = F.nodes(self.tp, self.dir)                                        # F.height_factors takes either grid
        self.w = F.nodes(self.tp, self.dir, self.phs)
        self.q = long_share(self.tp) * ramp_d(self.dir)
        when = [C.EPOCH + timedelta(hours=int(h)) for h in self.hour]
        self.season = np.array([t.year if t.month >= 8 else t.year - 1 for t in when])
        self.month = np.array([t.month for t in when])
        self.at = {(int(r), int(h)): i for i, (r, h) in enumerate(zip(self.run, self.lead))}


def error(T, phs, obs_long):
    """x: the NW share of the table's long energy x ln(buoy / table long height)."""
    e = (phs ** 2 * long_share(T.tp)).sum(1)
    nw = (phs ** 2 * T.q).sum(1) / np.maximum(e, 1e-6)
    return nw * np.log(np.maximum(4 * np.sqrt(obs_long), FLOOR) / np.maximum(np.sqrt(e), FLOOR)), nw


def rest_error(table, buoy):
    """x_rest: ln(buoy height / table height) of the energy under 12.5 s (both in Hs squared)."""
    return np.log(np.maximum(np.sqrt(np.maximum(buoy, 0)), FLOOR) / np.maximum(np.sqrt(table), FLOOR))


MODES = {"both": slice(0, 8), "up": [0, 3, 4, 5, 6, 7], "own": [0, 1, 2]}


def solve(X, y, w):
    A = X.T @ (X * w[:, None])
    A[np.arange(1, len(A)), np.arange(1, len(A))] += RIDGE * w.sum()
    return np.linalg.solve(A, X.T @ (y * w))


def samples(T, own, up_at, age):
    """Rows (table index of the forecast hour, features): readings centred on 3, 6 .. 21 h into a 00Z run."""
    I, X = [], []
    for r in np.unique(T.run):
        for o in range(3, 24, 3):
            i, a, b = T.at.get((r, o + age)), T.at.get((r, o)), T.at.get((r, o - 3))
            ups = [up_at.get(r + o - k, np.nan) for k in (0, 3, 6, 9, 12)]
            if i is None or a is None or b is None:
                continue
            I.append(i)
            X.append([1, own[a], own[b]] + ups)
    X = np.array(X, float).reshape(-1, 8)
    ok = np.isfinite(X).all(1)
    I = np.array(I, int)[ok]
    return I, X[ok], T.hour[I] - age


class World:
    """A station's table hours, the errors at both buoys and the observed heights. grids_of(season): the factor grids
    (energy) the season's table is calibrated with."""

    def __init__(self, sid, data, grids_of):
        self.T = T = Table(os.path.join(data, f"table_{sid}.npz"))
        U = Table(os.path.join(data, f"table_{UP}.npz"))
        own = Buoy([os.path.join(data, f"buoy_{sid}.npz")], [over_12_5]).at(T.hour)
        up = Buoy([os.path.join(data, f"buoy_{s}.npz") for s in (UP, UP2)], [over_12_5]).at(U.hour)
        self.up_at = {int(h): x for h, x in zip(U.hour, error(U, U.phs, up[:, 0])[0])}
        self.obs = 4 * np.sqrt(own[:, -1])
        self.phs, self.tot = np.full(T.phs.shape, np.nan), np.full(len(T.hs), np.nan)
        for s in np.unique(T.season):
            q = T.season == s
            f = F.height_factors(T, grids_of(s))
            self.phs[q] = (T.phs * f)[q]
            self.tot[q] = np.sqrt(np.maximum(T.hs ** 2 + ((f ** 2 - 1) * T.phs ** 2).sum(1), 0))[q]
        self.x = error(T, self.phs, own[:, 0])[0]
        self.raw_nw = np.sqrt((T.phs ** 2 * T.q).sum(1))             # GFS's long NW swell, m
        self.cal_nw = np.sqrt((self.phs ** 2 * T.q).sum(1))
        # the short part: everything under 12.5 s (trade-wind sea, short and mid swells, any direction), table and buoy
        self.rest_tab = np.maximum(self.tot ** 2 - (self.phs ** 2 * long_share(T.tp)).sum(1), 1e-4)
        self.xr = rest_error(self.rest_tab, 16 * (own[:, -1] - own[:, 0]))

    def rows(self, age):
        I, X, at = samples(self.T, self.x, self.up_at, age)
        ok = np.isfinite(self.x[I]) & np.isfinite(self.obs[I])
        return I[ok], X[ok], at[ok]

    def total(self, I, g):
        """Total heights after the ln height factors g: only the long NW share of each swell is scaled."""
        f2 = np.clip(np.exp(g), LOW, HIGH) ** 2
        return np.sqrt(np.maximum(self.tot[I] ** 2 + (f2 - 1) * self.cal_nw[I] ** 2, 0))

    def weight(self, I):
        return (np.minimum(self.cal_nw[I], 3) + .05) ** 2


def judge(sid, data, factors, out=print):
    """(the station's weights {mode: [per age]}, the ages that help) when the gate passes, else (None, ages)."""
    D = F.Data(os.path.join(factors, f"{sid}.npz"))
    # factors from the other seasons, sized as fit.py writes them for 51201 (judge: SIZE AXIS USED); a station without
    # the size axis would need size=False here
    W = World(sid, data, lambda s: [g for g, _ in F.fit_leads(D, D.season != s)])
    W.long_g = {}
    T, raw = W.T, W.raw_nw
    before = np.array([raw[T.at[(r, h - 12)]] if (r, h - 12) in T.at else 99 for r, h in zip(T.run, T.lead)])
    out(f"== {sid}: total height error, ft (factors alone / both / up only / own only); B, W = hours better, worse by > 0.3 ft")
    res, weights = {}, {m: [] for m in MODES}
    for age in AGES:
        I, X, at = W.rows(age)
        y, w, s, tr, P = W.x[I], W.weight(I), T.season[I], T.hour[I] < F.EVENT[0], {}
        for m, c in MODES.items():
            g = np.zeros(len(I))
            for z in np.unique(s):
                q = (s != z) & tr
                g[s == z] = X[s == z][:, c] @ solve(X[q][:, c], y[q], w[q])
            P[m] = W.total(I, g)
            if m == "both":
                W.long_g[age] = dict(zip(I.tolist(), g.tolist()))
            weights[m].append([round(float(v), 3) for v in solve(X[:, c], y, w)])
        line = f" clock {age - CLOCK:+3d} h"
        for name, q in (("all", tr), ("1.5+ m", tr & (raw[I] >= 1.5)), ("2.5+ m", tr & (raw[I] >= 2.5)),
                        ("rising 1+ m", tr & (raw[I] >= 1.0) & (raw[I] > 1.5 * before[I]))):
            b, o = W.tot[I][q], W.obs[I][q]
            e = res[age, name] = [F.rmse(v, o) * 3.28084 for v in [b] + [P[m][q] for m in MODES]]
            B = [(abs(P["both"][q] - o) < abs(b - o) - .1).mean(), (abs(P["both"][q] - o) > abs(b - o) + .1).mean()]
            line += f" | {name} n={q.sum()}/{len(np.unique(at[q] // 96))} " + " / ".join(f"{v:.2f}" for v in e) + f" B{B[0]:.0%} W{B[1]:.0%}"
        out(line)
        q = ~tr & (T.hour[I] % 6 == 0)
        if q.any():
            out("     EVENT " + "; ".join(f"{C.EPOCH + timedelta(hours=int(T.hour[i])):%d/%H}Z {W.obs[i] * 3.28084:.1f}: {W.tot[i] * 3.28084:.1f}->{p * 3.28084:.1f}"
                                          for i, p in zip(I[q], P["both"][q])))
    good = []
    for age in AGES:                                     # up to the first age that does not help
        if any(res[age, n][1] >= res[age, n][0] for n in ("1.5+ m", "2.5+ m")):
            break
        good.append(age)
    ok = all(a in good and res[a, "1.5+ m"][1] <= GATE * res[a, "1.5+ m"][0] for a in GATE_AGES)
    for k, m in enumerate(MODES, 1):                     # a side alone stops where it alone no longer helps
        bad = [i for i, a in enumerate(AGES) if any(res[a, n][k] >= res[a, n][0] for n in ("1.5+ m", "2.5+ m"))]
        for i in range(bad[0] if bad else len(AGES), len(AGES)):
            weights[m][i] = [0.0] * len(weights[m][i])
    out(f" LIVE GATE {sid}: {'PASS' if ok else 'FAIL'}, helps to clock {(good or [0])[-1] - CLOCK:+d} h")
    rest, rest_good = judge_rest(sid, W, ok, out) if sid in REST_TARGETS else (None, [])
    return ({m: v[:len(good)] for m, v in weights.items()} if ok else None, good), (rest, rest_good)


def rest_rows(W, age):
    """(forecast rows, features [1, x_rest at the centre, 3 h before]) of the hours the own buoy can speak for."""
    T, out = W.T, []
    for r in np.unique(T.run):
        for o in range(3, 24, 3):
            i, a, b = T.at.get((r, o + age)), T.at.get((r, o)), T.at.get((r, o - 3))
            if None not in (i, a, b) and np.isfinite([W.xr[a], W.xr[b], W.xr[i], W.obs[i]]).all():
                out.append((i, W.xr[a], W.xr[b]))
    I = np.array([x[0] for x in out], int)
    return I, np.c_[np.ones(len(I)), np.array([x[1:] for x in out], float).reshape(-1, 2)]


def rest_total(W, I, g_long, g_rest):
    """Total heights with the long NW part (g_long, ln) and the short part (g_rest, ln) applied."""
    f2 = np.clip(np.exp(g_long), LOW, HIGH) ** 2
    r2 = np.clip(np.exp(g_rest), REST_LOW, REST_HIGH) ** 2
    return np.sqrt(np.maximum(W.tot[I] ** 2 + (f2 - 1) * W.cal_nw[I] ** 2 + (r2 - 1) * W.rest_tab[I], 0))


def judge_rest(sid, W, with_long, out=print):
    """(weights per age of the short part, the ages that help) when its gate passes, else (None, ages). The base is what the
    site shows without it: the factors, and the live long NW part where the station has one (held out, W.long_g). W.long_g
    holds the long part's "both" rows only; hours without upstream readings get none there, where the site would use the own
    buoy's long weights: the gate's base is then a little worse than the site's on those hours (review 2026-12-09, accepted:
    it shifts the score, never the site's numbers)."""
    T, res, weights = W.T, {}, []
    out(f"== {sid} short part (under 12.5 s, the own buoy): total height error, ft: without / with; B, W = hours better, worse by > 0.3 ft")
    for age in AGES:
        I, X = rest_rows(W, age)
        y, w, s, tr = W.xr[I], np.minimum(W.rest_tab[I], 9) + .05, T.season[I], T.hour[I] < F.EVENT[0]
        g = np.zeros(len(I))
        for z in np.unique(s):
            q = (s != z) & tr
            g[s == z] = X[s == z] @ solve(X[q], y[q], w[q])
        weights.append([round(float(v), 3) for v in solve(X[tr], y[tr], w[tr])])
        gl = np.array([W.long_g.get(age, {}).get(int(i), 0.0) for i in I]) if with_long else np.zeros(len(I))
        base, new = rest_total(W, I, gl, np.zeros(len(I))), rest_total(W, I, gl, g)
        line = f" clock {age - CLOCK:+3d} h"
        for name, q in (("all", tr), ("total 2+ m", tr & (W.tot[I] >= 2)), ("total 3+ m", tr & (W.tot[I] >= 3)),
                        ("May-Sep", tr & (T.month[I] >= 5) & (T.month[I] <= 9)), ("Oct-Apr", tr & ((T.month[I] >= 10) | (T.month[I] <= 4))),
                        ("NW swell 1.5+ m", tr & (W.raw_nw[I] >= 1.5))):
            o = W.obs[I][q]
            e = res[age, name] = [F.rmse(base[q], o) * 3.28084, F.rmse(new[q], o) * 3.28084]
            B, Wr = (abs(new[q] - o) < abs(base[q] - o) - .0914).mean(), (abs(new[q] - o) > abs(base[q] - o) + .0914).mean()
            line += f" | {name} n={q.sum()} {e[0]:.2f} / {e[1]:.2f} B{B:.0%} W{Wr:.0%}"
        out(line)
        q = ~tr & (T.hour[I] % 6 == 0)
        if q.any() and age in (3, 6):
            out("     EVENT " + "; ".join(f"{C.EPOCH + timedelta(hours=int(T.hour[i])):%d/%H}Z {W.obs[i] * 3.28084:.1f}: {b * 3.28084:.1f}->{p * 3.28084:.1f}"
                                          for i, b, p in zip(I[q], base[q], new[q])))
    good = []
    for age in AGES:                                     # up to the first age where any group is worse, or all hours not better
        if not res[age, "all"][1] < res[age, "all"][0] or any(res[k][1] > res[k][0] + 0.005 for k in res if k[0] == age):
            break
        good.append(age)
    ok = all(a in good and res[a, "all"][1] <= REST_GATE * res[a, "all"][0] for a in REST_GATE_AGES)
    out(f" SHORT PART GATE {sid}: {'PASS' if ok else 'FAIL'}, helps to clock {(good or [0])[-1] - CLOCK:+d} h")
    return (weights[:len(good)] if ok else None), good


def check(data, calib, doc, out=print):
    """The committed weights on the collected hours (the quarterly job: the last 12 months) with the given factors."""
    fine = True
    for sid, modes in doc["stations"].items():
        W = World(sid, data, lambda s: [np.array(g) ** 2 for g in calib["stations"][sid]])
        if "rest" in modes:
            fine = check_rest(sid, W, modes["rest"], doc, data, out) and fine
        if "both" not in modes:
            continue
        b, p, o = [], [], []
        for age in GATE_AGES:
            I, X, _ = W.rows(age)
            q = W.raw_nw[I] >= 1.5
            b, p, o = b + [W.tot[I][q]], p + [W.total(I, X @ np.array(modes["both"][doc["ages"].index(age)]))[q]], o + [W.obs[I][q]]
        b, p, o = map(np.concatenate, (b, p, o))
        if len(o) < 100:                                 # a buoy off the air, or downloads that failed
            fine = False
            out(f"NO: {sid}: the live correction could not be judged: only {len(o)} hours of 1.5+ m swell with every buoy")
            continue
        eb, ep = F.rmse(b, o), F.rmse(p, o)
        out(f"live correction {sid}, 1-7 h ahead ({len(o)} hours of 1.5+ m swell): factors alone {eb:.3f} m, with the live buoys {ep:.3f}")
        if not ep < eb:
            fine = False
            out(f"NO: {sid}: the live correction (gfs_calib_live.json) no longer helps; GFS_CALIB_LIVE=0 in Render turns it off")
    return fine


def check_rest(sid, W, weights, doc, data, out=print):
    """The short part's committed weights at 1-4 h ahead: it must still lower the error of total height. A buoy off the air
    for 30 days or more is skipped (nothing to apply it with), not a no; too few hours otherwise is a no."""
    b, p, o = [], [], []
    for age in REST_GATE_AGES:
        I, X = rest_rows(W, age)
        g = X @ np.array(weights[doc["ages"].index(age)])
        b, p, o = b + [W.tot[I]], p + [rest_total(W, I, np.zeros(len(I)), g)], o + [W.obs[I]]
    b, p, o = map(np.concatenate, (b, p, o))
    if len(o) < 100:
        t = np.load(os.path.join(data, f"buoy_{sid}.npz"))["t"]
        if not len(t) or t.max() < W.T.hour.max() - 30 * 24:        # hours since 1970
            out(f"short part {sid}: skipped, its buoy is off the air")
            return True
        out(f"NO: {sid}: the short part of the live correction could not be judged: only {len(o)} hours")
        return False
    eb, ep = F.rmse(b, o), F.rmse(p, o)
    out(f"short part {sid}, 1-4 h ahead ({len(o)} hours): factors alone {eb:.3f} m, with its buoy {ep:.3f}")
    if not ep < eb:
        out(f"NO: {sid}: the short part of the live correction (gfs_calib_live.json) no longer helps; GFS_CALIB_LIVE=0 in Render turns it off")
        return False
    return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=("collect", "judge", "check"))
    for k in ("--out", "--data", "--factors", "--calib", "--weights", "--write"):
        ap.add_argument(k)
    ap.add_argument("--workers", type=int, default=10)
    ap.add_argument("--stations", default=",".join(TARGETS))
    ap.add_argument("--days", type=int)
    a = ap.parse_args()
    if a.what == "collect":
        collect(a.out, a.workers, a.stations.split(","), a.days)
    elif a.what == "check":
        return 0 if check(a.data, json.load(open(a.calib, encoding="utf-8")), gfs_calib_live.load(a.weights)) else 1
    else:
        got = {sid: judge(sid, a.data, a.factors) for sid in a.stations.split(",")}
        good = {sid: v[0] for sid, v in got.items() if v[0][0]}
        short = {sid: v[1] for sid, v in got.items() if v[1][0]}
        if a.write and (good or short):
            n = min([len(ages) for _, ages in good.values()] or [len(ages) for _, ages in short.values()])
            pad = lambda w, k: [x for x in w[:n]] + [[0.0] * k] * (n - len(w[:n]))      # noqa: E731 - zero past the ages that help
            stations = {s: {m: w[:n] for m, w in v[0].items()} for s, v in good.items()}
            for s, (w, _) in short.items():
                stations.setdefault(s, {})["rest"] = pad(w, 3)
            doc = {"format": gfs_calib_live.FORMAT, "gfs": F.GFS, "upstream": [UP, UP2], "ages": list(AGES[:n]),
                   "end": AGES[n] if n < len(AGES) else AGES[-1] + 3, "limits": [LOW, HIGH], "floor": FLOOR,
                   "rest_limits": [REST_LOW, REST_HIGH],
                   "share": [list(v) for v in zip(SHARE_T, SHARE)], "stations": dict(sorted(stations.items()))}
            with open(a.write, "w", encoding="utf-8", newline="\n") as f:
                json.dump(doc, f, separators=(",", ":"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
