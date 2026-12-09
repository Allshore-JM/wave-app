"""The live part of the GFS calibration: train and judge the weights that let the next hours' NW swells follow the buoys.

  python tools/calib/live.py collect --out DIR [--workers 10]     # 3-hourly GFS tables and the buoys' spectra
  python tools/calib/live.py judge --data DIR --factors DIR2      # held-out tests; DIR2: collect.py's files (the factors)

GFS's error in the long NW swell at 51101 / 51001 reaches Oahu and Maui half a day later; the error at the target buoy
itself lasts a few hours. Both are read as x = share x ln(buoy height / table height) of the energy over 12.5 s: the
buoy's from its spectrum, the table's as each swell's energy x the share of it that usually lies there (SHARE, by its
period); `share` is the part of the table's that comes from the NW (270 over N to 40 deg, whole from 290 to 10). The long
NW energy of the calibrated table is then multiplied by exp(2 weights . x). Weights belong to an "age": hours from the
newest usable readings' centre to the forecast hour. Buoy values are means over 3 h: that centre is about CLOCK h behind
the clock.
"""
import argparse
import gzip
import math
import os
import sys
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import numpy as np
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import collect as C  # noqa: E402
import fit as F  # noqa: E402

NDBC = "https://www.ndbc.noaa.gov/data"
UP, UP2 = "51101", "51001"                               # 13 km apart: 51001's readings count as 51101's
TARGETS = ("51201", "51202", "51205")
CLOCK = 2
AGES = (0, 3, 6, 9, 12, 15, 18)
LOW, HIGH = 0.75, 1.45                                   # the live height factor is held in here
FLOOR = 0.3                                              # m: long waves below this count as this
RIDGE = 0.002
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


def ndbc_buoy(sid):
    """(hours since 1970, energy per band) from NDBC: the year files, this year's months, the last 45 days."""
    rec, now = {}, datetime.now(timezone.utc).replace(tzinfo=None)
    with requests.Session() as s:
        for y in range(FIRST.year, now.year):
            b = C.get(s, f"{NDBC}/historical/swden/{sid}w{y}.txt.gz", tries=3)
            lines_swden(gzip.decompress(b).decode() if b else "", rec)
        for m in range(1, now.month):
            name = datetime(2000, m, 1).strftime("%b")
            b = (C.get(s, f"{NDBC}/swden/{name}/{sid}{m if m < 10 else 'abc'[m - 10]}{now.year}.txt.gz", tries=2)
                 or C.get(s, f"{NDBC}/swden/{name}/{sid}.txt", tries=2) or b"")
            lines_swden((gzip.decompress(b) if b[:2] == bytes((31, 139)) else b).decode(), rec)
        lines_data_spec((C.get(s, f"{NDBC}/realtime2/{sid}.data_spec", tries=3) or b"").decode(), rec)
    keep = sorted((t, e) for t, e in rec.items() if e is not None)
    return np.array([(t - C.EPOCH).total_seconds() / 3600 for t, _ in keep]), np.array([e for _, e in keep], np.float32)


def cdip_buoy(sid):
    t, m = C.buoy(C.STATIONS[sid], EDGES)
    return t / 3600.0, m[:, 0].astype(np.float32)


def collect(out, workers):
    for sid in (UP, UP2) + TARGETS:
        t, e = cdip_buoy(sid) if sid in C.STATIONS else ndbc_buoy(sid)
        np.savez_compressed(os.path.join(out, f"buoy_{sid}.npz"), t=t, e=e)
        print(f"{sid}: {len(t)} spectra to {C.EPOCH + timedelta(hours=float(t[-1]))}, last Hs {4 * math.sqrt(e[-1].sum()):.1f} m", flush=True)
    days, d, i = [], FIRST, 0
    while d <= datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=7):
        if d.month >= 10 or d.month <= 4 or i % 2 == 0:
            days.append(d)
        d, i = d + timedelta(days=1), i + 1
    with ProcessPoolExecutor(workers) as ex:
        for sid in (UP,) + TARGETS:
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
        self.parts = []
        for path in files:
            z = np.load(path)
            e = z["e"].astype(float)
            cols = np.stack([e @ b(1 / np.r_[.0375, (EDGES[1:-2] + EDGES[2:-1]) / 2, .3]) for b in bands] + [e.sum(1)], 1)
            self.parts.append((z["t"], np.concatenate([np.zeros((1, cols.shape[1])), np.cumsum(cols, 0)])))

    def at(self, hours):
        """[hour, band..., whole]: the mean of the buoys that have at least 2 spectra in the 3 h."""
        tot, n = 0.0, 0.0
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
        self.w = F.nodes(self.tp, self.dir)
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
    X = np.array(X)
    ok = np.isfinite(X).all(1)
    return np.array(I)[ok], X[ok], (np.array([T.hour[i] for i in I])[ok] - age)


def judge(sid, data, factors, out=print):
    ft = 3.28084
    D = F.Data(os.path.join(factors, f"{sid}.npz"))
    T, U = Table(os.path.join(data, f"table_{sid}.npz")), Table(os.path.join(data, f"table_{UP}.npz"))
    own_b = Buoy([os.path.join(data, f"buoy_{sid}.npz")], [over_12_5]).at(T.hour)
    up_b = Buoy([os.path.join(data, f"buoy_{s}.npz") for s in (UP, UP2)], [over_12_5]).at(U.hour)
    xu, _ = error(U, U.phs, up_b[:, 0])
    up_at = {int(h): x for h, x in zip(U.hour, xu)}
    ev = T.hour >= F.EVENT[0]
    obs = 4 * np.sqrt(own_b[:, -1])
    phs, tot = np.full(T.phs.shape, np.nan), np.full(len(T.hs), np.nan)
    for s in np.unique(T.season):                        # the factors from the other seasons
        q = T.season == s
        f = F.height_factors(T, [g for g, _ in F.fit_leads(D, D.season != s)])
        phs[q] = (T.phs * f)[q]
        tot[q] = np.sqrt(np.maximum(T.hs ** 2 + ((f ** 2 - 1) * T.phs ** 2).sum(1), 0))[q]
    x, nw = error(T, phs, own_b[:, 0])
    long_raw = np.sqrt((T.phs ** 2 * T.q).sum(1))
    long_cal = np.sqrt((phs ** 2 * T.q).sum(1))
    out(f"== {sid}: total height error, ft (factors now / both / up only / own only); B, W = share of hours better, worse by > 0.3 ft")
    res = {}
    for age in AGES:
        I, X, at = samples(T, x, up_at, age)
        ok = np.isfinite(x[I]) & np.isfinite(obs[I])
        I, X, at = I[ok], X[ok], at[ok]
        y, w, s, tr = x[I], (np.minimum(long_cal[I], 3) + .05) ** 2, T.season[I], ~ev[I]
        P = {}
        for m, c in MODES.items():
            g = np.zeros(len(I))
            for z in np.unique(s):
                g[s == z] = X[s == z][:, c] @ solve(X[(s != z) & tr][:, c], y[(s != z) & tr], w[(s != z) & tr])
            f2 = np.clip(np.exp(g), LOW, HIGH) ** 2      # only the long NW share of each swell is scaled
            P[m] = np.sqrt(np.maximum(tot[I] ** 2 + (f2 - 1) * (T.q[I] * phs[I] ** 2).sum(1), 0))
        line = f" clock {age - CLOCK:+3d} h"
        for name, q in (("all", tr), ("GFS NW swell 1.5+ m", tr & (long_raw[I] >= 1.5)), ("2.5+ m", tr & (long_raw[I] >= 2.5)),
                        ("rising 1+ m", tr & (long_raw[I] >= 1.0) & (long_raw[I] > 1.5 * np.array([long_raw[T.at[(T.run[i], T.lead[i] - 12)]] if (T.run[i], T.lead[i] - 12) in T.at else 99 for i in I])))):
            b, o = tot[I][q], obs[I][q]
            e = [F.rmse(v, o) * ft for v in [b] + [P[m][q] for m in MODES]]
            B = [(abs(P["both"][q] - o) < abs(b - o) - .1).mean(), (abs(P["both"][q] - o) > abs(b - o) + .1).mean()]
            line += f" | {name} n={q.sum()}/{len(np.unique(at[q] // 96))} " + " / ".join(f"{v:.2f}" for v in e) + f" B{B[0]:.0%} W{B[1]:.0%}"
            res[age, name] = e
        out(line)
        q = ~tr & (T.hour[I] % 6 == 0)
        out("     EVENT " + "; ".join(f"{C.EPOCH + timedelta(hours=int(T.hour[i])):%d/%H}Z {obs[i] * ft:.1f}: {tot[i] * ft:.1f}->{p * ft:.1f}" for i, p in zip(I[q], P["both"][q])))
        out("     weights " + str(np.round(solve(X[tr], y[tr], w[tr]), 2)))
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=("collect", "judge"))
    ap.add_argument("--out")
    ap.add_argument("--data")
    ap.add_argument("--factors")
    ap.add_argument("--workers", type=int, default=10)
    a = ap.parse_args()
    if a.what == "collect":
        collect(a.out, a.workers)
    else:
        for sid in TARGETS:
            judge(sid, a.data, a.factors)
