"""Fit and judge the period part of the GFS calibration (gfs_calib_period.py has the rule; this file uses its functions).

  python tools/calib/period.py judge --data DIR --live DIR2 [--write gfs_calib_period.json]
  python tools/calib/period.py check --data DIR --live DIR2 --weights gfs_calib_period.json    # the last 12 months (exit 0 = fine)

DIR: collect.py's files; DIR2: live.py collect's. The CDIP spectra are read again in their own frequency bins (seconds a
station). The truth is the buoy's peak, from its 3-hour mean spectrum, among the bins whose waves come from within 50 deg
of the swell; a peak over 4 s away is another swell and is left out. Every judged hour is predicted from OTHER seasons
(the live part's fixed shift alone is from all of them; without a season it moves by 0.02 s).
"""
import argparse
import json
import os
import sys
from datetime import timedelta

import numpy as np
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.dirname(os.path.dirname(HERE))]
import collect as C  # noqa: E402
import fit as F  # noqa: E402
import gfs_calib_live as S  # noqa: E402
import gfs_calib_period as P  # noqa: E402
import live as L  # noqa: E402

K = 28                                                   # CDIP bins used: to 0.225 Hz
SAME = 4.0                                               # s
NW, NE = (290, 70), (20, 90)                             # sectors judged: from, width (deg)
GATE_FIXED, GATE_LIVE = 0.95, 0.85
COLS = {"both": slice(0, 4), "up": slice(1, 4), "own": slice(0, 1)}
BIG = 2.5                                                # m
AGES = L.AGES[:6]                                        # gone by 18 h after the readings (plan, 2026-12-08)
SIZES = (0.5, 1.25, 2.5)                                 # m: the grid's GFS swell heights (plan, 2026-12-09)
LAM, HUBER = 150.0, 0.6                                  # pull toward the two-number rule; s: errors past this count less
GRID_WORSE, TIE_S = 1.01, 0.01                           # no judged group worse than this share of the rule; s
LIVE_STATIONS = ("51201", "51202")                             # the live part only where the site reads the station's buoy


def spectra(cdip_id):
    """(frequencies, record times, [time, 3, bin]: energy density, north, east)."""
    out = []
    with requests.Session() as s:
        for b in (f"{C.CDIP}/archive/{cdip_id}p1/{cdip_id}p1_historic.nc", f"{C.CDIP}/realtime/{cdip_id}p1_rt.nc"):
            if C.get(s, f"{b}.dds", tries=3) is None:
                continue
            t = C.dods(s, f"{b}.dods?waveTime", ">i4", None).astype(np.int64)
            a, n = int(np.searchsorted(t, (C.FIRST - C.EPOCH).total_seconds() - 86400)), len(t)

            def grid(v):
                return np.concatenate([np.zeros((0, K))] + [C.dods(s, f"{b}.dods?{v}.{v}[{i}:1:{min(n, i + 20000) - 1}][0:1:{K - 1}]", ">f4",
                                                                  (min(n, i + 20000) - i) * K).reshape(-1, K) for i in range(a, n, 20000)]).astype(float)
            E, A, B = grid("waveEnergyDensity"), grid("waveA1Value"), grid("waveB1Value")
            flag = C.dods(s, f"{b}.dods?waveFlagPrimary[{a}:1:{n - 1}]", "i1", n - a) if a < n else np.zeros(0)
            ok = (flag == 1) & (E >= 0).all(1) & (abs(A) <= 1.01).all(1) & (abs(B) <= 1.01).all(1)
            f = C.dods(s, f"{b}.dods?waveFrequency", ">f4", None).astype(float)[:K]
            out.append((t[a:][ok], np.stack([E, E * A, E * B], 1)[ok]))
    if not out:
        raise RuntimeError(f"cdip {cdip_id}: no answer")
    t, m = out[0]
    for t2, m2 in out[1:]:
        new = t2 > (t[-1] if len(t) else 0)
        t, m = np.r_[t, t2[new]], np.r_[m, m2[new]]
    return f, t, m


def means(t, m, hours):
    """3-hour means (NaN with fewer than 2 records). t in seconds."""
    c = np.concatenate([np.zeros((1,) + m.shape[1:]), np.cumsum(m, 0)])
    a, b = np.searchsorted(t, hours * 3600 - 5400), np.searchsorted(t, hours * 3600 + 5400, "right")
    out = (c[b] - c[a]) / np.maximum(b - a, 1).reshape((-1,) + (1,) * (m.ndim - 1))
    out[b - a < 2] = np.nan
    return out


def truth(f, O, tp, direction, use, lo, hi):
    """The buoy's period of each swell: the highest peak between lo and hi Hz coming from the swell's side."""
    side = np.degrees(np.arctan2(O[:, 2], O[:, 1])) % 360
    out = np.full(len(tp), np.nan)
    for i in np.where(use & np.isfinite(O[:, 0, 0]))[0]:
        near = (abs((side[i] - direction[i] + 180) % 360 - 180) <= 50) & (f >= lo) & (f <= hi)
        k = int(np.where(near, O[i, 0], 0).argmax())
        if near[k] and 0 < k < K - 1:
            e = O[i, 0, k - 1:k + 2]
            if e.min() > 0:
                (a, b, c), (p, q, r) = np.log(f[k - 1:k + 2]), np.log(e)
                s, u = (q - p) / (b - a), (r - q) / (c - b)
                bend = (u - s) / (c - a)
                out[i] = np.exp(-np.clip((a + b) / 2 - s / (2 * bend), a, c)) if bend < 0 else 1 / f[k]
    d = out - tp
    return np.where(abs(d) < SAME, d, np.nan)


def sector(d, s):
    return (d - s[0]) % 360 <= s[1]


def strongest(hs, tp, ok):
    score = np.where(ok, hs ** 2 * tp, 0)
    k, n = score.argmax(1), np.arange(len(hs))
    return score[n, k] > 0, k, n


class Fixed:
    """The main swell of each table hour of collect.py's file, one side at a time."""

    def __init__(self, sid, data, spec):
        D = self.D = F.Data(os.path.join(data, f"{sid}.npz"))
        O, tp, dr = means(spec[1], spec[2], D.hour), D.p[:, :, 1], D.p[:, :, 2]
        self.side = []
        for s, ok, least, lo, hi in ((NW, (tp >= 9.5) & ~D.ws, 1.0, 0, .11), (NE, (tp >= 6) & (tp < 9.5), .8, .1, .18)):
            some, k, n = strongest(D.phs, tp, ok)
            T, H, A = tp[n, k], D.phs[n, k], dr[n, k]
            self.side.append((T, H, A, truth(spec[0], O, T, A, some & (H >= least) & sector(A, s) & (D.day <= 5), lo, hi)))


class Every:
    """Each hour's main long swell (9.5 s and more, not wind sea) and main short swell (6-9.5 s), any direction, 0.4 m and
    more: GFS's period, height, direction, the buoy's error (s) and the hour's lead, day and season."""

    def __init__(self, D, spec):
        O, tp, dr = means(spec[1], spec[2], D.hour), D.p[:, :, 1], D.p[:, :, 2]
        T, H, A, d, lg = [], [], [], [], []
        for ok, lo, hi, long in (((tp >= 9.5) & ~D.ws, 0, .11, True), ((tp >= 6) & (tp < 9.5), .1, .18, False)):
            some, k, n = strongest(D.phs, tp, ok)
            T.append(tp[n, k]), H.append(D.phs[n, k]), A.append(dr[n, k]), lg.append(np.full(len(k), long))
            d.append(truth(spec[0], O, T[-1], A[-1], some & (H[-1] >= .4), lo, hi))
        self.T, self.H, self.A, self.d, self.long = map(np.concatenate, (T, H, A, d, lg))
        self.day, self.lead, self.season, self.hour = (np.tile(x, 2) for x in (D.day, D.lead, D.season, D.hour))
        self.ok = np.isfinite(self.d) & (self.hour < F.EVENT[0])
        self.W = (F.size_nodes(self.H, SIZES)[:, :, None] * F.nodes(self.T, self.A)[:, None, :]).reshape(len(self.T), -1)
        self.fade = np.clip((P.END_H - self.lead) / (P.END_H - P.FULL_H), 0, 1)
        self.taper = np.clip((self.T - 5) / 1.5, 0, 1)

    def groups(self):
        """[(name, rows, rule)]: what the grid is judged on (rule: beat / keep / tie, against the two-number rule)."""
        A, H, lg = self.A, self.H, self.long
        wnw, n_, ne, s_ = (A - 255) % 360 <= 80, (A - 335) % 360 <= 40, (A - 15) % 360 <= 45, (A - 150) % 360 <= 70
        return [("every main swell", np.ones(len(A), bool), "beat"), ("main swells 2+ m", H >= 2, "tie"),
                ("long W-NW 255-335, 1+ m", lg & wnw & (H >= 1), "keep"), ("long W-NW, 0.4-1 m", lg & wnw & (H < 1), "keep"),
                ("long NNW-N 335-15, 1+ m", lg & n_ & (H >= 1), "keep"), ("long NNE-NE 15-60, 0.75+ m", lg & ne & (H >= .75), "keep"),
                ("long S 150-220", lg & s_, "keep"), ("short NNE-E 20-110, 0.8+ m", ~lg & sector(A, NE) & (H >= .8), "keep"),
                ("short N-NNW 335-20", ~lg & ((A - 335) % 360 <= 45), "keep")]


def node_rule(shift):
    """The two-number rule's shift at the grid's nodes (every size), before the short-period taper."""
    return np.tile(np.array([P.fixed(shift, 10.0, d) for d in np.tile(np.arange(F.DIRS) * 45.0, len(F.TP))]), len(SIZES))


def fit_grid(W, y, g0):
    """The grid (s) from errors y: ridge toward g0, errors past HUBER counted less (the middle of the errors decides)."""
    g = np.linalg.solve(W.T @ W + LAM * np.eye(W.shape[1]), W.T @ y + LAM * g0)
    for _ in range(8):
        w = np.minimum(1, HUBER / np.maximum(abs(y - W @ g), 1e-6))
        g = np.linalg.solve(W.T @ (W * w[:, None]) + LAM * np.eye(W.shape[1]), W.T @ (y * w) + LAM * g0)
    return np.clip(g, P.GRID_LOW, P.GRID_HIGH)


def grid_doc(grid):
    """A v2 file's frame around one station's grid (for gfs_calib_period's own lookups)."""
    return {"periods": F.TP.tolist(), "sizes": list(SIZES)}, {"grid": [float(x) for x in grid]}


def judge_grid(sid, E, shift, out=print):
    """(the grid from all seasons, or None when held out it does not beat the two-number rule `shift` as the plan asks)."""
    pred, rule = np.zeros(len(E.d)), np.zeros(len(E.d))
    for z in np.unique(E.season):
        q, tr = E.season == z, E.ok & (E.day <= 2) & (E.season != z)
        pred[q] = (E.W[q] @ fit_grid(E.W[tr], E.d[tr], node_rule(shift)) * E.taper[q] * E.fade[q])
    rule = np.array([P.fixed(shift, t, a) for t, a in zip(E.T, E.A)]) * E.fade
    fails = []
    out(f"{sid} period grid, typical error (s): GFS / two numbers / grid   [share within 0.5 s]")
    for lab, dq in (("days 0-1", E.day <= 1), ("days 2-3", (E.day >= 2) & (E.day <= 3)), ("days 4-5", (E.day >= 4) & (E.day <= 5))):
        for name, q, how in E.groups():
            q = q & E.ok & dq
            if q.sum() < 80:
                continue
            a, b, c = rms(E.d[q]), rms(E.d[q] - rule[q]), rms(E.d[q] - pred[q])
            bad = (how == "beat" and lab == "days 0-1" and not c < b) or (how == "tie" and c > b + TIE_S) or (how == "keep" and c > GRID_WORSE * b)
            fails += [f"{name}, {lab}"] if bad else []
            out(f"  {lab} {name:>28} n={q.sum():5d}: {a:.2f} / {b:.2f} / {c:.2f}   [{np.mean(abs(E.d[q]) <= .5):.0%}, "
                f"{np.mean(abs(E.d[q] - rule[q]) <= .5):.0%}, {np.mean(abs(E.d[q] - pred[q]) <= .5):.0%}]{'   NO' if bad else ''}")
    out(f"{sid} PERIOD GRID: {'USED' if not fails else 'NOT USED (' + '; '.join(fails) + ')'}")
    tr = E.ok & (E.day <= 2)
    return None if fails else fit_grid(E.W[tr], E.d[tr], node_rule(shift))


class Live:
    """Both errors (the rule's own functions) and the truth at live.py's 3-hour table steps."""

    def __init__(self, sid, live, spec):
        T = self.T = L.Table(os.path.join(live, f"table_{sid}.npz"))
        U = L.Table(os.path.join(live, f"table_{L.UP}.npz"))
        O = means(spec[1], spec[2], T.hour)
        hourly = spec[1] // 60 % 60 < 25                 # NDBC, the site's source, posts every second record of a CDIP buoy
        H = means(spec[1][hourly], spec[2][hourly, 0], T.hour)
        self.runs, before = {}, {}
        for r, h, t, x in zip(T.run, T.lead, T.hour, self.errors(T, [(list(spec[0]), H)])):
            if x is not None:
                self.runs.setdefault(int(r), {})[int(t)] = x
                if h < 24:
                    before[int(t)] = x
        self.runs, self.before = {r: S.filled(d) for r, d in self.runs.items()}, S.filled(before)
        fu = [.0375] + list((L.EDGES[1:-2] + L.EDGES[2:-1]) / 2)
        ups = []
        for s in (L.UP, L.UP2):
            z = np.load(os.path.join(live, f"buoy_{s}.npz"))
            if len(z["t"]):
                ups.append((fu, means(z["t"] * 3600, z["e"][:, :len(fu)].astype(float) / .005, U.hour)))
        self.up = S.filled({int(h): x for h, x in zip(U.hour, self.errors(U, ups)) if x is not None})
        some, k, n = strongest(T.phs, T.tp, (T.tp >= 9.5) & ~T.ws)
        self.tp, self.hs, self.A = T.tp[n, k], T.phs[n, k], T.dir[n, k]
        self.d = truth(spec[0], O, self.tp, self.A, some & (self.hs >= .7) & sector(self.A, NW), 0, .11)

    def base(self, doc, s):
        """The fixed part's shift (s) of each row's main swell (every row is within the first day: no fade)."""
        return np.array([P.fixed_of(doc, s, t, a, h) for t, a, h in zip(self.tp, self.A, self.hs)])

    @staticmethod
    def errors(T, buoys):
        out = []
        for i in range(len(T.hour)):
            parts = [(T.phs[i, k], T.tp[i, k], T.dir[i, k], T.ws[i, k]) for k in range(C.PARTS) if T.phs[i, k] > 0]
            out.append(P.error(parts, [(f, list(e[i])) for f, e in buoys if np.isfinite(e[i, 0])]))
        return out

    def rows(self, age):
        """(table rows, features) of the hours both sides can speak for: the errors up to the readings' centre."""
        I, X = [], []
        for (r, h), i in self.T.at.items():
            o = r + h - age
            if 3 <= h - age <= 21 and np.isfinite(self.d[i]):
                run = self.runs.get(int(r), {})
                x = [P.recent(lambda t: run.get(t) if t >= r else self.before.get(t), o)] + [P.recent(self.up.get, o - k) for k in P.LAGS]
                if x[0] is not None and x[1] is not None:
                    I.append(i)
                    X.append([v or 0.0 for v in x])
        return np.array(I, int), np.array(X, float).reshape(-1, 1 + len(P.LAGS))


def solve(X, y):
    """Ridge, without a constant: no known error at the buoys means no live shift."""
    return np.linalg.solve(X.T @ X + L.RIDGE * len(X) * np.eye(X.shape[1]), X.T @ y)


def rms(x):
    return float(np.sqrt(np.mean(x ** 2))) if len(x) else float("nan")


def judge(sid, data, live, out=print):
    """{"shift": [NW, NE-E], "live": weights by age or None} from all seasons, each part only when its gate passes."""
    spec = spectra(C.STATIONS[sid])
    X = Fixed(sid, data, spec)
    D, shift, raw_shift = X.D, [], []
    for name, (T, H, A, d) in zip(("NW", "NE-E"), X.side):
        ok, near = np.isfinite(d) & (D.hour < F.EVENT[0]), D.day <= 2
        p = np.zeros(len(d))
        for s in np.unique(D.season):
            q = D.season == s
            p[q] = np.median(d[ok & near & ~q])
        fade = np.clip((P.END_H - D.lead) / (P.END_H - P.FULL_H), 0, 1)
        e = {n: (rms(d[q]), rms((d - p * fade)[q]), int(q.sum())) for n, q in (
            ("days 0-1", ok & (D.day <= 1)), ("days 2-3", ok & np.isin(D.day, (2, 3))), ("days 4-5", ok & np.isin(D.day, (4, 5))),
            (f"{BIG}+ m", ok & (D.day <= 1) & (H >= BIG)))}
        a, b = e["days 0-1"][:2]
        good = b <= GATE_FIXED * a and all(v[1] <= v[0] * 1.005 for k, v in e.items() if v[2])
        raw_shift.append(round(float(np.median(d[ok & near])), 2))
        shift.append(raw_shift[-1] if good else 0.0)
        c = ok & (D.day <= 1)
        out(f"{sid} {name}: middle error {np.median(d[c]):+.2f} s; typical error now -> shifted: "
            + ", ".join(f"{k} {v[0]:.2f} -> {v[1]:.2f} (n={v[2]})" for k, v in e.items())
            + f"; within 0.5 s {np.mean(abs(d[c]) <= .5):.0%} -> {np.mean(abs((d - p)[c]) <= .5):.0%}. PERIOD GATE {'PASS' if good else 'FAIL'} {raw_shift[-1]}")
    grid = judge_grid(sid, Every(D, spec), shift, out)
    frame, entry = grid_doc(grid) if grid is not None else ({}, {"shift": shift})
    fixed_ok = (grid is not None or shift[0] > 0) and sid in LIVE_STATIONS
    V = Live(sid, live, spec)
    T, weights, res = V.T, {m: [] for m in COLS}, {}
    base = V.base(frame, entry)                         # what the site and check() add before the live part
    for age in AGES:
        I, Z = V.rows(age)
        y, s, tr, big = V.d[I] - base[I], T.season[I], T.hour[I] < F.EVENT[0], V.hs[I] >= 1
        line = f"{sid} live, clock {age - L.CLOCK:+3d} h:"
        for mode, c in COLS.items():
            g = np.zeros(len(y))
            for z in np.unique(s):
                q = (s != z) & tr & big
                g[s == z] = Z[s == z][:, c] @ solve(Z[q][:, c], y[q])
            weights[mode].append([round(float(v), 3) for v in solve(Z[big][:, c], y[big])])
            for n, least in (("1.5+ m", 1.5), (f"{BIG}+ m", BIG)):
                q = tr & (V.hs[I] >= least)
                e = res[mode, age, n] = rms(V.d[I][q]), rms(y[q]), rms((y - g)[q])
                if mode == "both":
                    a, b, G = abs(V.d[I][q]), abs((y - g)[q]), g
                    line += f" {n} n={q.sum()} now {e[0]:.2f}, shifted {e[1]:.2f}, live {e[2]:.2f} (closer {np.mean(b < a - .1):.0%}, further {np.mean(b > a + .1):.0%});"
                else:
                    line += f" {mode} only {n} {e[2]:.2f};"
        out(line + f" weights {weights['both'][-1]}")
        if age in (6, 12) and (~tr).any():
            out("   EVENT " + "; ".join(f"{C.EPOCH + timedelta(hours=int(T.hour[i])):%d/%H}Z {V.tp[i]:.1f} -> {V.tp[i] + base[i] + v:.1f}, buoy {V.tp[i] + V.d[i]:.1f}"
                                        for i, v in zip(I[~tr], G[~tr])))
    good = {}
    for mode in COLS:                                    # up to the first age that does not help
        good[mode] = next((k for k, age in enumerate(AGES) if any(
            not res[mode, age, n][2] < min(res[mode, age, n][:2]) for n in ("1.5+ m", f"{BIG}+ m"))), len(AGES))
        weights[mode] = [w if k < good[mode] else [0.0] * len(w) for k, w in enumerate(weights[mode])]
    n = good["both"]
    ok = fixed_ok and all(a in AGES[:n] and res["both", a, "1.5+ m"][2] <= GATE_LIVE * res["both", a, "1.5+ m"][0] for a in L.GATE_AGES)
    out(f"{sid} LIVE PERIOD GATE {'PASS' if ok else 'FAIL'}, ages that help: {good}")
    return {**entry, **({"live": {m: w[:n] for m, w in weights.items()}} if ok else {})}


def check(data, live, doc, out=print):
    """The committed file on the last 12 months. True unless a part is seen to make the periods worse, or a live
    part cannot be judged."""
    fine = True
    for sid, s in doc["stations"].items():
        spec = spectra(C.STATIONS[sid])
        X = Fixed(sid, data, spec)
        year = X.D.hour > X.D.hour.max() - 365 * 24
        if "grid" in s:                                  # the grid: every main swell of the first two days
            E = Every(X.D, spec)
            q = np.isfinite(E.d) & (E.day <= 1) & (E.hour > X.D.hour.max() - 365 * 24)   # E.ok drops the hours after EVENT (training)
            p = np.array([P.fixed_of(doc, s, t, a, h) for t, a, h in zip(E.T[q], E.A[q], E.H[q])])
            if q.sum() < 100:
                if spec[1][-1] > 3600 * (X.D.hour.max() - 24 * 60):
                    fine = False
                    out(f"NO: {sid}: the period grid cannot be judged ({q.sum()} hours)")
            else:
                a, b = rms(E.d[q]), rms(E.d[q] - p)
                out(f"periods {sid}, grid, last 12 months of data ({q.sum()} main swells): GFS {a:.2f} s, shifted {b:.2f}")
                if not b < a:
                    fine = False
                    out(f"NO: {sid}: the period grid no longer helps; GFS_CALIB_PERIOD=0 in Render turns it off")
        for name, v, (T, H, A, d) in zip(("NW", "NE-E"), s.get("shift", (0, 0)), X.side):
            q = np.isfinite(d) & year & (X.D.day <= 1)
            if v and q.sum() < 100:
                if spec[1][-1] > 3600 * (X.D.hour.max() - 24 * 60):      # a buoy long off the air cannot be judged; one that reports can
                    fine = False
                    out(f"NO: {sid}: the {name} period shift cannot be judged ({q.sum()} hours)")
            elif v:
                a, b = rms(d[q]), rms(d[q] - v)
                out(f"periods {sid} {name}, last 12 months of data ({q.sum()} hours): GFS {a:.2f} s, shifted {b:.2f}")
                if not b < a:
                    fine = False
                    out(f"NO: {sid}: the {name} period shift no longer helps; GFS_CALIB_PERIOD=0 in Render turns it off")
        if "live" not in s:
            continue
        V, e = Live(sid, live, spec), []
        for age in L.GATE_AGES:
            I, Z = V.rows(age)
            q = (V.hs[I] >= 1.5) & (V.T.hour[I] > V.T.hour.max() - 365 * 24)
            g = Z[q] @ np.array(s["live"]["both"][doc["ages"].index(age)])
            base = V.base(doc, s)[I][q]
            e.append(np.c_[V.d[I][q], V.d[I][q] - base, V.d[I][q] - base - g])
        e = np.concatenate(e)
        a, f, b = (rms(e[:, k]) for k in range(3))
        t = np.load(os.path.join(live, f"buoy_{sid}.npz"))["t"]       # hours since 1970
        if len(e) < 100 and (not len(t) or t.max() < V.T.hour.max() - 30 * 24):
            out(f"live periods {sid}: skipped, its buoy is off the air")
            continue
        if len(e) < 100 or not b < min(a, f):
            fine = False
            out(f"NO: {sid}: the live period correction no longer helps or cannot be judged ({len(e)} hours: GFS {a:.2f} s, shifted {f:.2f}, live {b:.2f})")
        else:
            out(f"live periods {sid}, 1-7 h ahead ({len(e)} hours of 1.5+ m swell): GFS {a:.2f} s, shifted {f:.2f}, with the live buoys {b:.2f}")
    return fine


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=("judge", "check"))
    for k in ("--data", "--live", "--weights", "--write"):
        ap.add_argument(k)
    ap.add_argument("--stations", default=",".join(L.TARGETS))
    a = ap.parse_args()
    if a.what == "check":
        try:
            return 0 if check(a.data, a.live, P.load(a.weights)) else 1
        except Exception as exc:                         # the issue quotes the NO lines
            print(f"NO: the period part could not be checked: {type(exc).__name__}: {exc}", flush=True)
            raise
    got = {sid: judge(sid, a.data, a.live) for sid in a.stations.split(",")}
    got = {sid: s for sid, s in got.items() if "grid" in s or any(s["shift"])}
    if a.write and got:
        n = min((len(s["live"]["both"]) for s in got.values() if "live" in s), default=1)
        for s in got.values():
            if "live" in s:
                s["live"] = {m: w[:n] for m, w in s["live"].items()}
        doc = {"format": P.FORMAT, "gfs": F.GFS, "periods": F.TP.tolist(), "directions": F.DIRS, "sizes": list(SIZES),
               "ages": list(AGES[:n]), "end": L.AGES[n], "stations": got}
        with open(a.write, "w", encoding="utf-8", newline="\n") as f:
            json.dump(doc, f, separators=(",", ":"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
