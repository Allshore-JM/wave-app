"""Fit and judge the GFS calibration factors from collect.py's files.

  python tools/calib/fit.py --data DIR            # the held-out tests and the gate, nothing written
  python tools/calib/fit.py --data DIR --write F  # also the factors of the stations that pass, as gfs_calib.json

A swell's ENERGY factor is read from a grid of period nodes x 8 directions, interpolated between nodes (so a table cell
never jumps when a period drifts). The grid is fitted so that the table's swells, each times its factor, add up to the
buoy's energy in every frequency band and to its north and east components. First one grid for days 0-5 together, its
thin nodes pulled toward the station's overall factor; then the three lead grids, their thin nodes pulled toward that
grid, so a swell seldom seen in training does not change from day to day. No node leaves the swell limits. Three grids (lead days 0-1, 2-3, 4-5) are blended by lead hour and fade to no correction at FADE_END:
by day 10 a correction no longer helps, and a sudden end would show as a false drop in the table. Every judged hour is predicted from OTHER seasons (August-July) only.
"""
import argparse
import json
import math
import os
from datetime import datetime, timedelta

import numpy as np

NB, PARTS = 6, 6
PART_W = 4 + 3 * NB
TP = np.array([6.0, 8.5, 11.0, 13.5, 16.0, 19.0])        # period nodes, s (held beyond the ends)
DIRS = 8                                                 # direction nodes: from N, NE, E ...
NK = len(TP) * DIRS
GROUPS = {"0-1": (0, 1), "2-3": (2, 3), "4-5": (4, 5)}   # lead days sharing one grid
LEAD_H = (24.0, 72.0, 120.0)                             # the lead hour each grid stands for
FADE_END = 240.0                                         # the lead hour where the correction has faded to none
LOW, HIGH = 0.5, 1.6                                     # a swell's HEIGHT factor is held in here
WS_LOW, WS_HIGH = 0.8, 1.3                               # ... and the wind sea's in here
WIND_FADE, WIND_MAX = 20.0, 24.0                         # m/s: the correction fades out between them (the training
#                                                          hours reach 20.2: stronger wind is unknown ground)
RIDGE, MOMENT = 0.1, 0.5
EPOCH = datetime(1970, 1, 1)
EVENT = tuple((t - EPOCH).total_seconds() / 3600 for t in (datetime(2026, 12, 7, 18), datetime(2026, 12, 10)))   # shown apart
GFS = "v16"                                              # the version every training run comes from (collect.py FIRST)
GATE_ALL = 0.80                                          # the held-out error must fall to this share or less


def nodes(tp, d):
    """Interpolation weights [..., NK] of swells (period, direction) over the grid."""
    tp, d = np.asarray(tp, float), np.asarray(d, float)
    i = np.clip(np.searchsorted(TP, tp, "right") - 1, 0, len(TP) - 2)
    a = np.clip((tp - TP[i]) / (TP[i + 1] - TP[i]), 0, 1)
    x = (d % 360) / (360 / DIRS)
    j = np.floor(x).astype(int) % DIRS
    b = x - np.floor(x)
    w = np.zeros(tp.shape + (NK,))
    for di, wa in ((0, 1 - a), (1, a)):
        for dj, wb in ((0, 1 - b), (1, b)):
            np.put_along_axis(w, ((i + di) * DIRS + (j + dj) % DIRS)[..., None],
                              np.take_along_axis(w, ((i + di) * DIRS + (j + dj) % DIRS)[..., None], -1) + (wa * wb)[..., None], -1)
    return w


class Data:
    def __init__(self, path):
        z = np.load(path)
        self.day, self.hour, self.obs, rec = z["day"], z["hour"], z["obs"].astype(float), z["rec"].astype(float)
        self.lead = self.day * 24 + self.hour % 24                   # every run used is a 00Z run
        self.hs, self.u = rec[:, 0], rec[:, 1]
        p = rec[:, 2:].reshape(-1, PARTS, PART_W)
        self.p, self.phs, self.ws = p, p[:, :, 0], p[:, :, 3] > 0
        self.e = p[:, :, 4:].reshape(-1, PARTS, 3, NB)               # energy / north / east per band
        self.w = nodes(p[:, :, 1], p[:, :, 2])
        when = [EPOCH + timedelta(hours=float(h)) for h in self.hour]
        self.season = np.array([t.year if t.month >= 8 else t.year - 1 for t in when])
        self.month = np.array([t.month for t in when])
        self.obs_hs = 4 * np.sqrt(self.obs[:, 0].sum(1))
        self.obs_long = 4 * np.sqrt(self.obs[:, 0, :3].sum(1))       # periods over 12.5 s
        self.mod_long = 4 * np.sqrt(self.e[:, :, 0, :3].sum((1, 2)))


def fit(D, m, ridge=RIDGE, moment=MOMENT, prior=None):
    """The energy-factor grid from the hours `m`, thin nodes pulled toward `prior` (None = the overall energy factor), and
    the overall energy factor."""
    k = D.obs[m, 0].sum() / D.e[m, :, 0].sum()
    A, b, n = np.zeros((NK, NK)), np.zeros(NK), 0.0
    for band in range(NB):
        tot = D.e[m, :, 0, band].sum(1)
        wt = 1 / np.maximum(tot, np.median(tot) + 1e-4)
        for c, s in ((0, 1.0), (1, moment), (2, moment)):
            X = np.einsum("np,npk->nk", D.e[m, :, c, band], D.w[m]) * (np.sqrt(wt) * s)[:, None]
            A += X.T @ X
            b += X.T @ (D.obs[m, c, band] * np.sqrt(wt) * s)
    lam = ridge * np.trace(A) / NK
    g = np.clip(np.full(NK, k) if prior is None else prior, LOW ** 2, HIGH ** 2)
    M, v = A + lam * np.eye(NK), b + lam * g
    step = 1 / np.linalg.eigvalsh(M)[-1]
    for _ in range(3000):
        g = np.clip(g - step * (M @ g - v), LOW ** 2, HIGH ** 2)
    return g, k


def fit_leads(D, m, **kw):
    """[(grid, overall factor)] of the three lead groups from the hours `m`."""
    base, _ = fit(D, (D.day <= 5) & m, **kw)
    return [fit(D, np.isin(D.day, d) & m, prior=base, **kw) for d in GROUPS.values()]


def lead_weights(lead):
    """[hour, 3]: each grid's share at a lead hour; the shares fall from 1 to 0 in sum between LEAD_H[-1] and FADE_END."""
    x = np.r_[LEAD_H, FADE_END]
    return np.stack([np.interp(lead, x, np.eye(4)[i]) for i in range(3)], 1)


def height_factors(D, grids):
    """[hour, part]: the height factor the table applies: each grid's factor capped, then blended by lead (the missing
    share counts as 1), less of it in strong wind."""
    f = np.sqrt(np.maximum(np.stack([D.w @ g for g in grids], 1), 0))            # [hour, grid, part]
    f = np.where(D.ws[:, None], np.clip(f, WS_LOW, WS_HIGH), np.clip(f, LOW, HIGH))
    lw = lead_weights(D.lead)
    f = (f * lw[:, :, None]).sum(1) + (1 - lw.sum(1))[:, None]
    return 1 + (f - 1) * np.clip((WIND_MAX - D.u) / (WIND_MAX - WIND_FADE), 0, 1)[:, None]


def apply(D, f):
    """(total Hs, Hs of the energy over 12.5 s) after the factors; energy outside the listed swells stays as it is."""
    tot = np.sqrt(np.maximum(D.hs ** 2 + ((f ** 2 - 1) * D.phs ** 2).sum(1), 0))
    return tot, 4 * np.sqrt(((f ** 2)[:, :, None] * D.e[:, :, 0, :3]).sum((1, 2)))


def rmse(a, b):
    return math.sqrt(((a - b) ** 2).mean()) if len(a) else float("nan")


def held_out(D, **kw):
    """Every hour predicted from the other seasons: [total, over 12.5 s] per swell, then the same with one factor."""
    P = np.full((len(D.hs), 4), np.nan)
    for s in np.unique(D.season):
        q = D.season == s
        fits = fit_leads(D, ~q, **kw)
        P[q, 0], P[q, 1] = (x[q] for x in apply(D, height_factors(D, [g for g, _ in fits])))
        P[q, 2], P[q, 3] = (x[q] for x in apply(D, height_factors(D, [np.full(NK, k) for _, k in fits])))
    return P


def judge(sid, D, out=print, **kw):
    """The plan's gate: over the hours of days 0-5 together the error falls to GATE_ALL of raw or less, and the large
    swells improve at days 1 and 3. The days are printed one by one too."""
    ev = (D.hour >= EVENT[0]) & (D.hour < EVENT[1])
    big = D.mod_long >= 2.0
    P = held_out(D, **kw)
    out("")
    out(f"== {sid}: {len(D.hs)} hours. Typical error (m) raw / one factor / per swell; W = hours per swell made worse by > 0.1 m")
    ok = True
    for day in ("0-5", 0, 1, 2, 3, 4, 5, 7, 10, 14):
        dd = D.day <= 5 if day == "0-5" else D.day == day
        line = f" day {day!s:>3}:"
        for name, q in (("all", dd & ~ev), ("May-Sep", dd & ~ev & (D.month >= 5) & (D.month <= 9)),
                        ("GFS swell 2+ m", dd & ~ev & big), ("buoy swell 3+ m", dd & ~ev & (D.obs_long >= 3))):
            o, r = D.obs_hs[q], D.hs[q]
            worse = (abs(P[q, 0] - o) > abs(r - o) + 0.1).mean() if q.any() else float("nan")
            a, b, c = rmse(r, o), rmse(P[q, 2], o), rmse(P[q, 0], o)
            line += f" | {name} n={q.sum()} {a:.2f}/{b:.2f}/{c:.2f} W{worse:.0%}"
            if name == "all" and day == "0-5":
                ok &= c <= GATE_ALL * a
            if name == "GFS swell 2+ m" and day in (1, 3):
                ok &= c < a
        q = dd & ev
        if q.any() and day != "0-5":
            line += f" | EVENT max buoy {D.obs_hs[q].max():.1f} raw {D.hs[q].max():.1f} one {P[q, 2].max():.1f} per swell {P[q, 0].max():.1f}"
        out(line)
    out(f" GATE {sid}: {'PASS' if ok else 'FAIL'}")
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--write")
    a = ap.parse_args()
    good = {}
    for n in sorted(os.listdir(a.data)):
        if n.endswith(".npz"):
            D = Data(os.path.join(a.data, n))
            if judge(n[:-4], D):
                good[n[:-4]] = D
    if a.write:
        doc = {"format": "gfs-calib-v1", "gfs": GFS, "trained": {}, "periods": TP.tolist(), "directions": DIRS, "lead_hours": list(LEAD_H), "fade_end": FADE_END,
               "limits": {"swell": [LOW, HIGH], "wind_sea": [WS_LOW, WS_HIGH], "wind": [WIND_FADE, WIND_MAX]}, "stations": {}}
        for sid, D in good.items():
            doc["trained"][sid] = {"hours": len(D.hour), "last": f"{EPOCH + timedelta(hours=float(D.hour.max())):%Y%m%d%H}"}
            doc["stations"][sid] = [np.round(np.sqrt(g), 3).tolist() for g, _ in fit_leads(D, np.ones(len(D.day), bool))]
        with open(a.write, "w", encoding="utf-8", newline="\n") as f:
            json.dump(doc, f, separators=(",", ":"))


if __name__ == "__main__":
    main()
