"""Training data for the GFS calibration (gfs_calib.json): what our GFS table showed, and what the buoy measured.

  python tools/calib/collect.py --out DIR [--stations 51201,...] [--workers 10]

Model side: NOAA's AWS archive of station spectra (`bulls.t00z/gfswave.<sid>.spec`), single hours by byte range, split
with the SITE'S OWN splitter (partition2d.partition_v2), kept and rounded as the spectral job encodes them. Per swell
also its energy, and its energy's north and east components, in BANDS (so a swell is compared with the buoy in the
buoy's own frequency bands, and a swell from the wrong side is told from a right one).
Buoy side: CDIP spectra (archive + realtime), the mean of the records within 90 min of the hour, in the same bands.
One .npz per station in DIR. Read-only towards every service; run by hand or each quarter by .github/workflows/gfs-calib.yml.
"""
import argparse
import math
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import datetime, timedelta

import numpy as np
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "model_frames"))
import partition2d as P2  # noqa: E402
import ww3spec  # noqa: E402
sys.path.insert(0, HERE)
import watch  # noqa: E402
from fit import GFS  # noqa: E402

AWS = "https://noaa-gfs-bdp-pds.s3.amazonaws.com"
CDIP = "https://thredds.cdip.ucsd.edu/thredds/dodsC/cdip"
STATIONS = {"51201": "106", "51202": "098", "51205": "187", "51208": "202"}
EDGES = np.array([0, .058, .068, .08, .1, .15, .6])      # Hz: periods over 17.2, 14.7, 12.5, 10, 6.7 s, and shorter
NB = len(EDGES) - 1
PARTS = 6
HEAD, STEP = 985, 20137                                  # bytes: the .spec header, one hour
EPOCH = datetime(1970, 1, 1)
FIRST = datetime(2021, 3, 23)                            # GFS v16, the first wave-coupled archive
NEAR_DAYS, FAR_DAYS = (0, 1, 2, 3, 4, 5), (7, 10, 14)
PART_W = 4 + 3 * NB                                      # hs, tp, dir, wind sea, then energy / north / east per band


def get(session, url, headers=None, tries=5, timeout=120):
    for k in range(tries):
        try:
            r = session.get(url, headers=headers or {}, timeout=timeout)
            if r.status_code in (200, 206):
                return r.content
            if r.status_code in (404, 416):
                return None
        except requests.RequestException:
            pass
        time.sleep(1 + k)
    return None


def shares(lo, hi, edges=EDGES):
    """[band, bin]: the share of each frequency bin lying in each band."""
    return np.array([np.clip((np.minimum(hi, b) - np.maximum(lo, a)) / (hi - lo), 0, 1)
                     for a, b in zip(edges[:-1], edges[1:])])


def hour_record(freqs, dirs, E, u, ud):
    """[total Hs, u10, parts x PART_W] as the table shows the hour."""
    df = P2.bin_widths(freqs)
    W = E * df[:, None] * (360.0 / len(dirs))
    mid = np.sqrt(freqs[1:] * freqs[:-1])
    S = shares(np.r_[freqs[0] ** 2 / mid[0], mid], np.r_[mid, freqs[-1] ** 2 / mid[-1]])
    th = np.radians(dirs)
    parts, lab = P2.partition_v2(freqs, dirs, E, wind=(u, ud))
    keep = sorted((p for p in parts if p["hs"] >= 0.05), key=lambda p: (-p["hs"] ** 2 * p["tp"], p["label"]))[:PARTS]
    out = np.zeros(2 + PARTS * PART_W, np.float32)
    out[0], out[1] = round(ww3spec.hs_of(freqs, dirs, E), 2), u
    for i, p in enumerate(keep):
        w = np.where(lab == p["label"], W, 0.0)
        out[2 + i * PART_W:2 + (i + 1) * PART_W] = np.r_[round(p["hs"], 2), round(p["tp"], 1), round(p["dir"]) % 360,
                                                       p["ws"], S @ w.sum(1), S @ (w @ np.cos(th)), S @ (w @ np.sin(th))]
    return out


def run_rows(job):
    """One station-run: [(day, valid hour since 1970, record)]."""
    sid, run, days = job
    url = f"{AWS}/gfs.{run:%Y%m%d}/00/wave/station/bulls.t00z/gfswave.{sid}.spec"
    out = []
    with requests.Session() as s, ThreadPoolExecutor(8) as ex:
        s.mount("https://", requests.adapters.HTTPAdapter(pool_maxsize=8))
        head = get(s, url, {"Range": f"bytes=0-{HEAD - 1}"})
        if not head:
            return out
        hours = [24 * d + h for d in days for h in (0, 6, 12, 18)]
        bodies = ex.map(lambda h: get(s, url, {"Range": f"bytes={HEAD + STEP * h}-{HEAD + STEP * (h + 1) - 1}"}), hours)
        for h, b in zip(hours, bodies):
            try:
                sp = ww3spec.read(head + b)
                when, E, u, ud = sp.steps[0]
            except (TypeError, ValueError):
                continue
            if when != run + timedelta(hours=h):         # the layout moved: never train on a wrong hour
                continue
            out.append((h // 24, (when - EPOCH).total_seconds() / 3600, hour_record(sp.freqs, sp.dirs, E, u, ud)))
    return out


def dods(session, url, dtype, n):
    """One variable per request: the server answers several in ITS order, not the query's."""
    b = get(session, url, timeout=300)
    if b is None:
        raise RuntimeError(f"no answer: {url}")
    b = b[b.index(b"Data:\n") + 6:]
    m = int.from_bytes(b[:4], "big")
    if n is not None and m != n:
        raise RuntimeError(f"{m} values, {n} expected: {url}")
    return np.frombuffer(b[8:8 + m * np.dtype(dtype).itemsize], dtype)


def cdip_file(session, base, edges=EDGES):
    """(record times, [time, 3, band]: energy, north, east components)."""
    t = dods(session, f"{base}.dods?waveTime", ">i4", None).astype(np.int64)
    a, n = int(np.searchsorted(t, (FIRST - EPOCH).total_seconds() - 86400)), len(t)
    if a >= n:
        return np.zeros(0, np.int64), np.zeros((0, 3, len(edges) - 1))
    bw = dods(session, f"{base}.dods?waveBandwidth", ">f4", None).astype(float)
    fr = dods(session, f"{base}.dods?waveFrequency", ">f4", None).astype(float)
    nf = len(fr)

    def grid(name):
        return np.concatenate([dods(session, f"{base}.dods?{name}.{name}[{s}:1:{min(n, s + 20000) - 1}][0:1:{nf - 1}]", ">f4",
                                    (min(n, s + 20000) - s) * nf).reshape(-1, nf) for s in range(a, n, 20000)]).astype(float)
    E, A1, B1 = grid("waveEnergyDensity"), grid("waveA1Value"), grid("waveB1Value")
    hs = dods(session, f"{base}.dods?waveHs[{a}:1:{n - 1}]", ">f4", n - a)
    flag = dods(session, f"{base}.dods?waveFlagPrimary[{a}:1:{n - 1}]", "i1", n - a)
    ok = (flag == 1) & (E >= 0).all(1) & (hs > 0) & (hs < 25) & (abs(A1) <= 1.01).all(1) & (abs(B1) <= 1.01).all(1)
    check = np.median(4 * np.sqrt((E[ok] * bw).sum(1)) / hs[ok])
    if not 0.98 < check < 1.02:                          # the spectra must add up to the buoy's own height
        raise RuntimeError(f"{base}: 4 sqrt(m0) / Hs = {check:.3f}")
    S = shares(fr - bw / 2, fr + bw / 2, edges).T
    return t[a:][ok], np.stack([(X[ok] * bw) @ S for X in (E, E * A1, E * B1)], 1)


def buoy(cdip_id, edges=EDGES):
    with requests.Session() as s:
        t, m = cdip_file(s, f"{CDIP}/archive/{cdip_id}p1/{cdip_id}p1_historic.nc", edges)
        live = f"{CDIP}/realtime/{cdip_id}p1_rt.nc"
        if get(s, f"{live}.dds", tries=3) is None:        # the buoy is off the air (51208, December 2026): its archive alone
            print(f"cdip {cdip_id}: no realtime file, archive only", flush=True)
            return t, m
        t2, m2 = cdip_file(s, live, edges)
    new = t2 > (t[-1] if len(t) else 0)
    return np.r_[t, t2[new]], np.r_[m, m2[new]]


def at_hours(t, m, hours, half=5400):
    c = np.concatenate([np.zeros((1,) + m.shape[1:]), np.cumsum(m, 0)])
    a, b = np.searchsorted(t, hours * 3600 - half), np.searchsorted(t, hours * 3600 + half, "right")
    out = (c[b] - c[a]) / np.maximum(b - a, 1)[:, None, None]
    out[b - a < 2] = np.nan
    return out


def jobs(sid, last):
    run, i = FIRST, 0
    while run <= last:
        if run.month >= 10 or run.month <= 4 or i % 2 == 0:              # every day in the big-swell season
            yield sid, run, NEAR_DAYS + (FAR_DAYS if i % 3 == 0 else ())
        run, i = run + timedelta(days=1), i + 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--stations", default=",".join(STATIONS))
    ap.add_argument("--workers", type=int, default=10)
    ap.add_argument("--last", help="the last run's day, YYYYMMDD (blank = today)")
    a = ap.parse_args()
    if not a.last:
        now = watch.read_version()                       # unreadable: go on, refresh_guard.py asks again before publishing
        if now and f"v{now[0]}" != GFS:
            sys.exit(f"NOAA runs GFS v{now[0]}.{now[1]} now: give --last, the last day of {GFS} (never train on two models)")
        a.last = time.strftime("%Y%m%d", time.gmtime())
    with ProcessPoolExecutor(a.workers) as ex:
        for sid in a.stations.split(","):
            t0 = time.time()
            t, m = buoy(STATIONS[sid])
            rows = [r for rs in ex.map(run_rows, jobs(sid, datetime.strptime(a.last, "%Y%m%d")), chunksize=4) for r in rs]
            day, hour = np.array([r[0] for r in rows]), np.array([r[1] for r in rows])
            obs = at_hours(t, m, hour)
            ok = ~np.isnan(obs[:, 0, 0])
            np.savez_compressed(os.path.join(a.out, f"{sid}.npz"), day=day[ok], hour=hour[ok], obs=obs[ok].astype(np.float32),
                                rec=np.array([r[2] for r in rows])[ok], edges=EDGES)
            print(f"{sid}: {len(rows)} model hours, {ok.sum()} with the buoy, buoy records {len(t)}, "
                  f"last {EPOCH + timedelta(hours=float(hour[ok].max()))}, {time.time() - t0:.0f} s", flush=True)


if __name__ == "__main__":
    main()
