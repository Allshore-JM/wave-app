"""Quality checks on the SST anomaly (the SST layer's "Anomalies" box), job side (plan section 82, G102).

Two kinds of impossible anomaly reached the map on 2026-12-15:

1. A day-to-day jump in MUR that nothing else saw. MUR's 2026-12-15 analysis read 6-8 C too warm over the US southeast
   shelf (Florida to Cape Hatteras) against ~20 NDBC buoys and NOAA OISST, which both stayed within ~1 C of the day
   before; the same day dropped 3-6 C in patches of the Irminger Sea, the Agulhas and the Kuroshio, again with OISST
   steady. The check: on t0's 0.25-degree nodes, a node is suspect when MUR moved more than JUMP_C since the reference
   (the last accepted value of that node) AND moved away from the day's OISST by more than DIVERGE_C:
       |M - R| > JUMP_C   and   |M - O| - |R - O| > DIVERGE_C
   A real change (a front moving, a cold-air outbreak) shows in OISST too and passes; a MUR glitch does not. On
   2026-12-14 -> 15 this flags ~0.1 % of the ocean (every one a glitch on inspection) and every SE-shelf buoy cell
   that was off by more than ~4 C. The anomaly is left EMPTY on the suspect nodes and one ring around them (the
   temperature layer is not touched). Suspect nodes keep their previous reference, so a glitch that lasts two days is
   still caught on the second.
   The reference is stored in R2 (REF_KEY, float16, ~2 MB); without one (the first run) it is taken from the newest
   published day's t0 tile. Without a usable reference or OISST the check is skipped with a note and the anomaly is published as before.

2. Warm anomalies on near-freezing water. MUR's own anomaly is consistent (its 2003-2014 average is never below the
   -1.8 C freezing floor), but the 1991-2020 shift (sst_shift: OISST 2003-2014 mean minus its 1991-2020 normal) is
   positive along ice edges that retreated, and adding it to water at -1.8 C claimed a 1991-2020 normal under freezing.
   The cap: anomaly <= SST - (-1.8 C), i.e. the implied normal is never below freezing.

OISST: NOAA NCEI OISST v2.1 AVHRR daily (doi:10.25921/RE9P-PT57), public domain, ~1.6 MB a day, out about the same
time as MUR's day. Only used as the reference for the check, never drawn.
"""
import io
import urllib.request
import warnings
from datetime import datetime, timedelta

import numpy as np

import sst_tiles as T

FREEZE_C = -1.8                   # sea water's freezing point (MUR's floor: analysed_sst raw -26800)
FREEZE_RAW = int(round((T.SST_OFF - FREEZE_C) * 1000))   # anomaly raw <= sst raw + this (26800)
JUMP_C = 2.5                      # MUR's move since the reference
DIVERGE_C = 2.0                   # ... that also moved it this much further from OISST
RING = 1                          # nodes around a suspect node left empty too
REF_KEY = "sst/v1/qc/ref.npz"     # the last accepted t0 nodes (float16) and their day
REF_MAX_AGE_D = 4                 # an older reference is not used (a long outage: the jump means nothing)
OISST_URL = ("https://www.ncei.noaa.gov/data/sea-surface-temperature-optimum-interpolation/v2.1/access/avhrr/"
             "{ym}/oisst-avhrr-v02r01.{day}{tail}.nc")
OISST_TIMEOUT_S = 30              # per request: at most 6 requests, so a dead NCEI costs a few minutes, not the run
OISST_BACK_D = 2                  # the day's OISST, else up to this many days before it (SST moves slowly)
UA = "allshoresurf.com sst qc (https://allshoresurf.com)"


# ---------------------------------------------------------------- 2. the freezing cap
def freeze_cap(anom, val, band=1000):
    """IN PLACE on `anom` (raw int16 after mask_like and the shift): on every pixel valued in both, anomaly <= SST + 1.8 C,
    so the normal it implies (SST - anomaly) is never below freezing. -> the number of pixels capped."""
    if anom.shape != val.shape:
        raise ValueError("anomaly and sst shapes differ")
    n = 0
    for b0 in range(0, val.shape[0], band):
        v, a = val[b0:b0 + band], anom[b0:b0 + band]
        ok = (v > T.FILLABLE) & (a > T.FILLABLE)
        cap = v.astype(np.int32) + FREEZE_RAW
        over = ok & (a > cap)
        k = int(over.sum())
        if k:
            a[over] = np.minimum(cap[over], 32767).astype(np.int16)
            n += k
    return n


# ---------------------------------------------------------------- 1. the jump check
def suspect_nodes(today, ref, oisst, jump=JUMP_C, diverge=DIVERGE_C):
    """Boolean grid (t0's nodes): MUR jumped since the reference AND away from OISST. NaN anywhere: not suspect."""
    if not (today.shape == ref.shape == oisst.shape):
        raise ValueError("qc grids differ in shape")
    with np.errstate(invalid="ignore"):
        moved = np.abs(today - ref) > jump
        away = (np.abs(today - oisst) - np.abs(ref - oisst)) > diverge
    return moved & away


def ring(flag, k=RING):
    """Chebyshev dilation by k nodes: rows clamp, columns periodic."""
    return T._dilate(flag, k) if k > 0 else flag


def next_ref(today, ref, flag):
    """The reference for the next day: today's nodes, except suspect nodes and nodes without a value today, which keep
    the old reference (NaN where there is none)."""
    if ref is None:
        return today.copy()
    out = np.where(np.isfinite(today) & ~flag, today, ref)
    return out


def blank(anom, geo, flag, step=T.T0_STEP, band=1000):
    """IN PLACE on `anom`: every pixel whose nearest t0 node is flagged -> NONE (no value: left empty, not filled).
    -> the number of valued pixels blanked."""
    res = geo.res(step)
    lon = (np.arange(geo.cols) - (180 * geo.px - 1)) / geo.px
    cols = flag.shape[1]
    ci = np.rint((lon + 180.0) / res).astype(np.int64) % cols
    n = 0
    for b0 in range(0, geo.rows, band):
        b1 = min(geo.rows, b0 + band)
        lat = (90 * geo.px - 1 - np.arange(b0, b1)) / geo.px
        ri = np.clip(np.rint((90.0 - lat) / res).astype(np.int64), 0, flag.shape[0] - 1)
        rows = flag[ri]
        if not rows.any():
            continue
        hit = rows[:, ci]
        a = anom[b0:b1]
        n += int((hit & (a > T.FILLABLE)).sum())
        a[hit] = T.NONE
    return n


def check(anom, val, geo, today, ref, oisst):
    """The jump check on one day (anom and val raw int16 on `geo`; today, ref, oisst on t0's nodes, deg C, NaN where
    none) -> (next reference, stats). Blanks the anomaly in place."""
    flag = suspect_nodes(today, ref, oisst)
    wide = ring(flag)
    px = blank(anom, geo, wide)
    stats = {"suspect_nodes": int(flag.sum()), "blanked_nodes": int(wide.sum()), "blanked_px": px}
    if flag.any():
        res = geo.res(T.T0_STEP)
        r, c = np.nonzero(flag)
        lat, lon = 90.0 - r * res, -180.0 + c * res
        stats["suspect_box"] = [round(float(lat.min()), 2), round(float(lat.max()), 2),
                                round(float(lon.min()), 2), round(float(lon.max()), 2)]
        d = today[flag] - ref[flag]
        stats["suspect_jump_c"] = [round(float(d.min()), 2), round(float(d.max()), 2)]
    return next_ref(today, ref, flag), stats


# ---------------------------------------------------------------- OISST
def _get(url, timeout=120):
    return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout)


def read_oisst(body):
    """An OISST v2.1 daily file's bytes -> (deg C, 720 x 1440, rows south to north from -89.875, columns from 0.125 E;
    NaN on land), its day (YYYYMMDD)."""
    import h5py
    with h5py.File(io.BytesIO(body), "r") as f:
        v = f["sst"]
        raw = v[0, 0]
        a = v.attrs
        scale = float(np.ravel(a.get("scale_factor", [1.0]))[0])
        off = float(np.ravel(a.get("add_offset", [0.0]))[0])
        fill = np.ravel(a["_FillValue"])[0]
        out = np.where(raw == fill, np.nan, raw * scale + off)
        lat, lon = f["lat"][:], f["lon"][:]
        if out.shape != (720, 1440) or abs(lat[0] + 89.875) > 1e-3 or abs(lon[0] - 0.125) > 1e-3:
            raise ValueError(f"unexpected OISST grid {out.shape}")
        t = float(f["time"][0])
    day = (datetime(1978, 1, 1, 12) + timedelta(days=t)).strftime("%Y%m%d")
    return out, day


def oisst_on_nodes(o, rows, cols):
    """OISST's 0.25-degree cells -> t0's nodes (lat = 90 - res * a, lon = -180 + res * b): the mean of the OISST cells
    whose centres are nearest the node (up to 2 x 2; NaN where all are land)."""
    res = 180.0 / (rows - 1)
    lat = 90.0 - res * np.arange(rows)
    lon = -180.0 + res * np.arange(cols)
    fr = (lat + 89.875) / 0.25
    fc = ((lon - 0.125) / 0.25) % 1440
    r0 = np.clip(np.floor(fr).astype(np.int64), 0, 719)
    r1 = np.clip(r0 + (fr > r0 + 1e-9), 0, 719)
    c0 = np.floor(fc).astype(np.int64) % 1440
    c1 = (c0 + (fc > np.floor(fc) + 1e-9)) % 1440
    stack = np.stack([o[r0][:, c0], o[r0][:, c1], o[r1][:, c0], o[r1][:, c1]])
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)               # all-NaN nodes (land): NaN, as wanted
        return np.nanmean(stack, axis=0)


def fetch_oisst(day, get=_get, log=print):
    """The OISST field nearest before `day` (the day itself, else up to OISST_BACK_D days back; preliminary or final)
    -> (field, its day) or (None, why)."""
    d0 = datetime.strptime(day, "%Y%m%d")
    tried = []
    for back in range(OISST_BACK_D + 1):
        d = (d0 - timedelta(days=back)).strftime("%Y%m%d")
        for tail in ("_preliminary", ""):
            url = OISST_URL.format(ym=d[:6], day=d, tail=tail)
            try:
                with get(url, timeout=OISST_TIMEOUT_S) as r:
                    body = r.read()
                o, fday = read_oisst(body)
                if fday != d:
                    raise ValueError(f"file day {fday}")
                return o, d
            except Exception as exc:                                   # noqa: BLE001
                tried.append(f"{d}{tail}: {exc.__class__.__name__}")
    why = "no OISST day (" + "; ".join(tried[:3]) + ")"
    log(why)
    return None, why


# ---------------------------------------------------------------- the reference
def ref_bytes(nodes, day, prev=None, prev_day=""):
    """The stored reference: the nodes accepted for `day`, and the reference that day was checked against (`prev`), so
    a rebuild of the same day (--force, a code fix) is checked against the day before, not against itself."""
    buf = io.BytesIO()
    prev = np.full(nodes.shape, np.nan) if prev is None else prev
    np.savez_compressed(buf, nodes=nodes.astype(np.float16), day=np.array(day),
                        prev=prev.astype(np.float16), prev_day=np.array(prev_day or ""))
    return buf.getvalue()


def ref_from_bytes(body):
    z = np.load(io.BytesIO(body), allow_pickle=False)
    return (z["nodes"].astype(np.float64), str(z["day"]), z["prev"].astype(np.float64), str(z["prev_day"]))


def age_ok(ref_day, day):
    """A reference day strictly before `day` and at most REF_MAX_AGE_D before it."""
    try:
        age = (datetime.strptime(day, "%Y%m%d") - datetime.strptime(ref_day, "%Y%m%d")).days
    except (TypeError, ValueError):
        return False
    return 1 <= age <= REF_MAX_AGE_D


def load_ref(store, day, shape=None, published=None, log=print):
    """The reference for `day` -> (nodes, its day, source) or (None, why, None). From REF_KEY (its own day, or for a
    rebuild of that day the reference it was checked against), else `published(store, day)` -> (nodes, day) or None:
    the newest published day before `day`, from its t0 tile (the temperature quantized on RANGE: ~0.15 C steps,
    plenty for a 2.5 C test). `shape`: the t0 grid it must have (None: build checks it). Never raises."""
    import publish as P
    body = None
    try:
        body = store.client.get_object(Bucket=store.bucket, Key=REF_KEY)["Body"].read()
    except Exception as exc:                                           # noqa: BLE001
        if not P._is_missing(exc):
            log(f"qc reference unreadable ({exc.__class__.__name__}); trying the published days")
    if body is not None:
        try:
            nodes, rday, prev, pday = ref_from_bytes(body)
            if shape is None or nodes.shape == shape:
                if age_ok(rday, day):
                    return nodes, rday, "stored"
                if rday == day and age_ok(pday, day) and np.isfinite(prev).any():
                    return prev, pday, "stored (rebuild)"
            log(f"stored qc reference ({rday}) not usable for {day}")
        except Exception as exc:                                       # noqa: BLE001
            log(f"stored qc reference unreadable: {exc.__class__.__name__}")
    if published is not None:
        try:
            got = published(store, day)
            if got is not None and (shape is None or got[0].shape == shape) and age_ok(got[1], day):
                return got[0], got[1], "published t0"
        except Exception as exc:                                       # noqa: BLE001
            return None, f"no reference: the published days failed ({exc.__class__.__name__}: {str(exc)[:120]})", None
    return None, "no reference (none stored, no published day in the last %d)" % REF_MAX_AGE_D, None


def save_ref(store, nodes, day, prev=None, prev_day=""):
    import publish as P
    store.put(REF_KEY, ref_bytes(nodes, day, prev, prev_day), "application/octet-stream", P.POINTER)


CREDIT = "QC reference: NOAA NCEI OISST v2.1 (doi:10.25921/RE9P-PT57)"
