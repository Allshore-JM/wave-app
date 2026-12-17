"""Quality checks on the SST anomaly (the SST layer's "Anomalies" box), job side (plan section 82, G102).

Two kinds of impossible anomaly reached the map on 2026-12-15:

1. A day-to-day jump in MUR that nothing else saw. MUR's 2026-12-15 analysis read 6-8 C too warm over the US southeast
   shelf (Florida to Cape Hatteras) against ~20 NDBC buoys and NOAA OISST, which both stayed within ~1 C of the day
   before; the same day dropped 3-6 C in patches of the Irminger Sea, the Agulhas and the Kuroshio, again with OISST
   steady. The check, on t0's 0.25-degree nodes: a node is suspect when MUR moved more than JUMP_C since the reference
   (the node's last accepted value) AND that move took it more than DIVERGE_C further from OISST:
       |M - R| > JUMP_C   and   |M - O| - |R - O| > DIVERGE_C
   The anomaly is left EMPTY on the suspect nodes and one ring around them; the temperature layer is not touched.
   What it catches and what it does not (real data, 2026-12-12..16, review G102):
   - the bad day's core: every SE-shelf buoy cell where MUR was ~4 C or more too warm, ~150 of ~155 one-day spikes of
     4 C or more worldwide; MUR errors of 1-2.5 C mostly stay on the map (they are within the anomaly's normal range);
   - OISST is smooth and slow: a real change of a few degrees in a day (a cold-air outbreak over shallow water, a front
     moving) is often NOT matched by OISST and is blanked too (~0.05 % of the ocean on a normal day). So a node is
     blanked at most MAX_SUSPECT_D days in a row: a change that stays is then accepted as the new reference.
   - a jump that crosses OISST (reference below OISST, MUR now far above it) is not suspect.
   The reference (REF_KEY in R2: per node the accepted value, its age in days and the suspect streak; and the previous
   reference, for a rebuild of the same day) only advances on days the check ran: a day checked without OISST, or whose
   check failed, keeps yesterday's reference, so a glitch is not accepted by default. A node's reference older than
   REF_MAX_AGE_D (no value for days: ice, clouds the analysis fills from elsewhere) is not used. Without a stored
   reference (the first run) it is the newest published day's t0 tile. Without a reference or OISST the check is skipped
   with a note and the anomaly is published as before.

2. Warm anomalies on near-freezing water. MUR's own anomaly is consistent (its 2003-2014 average is never below the
   -1.8 C freezing floor), but the 1991-2020 shift (sst_shift: OISST 2003-2014 mean minus its 1991-2020 normal) is
   positive along ice edges that retreated, and adding it to water at -1.8 C claimed a 1991-2020 normal under freezing.
   The cap: anomaly <= SST - (-1.8 C), i.e. the implied normal is never below freezing.

OISST: NOAA NCEI OISST v2.1 AVHRR daily (doi:10.25921/RE9P-PT57), public domain, ~1.6 MB a day. NCEI posts day D at
~14:30 UTC on D+1, while MUR's day D is usually out earlier, so the check normally runs on OISST of D-1 (measured: a few
percent more suspect nodes than with D's own). Only used for the check, never drawn.
"""
import io
import time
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
MAX_SUSPECT_D = 2                 # a node is blanked at most this many days in a row; then its new value is accepted
REF_KEY = "sst/v1/qc/ref.npz"     # the reference state (Ref) and the one before it
REF_MAX_AGE_D = 4                 # a node's reference older than this is not used (the jump would mean nothing)
OISST_URL = ("https://www.ncei.noaa.gov/data/sea-surface-temperature-optimum-interpolation/v2.1/access/avhrr/"
             "{ym}/oisst-avhrr-v02r01.{day}{tail}.nc")
OISST_TIMEOUT_S = 30              # per socket operation
OISST_DEADLINE_S = 150            # all of fetch_oisst: a trickling NCEI costs the check, never the day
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


class Ref:
    """The check's reference on t0's nodes as of `day`: `nodes` the last accepted value (deg C, NaN: none), `age` how
    many days before `day` it was accepted, `streak` the days in a row the node has been suspect."""

    def __init__(self, nodes, day, age=None, streak=None):
        self.nodes = np.asarray(nodes, dtype=np.float64)
        self.day = day
        self.age = np.zeros(self.nodes.shape, np.int16) if age is None else np.asarray(age, np.int16)
        self.streak = np.zeros(self.nodes.shape, np.uint8) if streak is None else np.asarray(streak, np.uint8)
        if not (self.age.shape == self.streak.shape == self.nodes.shape):
            raise ValueError("reference arrays differ in shape")

    @property
    def shape(self):
        return self.nodes.shape


def days_between(d0, d1):
    return (datetime.strptime(d1, "%Y%m%d") - datetime.strptime(d0, "%Y%m%d")).days


def step(today, ref, oisst, day):
    """The jump check on one day: today's t0 nodes (deg C, NaN: none), the reference (Ref, from an earlier day) and
    OISST on the same nodes -> (suspect nodes, the reference for the next day, stats)."""
    if not (today.shape == ref.shape == oisst.shape):
        raise ValueError("qc grids differ in shape")
    gap = days_between(ref.day, day)
    if gap < 1:
        raise ValueError(f"reference day {ref.day} is not before {day}")
    age = np.minimum(ref.age.astype(np.int32) + gap, 32767)
    r = np.where(np.isfinite(ref.nodes) & (age <= REF_MAX_AGE_D), ref.nodes, np.nan)
    raw = suspect_nodes(today, r, oisst)
    flag = raw & (ref.streak < MAX_SUSPECT_D)
    accept = np.isfinite(today) & ~flag
    nxt = Ref(np.where(accept, today, ref.nodes), day, np.where(accept, 0, age), np.where(flag, ref.streak + 1, 0))
    stats = {"suspect_nodes": int(flag.sum()), "accepted_after_streak": int((raw & ~flag).sum()),
             "stale_ref_nodes": int((np.isfinite(ref.nodes) & (age > REF_MAX_AGE_D) & np.isfinite(today)).sum())}
    if flag.any():
        res = 180.0 / max(today.shape[0] - 1, 1)
        rr, cc = np.nonzero(flag)
        stats["suspect_lat"] = [round(float(90.0 - rr.max() * res), 2), round(float(90.0 - rr.min() * res), 2)]
        d = today[flag] - r[flag]
        stats["suspect_jump_c"] = [round(float(d.min()), 2), round(float(d.max()), 2)]
    return flag, nxt, stats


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


def _read_by(r, deadline, clock):
    chunks = []
    while True:
        if clock() > deadline:
            raise TimeoutError("OISST download past its deadline")
        b = r.read(1 << 16)
        if not b:
            return b"".join(chunks)
        chunks.append(b)


def fetch_oisst(day, get=_get, log=print, clock=time.monotonic, deadline_s=OISST_DEADLINE_S):
    """The OISST field nearest before `day` (the day itself, else up to OISST_BACK_D days back; preliminary or final)
    -> (field, its day) or (None, why). Gives up after `deadline_s` in all."""
    d0 = datetime.strptime(day, "%Y%m%d")
    deadline = clock() + deadline_s
    tried = []
    for back in range(OISST_BACK_D + 1):
        d = (d0 - timedelta(days=back)).strftime("%Y%m%d")
        for tail in ("_preliminary", ""):
            if clock() > deadline:
                tried.append("deadline")
                break
            url = OISST_URL.format(ym=d[:6], day=d, tail=tail)
            try:
                with get(url, timeout=OISST_TIMEOUT_S) as r:
                    body = _read_by(r, deadline, clock)
                o, fday = read_oisst(body)
                if fday != d:
                    raise ValueError(f"file day {fday}")
                return o, d
            except Exception as exc:                                   # noqa: BLE001
                tried.append(f"{d}{tail}: {exc.__class__.__name__}")
    why = "no OISST day (" + "; ".join(tried[:4]) + ")"
    log(why)
    return None, why


# ---------------------------------------------------------------- the reference
def ref_bytes(ref, prev=None):
    """The stored state: the reference for the day after ref.day, and `prev`, the reference ref.day was checked against,
    so a rebuild of ref.day (--force, a code fix) is checked against the day before, not against itself."""
    out = {"nodes": ref.nodes.astype(np.float16), "day": np.array(ref.day), "age": ref.age, "streak": ref.streak}
    if prev is not None:
        out.update(prev_nodes=prev.nodes.astype(np.float16), prev_day=np.array(prev.day), prev_age=prev.age,
                   prev_streak=prev.streak)
    buf = io.BytesIO()
    np.savez_compressed(buf, **out)
    return buf.getvalue()


def ref_from_bytes(body):
    """-> (Ref, the previous Ref or None)."""
    z = np.load(io.BytesIO(body), allow_pickle=False)
    cur = Ref(z["nodes"].astype(np.float64), str(z["day"]), z["age"], z["streak"])
    prev = None
    if "prev_nodes" in z.files:
        prev = Ref(z["prev_nodes"].astype(np.float64), str(z["prev_day"]), z["prev_age"], z["prev_streak"])
    return cur, prev


def age_ok(ref_day, day):
    """A reference day strictly before `day` and at most REF_MAX_AGE_D before it."""
    try:
        age = days_between(ref_day, day)
    except (TypeError, ValueError):
        return False
    return 1 <= age <= REF_MAX_AGE_D


def load_ref(store, day, shape=None, published=None, log=print):
    """The reference for `day` -> (Ref, source, stored day or None) or (None, why, stored day or None). From REF_KEY
    (its own, or for a rebuild of its day the one that day was checked against), else `published(store, day)` ->
    (nodes, day) or None: the newest published day before `day`, from its t0 tile (the temperature quantized on RANGE:
    ~0.15 C steps, plenty for a 2.5 C test). The stored day is returned so the caller never overwrites a newer state
    (a --force rebuild of an older day). `shape`: the t0 grid (None: build checks it). Never raises."""
    import publish as P
    body, stored_day = None, None
    try:
        body = store.client.get_object(Bucket=store.bucket, Key=REF_KEY)["Body"].read()
    except Exception as exc:                                           # noqa: BLE001
        if not P._is_missing(exc):
            log(f"qc reference unreadable ({exc.__class__.__name__}); trying the published days")
    if body is not None:
        try:
            cur, prev = ref_from_bytes(body)
            stored_day = cur.day
            if shape is None or cur.shape == shape:
                if age_ok(cur.day, day):
                    return cur, "stored", stored_day
                if cur.day == day and prev is not None and age_ok(prev.day, day):
                    return prev, "stored (rebuild)", stored_day
            log(f"stored qc reference ({cur.day}) not usable for {day}")
        except Exception as exc:                                       # noqa: BLE001
            log(f"stored qc reference unreadable: {exc.__class__.__name__}")
    if published is not None:
        try:
            got = published(store, day)
            if got is not None and (shape is None or got[0].shape == shape) and age_ok(got[1], day):
                return Ref(got[0], got[1]), "published t0", stored_day
        except Exception as exc:                                       # noqa: BLE001
            return None, f"no reference: the published days failed ({exc.__class__.__name__}: {str(exc)[:120]})", stored_day
    return None, "no reference (none stored, no published day in the last %d)" % REF_MAX_AGE_D, stored_day


def save_ref(store, ref, prev=None):
    import publish as P
    store.put(REF_KEY, ref_bytes(ref, prev), "application/octet-stream", P.POINTER)
