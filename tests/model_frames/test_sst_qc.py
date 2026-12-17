"""The SST anomaly's checks (sst_qc, G102): MUR day-to-day jumps that OISST did not see leave the anomaly empty there;
the anomaly never implies a normal under freezing. Offline: no network, no R2."""
import io
import os
import sys
from datetime import datetime

import numpy as np
import pytest
from PIL import Image

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "tools", "model_frames"))
import sst as S          # noqa: E402
import sst_qc as Q       # noqa: E402
import sst_tiles as T    # noqa: E402
from test_sst import PXT  # noqa: E402
from test_sst_anomaly import ConstShift, _uploads, anomaly_world  # noqa: E402

DAY = "20261014"
QUIET = dict(log=lambda *a: None)


def _decode(body):
    return np.asarray(Image.open(io.BytesIO(body)))


# ------------------------------------------------------------------ the freezing cap
def test_freeze_cap_keeps_the_implied_normal_at_or_above_freezing():
    val = np.array([[-26800, -26000, 0, T.FILLABLE, T.NONE]], dtype=np.int16)      # -1.8, -1.0, 25 C, land, none
    anom = np.array([[500, 300, 4000, 900, T.NONE]], dtype=np.int16)
    n = Q.freeze_cap(anom, val)
    assert n == 1
    assert anom.tolist() == [[0, 300, 4000, 900, T.NONE]], "-1.8 C water: anomaly <= 0; -1.0 C: <= 0.8; others untouched"
    assert Q.FREEZE_RAW == 26800


def test_freeze_cap_on_freezing_water_against_a_positive_shift_in_build():
    """The bug: a +2 C shift on water at -1.8 C claimed a normal of -3.8 C. After the cap, nowhere is the anomaly above
    SST + 1.8 C, and water well above freezing keeps its full shifted anomaly."""
    sst, mask, anom = anomaly_world()
    sst[:200] = -26800                                       # the northernmost 10 degrees at freezing (sea pixels)
    mask[:200] = T.MASK_SEA
    up, seen = _uploads()
    man, stats = S.build(DAY, [sst, mask, anom], up, build_id="B1", shift=ConstShift(2.0), **QUIET)
    assert stats["anomaly_qc"]["freeze_capped_px"] > 0
    q = _decode(seen[man["anomaly"]["tier0"]["key"]])
    lo, hi = man["anomaly"]["range"]
    a0 = T.dequantize(q, lo, hi)
    step = 1.0 / 254 * (hi - lo)
    assert np.nanmax(a0[:8]) <= 0.0 + step, "t0 rows north of 80 N: never warm on freezing water"
    assert np.nanmax(a0[40:]) > 2.0, "open water keeps the shift"


# ------------------------------------------------------------------ the jump check, on nodes
def test_suspect_needs_both_a_jump_and_a_move_away_from_oisst():
    ref = np.array([[16.0, 16.0, 16.0, 16.0, np.nan, 20.0]])
    oi = np.array([[16.0, 22.0, 16.0, 16.0, 16.0, np.nan]])
    today = np.array([[23.0, 23.0, 17.5, 10.0, 23.0, 30.0]])
    f = Q.suspect_nodes(today, ref, oi)
    # +7 away from OISST: suspect; +7 with OISST following: real; +1.5: small; -6 away: suspect; no ref / no OISST: not
    assert f.tolist() == [[True, False, False, True, False, False]]


def test_next_reference_keeps_suspect_and_empty_nodes():
    ref = np.array([[1.0, 2.0, 3.0]])
    today = np.array([[9.0, np.nan, 4.0]])
    flag = np.array([[True, False, False]])
    assert Q.next_ref(today, ref, flag).tolist() == [[1.0, 2.0, 4.0]]
    assert np.array_equal(Q.next_ref(today, None, flag), today, equal_nan=True)


def test_blank_empties_the_pixels_of_flagged_nodes_only():
    g = T.Geo(PXT)
    rows, cols = 180 * PXT // T.T0_STEP + 1, 360 * PXT // T.T0_STEP
    res = g.res(T.T0_STEP)
    flag = np.zeros((rows, cols), dtype=bool)
    a, b = int(round((90 - 30) / res)), int(round((-80 + 180) / res))     # the node at 30 N, 80 W
    flag[a, b] = True
    anom = np.full((g.rows, g.cols), 100, dtype=np.int16)
    n = Q.blank(anom, g, flag)
    lat = (90 * PXT - 1 - np.arange(g.rows)) / PXT
    lon = (np.arange(g.cols) - (180 * PXT - 1)) / PXT
    inside = (np.abs(lat - 30) < res / 2 - 1e-9)[:, None] & (np.abs(lon + 80) < res / 2 - 1e-9)[None, :]
    assert (anom[inside] == T.NONE).all() and n == int((anom == T.NONE).sum())
    far = (np.abs(lat - 30) > res)[:, None] | (np.abs(lon + 80) > res)[None, :]
    assert (anom[far] == 100).all()


def test_blank_wraps_the_dateline():
    g = T.Geo(PXT)
    rows, cols = 180 * PXT // T.T0_STEP + 1, 360 * PXT // T.T0_STEP
    flag = np.zeros((rows, cols), dtype=bool)
    flag[72, 0] = True                                       # the node at 0 N, 180 W = 180 E
    anom = np.zeros((g.rows, g.cols), dtype=np.int16)
    Q.blank(anom, g, Q.ring(flag))
    assert (anom[:, 0] == T.NONE).any() and (anom[:, -1] == T.NONE).any(), "both sides of the dateline"


# ------------------------------------------------------------------ the jump check in build
def _ref_and_oisst(sst, mask, anom):
    """t0 nodes of the test world (the reference) and a matching OISST field on its own 0.25-degree grid."""
    g = T.Geo(PXT)
    val = sst.copy()
    T.value_grid(val, mask.copy())
    ref = T.node_means(val, g, T.T0_STEP)[0]
    lat = -89.875 + 0.25 * np.arange(720)
    lon = 0.125 + 0.25 * np.arange(1440)
    lon = np.where(lon >= 180, lon - 360, lon)
    rr = np.clip(np.rint((90 - lat) / g.res(T.T0_STEP)).astype(int), 0, ref.shape[0] - 1)
    cc = np.rint((lon + 180) / g.res(T.T0_STEP)).astype(int) % ref.shape[1]
    oisst = ref[rr][:, cc]
    return ref, oisst


def test_a_mur_jump_that_oisst_did_not_see_leaves_the_anomaly_empty_there():
    """The 2026-12-15 case in small: MUR +7 C in a box off the US southeast, OISST and the reference unchanged."""
    sst, mask, anom = anomaly_world()
    ref, oisst = _ref_and_oisst(sst, mask, anom)
    lat = (90 * PXT - 1 - np.arange(sst.shape[0])) / PXT
    lon = (np.arange(sst.shape[1]) - (180 * PXT - 1)) / PXT
    box = ((lat > 28) & (lat < 34))[:, None] & ((lon > -80) & (lon < -74))[None, :]
    sst[box] += 7000
    qc = {"ref": ref, "ref_day": "20261013", "oisst": oisst, "oisst_day": DAY}
    up, seen = _uploads()
    man, stats = S.build(DAY, [sst, mask, anom], up, build_id="B1", shift=ConstShift(0.0), qc=qc, **QUIET)
    aq = stats["anomaly_qc"]
    assert aq["jump_check"] == "done" and aq["suspect_nodes"] > 0 and aq["ref_day"] == "20261013"
    assert 27 <= aq["suspect_box"][0] and aq["suspect_box"][1] <= 35 and -81 <= aq["suspect_box"][2]
    assert any("jumped" in n for n in stats["notes"])
    res = man["anomaly"]["tier0"]["grid"]["dlon"]
    q = _decode(seen[man["anomaly"]["tier0"]["key"]])
    a, b = int(round((90 - 31) / res)), int(round((-77 + 180) / res))
    assert q[a, b] == 0, "the anomaly's t0 is empty in the box"
    t = _decode(seen[man["tier0"]["key"]])
    assert t[a, b] > 0, "the temperature is not touched"
    a2, b2 = int(round((90 - 10) / res)), int(round((-30 + 180) / res))
    assert q[a2, b2] > 0, "elsewhere the anomaly is drawn"
    nr = qc["next_ref"]
    assert abs(nr[a, b] - ref[a, b]) < 1e-9, "the suspect node keeps its reference"
    assert np.isfinite(nr).sum() >= np.isfinite(ref).sum() - 5


def test_a_real_change_that_oisst_saw_passes():
    sst, mask, anom = anomaly_world()
    ref, _ = _ref_and_oisst(sst, mask, anom)
    sst[:] = np.where(sst > T.FILLABLE, sst + 4000, sst)
    _, oisst = _ref_and_oisst(sst, mask, anom)
    qc = {"ref": ref, "ref_day": "20261013", "oisst": oisst, "oisst_day": DAY}
    man, stats = S.build(DAY, [sst, mask, anom], _uploads()[0], build_id="B1", shift=ConstShift(0.0), qc=qc, **QUIET)
    assert stats["anomaly_qc"]["suspect_nodes"] == 0 and not any("jumped" in n for n in stats["notes"])


def test_without_a_reference_or_oisst_the_check_is_skipped_with_a_note():
    sst, mask, anom = anomaly_world()
    qc = {"ref": None, "oisst": None, "why": "no OISST day (x)"}
    man, stats = S.build(DAY, [sst, mask, anom], _uploads()[0], build_id="B1", shift=ConstShift(0.0), qc=qc, **QUIET)
    assert "anomaly" in man and stats["anomaly_qc"]["jump_check"].startswith("skipped: no OISST")
    assert any("jump check skipped" in n for n in stats["notes"])
    assert qc["next_ref"].shape == (180 * PXT // T.T0_STEP + 1, 360 * PXT // T.T0_STEP), "the reference still advances"


def test_a_reference_on_another_grid_is_not_used():
    sst, mask, anom = anomaly_world()
    qc = {"ref": np.zeros((721, 1440)), "ref_day": "20261013", "oisst": np.zeros((720, 1440))}
    man, stats = S.build(DAY, [sst, mask, anom], _uploads()[0], build_id="B1", shift=ConstShift(0.0), qc=qc, **QUIET)
    assert "anomaly" in man and "is not t0's" in stats["anomaly_qc"]["jump_check"]


def test_a_failing_check_publishes_the_anomaly_unchecked(monkeypatch):
    sst, mask, anom = anomaly_world()
    ref, oisst = _ref_and_oisst(sst, mask, anom)

    def boom(*a, **k):
        raise RuntimeError("bad grid")
    monkeypatch.setattr(Q, "check", boom)
    qc = {"ref": ref, "ref_day": "20261013", "oisst": oisst}
    man, stats = S.build(DAY, [sst, mask, anom], _uploads()[0], build_id="B1", shift=ConstShift(0.0), qc=qc, **QUIET)
    assert "anomaly" in man and stats["anomaly_qc"]["jump_check"].startswith("failed: RuntimeError")


# ------------------------------------------------------------------ OISST
def _oisst_file(day, fill_box=None):
    h5py = pytest.importorskip("h5py")
    buf = io.BytesIO()
    with h5py.File(buf, "w") as f:
        f["lat"] = (-89.875 + 0.25 * np.arange(720)).astype(np.float32)
        f["lon"] = (0.125 + 0.25 * np.arange(1440)).astype(np.float32)
        f["time"] = np.array([(datetime.strptime(day, "%Y%m%d") - datetime(1978, 1, 1)).days], dtype=np.float32)
        lat = f["lat"][:][:, None]
        raw = np.broadcast_to(np.rint(100 * (20 - np.abs(lat) / 5)), (720, 1440)).astype(np.int16).copy()
        raw[:40] = -999                                      # Antarctica
        v = f.create_dataset("sst", data=raw[None, None])
        v.attrs["_FillValue"] = np.array([-999], dtype=np.int16)
        v.attrs["scale_factor"] = np.array([0.01], dtype=np.float32)
        v.attrs["add_offset"] = np.array([0.0], dtype=np.float32)
    return buf.getvalue()


def test_read_oisst_and_put_it_on_t0_nodes():
    o, day = Q.read_oisst(_oisst_file("20261215"))
    assert day == "20261215" and o.shape == (720, 1440) and np.isnan(o[0]).all()
    assert abs(o[360, 0] - (20 - 0.125 / 5)) < 0.011
    n = Q.oisst_on_nodes(o, 721, 1440)
    assert n.shape == (721, 1440)
    assert abs(n[360, 0] - (20 - 0.125 / 5)) < 0.011, "the equator node: the two cells either side"
    assert np.isnan(n[-1]).all(), "the south pole node: land in OISST"
    n20 = Q.oisst_on_nodes(o, 145, 288)                       # the test lattice's t0
    assert abs(n20[72, 10] - (20 - 0.125 / 5)) < 0.011


class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_fetch_oisst_falls_back_to_the_day_before():
    asked = []

    def get(url, timeout=None):
        asked.append(url)
        if "20261214_preliminary" in url:
            return _Resp(_oisst_file("20261214"))
        raise OSError("404")
    o, d = Q.fetch_oisst("20261215", get=get, **QUIET)
    assert d == "20261214" and o is not None and len(asked) == 3
    o, why = Q.fetch_oisst("20261220", get=lambda u, timeout=None: (_ for _ in ()).throw(OSError("down")), **QUIET)
    assert o is None and why.startswith("no OISST day")


def test_fetch_oisst_refuses_a_file_of_another_day():
    o, why = Q.fetch_oisst("20261215", get=lambda u, timeout=None: _Resp(_oisst_file("20261101")), **QUIET)
    assert o is None


# ------------------------------------------------------------------ the reference
class _Client:
    def __init__(self, objs):
        self.objs = objs

    def get_object(self, Bucket, Key):
        if Key not in self.objs:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.objs[Key])}


class _Store:
    def __init__(self, objs=None):
        self.objs = dict(objs or {})
        self.client, self.bucket = _Client(self.objs), "b"

    def put(self, key, body, ctype, cache):
        self.objs[key] = body


def test_reference_round_trip_and_age():
    nodes = np.array([[1.5, np.nan]])
    st = _Store()
    Q.save_ref(st, nodes, "20261214", np.array([[1.0, 2.0]]), "20261213")
    n, d, src = Q.load_ref(st, "20261215", **QUIET)
    assert d == "20261214" and src == "stored" and n[0, 0] == 1.5 and np.isnan(n[0, 1])
    n, d, src = Q.load_ref(st, "20261214", **QUIET)
    assert d == "20261213" and src == "stored (rebuild)" and n.tolist() == [[1.0, 2.0]], "a rebuild: the day before"
    n, why, src = Q.load_ref(st, "20261230", **QUIET)
    assert n is None and why.startswith("no reference"), "too old"
    n, why, _ = Q.load_ref(st, "20261215", shape=(3, 3), **QUIET)
    assert n is None


def test_reference_from_the_newest_published_day():
    st = _Store()
    got = Q.load_ref(st, "20261215", published=lambda s, d: (np.ones((2, 2)), "20261214"), **QUIET)
    assert got[1] == "20261214" and got[2] == "published t0"
    got = Q.load_ref(st, "20261215", published=lambda s, d: (np.ones((2, 2)), "20261201"), **QUIET)
    assert got[0] is None
    got = Q.load_ref(st, "20261215", published=lambda s, d: 1 / 0, **QUIET)
    assert got[0] is None and "ZeroDivisionError" in got[1]


def test_published_t0_reads_the_newest_earlier_day():
    q = np.zeros((3, 4), dtype=np.uint8)
    q[1, 1] = 255
    buf = io.BytesIO()
    Image.fromarray(q).save(buf, format="PNG")

    class St(_Store):
        def list_keys(self, prefix):
            return [k for k in self.objs if k.startswith(prefix)]

        def get_json(self, key):
            import json
            return json.loads(self.objs[key]) if key in self.objs else None
    import json
    st = St({
        "sst/v1/20261213/manifest-a.json": json.dumps({"tier0": {"key": "sst/v1/20261213/B/t0.png", "lo": -2, "hi": 35}}),
        "sst/v1/20261213/B/t0.png": buf.getvalue(),
        "sst/v1/20261215/manifest-a.json": b"{}",
    })
    n, d = S.published_t0(st, "20261215")
    assert d == "20261213" and abs(n[1, 1] - 35) < 1e-9 and np.isnan(n[0, 0])
    assert S.published_t0(st, "20261213") is None
