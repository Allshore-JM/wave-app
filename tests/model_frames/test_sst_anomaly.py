"""The SST layer's "Anomalies" box, job side: MUR's sst_anomaly read, masked to the temperature's pixels, moved onto
NOAA's 1991-2020 normal (sst_shift), cut into tiers beside the temperature and listed in the day's manifest; and the
one-time shift build from OISST files (on a small grid). Offline: no network, no R2."""
import io
import json
import math
import os
import sys
from datetime import datetime, timezone

import numpy as np
import pytest
from PIL import Image

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "tools", "model_frames"))
import sst as S          # noqa: E402
import sst_shift as SH   # noqa: E402
import sst_tiles as T    # noqa: E402
from test_sst import PXT, world  # noqa: E402


def anomaly_world(px=PXT):
    """The test world's sst/mask and an anomaly field: raw = round(1000 * (0.5 + lat / 30)), lakes and land too."""
    sst, mask, isl, mid = world(px)
    g = T.Geo(px)
    lat = (90 * px - 1 - np.arange(g.rows)) / px
    anom = np.broadcast_to(np.rint(1000 * (0.5 + lat / 30.0)).astype(np.int16)[:, None], (g.rows, g.cols)).copy()
    return sst, mask, anom


def _uploads():
    up = S.Uploads(None)
    seen = {}
    real = up.put

    def put(key, body, ctype=S.PNG, cache=None):
        seen[key] = body
        real(key, body, ctype)
    up.put = put
    return up, seen


def _decode(body):
    return np.asarray(Image.open(io.BytesIO(body)))


class ConstShift:
    """A stand-in for sst_shift.Shift: the same shift everywhere."""
    baseline = dict(SH.BASELINE)

    def __init__(self, c):
        self.c = c

    def at(self, day):
        return np.full((4, 8), self.c), -67.5, 0.0, 45.0, 0


# ------------------------------------------------------------------ reading and masking
def _mur_file(path, g, anom_scale=0.001, with_anom=True, anom_dtype=np.int16):
    import h5py
    with h5py.File(path, "w") as f:
        f["lat"] = ((-90 + 1 / PXT) + np.arange(g.rows) / PXT).astype(np.float32)
        f["lon"] = ((-180 + 1 / PXT) + np.arange(g.cols) / PXT).astype(np.float32)
        when = datetime(2026, 10, 14, 9, tzinfo=timezone.utc)
        f["time"] = np.array([int((when - datetime(1981, 1, 1, tzinfo=timezone.utc)).total_seconds())], dtype=np.int32)
        d = f.create_dataset("analysed_sst", data=np.zeros((1, g.rows, g.cols), dtype=np.int16))
        d.attrs["scale_factor"] = np.array([0.001])
        d.attrs["add_offset"] = np.array([298.15])
        d.attrs["_FillValue"] = np.array([-32768], dtype=np.int16)
        f.create_dataset("mask", data=np.ones((1, g.rows, g.cols), dtype=np.int8))
        if with_anom:
            a = np.zeros((1, g.rows, g.cols), dtype=anom_dtype)
            a[0, 0, :] = -1234                                  # the SOUTH row in the file
            v = f.create_dataset("sst_anomaly", data=a)
            v.attrs["scale_factor"] = np.array([anom_scale])
            v.attrs["add_offset"] = np.array([0.0])
            v.attrs["_FillValue"] = np.array([-32768], dtype=np.int16)


def test_read_mur_reads_the_anomaly_north_up_and_skips_an_unusable_one(tmp_path):
    pytest.importorskip("h5py")
    g = T.Geo(PXT)
    path = str(tmp_path / "mur.nc")
    _mur_file(path, g)
    assert len(S.read_mur(path, "20261014", geo=g)) == 2, "the default stays two arrays"
    sst, mask, anom = S.read_mur(path, "20261014", geo=g, anomaly=True)
    assert anom.shape == sst.shape and anom.dtype == np.int16 and (anom[-1] == -1234).all() and (anom[0] == 0).all()
    for kw, why in (({"anom_scale": 0.01}, "scale"), ({"with_anom": False}, "no sst_anomaly"), ({"anom_dtype": np.int32}, "int32")):
        _mur_file(path, g, **kw)
        said = []
        assert S.read_mur(path, "20261014", geo=g, anomaly=True, log=said.append)[2] is None
        assert why in said[0]


def test_mask_like_gives_the_anomaly_exactly_the_temperatures_pixels():
    sst, mask, anom = anomaly_world()
    anom[5, 7] = T.NONE                                          # a sea pixel without an anomaly
    T.value_grid(sst, mask)
    T.mask_like(anom, sst)
    assert ((anom <= T.FILLABLE) == (sst <= T.FILLABLE) | (anom == T.NONE)).all()
    assert (anom[sst == T.FILLABLE] == T.FILLABLE).all() and (anom[sst == T.NONE] == T.NONE).all()
    assert anom[5, 7] == T.NONE


def test_apply_shift_is_bilinear_periodic_and_touches_valued_pixels_only():
    g = T.Geo(4)                                                 # 4 px per degree: 719 x 1440
    a = np.zeros((g.rows, g.cols), dtype=np.int16)
    a[:, 0] = T.FILLABLE
    sh = np.tile(np.where(np.arange(8) % 2 == 0, 0.0, 1.0), (4, 1))
    lo, hi = T.apply_shift(a, g, sh, -67.5, 0.0, 45.0)
    assert (a[:, 0] == T.FILLABLE).all(), "land is never shifted"
    col = lambda lon_: int(round(lon_ * g.px + 180 * g.px - 1)) % g.cols    # noqa: E731
    assert a[300, col(45.0)] == 1000 and a[300, col(90.0)] == 0
    assert abs(a[300, col(22.5)] - 500) <= 1 and abs(a[300, col(-22.5)] - 500) <= 1, "between 315 and 0 deg: periodic"
    assert lo == pytest.approx(0.0) and hi == pytest.approx(1.0)
    with pytest.raises(ValueError):
        T.apply_shift(a, g, np.full((4, 8), np.nan), -67.5, 0.0, 45.0)


# ------------------------------------------------------------------ the build
def _build(shift=None, required=False, with_anom=True):
    sst, mask, anom = anomaly_world()
    up, seen = _uploads()
    arrays = [sst, mask, anom] if with_anom else [sst, mask]
    man, stats = S.build("20261014", arrays, up, file_name="x.nc", build_id="B1", shift=shift, shift_required=required,
                         log=lambda *a: None)
    return man, stats, seen


def test_the_anomaly_tiers_sit_beside_the_temperature_on_the_same_cells():
    man, stats, seen = _build(shift=ConstShift(0.0))
    an = man["anomaly"]
    assert an["range"] == [-8.0, 8.0] and an["units"] == "degC" and an["baseline"]["name"] == "1991-2020"
    assert an["tier0"]["key"] == "sst/v1/20261014/B1/anom/t0.png" and an["tier0"]["key"] in seen
    assert an["tier0"]["grid"] == man["tier0"]["grid"]
    for t, ta in zip(man["tiers"], an["tiers"]):
        assert ta["dir"] == f"sst/v1/20261014/B1/anom/{t['name']}" and ta["name"] == t["name"]
        assert set(ta["cells"]) == set(t["cells"]), "the same water"
        for name, (lo, hi, nbytes) in ta["cells"].items():
            assert len(seen[f"{ta['dir']}/{name}.png"]) == nbytes and lo < hi
            assert -8 < lo and hi < 8
    assert "t0.png" in man["tier0"]["key"] and "/anom/" not in man["tier0"]["key"], "the temperature keeps its keys"
    json.dumps(man, allow_nan=False)


def test_anomaly_values_read_back_with_the_shift_added():
    for c in (0.0, 0.75):
        man, stats, seen = _build(shift=ConstShift(c))
        t2 = man["anomaly"]["tiers"][0]
        checked = 0
        for name in sorted(t2["cells"]):
            lo, hi, _ = t2["cells"][name]
            q = _decode(seen[f"{t2['dir']}/{name}.png"])
            lat0 = int(name.split("_")[0])
            r = 1 + t2["px"] // 2                                # an interior row, centred at lat0 + cell - r * res
            lat = lat0 + t2["cell"] - r * t2["res"]
            row = q[r][q[r] > 0]
            if row.size == 0:
                continue
            v = lo + (row.astype(float) - 1) / 254 * (hi - lo)
            want = 0.5 + round(lat * PXT) / PXT / 30.0 + c
            assert np.all(np.abs(v - want) < (hi - lo) / 254 + 0.003), (c, name, v[:3], want)   # + the coastal fill's neighbours
            checked += row.size
        assert checked > 100
        assert stats["anomaly_shift"]["min_c"] == pytest.approx(c) and stats["anomaly_shift"]["max_c"] == pytest.approx(c)


def test_a_live_build_without_the_shift_publishes_no_anomaly_and_says_so():
    man, stats, seen = _build(shift=None, required=True)
    assert "anomaly" not in man and not any("/anom/" in k for k in seen)
    assert any("no 1991-2020 baseline shift" in n for n in stats["notes"])


def test_a_dry_build_without_the_shift_is_labelled_with_murs_own_baseline():
    man, _, _ = _build(shift=None, required=False)
    assert man["anomaly"]["baseline"]["name"] == "2003-2014"


def test_a_day_without_an_anomaly_builds_the_temperature_alone():
    man, stats, seen = _build(with_anom=False)
    assert "anomaly" not in man and "anomaly" not in stats and not stats["notes"]


# ------------------------------------------------------------------ the shift: harmonics, fill, storage
def test_the_fit_recovers_known_harmonics_and_drops_a_cell_that_missed_a_day():
    rng = np.random.default_rng(1)
    coef = rng.normal(size=(SH.NB, 3, 4))
    f = SH.Fit((3, 4))
    for i in range(365):
        p = SH.phase(i + 1, 365)
        g = SH.evaluate(coef, p)
        if i == 100:
            g[0, 0] = np.nan
        f.add(g, p)
    c = f.solve()
    assert np.isnan(c[:, 0, 0]).all()
    ok = np.isfinite(c[0])
    assert np.allclose(c[:, ok], coef[:, ok], atol=1e-9)


def test_a_leap_year_and_a_mur_day_take_their_own_year_fraction():
    assert SH.year_len(2024) == 366 and SH.year_len(2100) == 365 and SH.year_len(2000) == 366
    assert SH.day_phase("20260101") == pytest.approx(9 / 24 / 365)
    assert SH.day_phase("20241231") == pytest.approx((365 + 9 / 24) / 366)


def test_fill_spreads_neighbour_means_and_zeroes_what_it_cannot_reach():
    g = np.full((5, 12), np.nan)
    g[2, 0] = 2.0
    out, zeroed = SH.fill(g, rings=1)
    assert out[2, 11] == 2.0 and out[1, 1] == 2.0, "columns wrap"
    assert out[2, 5] == 0.0 and zeroed == 5 * 12 - 9
    assert np.isfinite(out).all()


def test_the_stored_shift_round_trips_and_evaluates_at_a_mur_day(monkeypatch):
    monkeypatch.setattr(SH, "ROWS", 4)
    monkeypatch.setattr(SH, "COLS", 8)
    monkeypatch.setattr(SH, "RES", 45.0)
    monkeypatch.setattr(SH, "LAT0", -67.5)
    monkeypatch.setattr(SH, "LON0", 22.5)
    coef = np.zeros((SH.NB, 4, 8))
    coef[0] = 0.25
    coef[1] = 0.5                                                 # + 0.5 cos(2 pi p)
    coef[0, 0, 0] = np.nan
    s = SH.Shift(SH.pack(coef, "2026-12-17T00:00:00Z", (4383, 365)))
    assert s.baseline["name"] == "1991-2020" and s.grid["lat0"] == -67.5
    d, lat0, lon0, res, zeroed = s.at("20260101")
    want = 0.25 + 0.5 * math.cos(2 * math.pi * SH.day_phase("20260101"))
    assert np.allclose(d[1:, 1:], want, atol=1e-6) and np.isfinite(d).all() and zeroed == 0
    assert (lat0, lon0, res) == (-67.5, 22.5, 45.0)
    with pytest.raises(ValueError):
        SH.Shift(SH.pack(coef[:3], "x", (1, 1)))


# ------------------------------------------------------------------ the one-time build, end to end on a small grid
class _Resp(io.BytesIO):
    def __init__(self, body):
        super().__init__(body)
        self.headers = {"Content-Length": str(len(body))}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()


def _oisst_bytes(days, field, tmp, name):
    """A small OISST-like file: sst (days, 4, 8) int16 * 0.01, fill -999, lat north first (flipped on read)."""
    import h5py
    path = os.path.join(tmp, name)
    with h5py.File(path, "w") as f:
        f["lat"] = (-67.5 + 45.0 * np.arange(4))[::-1].astype(np.float32)
        f["lon"] = (22.5 + 45.0 * np.arange(8)).astype(np.float32)
        raw = np.rint(field / 0.01).astype(np.int16)
        raw[:, 0, 0] = -999                                       # land (the NORTH row in the file)
        v = f.create_dataset("sst", data=raw[:, ::-1])
        v.attrs["scale_factor"] = np.array([0.01], dtype=np.float32)
        v.attrs["add_offset"] = np.array([0.0], dtype=np.float32)
        v.attrs["_FillValue"] = np.array([-999], dtype=np.int16)
    with open(path, "rb") as fh:
        return fh.read()


def test_the_shift_build_is_the_2003_2014_fit_minus_the_normal_fit(monkeypatch, tmp_path):
    pytest.importorskip("h5py")
    for k, v in (("ROWS", 4), ("COLS", 8), ("RES", 45.0), ("LAT0", -67.5), ("LON0", 22.5), ("YEARS", (2003, 2004))):
        monkeypatch.setattr(SH, k, v)
    def series(n, mean, amp):
        p = (np.arange(n) + 0.5) / n
        return (mean + amp * np.cos(2 * np.pi * p))[:, None, None] * np.ones((1, 4, 8))
    files = {SH.LTM: _oisst_bytes(365, series(365, 20.0, 2.0), str(tmp_path), "ltm.nc"),
             "sst.day.mean.2003.nc": _oisst_bytes(365, series(365, 20.3, 2.0), str(tmp_path), "a.nc"),
             "sst.day.mean.2004.nc": _oisst_bytes(366, series(366, 20.3, 2.0), str(tmp_path), "b.nc")}
    asked = []

    def get(url, timeout=None):
        asked.append(url)
        return _Resp(files[url.rsplit("/", 1)[1]])
    out = tmp_path / "out"
    assert SH.main(["build", "--dry-run", "--local", str(out)], get=get) == 0
    assert all(u.startswith(SH.BASE + "/") for u in asked) and len(asked) == 3
    s = SH.Shift((out / os.path.basename(SH.KEY)).read_bytes())
    coef = s.coef
    assert np.isnan(coef[:, 0, 0]).all(), "land (flipped to the south-west corner) has no shift"
    assert np.allclose(coef[0, 1:, 1:], 0.3, atol=0.006), "int16 * 0.01 rounding aside, the means differ by 0.3"
    assert np.allclose(coef[1:, 1:, 1:], 0.0, atol=0.006), "the same annual cycle: no seasonal shift"
    assert s.meta["fit"] == {"mean_years": [2003, 2004], "mean_days": 731, "normal_days": 365}
