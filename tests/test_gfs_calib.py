"""The GFS table's calibration (gfs_calib.py, gfs_calib.json) and its place in /api/forecast. The site's bucket, bulletin
and winds are the spectral table's test world; nothing reaches the network."""
import copy
import json
import math
import os
import sys
from datetime import datetime, timedelta

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
import app as A  # noqa: E402
import gfs_calib as C  # noqa: E402
from test_gfs_spectral_site import RUN_A, RUN_B, RUN_C, station_rows, world  # noqa: E402,F401

DOC = C.load(os.path.join(ROOT, "gfs_calib.json"))
NG = len(C.sizes(DOC)) * 8 * len(DOC["periods"])            # values in one lead grid


def flat(factor=1.2, **limits):
    """A file whose every factor is the same, for 51201."""
    d = copy.deepcopy(DOC)
    d["stations"] = {"51201": [[factor] * NG for _ in range(3)]}
    d["limits"].update(limits)
    return d


def test_the_committed_file_holds_the_three_stations_that_passed():
    assert sorted(DOC["stations"]) == ["51201", "51202", "51205"]
    assert DOC["format"] == "gfs-calib-v2" and DOC["sizes"] == [0.6, 1.5]
    assert DOC["limits"] == {"swell": [0.5, 1.6], "wind_sea": [0.8, 1.3], "wind": [20.0, 24.0]}


def test_no_swell_changes_much_from_day_to_day():
    """Every swell at every station: the three lead grids agree within 0.3 (the review's thin-node finding)."""
    for grids in DOC["stations"].values():
        assert all(max(v) - min(v) <= 0.3 and 0.5 <= min(v) and max(v) <= 1.6 for v in zip(*grids))


def test_a_damaged_file_is_refused(tmp_path):
    def broken(change):
        d = copy.deepcopy(DOC)
        change(d)
        return C.check(d)
    for change in (lambda d: d.update(format="x"), lambda d: d.update(periods=[6, 6, 8]), lambda d: d.update(directions=12),
                   lambda d: d.update(lead_hours=[24, 72]), lambda d: d.update(fade_end=100), lambda d: d.update(fade_end=None),
                   lambda d: d.update(limits=None), lambda d: d["limits"].update(swell=[1.6, 0.5]),
                   lambda d: d["limits"].pop("wind"), lambda d: d["limits"].update(wind=[24, 24]), lambda d: d.update(stations={}),
                   lambda d: d["stations"]["51201"].pop(), lambda d: d["stations"]["51201"][0].pop(),
                   lambda d: d["stations"]["51201"][0].__setitem__(3, float("nan")),
                   lambda d: d["stations"]["51201"][0].__setitem__(3, -1), lambda d: d["stations"]["51201"][0].__setitem__(3, "1"),
                   lambda d: d.pop("sizes"), lambda d: d.update(sizes=[1.5, 0.6]), lambda d: d.update(sizes=[0, 1.5]),
                   lambda d: d.update(sizes=[0.6, 1.0, 1.5]), lambda d: d.update(format="gfs-calib-v1"),
                   lambda d: d["stations"]["51201"][0].__setitem__(10, 3 * d["stations"]["51201"][0][NG // 2 + 10])):
        assert broken(change)
    assert C.check([]) and C.check(None) and C.check(DOC) is None
    p = tmp_path / "f.json"
    p.write_text("{", encoding="utf-8")
    with pytest.raises(ValueError):
        C.load(str(p))


def test_caps_fade_wind_and_the_total():
    steps = [(2.0, [(1.5, 15.0, 320, False), (1.0, 7.0, 50, True)])] * 300
    out = C.calibrate(flat(3.0), "51201", steps, [5.0] * 300)
    (total, parts) = out[0]
    assert [round(p[0], 6) for p in parts] == [2.4, 1.3], "the swell held at x1.6, the wind sea at x1.3"
    assert [p[1:] for p in parts] == [(15.0, 320, False), (7.0, 50, True)], "periods, directions and the flag stay"
    # 2.0^2 = 4.0 of which 3.25 is in the parts: the other 0.75 stays as it is
    assert total == pytest.approx(math.sqrt(0.75 + 2.4 ** 2 + 1.3 ** 2))
    assert C.calibrate(flat(0.01), "51201", steps[:1], [5.0])[0][1][0][0] == pytest.approx(0.75)
    hs = [s[1][0][0] for s in out]
    assert hs[120] == pytest.approx(2.4) and hs[180] == pytest.approx(1.95) and out[240:] == steps[240:]
    assert all(a >= b - 1e-9 for a, b in zip(hs, hs[1:])) and max(a - b for a, b in zip(hs, hs[1:])) < 0.01, "no jump"
    windy = C.calibrate(flat(1.2), "51201", steps[:5] + [None], [20.0, 22.0, 24.0, 40.0, None])
    assert [w[1][0][0] for w in windy[:5]] == pytest.approx([1.8, 1.65, 1.5, 1.5, 1.8]) and windy[5] is None
    assert windy[2:4] == steps[2:4], "24 m/s or more: as it is"
    # a part sum over the total (rounding) never gives a negative energy
    assert C.calibrate(flat(0.5), "51201", [(0.1, [(1.0, 15.0, 320, False)])], [1.0])[0][0] == 0.0


def test_the_site_gives_the_training_tools_numbers():
    np = pytest.importorskip("numpy")
    sys.path.insert(0, os.path.join(ROOT, "tools", "calib"))
    try:
        import fit as F
    finally:
        sys.path.pop(0)
    rng = np.random.default_rng(1)
    n = 400

    class D:
        lead = rng.integers(0, 300, n)
        u = rng.uniform(0, 27, n)
        phs, tp, dr = rng.uniform(0, 3, (n, 6)), rng.uniform(2, 24, (n, 6)), rng.integers(0, 361, (n, 6))
        ws = rng.random((n, 6)) < 0.3
        hs = np.sqrt((phs ** 2).sum(1)) + 0.05
        w, w8 = F.nodes(tp, dr, phs), F.nodes(tp, dr)
        e = np.zeros((n, 6, 3, F.NB))
    for sid, grids in DOC["stations"].items():
        f = F.height_factors(D, [np.array(g) ** 2 for g in grids])
        total, _ = F.apply(D, f)
        for i in range(n):
            parts = [(D.phs[i, k], D.tp[i, k], int(D.dr[i, k]), bool(D.ws[i, k])) for k in range(6)]
            lead = int(D.lead[i])
            got = C.calibrate(DOC, sid, [None] * lead + [(D.hs[i], parts)], [None] * lead + [D.u[i]])[lead]
            assert got[0] == pytest.approx(total[i], abs=1e-9)
            assert [p[0] for p in got[1]] == pytest.approx(list(f[i] * D.phs[i]), abs=1e-9)


def test_a_bigger_gfs_swell_never_comes_out_smaller():
    """Every station, lead, period and direction: the calibrated height grows with GFS's (the size axis's guard)."""
    for sid in DOC["stations"]:
        for lead in (0, 48, 100, 150):
            for tp in (5, 6, 8.5, 9.7, 13.5, 17, 19, 22):
                for d in range(0, 360, 15):
                    got = [C.calibrate(DOC, sid, [None] * lead + [(h, [(h, tp, d, False)])], [None] * (lead + 1))[lead][1][0][0]
                           for h in [0.1 * k for k in range(1, 61)]]
                    assert all(b >= a - 1e-9 for a, b in zip(got, got[1:])), (sid, lead, tp, d)


def test_small_and_large_swells_take_their_own_factors():
    """Heights between the size nodes blend on a log scale; beyond them the end node holds."""
    d = copy.deepcopy(DOC)
    d["stations"] = {"51201": [[1.0] * (NG // 2) + [1.2] * (NG // 2) for _ in range(3)]}
    one = lambda h: C.calibrate(d, "51201", [(h, [(h, 15.0, 320, False)])], [5.0])[0][1][0][0] / h  # noqa: E731
    assert [round(one(h), 6) for h in (0.2, 0.6, 1.5, 4.0)] == [1.0, 1.0, 1.2, 1.2]
    mid = math.sqrt(0.6 * 1.5)                               # halfway on the log scale: half of each energy
    assert one(mid) == pytest.approx(math.sqrt((1.0 + 1.44) / 2))


def test_a_v1_file_still_reads_as_the_same_at_every_size():
    """Rolling back to the old file is one file: the site reads v1 too."""
    v1 = copy.deepcopy(DOC)
    v1["format"] = "gfs-calib-v1"
    v1.pop("sizes")
    v1["stations"] = {sid: [[1.3] * (NG // 2) for _ in range(3)] for sid in DOC["stations"]}
    assert C.check(v1) is None and C.sizes(v1) == [1.0]
    steps = [(h, [(h, 15.0, 320, False)]) for h in (0.3, 1.0, 3.0)]
    assert [s[1][0][0] for s in C.calibrate(v1, "51201", steps, [5.0] * 3)] == pytest.approx([0.39, 1.3, 3.9])
    v1["stations"]["51201"][0] = v1["stations"]["51201"][0] * 2
    assert C.check(v1), "a v1 file with a sized grid"


def test_the_december_2026_swell():
    """GFS run 2026120800, hour 6, at 51201 (buoy 5.3 m): the swell grows, the total stays well short of the buoy."""
    total, parts = C.calibrate(DOC, "51201", [None] * 6 + [(3.45, [(3.03, 18.1, 320, False), (1.6, 8.0, 60, True)])], [8.0] * 7)[6]
    assert 3.4 < parts[0][0] < 4.5 and 3.8 < total < 5.0      # wide: the factors are trained again each quarter


# --------------------------------------------------------------------------------------------- /api/forecast
@pytest.fixture
def calib(world, monkeypatch):
    monkeypatch.setattr(A, "GFS_CALIB", True)
    monkeypatch.setattr(A, "_GFS_CALIB_DOC", flat(1.2))
    A._gspec_refresh(A._gspec_root())
    return world


def ask(query):
    return A.app.test_client().get("/api/forecast?compact=1&" + query).get_json()


def test_the_flag_off_changes_nothing(world, monkeypatch):
    monkeypatch.setattr(A, "GFS_CALIB", False)
    A._gspec_refresh(A._gspec_root())
    raw = ask("station=51201")
    assert raw["split"] == "spectral" and not [k for k in raw if k.startswith("calib")] and ask("station=51201&calib=1") == raw


def test_the_table_the_graphs_and_the_summary_are_calibrated_together(calib):
    off, on = ask("station=51201"), ask("station=51201&calib=1")
    assert (off["calib_available"], off["calib_on"], on["calib_available"], on["calib_on"]) == (True, False, True, True)
    h0, h1 = off["graph_data"]["height"], on["graph_data"]["height"]
    assert h1["s1"][0] == pytest.approx(h0["s1"][0] * 1.2, abs=0.02) and h1["combined"][0] > h0["combined"][0]
    assert h1["s1"][240:] == h0["s1"][240:] and h1["combined"][240:] == h0["combined"][240:]
    assert on["table_html"] != off["table_html"] and on["summary_html"] != off["summary_html"]
    assert ask("station=51201") == off, "the raw table is untouched by the calibrated one (two cache keys)"
    metric = ask("station=51201&calib=1&unit=Metric")
    assert metric["graph_data"]["height"]["s1"][0] == pytest.approx(h1["s1"][0] * 0.3048, abs=0.01)


def test_the_box_is_offered_only_at_listed_stations_and_only_for_our_split(calib, monkeypatch):
    b, site, *_ = calib
    for q in ("station=41113", "station=51201&model=GFSB", "station=NW-HFO51", "station=pt_1N_1E"):
        raw, got = ask(q), ask(q + "&calib=1")
        assert got["calib_available"] is False and got["calib_on"] is False and got["graph_data"] == raw["graph_data"], q
    # another run's table (our prior run, noted) is still ours
    site["run"] = (RUN_B[:8], RUN_B[8:])
    got = ask("station=51201&calib=1")
    assert got["split_note"] and got["calib_on"] is True
    # NOAA's split standing in: no box, raw numbers
    with A._GSPEC_LOCK:
        A._GSPEC["runs"].clear()
    got = ask("station=51201&calib=1")
    assert got["split"] == "noaa" and got["calib_available"] is False and got["calib_on"] is False and got["table_html"]


def test_no_file_or_a_failing_calibration_leaves_the_raw_table(calib, monkeypatch):
    raw = ask("station=51201")

    def boom(*a):
        raise RuntimeError("x")
    monkeypatch.setattr(A.gfs_calib, "calibrate", boom)
    got = ask("station=51201&calib=1")
    assert got["calib_available"] is False and got["graph_data"] == raw["graph_data"] and got["error"] is None
    monkeypatch.setattr(A, "_GFS_CALIB_DOC", None)
    got = ask("station=51201&calib=1")
    assert got["calib_available"] is False and got["graph_data"] == raw["graph_data"]
    assert A.gfs_calib_listed("51201") is False


def test_strong_gfs_wind_holds_the_correction_even_under_a_lighter_rrfs_wind(calib, monkeypatch):
    raw = ask("station=51201")
    base = datetime.strptime(RUN_A, "%Y%m%d%H")
    gfs = {base + timedelta(hours=h): (30.0 if h == 5 else 5.0, 45.0) for h in range(385)}
    monkeypatch.setattr(A, "get_station_wind", lambda *a, **k: gfs)
    monkeypatch.setattr(A, "_with_rrfs_station", lambda sid, wind: {t: (6.0, 45.0) for t in wind})
    h = ask("station=51201&calib=1")["graph_data"]["height"]["s1"]
    r = raw["graph_data"]["height"]["s1"]
    assert h[5] == r[5] and h[4] > r[4] and h[6] > r[6]


def test_a_server_rendered_page_says_the_box_is_available(calib):
    body = A.app.test_client().get("/?station=51201&render=full").get_data(as_text=True)
    assert '"calib_available": true' in body
