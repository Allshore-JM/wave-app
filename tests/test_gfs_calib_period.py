"""The period part of the GFS calibration (gfs_calib_period.py, gfs_calib_period.json) and its place in /api/forecast."""
import copy
import math
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
import app as A  # noqa: E402
import gfs_calib_live as L  # noqa: E402
import gfs_calib_period as P  # noqa: E402
from test_gfs_calib import ask, flat  # noqa: E402
from test_gfs_calib_live import FREQS, hour_of, live  # noqa: E402,F401
from test_gfs_spectral_site import RUN_A, world  # noqa: E402,F401

DOC = P.load(os.path.join(ROOT, "gfs_calib_period.json"))
NW = [(2.0, 15.0, 320, False)]


def test_the_committed_file_holds_what_passed():
    assert {s: "live" in v for s, v in DOC["stations"].items()} == {"51201": True, "51202": False, "51205": False}
    assert [DOC["stations"][s]["shift"][0] for s in ("51202", "51205")] == [0, 0], "their NW swells failed the gate"
    assert all(0.4 <= DOC["stations"][s]["shift"][1] <= 0.7 for s in DOC["stations"]) and DOC["ages"] == [0, 3, 6, 9, 12, 15] and DOC["end"] == 18


def test_a_damaged_file_is_refused(tmp_path):
    for change in (lambda d: d.update(format="x"), lambda d: d.update(gfs=16), lambda d: d.update(ages=[3]), lambda d: d.update(end=15), lambda d: d.pop("end"),
                   lambda d: d.update(stations={}), lambda d: d["stations"].update({"../x": {"shift": [0, 0]}}), lambda d: d["stations"]["51201"].update(shift=[0.5]),
                   lambda d: d["stations"]["51201"].update(shift=[1.2, 0.5]), lambda d: d["stations"]["51201"].update(live=None),
                   lambda d: d["stations"]["51201"]["live"].pop(), lambda d: d["stations"]["51201"]["live"][1].__setitem__(0, float("nan"))):
        d = copy.deepcopy(DOC)
        change(d)
        assert P.check(d)
    assert P.check(None) and P.check(DOC) is None
    (tmp_path / "f").write_text("[", encoding="utf-8")
    with pytest.raises(ValueError):
        P.load(str(tmp_path / "f"))


def test_the_fixed_shift_by_direction_period_and_day():
    s = (0.4, 0.6)
    assert [round(P.fixed(s, 15, d), 3) for d in (180, 250, 270, 280, 290, 320, 350, 10, 30, 60, 100, 115, 130, 150)] == \
        [0, 0, 0, .2, .4, .4, .4, .5, .6, .6, .6, .3, 0, 0]
    assert [P.fixed(s, t, 320) for t in (4, 5, 6.5, 20)] == [0, 0, .4, .4]
    assert all(abs(P.fixed(s, 15, d) - P.fixed(s, 15, d + 1)) < 0.05 for d in range(360)), "no jump round the compass"
    out = P.correct(dict(DOC, stations={"51201": {"shift": list(s)}}), "51201", [(2.5, NW)] * 160 + [None])
    tp = [x[1][0][1] for x in out[:160]]
    assert tp[0] == tp[72] == pytest.approx(15.4) and tp[108] == pytest.approx(15.2) and tp[144:] == [15.0] * 16 and out[160] is None
    assert all(x[0] == 2.5 and x[1][0][0] == 2.0 and x[1][0][2:] == (320, False) for x in out[:160])
    assert P.shifted(s, NW, 0, hold=0.0) == NW, "a gale: GFS's period"


def test_the_buoys_peak_is_read_as_the_tables():
    np = pytest.importorskip("numpy")
    sys.path.insert(0, os.path.join(ROOT, "tools", "model_frames"))
    from partition2d import _parabolic_peak
    for tp in (10.6, 12.0, 14.3, 17.4, 19.9):
        e = [math.exp(-(math.log(f * tp) / 0.08) ** 2) + 1e-6 for f in FREQS]
        k = int(np.argmax(e))
        assert P.peak(FREQS, e) == pytest.approx(1 / _parabolic_peak(np.array(FREQS), np.array(e), k)) and abs(P.peak(FREQS, e) - tp) < 0.3
    sea = [math.exp(-(math.log(f * 7) / 0.2) ** 2) + 1e-6 for f in FREQS]
    assert P.peak(FREQS, sea) is None, "the foot of a short sea is no peak"
    assert P.peak(FREQS, [0.0] * len(FREQS)) is None and P.peak([], []) is None


def test_the_error_at_a_buoy():
    b = [(FREQS, [math.exp(-(math.log(f * 16) / 0.08) ** 2) + 1e-6 for f in FREQS])]
    x = P.error(NW, b)
    assert x == pytest.approx(1.0, abs=0.2) and P.error(NW, b * 2) == pytest.approx(x)
    assert P.error([(2.0, 12.0, 320, False)], b) is None, "4 s apart: another swell"
    for parts in ([], [(2.0, 15.0, 190, False)], [(0.5, 15.0, 320, False)], [(2.0, 15.0, 320, True)], NW + [(3.0, 15.0, 190, False)]):
        assert P.error(parts, b) is None
    assert P.error(NW, []) is None


def test_the_live_part_is_bounded_fades_and_spares_other_swells():
    s = DOC["stations"]["51201"]["shift"][0]
    hours = range(-30, 60)
    up, own = {h: s + 1.0 for h in hours}, {h: s + 1.0 for h in hours}
    steps = [(3.0, NW + [(1.0, 8.0, 60, True), (1.0, 14.0, 190, False)])] * 60

    def periods(own, up, centre=20):
        return [[p[1] for p in x[1]] for x in P.correct(DOC, "51201", steps, 0, own, up, centre)]
    fixed, got = periods({}, {}), periods(own, up)
    assert fixed == periods(own, up, None) == periods({h: s for h in hours}, {h: s for h in hours}), "nothing known, or the usual error: the fixed shift"
    main = [a[0] - b[0] for a, b in zip(got, fixed)]
    assert 0.8 < main[20] < 1.1 and main[38:] == [0.0] * 22 and max(abs(a - b) for a, b in zip(main, main[1:])) < 0.2, "no step"
    assert [x[1:] for x in got] == [x[1:] for x in fixed], "the sea and the south swell keep theirs"
    for x, limit in ((2.9, P.HIGH), (-2.9, P.LOW)):
        wild = {h: x * 2 for h in hours}
        assert periods(wild, wild)[20][0] == pytest.approx(15 + limit)
    two = P.shifted((0, 0), [(2.0, 16.0, 320, False), (1.0, 12.0, 320, False)], 0, live=1.0)
    assert two[0][1] == 17.0 and 12.1 < two[1][1] < 12.3, "a smaller long swell moves less"


# --------------------------------------------------------------------------------------------- /api/forecast
@pytest.fixture
def period(live, monkeypatch):  # noqa: F811
    monkeypatch.setattr(A, "GFS_CALIB_PERIOD", True)
    return live


def everything_but_periods(d):
    d = copy.deepcopy({k: v for k, v in d.items() if k not in ("table_html", "summary_html")})
    d["graph_data"].pop("period")
    return d


def s1(d):
    return d["graph_data"]["period"]["s1"]


def test_periods_move_and_nothing_else(period, monkeypatch):
    *_, put = period
    raw = ask("station=51201")

    def both():
        A._FORECAST_CACHE.clear()
        on = ask("station=51201&calib=1")
        monkeypatch.setattr(A, "GFS_CALIB_PERIOD", False)
        A._FORECAST_CACHE.clear()
        off = ask("station=51201&calib=1")
        monkeypatch.setattr(A, "GFS_CALIB_PERIOD", True)
        return on, off
    on, off = both()                                           # before the first read: the fixed shift
    assert everything_but_periods(on) == everything_but_periods(off) and on["table_html"] != off["table_html"]
    assert s1(off) == s1(raw) and s1(on)[:24] == pytest.approx([14.2 + DOC["stations"]["51201"]["shift"][0]] * 24, abs=0.051) and s1(on)[150] == 14.2
    fixed = s1(on)
    A._gfs_live_refresh()                                      # the buoys' swell: one band at 15.9 s, 1.7 s over GFS
    assert A._GFS_LIVE["error"] is None
    on, off = both()
    assert everything_but_periods(on) == everything_but_periods(off) and off["calib_live"]
    put(hour_of(RUN_A, 10), b51101=None, b51001=None, b51201=None)
    A._gfs_live_refresh()
    assert s1(both()[0]) == fixed, "silent buoys: the fixed shift"
    assert ask("station=51201") == raw


def test_the_live_half_reads_the_buoys_spectra(period, monkeypatch):
    """The buoys' swell a second longer than GFS's, less at the upstream buoys: the hours near the readings follow."""
    e = [math.exp(-(math.log(f * 15.4) / 0.08) ** 2) + 1e-4 for f in FREQS]
    real = L.read_spectra
    n = sum(f < 0.12 for f in FREQS)
    monkeypatch.setattr(L, "read_spectra", lambda text: [(t, m, (tuple(FREQS[:n]), e[:n])) for t, m, _ in real(text)])
    A._gfs_live_refresh()
    x = A._GFS_LIVE["snap"]["period_up"]
    assert min(x) == int(hour_of(RUN_A)) - 12 and all(1.0 < v < 1.4 for v in x.values())
    got = s1(ask("station=51201&calib=1"))
    assert all(15.0 < v < 15.5 for v in got[:9]) and got[30:60] == pytest.approx([14.7] * 30, abs=0.051)
    assert max(abs(a - b) for a, b in zip(got, got[1:])) <= 0.21, "no step"


def test_a_failure_the_version_rule_and_healthz(period, monkeypatch):
    assert A.app.test_client().get("/healthz").get_json()["gfs"]["period"] == A._gfs_period_stations() == ["51201"]
    raw = s1(ask("station=51201"))
    monkeypatch.setattr(P, "correct", lambda *a, **k: 1 / 0)
    d = ask("station=51201&calib=1")
    assert s1(d) == raw and d["calib_on"], "GFS's periods, the calibrated heights"
    monkeypatch.setattr(A, "_GFS_CALIB_DOC", dict(flat(1.2), gfs="v17"))
    assert A._gfs_period_stations() == []
    monkeypatch.setattr(A, "_GFS_PERIOD_DOC", None)
    assert A._gfs_period_stations() == []
