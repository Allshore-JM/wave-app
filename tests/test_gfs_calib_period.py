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
    assert {s: "live" in v for s, v in DOC["stations"].items()} == {"51201": True, "51202": True, "51205": False}
    assert DOC["format"] == "gfs-calib-period-v2" and DOC["sizes"] == [0.5, 1.25, 2.5] and all("grid" in v for v in DOC["stations"].values())
    assert DOC["ages"] == [0, 3, 6, 9, 12, 15] and DOC["end"] == 18
    for sid, s in DOC["stations"].items():                   # NE-E trade-wind seas: about +0.4 to +0.7 s, as the two numbers had
        assert all(0.3 <= P.fixed_of(DOC, s, 8.5, 60, h) <= 0.8 for h in (0.5, 1.25, 2.5)), sid
        assert all(abs(P.fixed_of(DOC, s, 15, d, h)) <= 0.35 for d in (150, 180, 210) for h in (0.5, 1.25, 2.5)), "south: small"


def v1(**stations):
    """A file of the old format (two numbers a station)."""
    d = {k: v for k, v in DOC.items() if k not in ("periods", "directions", "sizes")}
    return dict(d, format="gfs-calib-period-v1", stations=stations)


def test_a_damaged_file_is_refused(tmp_path):
    for change in (lambda d: d.update(format="x"), lambda d: d.update(gfs=16), lambda d: d.update(ages=[3]), lambda d: d.update(end=15), lambda d: d.pop("end"),
                   lambda d: d.update(stations={}), lambda d: d["stations"].update({"../x": {"shift": [0, 0]}}), lambda d: d["stations"]["51201"].update(shift=[0.5]),
                   lambda d: d["stations"]["51201"].update(shift=[1.2, 0.5]), lambda d: d["stations"]["51201"].update(live=None),
                   lambda d: d["stations"]["51201"]["live"].pop("up"), lambda d: d["stations"]["51201"]["live"]["own"].pop(),
                   lambda d: d["stations"]["51201"]["live"]["both"][1].__setitem__(0, float("nan")),
                   lambda d: d.pop("sizes"), lambda d: d.update(sizes=[2.5, 1.25, 0.5]), lambda d: d.update(sizes=[0, 1]),
                   lambda d: d.update(periods=[6, 6, 8]), lambda d: d.update(directions=16),
                   lambda d: d["stations"]["51201"]["grid"].pop(), lambda d: d["stations"]["51201"]["grid"].__setitem__(5, 1.5),
                   lambda d: d["stations"]["51201"]["grid"].__setitem__(5, -0.6), lambda d: d["stations"]["51201"].update(shift=[0.4, 0.4]),
                   lambda d: d["stations"]["51202"].update(grid=None)):
        d = copy.deepcopy(DOC)
        change(d)
        assert P.check(d)
    assert P.check(None) and P.check(DOC) is None
    old = v1(**{"51201": {"shift": [0.46, 0.42], "live": DOC["stations"]["51201"]["live"]}})
    assert P.check(old) is None, "the old format still reads (a rollback is one file)"
    for change in (lambda d: d["stations"]["51201"].update(shift=[1.2, 0.5]), lambda d: d["stations"]["51201"].pop("shift"),
                   lambda d: d["stations"]["51201"].update(grid=[0.0] * 144), lambda d: d.update(sizes=[1.0])):
        d = copy.deepcopy(old)
        change(d)
        assert P.check(d)
    (tmp_path / "f").write_text("[", encoding="utf-8")
    with pytest.raises(ValueError):
        P.load(str(tmp_path / "f"))


def test_the_fixed_shift_by_direction_period_and_day():
    s = (0.4, 0.6)
    assert [round(P.fixed(s, 15, d), 3) for d in (180, 250, 270, 280, 290, 320, 350, 10, 30, 60, 100, 115, 130, 150)] == \
        [0, 0, 0, .2, .4, .4, .4, .5, .6, .6, .6, .3, 0, 0]
    assert [P.fixed(s, t, 320) for t in (4, 5, 6.5, 20)] == [0, 0, .4, .4]
    assert all(abs(P.fixed(s, 15, d) - P.fixed(s, 15, d + 1)) < 0.05 for d in range(360)), "no jump round the compass"
    out = P.correct(v1(**{"51201": {"shift": list(s)}}), "51201", [(2.5, NW)] * 160 + [None])
    tp = [x[1][0][1] for x in out[:160]]
    assert tp[0] == tp[72] == pytest.approx(15.4) and tp[108] == pytest.approx(15.2) and tp[144:] == [15.0] * 16 and out[160] is None
    assert all(x[0] == 2.5 and x[1][0][0] == 2.0 and x[1][0][2:] == (320, False) for x in out[:160])
    assert P.shifted(DOC, {"shift": list(s)}, NW, 0, hold=0.0) == NW, "a gale: GFS's period"


def grid_of(fn):
    """A v2 station entry whose node values are fn(period, direction, size)."""
    return {"grid": [fn(t, d * 45, z) for z in DOC["sizes"] for t in DOC["periods"] for d in range(8)]}


def test_the_grid_by_period_direction_and_size():
    g = grid_of(lambda t, d, z: {0.5: 0.1, 1.25: 0.4, 2.5: 0.7}[z] + (0.2 if d == 0 else 0.0))
    at = lambda tp, d, hs: P.fixed_of(DOC, g, tp, d, hs)  # noqa: E731
    assert [round(at(15, 315, h), 6) for h in (0.2, 0.5, 1.25, 2.5, 6.0)] == [0.1, 0.1, 0.4, 0.7, 0.7], "sizes held beyond the ends"
    assert at(15, 315, math.sqrt(0.5 * 1.25)) == pytest.approx(0.25), "halfway on the log scale"
    assert at(15, 0, 1.25) == pytest.approx(0.6) and at(15, 22.5, 1.25) == pytest.approx(0.5) and at(15, 337.5, 1.25) == pytest.approx(0.5)
    assert [at(t, 315, 1.25) for t in (4, 5, 5.75, 6.5, 25)] == pytest.approx([0, 0, 0.2, 0.4, 0.4]), "short periods tapered, long held"
    assert all(abs(at(15, d, 1.0) - at(15, d + 1, 1.0)) < 0.02 for d in range(360)), "no jump round the compass"
    wild = grid_of(lambda t, d, z: 5.0)
    assert at(15, 0, 1.0) <= 0.7 and P.fixed_of(DOC, wild, 15, 0, 1.0) == P.GRID_HIGH


def test_every_swell_takes_its_own_shift_by_gfs_height():
    g = grid_of(lambda t, d, z: {0.5: 0.0, 1.25: 0.5, 2.5: 1.0}[z])
    doc = dict(DOC, stations={"51201": g})
    raw = [(3.0, [(2.5, 15.0, 320, False), (0.5, 12.0, 30, False), (1.0, 8.0, 60, True)])]
    big = [(3.6, [(3.1, 15.0, 320, False), (0.6, 12.0, 30, False), (1.3, 8.0, 60, True)])]   # the heights after calibration
    got = P.correct(doc, "51201", big, raw=raw)[0]
    assert [p[1] for p in got[1]] == pytest.approx([16.0, 12.0, 8.0 + P.fixed_of(doc, g, 8.0, 60, 1.0)]), "sizes are GFS's own"
    assert [p[0] for p in got[1]] == [3.1, 0.6, 1.3] and got[0] == 3.6, "heights stay"
    assert P.correct(doc, "51201", big)[0][1][1][1] == pytest.approx(12.0 + P.fixed_of(doc, g, 12.0, 30, 0.6)), "no raw: the steps' own"
    with pytest.raises(ValueError):
        P.correct(doc, "51201", big, raw=[(3.0, raw[0][1][:2])])


def bump(tp, height=1.0):
    return [height * math.exp(-(math.log(f * tp) / 0.08) ** 2) + 1e-6 for f in FREQS]


def test_the_error_at_a_buoy():
    for tp in (14.0, 15.0, 15.5, 16.5):
        assert P.error(NW, [(FREQS, bump(tp))]) == pytest.approx(tp - 15 - P.USUAL, abs=0.35)
    b = [(FREQS, bump(16))]
    assert P.error(NW, b * 2) == pytest.approx(P.error(NW, b)) and P.error(NW, []) is None
    assert abs(P.error([(2.0, 10.5, 320, False)], b)) < 0.1, "5 s apart: another swell"
    for parts in ([], [(2.0, 15.0, 190, False)], [(0.5, 15.0, 320, False)], [(2.0, 15.0, 320, True)], NW + [(3.0, 15.0, 190, False)]):
        assert P.error(parts, b) == 0
    assert P.error(NW, [(FREQS, [0.0] * len(FREQS))]) == 0


def test_two_close_peaks_do_not_flip_the_error():
    """January 2025: the buoy's highest peak went 14.3, 16.2, 14.4, 16.0 s from hour to hour."""
    def two(share):
        return P.error(NW, [(FREQS, [x + y for x, y in zip(bump(14.2, 1 - share), bump(16.4, share))])])
    v = [two(k / 100) for k in range(101)]
    assert v[0] < -0.8 and v[100] > 0.6 and max(abs(a - b) for a, b in zip(v, v[1:])) < 0.1
    flip = {h: (1.0 if h % 2 else -1.0) for h in range(30)}
    got = [P.recent(flip.get, h) for h in range(5, 30)]
    assert max(abs(a - b) for a, b in zip(got, got[1:])) < 0.5 and P.recent({5: 1.0}.get, 7) is None


def test_the_live_part_is_bounded_fades_and_spares_other_swells():
    hours = range(-30, 60)
    one, none = {h: 0.8 for h in hours}, {h: 0.0 for h in hours}
    steps = [(3.0, NW + [(1.0, 8.0, 60, True), (1.0, 14.0, 190, False)])] * 60

    def periods(own, up, new_own=21.4, new_up=22.0):
        return [[p[1] for p in x[1]] for x in P.correct(DOC, "51201", steps, 0, own, up, new_own, new_up)]
    fixed, got = periods({}, {}), periods(one, one)
    assert fixed == periods(one, one, None, None) == periods(none, none), "no reading, or the usual error: the fixed shift"
    main = [a[0] - b[0] for a, b in zip(got, fixed)]
    assert 0.6 < main[20] < 1.1 and main[38:] == [0.0] * 22 and max(abs(a - b) for a, b in zip(main, main[1:])) < 0.2, "no step"
    assert [x[1:] for x in got] == [x[1:] for x in fixed], "the sea and the south swell keep theirs"
    for x, limit in ((5, P.HIGH), (-5, P.LOW)):
        wild = {h: x for h in hours}
        assert periods(wild, wild)[20][0] == pytest.approx(15 + limit)
    for new, most in (((None, 22.0), 0.3), ((21.4, None), 0.7)):      # one side silent: the other's own weights (the own buoy's end sooner)
        alone = [a[0] - b[0] for a, b in zip(periods(one, one, *new), fixed)]
        assert 0.6 < alone[20] < 1.1 and max(abs(a - b) for a, b in zip(alone, main)) < most
    assert P.side(DOC, "51201", one, {}, 21.4, 22.0) == ("own", 20) and P.side(DOC, "51205", one, one, 21.4, 22.0) == (None, None)
    two = P.shifted(DOC, {"shift": [0, 0]}, [(2.0, 16.0, 320, False), (1.0, 12.0, 320, False)], 0, live=1.0)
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


def expected(raw, hours):
    """The fixed shift of the test world's main swell (14.2 s from 327 deg) by its GFS height, rounded as the table is."""
    g = raw["graph_data"]
    s = DOC["stations"]["51201"]
    return [14.2 + P.fixed_of(DOC, s, 14.2, g["direction"]["s1"][i], g["height"]["s1"][i] * 0.3048) for i in hours]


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
    assert s1(off) == s1(raw) and s1(on)[:24] == pytest.approx(expected(raw, range(24)), abs=0.051) and s1(on)[150] == 14.2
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
    """The buoys' swell 1.2 s longer than GFS's: the hours near the readings follow, the later ones keep the fixed shift."""
    e, real, n = bump(15.4), L.read_spectra, sum(f < 0.12 for f in FREQS)
    monkeypatch.setattr(L, "read_spectra", lambda text: [(t, m, (tuple(FREQS[:n]), e[:n]), w) for t, m, _, w in real(text)])
    A._gfs_live_refresh()
    x = A._GFS_LIVE["snap"]["period_up"]
    assert min(x) == int(hour_of(RUN_A)) - 12 and all(0.4 < v < 1.0 for v in x.values())
    got = s1(ask("station=51201&calib=1"))
    assert all(15.0 < v < 15.9 for v in got[:9]) and got[30:60] == pytest.approx(expected(ask("station=51201"), range(30, 60)), abs=0.051)
    assert max(abs(a - b) for a, b in zip(got, got[1:])) <= 0.21, "no step"


def test_ndbcs_rounded_frequencies_are_restored():
    body = " ".join(f"1.000 ({x:.3f})" for x in FREQS)
    rows = L.read_spectra("\n".join(["#YY  MM DD hh mm Sep_Freq"] + [f"2026 12 08 {h:02d} 00 9.999 {body}" for h in (5, 4, 3)] + [""]))
    assert rows and rows[0][2][0][:3] == pytest.approx((.0325, .0375, .0425)) and rows[0][2][0][-1] == .11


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
