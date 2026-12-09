"""The live part of the GFS calibration (gfs_calib_live.py, gfs_calib_live.json) and its place in /api/forecast. NDBC's
files are written here; nothing reaches the network."""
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
import gfs_calib_live as L  # noqa: E402
from test_gfs_calib import ask, flat  # noqa: E402
from test_gfs_spectral_site import RUN_A, RUN_B, station_rows, world  # noqa: E402,F401

DOC = L.load(os.path.join(ROOT, "gfs_calib_live.json"))
FREQS = [0.033, 0.038, 0.043, 0.048, 0.053, 0.058, 0.063, 0.068, 0.073, 0.078, 0.083, 0.088, 0.093, 0.1] + [0.11 + 0.01 * k for k in range(25)] + [0.365 + 0.02 * k for k in range(6)]
SWELL = [(2.0, 15.0, 320, False), (1.0, 7.0, 60, True)]
STEPS = [(math.sqrt(5), SWELL)] * 60


def line(t, hs, at=0.063):
    """One data_spec line: a swell of height hs (m) in one band."""
    e = [(hs / 4) ** 2 / 0.005 if f == at else 0.0 for f in FREQS]
    when = L.EPOCH + timedelta(hours=t)
    return f"{when:%Y %m %d %H %M} 9.999 " + " ".join(f"{x:.3f} ({f:.3f})" for x, f in zip(e, FREQS))


def spec_file(rows):
    return "#YY  MM DD hh mm Sep_Freq  < spec_1 (freq_1) ... >\n" + "".join(line(*r) + "\n" for r in sorted(rows, reverse=True))


def long_height(hs, tp):
    return hs * math.sqrt(L.long_share(DOC, tp))


# ------------------------------------------------------------------------------------------------------ the file
def test_the_committed_file_holds_what_passed():
    """51201: the long NW part and the short part; 51202: the short part alone (plan 2026-12-09)."""
    assert {s: sorted(v) for s, v in DOC["stations"].items()} == {"51201": ["both", "own", "rest", "up"], "51202": ["rest"]}
    assert DOC["upstream"] == ["51101", "51001"] and DOC["format"] == "gfs-calib-live-v2" and DOC["rest_limits"] == [0.75, 1.35]
    assert DOC["limits"] == [0.75, 1.45] and DOC["ages"] == [0, 3, 6, 9, 12, 15] and DOC["end"] == 18 and DOC["gfs"] == "v16"
    for w in DOC["stations"].values():                    # the short part follows the buoy most at first, less later
        assert 0.6 < w["rest"][0][1] < 0.8 and w["rest"][-1][1] < 0.3


def test_a_damaged_file_is_refused(tmp_path):
    for change in (lambda d: d.update(format="x"), lambda d: d.update(ages=[]), lambda d: d.update(ages=[3, 6]), lambda d: d.update(end=15),
                   lambda d: d.update(end=None), lambda d: d.pop("end"), lambda d: d.update(limits=[1.1, 1.4]), lambda d: d.update(limits=None),
                   lambda d: d.update(floor=0), lambda d: d.update(share=[[8, 0]]), lambda d: d["share"][3].__setitem__(1, 2), lambda d: d.update(gfs=16),
                   lambda d: d.update(upstream=[]), lambda d: d.update(upstream=["../x"]), lambda d: d.update(stations={}),
                   lambda d: d["stations"]["51201"].pop("up"), lambda d: d["stations"]["51201"]["own"].pop(),
                   lambda d: d["stations"]["51201"]["both"][2].pop(), lambda d: d["stations"]["51201"]["both"][2].__setitem__(0, float("nan")),
                   lambda d: d["stations"]["51202"]["rest"].pop(), lambda d: d["stations"]["51202"]["rest"][1].append(0.0),
                   lambda d: d["stations"]["51202"].update(own=d["stations"]["51201"]["own"]), lambda d: d["stations"]["51202"].pop("rest"),
                   lambda d: d.pop("rest_limits"), lambda d: d.update(rest_limits=[1.1, 1.3]),
                   lambda d: d.update(format="gfs-calib-live-v1"), lambda d: d["stations"].update({"51202": None}),
                   lambda d: d["stations"].update({"51202": 3})):
        d = copy.deepcopy(DOC)
        change(d)
        assert L.check(d)
    assert L.check(None) and L.check([]) and L.check(DOC) is None
    v1 = copy.deepcopy(DOC)                               # the file before the short part still reads (a rollback)
    v1.update(format="gfs-calib-live-v1", stations={"51201": {m: v1["stations"]["51201"][m] for m in L.MODES}})
    v1.pop("rest_limits")
    assert L.check(v1) is None
    (tmp_path / "f").write_text("{", encoding="utf-8")
    with pytest.raises(ValueError):
        L.load(str(tmp_path / "f"))


# ------------------------------------------------------------------------------------------------------ the buoys
def test_reading_ndbcs_file():
    text = spec_file([(t, 2.0) for t in range(100, 110)])
    rows = L.read_spectra(text)
    assert [t for t, *_ in rows] == list(range(100, 110)) and all(4 * math.sqrt(m) == pytest.approx(2.0, abs=0.01) for _, m, *_ in rows)
    assert all(w == pytest.approx(m, rel=1e-6) for _, m, _, w in rows), "one long swell: all of the energy is long"
    assert [t for t, *_ in L.read_spectra(text[:-200])] == list(range(101, 110)), "the cut last line is dropped"
    assert L.read_spectra("") == L.read_spectra("<html>Not found</html>\n") == []
    assert 4 * math.sqrt(L.read_spectra(line(100, 2.0, at=0.12) + "\n")[0][1]) < 0.01, "an 8 s sea is no long swell"
    assert L.read_spectra(spec_file([(100, 0.0)])) == [], "a stuck sensor's zeros are no reading"
    bad = text
    for old, new in ((" 9.999 0.000", " 9.999 999.00"), (" 9.999 0.000", " 9.999 -1.000"), (" 9.999 0.000", " 9.999 nan"), ("1970 ", "99999999999999999999 "), ("(0.038)", "(0.030)")):
        head, rest = bad.split("\n", 2)[0], bad.split("\n", 2)[1:]
        assert [t for t, *_ in L.read_spectra("\n".join([head, rest[0].replace(old, new)] + rest[1:]))] == list(range(100, 109)), (old, new)


def test_a_lone_spike_is_dropped_and_a_rise_is_kept():
    rows = [(t, 2.0) for t in range(100, 110)]
    rows[5] = (105, 6.0)
    assert [t for t, *_ in L.read_spectra(spec_file(rows))] == [t for t in range(100, 110) if t != 105]
    rise = [(100 + k * 0.5, 1.5 + 0.25 * k) for k in range(16)]       # half a metre an hour
    assert len(L.read_spectra(spec_file(rise))) == 16


def test_means_need_two_readings():
    a, b = [(10.0, 1.0), (11.0, 3.0)], [(10.0, 4.0), (11.0, 4.0)]
    assert L.mean_at([a], 10.5) == 2.0 and L.mean_at([a, b], 10.5) == 3.0
    assert L.mean_at([a[:1], b], 10.5) == 4.0 and L.mean_at([a[:1]], 10.5) is None and L.mean_at([a], 30) is None


# ------------------------------------------------------------------------------------------------------ the rule
def buoy(height, newest=22.5, oldest=0.0):
    out, t = [], newest
    while t >= oldest:
        out.append((t, (height / 4) ** 2))
        t -= 1
    return out[::-1]


LONG = copy.deepcopy(DOC)                                 # the long NW part alone (its own tests)
LONG["stations"] = {"51201": {m: w for m, w in DOC["stations"]["51201"].items() if m != "rest"}}


def run(own, ups, now=23.0, steps=STEPS, up=None, doc=LONG, **kw):
    up = L.errors(doc, STEPS, 0, ups, 60) if up is None else up
    return L.correct(doc, "51201", steps, 0, own, ups, {}, up, now, **kw)


def test_a_buoy_that_agrees_changes_little_and_a_higher_one_lifts_the_next_hours():
    h = long_height(2.0, 15.0)
    same, used = run(buoy(h), [buoy(h), buoy(h)])
    assert used == {"mode": "both", "to": 22.5} and all(abs(a[0] - b[0]) < 0.08 for a, b in zip(same, STEPS))
    out, _ = run(buoy(1.3 * h), [buoy(1.3 * h), []])
    got = [s[1][0][0] for s in out]
    assert 2.3 < got[21] < 2.6 and got[39:] == [2.0] * 21, "the readings' centre is hour 21; nothing from 18 h later"
    assert max(abs(a - b) for a, b in zip(got[13:], got[14:])) < 0.12, "no step, at the last reading or at the end"
    assert all(s[1][1] == SWELL[1] for s in out), "the trade-wind sea stays"
    total, parts = out[21]
    assert total == pytest.approx(math.sqrt(parts[0][0] ** 2 + parts[1][0] ** 2)) and parts[0][1:] == SWELL[0][1:]
    held, _ = run(buoy(1.3 * h), [buoy(1.3 * h), []], hold=[0.0] * 60)
    assert [s[0] for s in held] == pytest.approx([s[0] for s in STEPS]), "a gale: no correction"


def test_the_factor_is_held_inside_its_limits():
    for height, limit in ((20.0, 1.45), (0.1, 0.75)):
        out, _ = run(buoy(height), [buoy(height)])
        q = L.long_share(DOC, 15.0)
        assert out[21][1][0][0] == pytest.approx(2.0 * math.sqrt(1 + q * (limit ** 2 - 1)))
    south = [(2.0, [(2.0, 15.0, 190, False)])] * 60
    assert [s[0] for s in run(buoy(9.0), [buoy(9.0)], steps=south)[0]] == [2.0] * 60, "only NW swells"


def test_silent_and_stale_buoys():
    h = 1.3 * long_height(2.0, 15.0)
    assert run([], [buoy(h), []])[1]["mode"] == "up" and run(buoy(h), [[], []], up={})[1]["mode"] == "own"
    assert run(buoy(h, newest=19.0), [buoy(h)])[1] == {"mode": "up", "to": 22.5}, "51201 silent for 4 h"
    assert run(buoy(h), [buoy(h, newest=19.0)])[1]["mode"] == "own"
    assert run(buoy(h, oldest=20.5), [buoy(h)])[1]["mode"] == "up", "the own buoy just came back: no reading 3 h earlier"
    for own, ups, now in (([], [[], []], 23.0), (buoy(h), [buoy(h)], 26.0), (buoy(h), [buoy(h)], 20.0)):
        assert run(own, ups, now) == (STEPS, None), "silent, stale or from the future: the factors alone"
    gaps = [None if k % 2 else s for k, s in enumerate(STEPS)]
    out, _ = run(buoy(h), [buoy(h)], steps=gaps)
    assert [s is None for s in out] == [s is None for s in gaps]


def test_a_missed_reading_makes_no_zigzag():
    """51201 without its readings of two hours, GFS too low there, the upstream buoys agreeing: no row and no later read
    falls back to the upstream weights."""
    h = long_height(2.0, 15.0)
    own = [r for r in buoy(1.4 * h, newest=40.6) if not 14 < r[0] < 16]
    for newest in range(17, 30):
        mine, ups = [r for r in own if r[0] < newest + 0.7], [buoy(h, newest=newest + 0.6)]
        out, used = run(mine, ups, now=newest + 1.0)
        got = [s[1][0][0] for s in out]
        assert used["mode"] == "both" and max(abs(a - b) for a, b in zip(got[12:], got[13:])) < 0.2, newest
    assert L.filled({1: 1.0, 5: 3.0, 12: 0.0}) == {1: 1.0, 2: 1.5, 3: 2.0, 4: 2.5, 5: 3.0, 12: 0.0, 13: 0.0, 14: 0.0} and L.filled({}) == {}


def test_the_quarterly_check_says_no_unless_the_live_part_is_seen_to_help(monkeypatch):
    np = pytest.importorskip("numpy")
    sys.path.insert(0, os.path.join(ROOT, "tools", "calib"))
    try:
        import live as T
    finally:
        sys.path.pop(0)

    def verdict(n, after):
        class W:
            def __init__(self, *a):
                self.raw_nw, self.tot, self.obs = np.full(n, 2.0), np.full(n, 3.0), np.full(n, 4.0)

            def rows(self, age):
                return np.arange(n), np.zeros((n, 8)), None

            def total(self, i, g):
                return np.full(n, after)
        monkeypatch.setattr(T, "World", W)
        lines = []
        ok = T.check("", {"stations": {}}, LONG, lines.append)
        assert ok != any(x.startswith("NO:") for x in lines)
        return ok
    assert verdict(200, 3.5) and not verdict(200, 2.5) and not verdict(200, float("nan")) and not verdict(20, 3.5) and not verdict(0, 3.5)


# ------------------------------------------------------------------------------------------------------ the short part
SHORT = (1.0 + 4 * (1 - L.long_share(DOC, 15.0)) + 0.0) ** 0.5      # the table's energy under 12.5 s of STEPS, as a height
LS7 = L.long_share(DOC, 7.0)


def reading(t, long_hs, short_hs):
    """A buoy reading as read_spectra gives it: (hour, long m2, spectrum, whole m2)."""
    return t, (long_hs / 4) ** 2, ((0.05,), [0.0]), (long_hs / 4) ** 2 + (short_hs / 4) ** 2


def own_buoy(long_hs, short_hs, newest=22.5, oldest=0.0):
    out, t = [], newest
    while t >= oldest:
        out.append(reading(t, long_hs, short_hs))
        t -= 1
    return out[::-1]


def short_run(own, now=23.0, steps=STEPS, doc=DOC, station="51202", **kw):
    return L.correct(doc, station, steps, 0, own, [[], []], {}, {}, now, **kw)


def test_the_short_part_follows_the_station_buoy():
    table_long = long_height(2.0, 15.0) ** 2 + long_height(1.0, 7.0) ** 2
    assert L.rest_error(DOC, STEPS[0], (math.sqrt(table_long) / 4) ** 2 + (SHORT / 4) ** 2, (math.sqrt(table_long) / 4) ** 2) == pytest.approx(0, abs=1e-6)
    agree, used = short_run(own_buoy(2.0, SHORT * math.sqrt(1 - LS7 / SHORT ** 2)))
    assert used == {"mode": "own", "to": 22.5}
    higher, _ = short_run(own_buoy(2.0, 1.3 * SHORT))
    lift = [b[0] / a[0] for a, b in zip(STEPS, higher)]
    assert all(0.97 < a[0] / s[0] < 1.03 for a, s in zip(agree, STEPS)), "a buoy that agrees changes little"
    assert 1.1 < lift[22] < 1.3 and lift[40:] == [1.0] * 20 and max(abs(a - b) for a, b in zip(lift[3:], lift[4:])) < 0.02, "no step (hours 0-2 have no earlier reading here)"
    swell, sea = [p[0] / s for p, s in zip(higher[22][1], (2.0, 1.0))]
    assert sea > swell > 1.0 and swell == pytest.approx(math.sqrt(1 + (sea ** 2 - 1) * (1 - L.long_share(DOC, 15.0)) / (1 - LS7)))
    assert short_run(own_buoy(2.0, 9.0))[0][22][0] <= STEPS[0][0] * 1.35 + 1e-9, "held inside rest_limits"
    assert short_run(own_buoy(2.0, 0.0))[0][22][0] >= STEPS[0][0] * 0.75 - 1e-9


def test_the_short_part_silent_stale_and_held_in_wind():
    assert short_run([]) == (STEPS, None) and short_run(own_buoy(2.0, 3.0, newest=15.0)) == (STEPS, None), "silent or stale"
    assert short_run(own_buoy(2.0, 3.0), hold=[0.0] * 60)[0] == pytest.approx(STEPS), "strong wind: none"
    both, used = short_run(own_buoy(2.0, 3.0), station="51201", doc=DOC)
    assert used["mode"] == "own"                          # no upstream readings: the own buoy for both parts
    longonly, _ = short_run(own_buoy(2.0, 3.0), station="51201", doc=LONG)
    assert both[22][0] > longonly[22][0], "51201 adds the short part to the long one"
    assert [p[0] for p in both[22][1]][1] > [p[0] for p in longonly[22][1]][1]


def test_the_site_gives_the_tools_numbers_for_the_short_part():
    np = pytest.importorskip("numpy")
    sys.path.insert(0, os.path.join(ROOT, "tools", "calib"))
    try:
        import live as T
    finally:
        sys.path.pop(0)
    rng = np.random.default_rng(2)
    for _ in range(200):
        parts = [(rng.uniform(0, 3), rng.uniform(4, 22), rng.uniform(0, 360), False) for _ in range(4)]
        total = math.sqrt(sum(p[0] ** 2 for p in parts) + rng.uniform(0, 0.5))
        long, short = rng.uniform(0, 0.4), rng.uniform(0, 0.4)
        tab = total ** 2 - sum(hs * hs * float(T.long_share(tp)) for hs, tp, _, _ in parts)
        assert L.rest_error(DOC, (total, parts), long + short, long) == pytest.approx(float(T.rest_error(np.array([max(tab, 1e-4)]), np.array([16 * short]))[0]))
    assert (T.REST_LOW, T.REST_HIGH) == tuple(DOC["rest_limits"])
    g = 0.2                                               # the rule's height at its centre = the tool's
    doc = copy.deepcopy(DOC)
    doc["stations"]["51202"]["rest"] = [[g, 0.0, 0.0]] * len(doc["ages"])
    out, _ = short_run(own_buoy(2.0, 1.0), doc=doc)

    class W:
        tot, cal_nw = np.array([STEPS[0][0]]), np.array([0.0])
        rest_tab = np.array([SHORT ** 2])
    assert out[21][0] == pytest.approx(float(T.rest_total(W, np.array([0]), np.zeros(1), np.array([g]))[0]))


def test_the_quarterly_check_of_the_short_part(tmp_path):
    np = pytest.importorskip("numpy")
    sys.path.insert(0, os.path.join(ROOT, "tools", "calib"))
    try:
        import live as T
    finally:
        sys.path.pop(0)

    def verdict(n, obs, last=1000.0):
        class W:
            tot, obs_ = np.full(max(n, 1), 3.0), obs
            T = type("T", (), {"hour": np.array([1000])})
        W.obs = np.full(max(n, 1), obs)
        np.savez(tmp_path / "buoy_51202.npz", t=np.array([last]), e=np.zeros((1, 2)))
        T.rest_rows = lambda W_, age: (np.arange(n), np.c_[np.ones(n), np.zeros((n, 2))])
        T.rest_total = lambda W_, I, gl, g: np.full(len(I), 3.0) * np.exp(g)
        lines = []
        ok = T.check_rest("51202", W, [[0.1, 0, 0]] * 6, DOC, str(tmp_path), lines.append)
        assert ok != any(x.startswith("NO:") for x in lines)
        return ok, lines
    real = T.rest_rows, T.rest_total
    try:
        assert verdict(200, 3.4)[0] and not verdict(200, 2.5)[0], "it must still lower the error"
        assert not verdict(20, 3.4)[0], "too few hours with the buoy on the air: no"
        ok, lines = verdict(20, 3.4, last=1000.0 - 31 * 24)
        assert ok and "off the air" in lines[0], "a buoy off the air for a month: skipped"
    finally:
        T.rest_rows, T.rest_total = real


def test_the_site_gives_the_tools_numbers():
    np = pytest.importorskip("numpy")
    sys.path.insert(0, os.path.join(ROOT, "tools", "calib"))
    try:
        import live as T
    finally:
        sys.path.pop(0)
    tp, dr = np.linspace(2, 25, 300), np.linspace(0, 360, 300)
    assert [L.long_share(DOC, x) for x in tp] == pytest.approx(list(T.long_share(tp)))
    assert [L.from_nw(x) for x in dr] == pytest.approx(list(T.ramp_d(dr)))
    rng = np.random.default_rng(1)

    class W:
        phs, tp, dir = rng.uniform(0, 3, (200, 6)), rng.uniform(5, 22, (200, 6)), rng.uniform(0, 360, (200, 6))
    W.q, e = T.long_share(W.tp) * T.ramp_d(W.dir), rng.uniform(0, 2, 200)
    ours = [L.error(DOC, (0, [(W.phs[i, k], W.tp[i, k], W.dir[i, k], False) for k in range(6)]), e[i]) for i in range(200)]
    assert ours == pytest.approx(list(T.error(W, W.phs, e)[0]))
    spectrum = [(2.0 / 4) ** 2 / 0.005 if f in (0.063, 0.078) else 0.1 for f in FREQS]
    text = line(100, 1.0).split(" 9.999 ")[0] + " 9.999 " + " ".join(f"{x:.3f} ({f:.3f})" for x, f in zip(spectrum, FREQS)) + "\n"
    per = 1 / np.r_[.0375, (T.EDGES[1:-2] + T.EDGES[2:-1]) / 2, .3]
    assert L.read_spectra(text)[0][1] == pytest.approx(float(T.bands(tuple(FREQS), spectrum) @ T.over_12_5(per)), rel=1e-3)
    assert (T.LOW, T.HIGH, T.FLOOR, list(T.AGES[:6])) == (*DOC["limits"], DOC["floor"], DOC["ages"])


# ------------------------------------------------------------------------------------------------------ /api/forecast
def hour_of(run_id, h=0):
    return (datetime.strptime(run_id, "%Y%m%d%H") - L.EPOCH).total_seconds() / 3600 + h


@pytest.fixture
def live(world, monkeypatch):  # noqa: F811
    """Run A held, with 51101 in it; run A's two earlier runs in the bucket; three buoys 1.35 x GFS's long swell; 10 h
    into the run."""
    b, site, _, _, clock = world
    runs = [(datetime.strptime(RUN_A, "%Y%m%d%H") - timedelta(hours=h)).strftime("%Y%m%d%H") for h in (12, 6)]
    for r in runs + [RUN_A]:
        b.put_run(r, {"51201": station_rows(r), "51101": station_rows(r), "51202": station_rows(r, seed=0.1)})
    files = {}

    def put(now, **heights):
        clock.t = now * 3600
        for sid, at in (("51101", 0.063), ("51001", 0.063), ("51201", 0.063), ("51202", 0.12)):       # 51202: a trade-wind sea
            hs = heights.get("b" + sid, 2.2)
            files[sid] = None if hs is None else spec_file([(math.floor(now) - 0.5 - k, hs, at) for k in range(26)])

    def get(url, max_bytes, headers, timeout, max_s, session=None, byte_range=None, retry_dropped=False):
        if "ndbc" in url:
            sid = url.rsplit("/", 1)[1].split(".")[0]
            b.asked.append("ndbc " + sid)
            if files.get(sid) is None:
                raise A.HTTPStatusError(404)
            if byte_range is None:
                return files[sid].encode()
            assert byte_range == (0, A._GFS_LIVE_HEAD - 1)
            if len(files[sid]) <= byte_range[1]:               # as _capped_get refuses a shorter answer
                raise IOError(f"Content-Range 'bytes 0-{len(files[sid]) - 1}/{len(files[sid])}' for bytes {byte_range}")
            return files[sid].encode()[:byte_range[1] + 1]
        key = url.split("models.test/", 1)[1]
        b.asked.append(key)
        if key not in b.objects:
            raise A.HTTPStatusError(404)
        return b.objects[key][byte_range[0]:byte_range[1] + 1] if byte_range else b.objects[key]
    monkeypatch.setattr(A, "_capped_get", get)
    monkeypatch.setattr(A, "GFS_CALIB", True)
    monkeypatch.setattr(A, "GFS_CALIB_LIVE", True)
    monkeypatch.setattr(A, "_GFS_CALIB_DOC", flat(1.2))
    monkeypatch.setattr(A, "_GFS_LIVE", dict(A._GFS_LIVE, snap=None, asked=0.0, read=0.0, error=None, thread=None, soon=True,
                                             records=A.OrderedDict()))
    A._gspec_refresh(A._gspec_root())
    put(hour_of(RUN_A, 10))
    return b, site, clock, put


def heights(d):
    return d["graph_data"]["height"]["combined"]


def test_checked_the_next_hours_follow_the_buoys(live):
    b, *_ = live
    raw, factors = ask("station=51201"), ask("station=51201&calib=1")
    assert factors["calib_live"] == "" and "calib_live" not in raw, "before the first read: the factors alone"
    A._gfs_live_refresh()
    assert A._GFS_LIVE["error"] is None and A._GFS_LIVE["soon"] is False
    n = len(b.asked)
    on = ask("station=51201&calib=1")
    assert len(b.asked) == n, "a visitor's request reads nothing"
    assert on["calib_live"] == "Live buoys 51101, 51001, 51201 to 11:30 AM"          # 21:30 UTC in Hawaii
    assert heights(on)[8] != heights(factors)[8] and heights(on)[40:] == heights(factors)[40:]
    assert on["table_html"] != factors["table_html"] and on["summary_html"] != factors["summary_html"]
    assert ask("station=51201") == raw, "the unchecked table is untouched"
    assert len([k for k in A._FORECAST_CACHE if k[2] == "GFSC"]) == 1, "the table before the readings is let go"
    assert "11:30 AM" not in ask("station=51201&calib=1&tz=UTC")["calib_live"]


def test_off_or_silent_gives_todays_calibrated_table(live, monkeypatch):
    b, _, clock, put = live
    monkeypatch.setattr(A, "GFS_CALIB_LIVE", False)
    today = ask("station=51201&calib=1")
    assert "calib_live" not in today and A._gfs_live_tick() is False
    monkeypatch.setattr(A, "GFS_CALIB_LIVE", True)

    def same(d):
        d = dict(d)
        return d.pop("calib_live") == "" and d == today
    put(hour_of(RUN_A, 10), b51101=None, b51001=None, b51201=None)
    A._gfs_live_refresh()
    assert same(ask("station=51201&calib=1")) and A._GFS_LIVE["soon"] is True and "51101" in A._GFS_LIVE["error"]
    put(hour_of(RUN_A, 10))
    A._gfs_live_refresh()
    assert not same(ask("station=51201&calib=1"))
    clock.t += 4 * 3600                                        # no read since: the readings are stale
    assert same(ask("station=51201&calib=1"))
    clock.t -= 4 * 3600
    monkeypatch.setattr(L, "correct", lambda *a, **k: 1 / 0)
    A._FORECAST_CACHE.clear()
    assert same(ask("station=51201&calib=1")), "a failure in the live part: the factors alone"


def test_one_silent_buoy_and_the_names_in_the_note(live):
    *_, put = live
    for gone, names in ((("b51101",), "51001, 51201"), (("b51201",), "51101, 51001"), (("b51101", "b51001"), "51201")):
        put(hour_of(RUN_A, 10), **{g: None for g in gone})
        A._gfs_live_refresh()
        assert ask("station=51201&calib=1")["calib_live"] == f"Live buoy{'s' if ',' in names else ''} {names} to 11:30 AM"


def test_mokapu_point_follows_its_own_buoy_for_the_short_part(live, monkeypatch):
    *_, put = live
    cal = flat(1.2)
    cal["stations"]["51202"] = cal["stations"]["51201"]
    monkeypatch.setattr(A, "_GFS_CALIB_DOC", cal)
    listed, bull = A.get_station_list(), A._fetch_bulletin
    monkeypatch.setattr(A, "get_station_list", lambda: listed + [("51202", "Mokapu Point, HI")])
    monkeypatch.setattr(A, "_fetch_bulletin", lambda d, r, s: bull(d, r, "51201" if s == "51202" else s))
    raw, factors = ask("station=51202"), ask("station=51202&calib=1")
    A._gfs_live_refresh()
    assert A._GFS_LIVE["error"] is None and "51202" in A._GFS_LIVE["snap"]["rest_own"]
    on = ask("station=51202&calib=1")
    assert on["calib_live"] == "Live buoy 51202 to 11:30 AM"
    assert heights(on)[8] > heights(factors)[8] and heights(on)[40:] == heights(factors)[40:]
    assert ask("station=51202") == raw
    put(hour_of(RUN_A, 10), b51202=None)
    A._gfs_live_refresh()
    assert factors["calib_live"] == "" and ask("station=51202&calib=1") == factors, "its buoy silent: the factors alone"
    monkeypatch.setattr(A, "GFS_CALIB_PERIOD", True)
    A._gfs_live_refresh()                                 # the period errors are measured only with the switch on
    A._FORECAST_CACHE.clear()                             # the switch is fixed at start-up on the site
    assert ask("station=51202&calib=1")["calib_live"] == "Live buoys 51101, 51001 to 11:30 AM", "the periods follow upstream: named"
    assert "51202" in A.app.test_client().get("/healthz").get_json()["gfs"]["live"]["stations"]


def test_a_restart_and_a_new_run(live):
    """After a restart only the newest run is held: the two before it come as single records, once. A new run keeps the
    errors of the hours before it."""
    b, site, clock, put = live
    b.asked.clear()
    A._gfs_live_refresh()
    reads = [k for k in b.asked if k.endswith("spectral.bin")]
    assert len(reads) == 4 and RUN_A not in "".join(reads)
    A._gfs_live_refresh()
    assert len([k for k in b.asked if k.endswith("spectral.bin")]) == 4, "kept"
    start = int(hour_of(RUN_A))
    assert min(A._GFS_LIVE["snap"]["up"]) == start - 12 and min(A._GFS_LIVE["snap"]["own"]["51201"]) == start - 12
    b.put_run(RUN_B, {"51201": station_rows(RUN_B), "51101": station_rows(RUN_B)})
    b.point(RUN_B)
    put(hour_of(RUN_B, 5))
    site["run"] = (RUN_B[:8], RUN_B[8:])
    A._gspec_refresh(A._gspec_root())
    assert ask("station=51201&calib=1")["graph_header"]["cycle"].endswith("18 UTC")
    A._gfs_live_refresh()
    assert ask("station=51201&calib=1")["calib_live"].startswith("Live buoys 51101, 51001, 51201 to")
    b.objects.clear()
    A._GFS_LIVE["records"].clear()
    A._gfs_live_refresh()                                      # the older runs unreadable: what is held still counts
    assert A._GFS_LIVE["error"] and A._GFS_LIVE["snap"]["up"]


def test_the_scheduler_the_version_rule_and_healthz(live, monkeypatch):
    _, _, clock, _ = live
    assert A._gfs_live_tick() is True
    A._GFS_LIVE["thread"].join(10)
    assert A._gfs_live_tick() is False
    clock.t += A._GFS_LIVE_S + 1
    assert A._gfs_live_tick() is True
    A._GFS_LIVE["thread"].join(10)
    h = A.app.test_client().get("/healthz").get_json()["gfs"]["live"]
    assert h["enabled"] and h["stations"] == ["51201"] and h["reading_age_h"]["51201"] == pytest.approx(1.0, abs=0.6) and h["error"] is None
    monkeypatch.setattr(A, "_GFS_CALIB_DOC", dict(flat(1.2), gfs="v17"))
    assert A._gfs_live_stations() == [], "weights of another GFS version are not used"
    monkeypatch.setattr(A, "_GFS_LIVE_DOC", None)
    assert A._gfs_live_stations() == [] and A._gfs_live_tick() is False
    json.dumps(A._gfs_live_health())
