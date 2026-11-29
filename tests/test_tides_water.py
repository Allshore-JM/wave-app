"""Tide icons over the water (plan section 116): seaward placement, the coast points at 50 km, and the drawn positions
the site sends (tide_display.json)."""
import json
import os
import sys

import pytest

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools", "tides"))
import tide_global as G  # noqa: E402

K = 1 / 111.195                                     # degrees of latitude in one km


# ------------------------------------------------------------------------------------- the site (no shapely needed)

def test_drawn_rows_move_only_the_listed_icons():
    rows = [["8443970", "Boston", 42.35, -71.05, "R", "America/New_York", True],
            ["ticon:padang", "Padang", -1.0, 100.37, "G", "Asia/Jakarta", False]]
    out = G.drawn_rows(rows, {"ticon:padang": (-1.01, 100.35)})
    assert out[0] == rows[0]
    assert out[1] == ["ticon:padang", "Padang", -1.01, 100.35, "G", "Asia/Jakarta", False]
    assert rows[1][2] == -1.0, "the real rows are not changed"
    assert G.drawn_rows(rows, {}) is rows


def test_load_display_reads_the_committed_file_and_without_it_nothing(tmp_path):
    assert G.load_display(str(tmp_path / "missing.json")) == {}
    p = tmp_path / "d.json"
    p.write_text(json.dumps({"fields": ["id", "lat", "lon", "moved_m"], "rows": [["x:1", 1.5, 2.5, 900]]}), encoding="utf-8")
    assert G.load_display(str(p)) == {"x:1": (1.5, 2.5)}


def test_the_committed_display_file():
    d = G.load_display()
    assert len(d) > 100
    doc = json.load(open(G.DISPLAY_PATH, encoding="utf-8"))
    assert "OpenStreetMap" in doc["source"] and "ODbL" in doc["source"]
    assert all(0 < r[3] <= 5000 for r in doc["rows"]), "moved at most 5 km"
    assert not any(G.COAST_ID_RE.fullmatch(k) for k in d), "coast points are placed by their own tool"
    import fes_points as F
    if not F.FORECAST_TIDES:                            # section 116 round 2: no forecast point carries a model tide
        assert not [k for k in d if k.startswith("model:")], "no rows for model points that are not published"


def _app(monkeypatch, display):
    import app as A
    monkeypatch.setattr(A, "_TIDES", {"svc": None, "list": None, "global": None, "base": None, "display": None})
    monkeypatch.setattr(A.tide_global, "load_display", lambda path=None: display)
    return A


def test_the_list_sends_the_drawn_positions_and_lookups_keep_the_real_ones(monkeypatch):
    real = G.load(G.GLOBAL_PATH, G.NATIONAL_PATH)[0]
    sid = sorted(real)[0]
    A = _app(monkeypatch, {sid: (1.25, 2.5)})
    monkeypatch.delenv("TIDE_DISPLAY", raising=False)
    svc, (payload, etag) = A._tides()
    body = json.loads(payload)
    row = next(r for r in body["stations"] if r[0] == sid)
    assert row[2:4] == [1.25, 2.5]
    assert A._TIDES["global"].stations[sid]["lat"] == real[sid]["lat"], "the window and lookups: the real position"


def test_the_switch_sends_the_real_positions(monkeypatch):
    real = G.load(G.GLOBAL_PATH, G.NATIONAL_PATH)[0]
    sid = sorted(real)[0]
    A = _app(monkeypatch, {sid: (1.25, 2.5)})
    monkeypatch.setenv("TIDE_DISPLAY", "0")
    _, (payload, _) = A._tides()
    row = next(r for r in json.loads(payload)["stations"] if r[0] == sid)
    assert row[2:4] == [real[sid]["lat"], real[sid]["lon"]]


def test_the_model_rows_get_their_drawn_positions_too(monkeypatch):
    A = _app(monkeypatch, {"model:x1": (5.5, 6.5)})
    monkeypatch.delenv("TIDE_DISPLAY", raising=False)
    A._tides()
    gsvc = A._TIDES["global"]
    monkeypatch.setattr(gsvc, "refresh_models", lambda: True)
    monkeypatch.setattr(gsvc, "model_rows", lambda: [["model:x1", "Off X", 5.0, 6.0, "M", "UTC", False]])
    payload, _ = A._tide_list()
    row = next(r for r in json.loads(payload)["stations"] if r[0] == "model:x1")
    assert row[2:4] == [5.5, 6.5]


def test_a_broken_display_file_leaves_the_real_positions(monkeypatch):
    import app as A
    monkeypatch.setattr(A, "_TIDES", {"svc": None, "list": None, "global": None, "base": None, "display": None})

    def boom(path=None):
        raise ValueError("bad file")
    monkeypatch.setattr(A.tide_global, "load_display", boom)
    rows = [["a", "A", 1.0, 2.0, "R", "UTC", False]]
    assert A._tide_drawn(rows) == rows


# ------------------------------------------------------------------------------------------- the tools (shapely)

def _sw():
    pytest.importorskip("shapely")
    import seaward as SW
    return SW


def _coast_south_of(lat=0.0):
    SW = _sw()
    from shapely.geometry import box
    return SW, SW.Land([box(-1.0, -1.0, 1.0, lat)])


def test_seaward_moves_an_inland_point_to_clear_water():
    SW, land = _coast_south_of(0.0)
    la, lo, moved, status = SW.seaward(land, -0.4 * K, 0.0)
    assert status == "moved" and lo == 0.0
    assert 1.5 <= la / K <= 1.6, "1.5 km off the shore"
    assert 1.9 <= moved <= 2.0


def test_seaward_moves_a_near_shore_point_out_and_leaves_a_clear_one():
    SW, land = _coast_south_of(0.0)
    la, _, moved, status = SW.seaward(land, 0.5 * K, 0.0)
    assert status == "moved" and 1.5 <= la / K <= 1.6 and 0.9 < moved < 1.1
    assert SW.seaward(land, 2.0 * K, 0.0) == (2.0 * K, 0.0, 0.0, "clear")
    assert SW.seaward(land, 10.0, 0.0)[3] == "clear", "open sea: no land in reach"


def test_seaward_in_a_narrow_channel_stays_on_its_own_side():
    SW = _sw()
    from shapely.geometry import box
    land = SW.Land([box(-1.0, -1.0, 1.0, 0.0), box(-1.0, 1.0 * K, 1.0, 1.0)])    # water 1 km wide
    la, lo, _, status = SW.seaward(land, 0.2 * K, 0.0)
    assert status == "moved" and 0.35 <= la / K <= 0.5, "0.8 of the best clearance, on the near side"


def test_seaward_leaves_an_upriver_point_and_says_so():
    SW = _sw()
    from shapely.geometry import box
    land = SW.Land([box(-1.0, -1.0, 1.0, 1.0)])
    assert SW.seaward(land, 0.0, 0.0) == (0.0, 0.0, 0.0, "land")
    _, _, moved, status = SW.seaward(land, 0.0, 0.0, max_move_km=200.0, max_inland_km=200.0)
    assert status == "moved" and moved > 111.0, "farther water only with a larger reach"
    assert SW.seaward(land, 0.0, 0.0, max_move_km=200.0)[3] == "land", "111 km inside land: more than max_inland_km"


def _lagoon():
    """Mainland south of 0, a lagoon 2 km wide, a barrier island 1 km wide, then the sea (G82)."""
    SW = _sw()
    from shapely.geometry import box
    return SW, SW.Land([box(-1.0, -1.0, 1.0, 0.0), box(-1.0, 2.0 * K, 1.0, 3.0 * K)])


def test_seaward_keeps_a_lagoon_icon_in_its_lagoon():
    SW, land = _lagoon()
    assert SW.seaward(land, 1.0 * K, 0.0)[3] == "clear", "the lagoon's middle: 0.8 of its best clearance already"
    la, lo, _, status = SW.seaward(land, 0.2 * K, 0.0)
    assert status == "moved" and 0.75 <= la / K <= 1.0 and lo == 0.0, "to its middle, not across the barrier"
    la, _, _, status = SW.seaward(land, -0.3 * K, 0.0)
    assert status == "moved" and 0.75 <= la / K <= 1.0, "from the shore: into the lagoon, the nearest water"
    assert SW.seaward(land, -0.6 * K, 0.0)[3] == "land", "0.6 km inside land: more than MAX_INLAND_KM, left"


def test_seaward_leaves_an_island_interior_and_far_water():
    SW = _sw()
    from shapely.geometry import Point
    land = SW.Land([Point(0.0, 0.0).buffer(4.0 * K)])                  # 4 km round
    assert SW.seaward(land, 0.0, 0.0)[3] == "land", "4 km inside land"
    la, lo, moved, status = SW.seaward(land, 0.0, 0.0, max_move_km=10.0, max_inland_km=10.0)
    assert status == "moved" and 5.5 <= moved <= 5.7, "with a larger reach: 1.5 km off its shore, not 0.8 of a clipped ring"
    assert SW.seaward(land, 0.0, 0.0, max_move_km=4.0, max_inland_km=10.0)[3] == "land",         "clear water (5.5 km) only beyond the reach (4 km)"


def test_seaward_a_tiny_move_is_none():
    SW = _sw()
    from shapely.geometry import box
    land = SW.Land([box(-1.0, -1.0, 1.0, 0.0), box(-1.0, 1.0 * K, 1.0, 1.0)])    # water 1 km wide
    assert SW.seaward(land, 0.45 * K, 0.0)[3] == "clear", "already past 0.8 of the best clearance"


def test_seaward_never_steps_through_a_corner_where_two_land_cells_meet():
    """A pond whose one corner touches the sea's corner, between two grid nodes: no path through that pinch (the
    diagonal rule), so the icon stays in its pond (mutant check, section 116)."""
    SW = _sw()
    from shapely.geometry import box

    def b(x0, y0, x1, y1):                         # km about the point (0, 0) -> degrees
        return box(x0 * K, y0 * K, x1 * K, y1 * K)
    # pond [-0.3, 0.325] km square, sea beyond its north-east corner (0.325, 0.325), half a grid cell off the nodes
    land = SW.Land([b(-5, -5, 5, -0.3), b(-5, -0.3, -0.3, 5), b(-0.3, 0.325, 0.325, 5), b(0.325, -0.3, 5, 0.325)])
    assert SW.seaward(land, 0.0, 0.0)[3] == "clear", "0.8 of the pond's own best clearance: not into the sea"


def test_seaward_the_same_across_split_tiles_and_round_a_hole():
    """OSM's land comes in touching tiles and its lagoons as holes: the same answers as one whole polygon (G83-3)."""
    SW = _sw()
    from shapely.geometry import Polygon, box
    whole = Polygon([(-1, -1), (1, -1), (1, 0), (-1, 0)], [[(-0.2, -0.5), (0.2, -0.5), (0.2, -0.5 + 2 * K),
                                                            (-0.2, -0.5 + 2 * K)]])   # a lagoon 2 km across
    tiles = [whole.intersection(box(x, -1, x + 0.25, 0)) for x in (-1.0, -0.75, -0.5, -0.25, 0.0, 0.25, 0.5, 0.75)]
    for la, lo in ((-0.3 * K, 0.0), (-0.5 + 0.3 * K, 0.0), (-0.5 + 1.0 * K, 0.0), (-0.5 - 0.3 * K, 0.1), (0.2 * K, 0.0)):
        for kw in ({}, {"max_move_km": 10.0, "max_inland_km": 10.0}):
            assert SW.seaward(SW.Land([whole]), la, lo, **kw) == SW.seaward(SW.Land(tiles), la, lo, **kw)
    assert SW.seaward(SW.Land(tiles), -0.5 + 1.0 * K, 0.0)[3] == "clear", "the lagoon's middle stays in the lagoon"


def _shapefile(tmp_path, polys):
    import shapefile
    path = str(tmp_path / "land.shp")
    with shapefile.Writer(path, shapeType=shapefile.POLYGON) as w:
        w.field("n", "N")
        for k, p in enumerate(polys):
            rings = [list(p.exterior.coords)[::-1]] + [list(r.coords) for r in p.interiors]   # shapefile: outer clockwise
            w.poly(rings)
            w.record(k)
    return path


def test_seaward_many_matches_seaward_one_at_a_time(tmp_path):
    """Worker processes, chunks of neighbours, results in the points' order (G83-3)."""
    SW = _sw()
    pytest.importorskip("shapefile")
    from shapely.geometry import box
    path = _shapefile(tmp_path, [box(-1.0, -1.0, 1.0, 0.0), box(20.0, 9.0, 21.0, 10.0), box(-60.0, 30.0, -59.0, 31.0)])
    pts = [(-0.3 * K, 0.0), (10.0 + 0.5 * K, 20.5), (0.5 * K, 0.5), (30.5, -59.5), (10.0 - 0.2 * K, 20.2),
           (-1.0 - 0.4 * K, 0.3), (5.0, 5.0), (31.0 + 0.1 * K, -59.2)]
    reach = SW.MAX_MOVE_KM + 2 * SW.CLEAR_KM + 1.0
    land = SW.load_land(pts, reach_km=reach, shp_path=path)
    one = [SW.seaward(land, la, lo) for la, lo in pts]
    seen = []
    many = SW.seaward_many(pts, reach_km=reach, workers=2, per_worker=2, shp_path=path,
                           progress=lambda d, a: seen.append((d, a)))
    assert many == one and seen[-1] == (len(pts), len(pts))
    assert {r[3] for r in many} == {"moved", "clear", "land"}
    with pytest.raises(BaseException):
        SW.seaward_many(pts, reach_km=reach, workers=2, shp_path=str(tmp_path / "missing.shp"))


def test_seaward_across_the_date_line():
    SW = _sw()
    from shapely.geometry import box
    land = SW.Land([box(179.5, -1.0, 180.0, 0.0), box(-180.0, -1.0, -179.5, 0.0)])
    la, lo, _, status = SW.seaward(land, -0.5 * K, 179.999)
    assert status == "moved" and 1.5 <= la / K <= 1.6 and lo == 179.999
    la, lo, _, status = SW.seaward(land, -0.5 * K, -179.999)
    assert status == "moved" and 1.5 <= la / K <= 1.6 and lo == -179.999
    far = SW.Land([box(-180.0, -1.0, -179.5, 1.0)])                    # land only across the line (G82)
    la, lo, _, status = SW.seaward(far, 0.0, 179.999)
    assert status == "moved" and la == 0.0 and 179.98 <= lo <= 179.99, "found across the date line, moved west"


def test_seaward_around_an_island():
    SW = _sw()
    from shapely.geometry import Point
    island = Point(0.0, 0.0).buffer(2.0 * K)       # 2 km round (in latitude degrees)
    land = SW.Land([island])
    la, lo, _, status = SW.seaward(land, 0.0, 1.5 * K)
    assert status == "moved" and lo > 0 and abs(la) < 1e-4


def test_place_drops_land_and_crowded_points_and_keeps_the_walked_ids():
    SW = _sw()
    import build_coast_points as C
    from shapely.geometry import box
    land = SW.Land([box(-1.0, -1.0, 1.0, 0.0), box(5.0, 5.0, 7.0, 7.0)])
    samples = [(-0.5 * K, 0.0),                    # on land: moves north
               (-0.5 * K, 0.4),                    # 44 km east as walked; moved, still 44 km: kept
               (6.0, 6.0),                         # the middle of a big island: no sea within 10 km
               (10.0, 10.0),                       # open sea, 30 km from a station (> 25 as walked): clear, kept
               (10.0, 10.45)]                      # 20 km from that station as walked: never tried
    out, n = C.place(samples, land, taken=[(10.0, 10.27)], apart=35.0)
    assert [p[0] for p in out] == [C.point_id(-0.5 * K, 0.0), C.point_id(-0.5 * K, 0.4), C.point_id(10.0, 10.0)]
    assert n == {"tried": 4, "clear": 1, "moved": 2, "land": 1, "polar": 0, "crowded": 0}
    assert out[0][1] > 0 and out[0][0] == C.point_id(-0.5 * K, 0.0), "the id stays the walked spot's"


def test_place_tries_the_next_sample_when_one_is_dropped():
    SW = _sw()
    import build_coast_points as C
    from shapely.geometry import box
    land = SW.Land([box(0.0, -2.0, 0.5, 2.0)])     # 55 km of land, its middle far from water
    samples = [(0.0, 0.25), (0.0, 0.55)]           # the first is dropped (land); the second, 33 km on, is tried
    out, n = C.place(samples, land, taken=[])
    assert n["land"] == 1 and [p[0] for p in out] == [C.point_id(0.0, 0.55)]


def test_place_checks_the_moved_position_against_kept_points_and_stations():
    """Walked far enough away, moved too close: dropped (mutant check, section 116)."""
    SW = _sw()
    import build_coast_points as C
    from shapely.geometry import box
    land = SW.Land([box(0.3, -1.0, 1.0, 1.0)])     # land east of 0.3 E (33 km from 0, 0)
    inland = (0.0, 0.3 + 8.0 * K)                  # 41 km east of (0, 0) as walked; moves 9.5 km west: 32 km
    out, n = C.place([(0.0, 0.0), inland], land, taken=[])
    assert [p[0] for p in out] == [C.point_id(0.0, 0.0)] and n["crowded"] == 1, "within 35 km of a kept point"
    out, n = C.place([inland], land, taken=[(0.0, 0.0)], near=40.0, near_after=35.0)
    assert out == [] and n["crowded"] == 1 and n["moved"] == 1, "within near_after of a station once moved"
    out, n = C.place([inland], land, taken=[(0.0, 0.0)], near=40.0, near_after=30.0)
    assert len(out) == 1


def test_place_with_answers_worked_out_beforehand_is_the_same():
    """main() works out seaward() for the candidates in worker processes first (section 116): the same walk."""
    SW = _sw()
    import build_coast_points as C
    from shapely.geometry import box
    land = SW.Land([box(-1.0, -1.0, 1.0, 0.0), box(5.0, 5.0, 7.0, 7.0)])
    samples = [(-0.5 * K, 0.0), (-0.5 * K, 0.1), (-0.5 * K, 0.4), (6.0, 6.0), (10.0, 10.0), (10.0, 10.45), (70.0, 0.0)]
    taken = [(10.0, 10.27)]
    cand = C.candidates(samples, taken)
    assert (70.0, 0.0) not in cand and (10.0, 10.45) not in cand and (-0.5 * K, 0.1) in cand
    found = {(la, lo): SW.seaward(land, la, lo, max_move_km=C.COAST_MOVE_KM, max_inland_km=C.COAST_MOVE_KM)
             for la, lo in cand}
    assert C.place(samples, None, taken, found=found) == C.place(samples, land, taken)


def test_place_drops_a_point_moved_past_the_latitude_limit():
    SW = _sw()
    import build_coast_points as C
    from shapely.geometry import box
    land = SW.Land([box(-1.0, 60.0, 1.0, 65.99)])
    out, n = C.place([(65.98, 0.0)], land, taken=[])
    assert out == [] and n["polar"] == 1 and n["moved"] == 1


def test_the_committed_coast_points_are_50_km_apart_and_named_from_their_spot():
    import build_coast_points as C
    import build_global as BG
    doc = json.load(open(C.OUT, encoding="utf-8"))
    rows = [dict(zip(doc["fields"], r)) for r in doc["points"]]
    assert 5000 < len(rows) < 9000
    assert "OpenStreetMap" in doc["source"] and C.SPACING_KM == 50.0
    g = BG.Grid([])
    import math
    for r in rows:
        assert not g.near(r["lat"], r["lon"], C.KEEP_APART_KM - 0.01), r
        g.cells.setdefault((math.floor(r["lat"]), math.floor(r["lon"])), []).append((r["lat"], r["lon"]))
