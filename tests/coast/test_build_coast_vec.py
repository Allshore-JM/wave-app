"""Vector coast sets (tools/coast/build_coast_vec.py + coast_vec_prep.py, plan section 118): the region polygon, the
base set's bytes kept, the vector land inside the region and the base's outside, the refusals, determinism, the split,
the credit and --check. Synthetic sets only (no network). Needs shapely (skipped without it)."""
import gzip
import hashlib
import json
import os
import sys

import numpy as np
import pytest

pytest.importorskip("shapely")
import shapely  # noqa: E402
from shapely.geometry import Polygon, box as sbox  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "tools", "coast"))

import build_coast as BC        # noqa: E402
import build_coast_v2 as B2     # noqa: E402
import build_coast_vec as V     # noqa: E402
import coast_vec_prep as P      # noqa: E402


def sq(x0, y0, x1, y1):
    return [(x0, y0), (x1, y0), (x1, y1), (x0, y1)]


def write_base(d, cells, changed=(), name="v5"):
    """A published-like base set: cells = {name: [ring, ...]} (CCW, q 1e4), index kind land2 / set name."""
    os.makedirs(os.path.join(d, "f"), exist_ok=True)
    listing, digests = {}, {}
    for cell, rings in cells.items():
        pieces = [[BC.quantize_ring(np.asarray(r, float)[:, 0], np.asarray(r, float)[:, 1])] for r in rings]
        body = BC.encode_file(pieces, 5)
        open(os.path.join(d, "f", cell + ".bin"), "wb").write(body)
        listing[cell] = [len(body), sum(len(r[0]) for pc in pieces for r in pc)]
        digests[cell] = hashlib.sha256(body).hexdigest()
    t0 = BC.encode_file([[BC.quantize_ring(np.array([10.0, 11, 11, 10]), np.array([10.0, 10, 11, 11]))]], 30)
    open(os.path.join(d, "world-i.bin"), "wb").write(t0)
    open(os.path.join(d, "LICENSE.txt"), "w").write("GSHHG notice\n")
    index = {"format": "coast-v1", "kind": "land2", "set": name, "q": 100000, "changed": sorted(changed),
             "tier0": {"file": "world-i.bin", "res": "i", "cell": 30, "max_zoom": 6, "sha256": hashlib.sha256(t0).hexdigest()},
             "tier1": {"dir": "f", "res": "f", "cell": 5, "min_zoom": 7, "cells": listing, "sha256": BC.cells_digest(digests)}}
    json.dump(index, open(os.path.join(d, "index.json"), "w"))
    return index, digests


ISLAND_GS = sq(-8.30, 54.30, -8.10, 54.50)        # "GSHHG" land inside the region, too big
ISLAND_FAR = sq(-6.00, 52.00, -5.80, 52.20)       # base land outside the region (another country)
REGION = Polygon(sq(-9.0, 54.0, -7.5, 55.0))
OSM = Polygon(sq(-8.25, 54.35, -8.15, 54.45))     # the true land, smaller


@pytest.fixture
def world(tmp_path, monkeypatch):
    base = str(tmp_path / "base")
    index, digests = write_base(base, {"50_-10": [ISLAND_GS, ISLAND_FAR], "50_-5": [sq(-4.5, 50.5, -4.0, 51.0)],
                                       "20_-160": [sq(-158.3, 21.3, -157.7, 21.7)]}, changed=["20_-160"])
    monkeypatch.setitem(B2.SETS["v5"], "pin", index["tier1"]["sha256"])
    monkeypatch.setitem(V.BASE_TIER0_SHA256, "v5", index["tier0"]["sha256"])
    monkeypatch.setitem(V.SETS["v6"], "pin", None)            # the real pin is the runner's build, not these synthetic ones
    monkeypatch.setattr(BC, "PROBES", [])
    return base, digests


def run(world, tmp_path, out="out", region=REGION, land=OSM):
    base, _ = world
    o = str(tmp_path / out)
    ix = V.build("v6", base, None, o, regions_override={"ie": (region, land)}, log=lambda m: None)
    return o, ix


def land_at(o, lon, lat):
    ix = json.load(open(os.path.join(o, "index.json")))
    cell = "%d_%d" % (np.floor(lat / 5) * 5, np.floor(lon / 5) * 5)
    if cell not in ix["tier1"]["cells"]:
        return False
    d = BC.decode_file(open(os.path.join(o, "f", cell + ".bin"), "rb").read())
    return BC.point_in_pieces(lon, lat, d["pieces"], q=d["q"])


def test_vector_land_inside_the_region_base_land_outside(world, tmp_path):
    o, ix = run(world, tmp_path)
    assert land_at(o, -8.20, 54.40)                 # OSM land
    assert not land_at(o, -8.28, 54.32)              # GSHHG's land that OSM calls water: now water
    assert land_at(o, -5.90, 52.10)                  # the base's land outside the region: kept
    assert ix["base"]["changed_sha"].keys() == {"50_-10"}
    assert ix["changed"] == ["20_-160", "50_-10"]    # the base's own + the new
    d = BC.decode_file(open(os.path.join(o, "f", "50_-10.bin"), "rb").read())
    assert d["q"] == V.Q2


def test_unchanged_cells_and_tier0_are_the_base_bytes(world, tmp_path):
    base, digests = world
    o, ix = run(world, tmp_path)
    for cell in ("50_-5", "20_-160"):
        assert open(os.path.join(o, "f", cell + ".bin"), "rb").read() == open(os.path.join(base, "f", cell + ".bin"), "rb").read()
    assert open(os.path.join(o, "world-i.bin"), "rb").read() == open(os.path.join(base, "world-i.bin"), "rb").read()
    probs = V.check("v6", o, log=lambda m: None, base_digests=digests, probes=[(-8.2, 54.4, True), (-8.28, 54.32, False)],
                    expected=["50_-10"], regions={"ie": REGION}, base_dir=base, area_tol=1.0)
    assert probs == []


def test_check_catches_a_changed_unchanged_cell(world, tmp_path):
    base, digests = world
    o, ix = run(world, tmp_path)
    p = os.path.join(o, "f", "50_-5.bin")
    d = BC.decode_file(open(p, "rb").read())
    body = BC.encode_file([[BC.quantize_ring(np.array([-4.5, -4.1, -4.1, -4.5]), np.array([50.5, 50.5, 51.0, 51.0]))]], 5)
    open(p, "wb").write(body)
    ix["tier1"]["cells"]["50_-5"][0] = len(body)
    json.dump(ix, open(os.path.join(o, "index.json"), "w"))
    probs = V.check("v6", o, log=lambda m: None, base_digests=digests, probes=[], expected=["50_-10"], regions={"ie": REGION})
    assert any("not the base set" in p for p in probs)


def test_check_catches_a_wrong_probe_and_wrong_changed_list(world, tmp_path):
    _, digests = world
    o, _ = run(world, tmp_path)
    probs = V.check("v6", o, log=lambda m: None, base_digests=digests, probes=[(-8.28, 54.32, True)], expected=["50_-10", "55_-10"],
                    regions={"ie": REGION})
    assert any("probe" in p for p in probs) and any("changed cells" in p for p in probs)


def test_a_region_meeting_a_cell_the_base_changed_is_refused(world, tmp_path):
    hawaii = Polygon(sq(-158.5, 21.0, -157.5, 22.0))
    with pytest.raises(ValueError, match="the base set itself changed"):
        run(world, tmp_path, region=hawaii, land=Polygon(sq(-158.2, 21.4, -157.9, 21.6)))


def test_a_base_whose_files_are_not_the_pin_is_refused(world, tmp_path, monkeypatch):
    monkeypatch.setitem(B2.SETS["v5"], "pin", "0" * 64)
    with pytest.raises(ValueError, match="tier-1 files hash"):
        run(world, tmp_path)


def test_build_is_deterministic(world, tmp_path):
    _, a = run(world, tmp_path, "a")
    _, b = run(world, tmp_path, "b")
    assert a["tier1"]["sha256"] == b["tier1"]["sha256"]


def test_big_pieces_are_split_and_recorded(world, tmp_path, monkeypatch):
    monkeypatch.setattr(V, "SPLIT_VERTS", 50)
    t = np.linspace(0, 2 * np.pi, 400, endpoint=False)
    blob = Polygon(np.column_stack([-8.2 + 0.3 * np.cos(t), 54.5 + 0.2 * np.sin(t)]))
    o, ix = run(world, tmp_path, land=blob)
    assert ix["vector"]["split_cells"] == ["50_-10"]
    assert land_at(o, -8.2, 54.5) and land_at(o, -8.05, 54.42)


def test_specks_go_and_the_simplify_keeps_the_shape():
    t = np.linspace(0, 2 * np.pi, 2000, endpoint=False)
    ring = Polygon(np.column_stack([-8.2 + 0.01 * np.cos(t), 54.4 + 0.006 * np.sin(t)]))
    speck = Polygon(sq(-8.0, 54.0, -8.0 + 2e-5, 54.0 + 1e-5))          # ~1.3 x 1.1 m: under 2 zoom-15 px²
    g, n_land, _ = V.simplify_ll(shapely.MultiPolygon([ring, speck]))
    assert n_land == 1
    assert shapely.get_num_coordinates(g) < 400
    assert abs(g.area - ring.area) / ring.area < 0.01


def test_the_index_credits_openstreetmap_over_the_regions_land_only(world, tmp_path):
    _, ix = run(world, tmp_path)
    (cr,) = ix["credits"]
    assert cr["text"] == "© OpenStreetMap" and cr["url"] == "https://www.openstreetmap.org/copyright" and cr["min_zoom"] == 7
    assert cr["boxes"] == [[-8.25, 54.25, -8.0, 54.5]]          # the 0.25-deg squares OSM's land meets, not the region box


def test_credit_boxes_merge_runs_and_refuse_a_square_with_other_land():
    land = Polygon(sq(-8.9, 54.1, -8.1, 54.4))
    assert V.credit_boxes(land, shapely.MultiPolygon()) == [[-9.0, 54.0, -8.0, 54.25], [-9.0, 54.25, -8.0, 54.5]]
    other = Polygon(sq(-8.05, 54.3, -7.9, 54.45))                    # other land in the square -8.25..-8, 54.25..54.5
    with pytest.raises(ValueError, match="other land"):
        V.credit_boxes(land, other)
    far = Polygon(sq(-7.6, 54.3, -7.4, 54.45))                       # other land in a square of its own: fine
    assert V.credit_boxes(land, far) == V.credit_boxes(land, shapely.MultiPolygon())


def test_credit_boxes_from_pieces_equal_the_union():
    """credit_of passes the cells' pieces (v7: one Great Britain polygon was too slow to cut per square); the answer is
    the union's."""
    land = Polygon(sq(-8.9, 54.1, -8.1, 54.4))
    pieces = [Polygon(sq(-8.9, 54.1, -8.5, 54.4)), Polygon(sq(-8.5, 54.1, -8.1, 54.4))]
    assert V.credit_boxes(pieces, []) == V.credit_boxes(land, shapely.MultiPolygon())
    with pytest.raises(ValueError, match="other land"):
        V.credit_boxes(pieces, [Polygon(sq(-8.05, 54.3, -7.9, 54.45))])
    edge = Polygon(sq(-8.0, 54.3, -7.9, 54.45))             # other land touching a hit square only along its edge
    assert V.credit_boxes(pieces, [edge]) == V.credit_boxes(land, shapely.MultiPolygon())


def test_check_catches_wrong_credits_and_a_changed_outside(world, tmp_path):
    base, digests = world
    o, ix = run(world, tmp_path)
    kw = dict(log=lambda m: None, base_digests=digests, probes=[], expected=["50_-10"], regions={"ie": REGION}, base_dir=base, area_tol=1.0)
    assert V.check("v6", o, **kw) == []
    ix["credits"][0]["boxes"] = [[-10.0, 51.0, -5.0, 56.0]]
    json.dump(ix, open(os.path.join(o, "index.json"), "w"))
    assert any("credits" in p for p in V.check("v6", o, **kw))
    # the land outside the region drifts (the far island grows): the base comparison catches it
    o2, ix2 = run(world, tmp_path, "b")
    body = BC.encode_file(B2.cell_pieces(shapely.union_all([OSM, Polygon(sq(-6.0, 52.0, -5.7, 52.2))])), 5, q=V.Q2)
    open(os.path.join(o2, "f", "50_-10.bin"), "wb").write(body)
    ix2["tier1"]["cells"]["50_-10"][0] = len(body)
    d = {n: hashlib.sha256(open(os.path.join(o2, "f", n + ".bin"), "rb").read()).hexdigest() for n in ix2["tier1"]["cells"]}
    ix2["tier1"]["sha256"] = BC.cells_digest(d)
    json.dump(ix2, open(os.path.join(o2, "index.json"), "w"))
    assert any("outside the regions differs" in p for p in V.check("v6", o2, **kw))


def test_base_land_across_the_region_line_is_cut_on_it(world, tmp_path):
    base, digests = world
    reg = Polygon(sq(-8.2, 54.0, -7.5, 55.0))        # its west line cuts GSHHG's island (-8.30..-8.10)
    o, ix = run(world, tmp_path, region=reg, land=Polygon(sq(-7.8, 54.35, -7.7, 54.45)))
    assert land_at(o, -8.25, 54.32)                  # the island west of the region line: the base's, kept
    assert not land_at(o, -8.18, 54.32)              # inside the region where OSM has none: water
    assert land_at(o, -7.75, 54.40)
    kw = dict(log=lambda m: None, base_digests=digests, probes=[], expected=["50_-10"], regions={"ie": reg}, base_dir=base,
              area_tol=1.0)
    assert V.check("v6", o, **kw) == []
    assert ix["credits"][0]["boxes"] == [[-8.0, 54.25, -7.5, 54.5]]
    # OSM land in a 0.25-deg square that also holds the base's land outside the region: the build refuses (no credit
    # over land the credit does not cover)
    with pytest.raises(ValueError, match="other land"):
        run(world, tmp_path, "c", region=reg, land=Polygon(sq(-8.15, 54.35, -8.12, 54.45)))


def test_the_real_check_path_uses_the_pins(world, tmp_path, monkeypatch):
    base, digests = world
    o, ix = run(world, tmp_path)
    monkeypatch.setitem(V.BASE_TIER0_SHA256, "v5", ix["base"]["tier0_sha"])
    kw = dict(log=lambda m: None, probes=[], expected=["50_-10"], regions={"ie": REGION}, base_dir=base, area_tol=1.0)
    assert V.check("v6", o, **kw) == []              # base_digests=None: the index's base hash must be v5's pin
    monkeypatch.setitem(B2.SETS["v5"], "pin", "1" * 64)
    assert any("not the base set" in p or "pin" in p for p in V.check("v6", o, **kw))


def test_the_split_cells_join_the_top_level_list(world, tmp_path, monkeypatch):
    monkeypatch.setattr(V, "SPLIT_VERTS", 50)
    t = np.linspace(0, 2 * np.pi, 400, endpoint=False)
    blob = Polygon(np.column_stack([-8.2 + 0.3 * np.cos(t), 54.5 + 0.2 * np.sin(t)]))
    _, ix = run(world, tmp_path, land=blob)
    assert ix["split"]["cells"] == ["50_-10"] and ix["vector"]["split_cells"] == ["50_-10"]


def test_a_provisional_manifest_is_never_built_for_a_release(monkeypatch, tmp_path):
    monkeypatch.setattr(V, "manifest", lambda s: {"provisional": "laptop", "regions": {}})
    assert V.provisional(["ie"]) == ["osm-land-1"]
    with pytest.raises(ValueError, match="provisional"):
        V.build("v6", str(tmp_path), str(tmp_path), str(tmp_path / "o"))


def test_region_files_refuse_holes_and_clockwise_rings(tmp_path):
    def write(doc):
        p = tmp_path / "r.json"
        p.write_text(json.dumps(doc))
        return str(p)
    ring = (np.asarray(sq(0, 0, 1, 1)) * P.Q).astype(int).tolist()
    ok = {"format": P.REGION_FORMAT, "name": "x", "q": P.Q, "ring": ring}
    assert P.ring_from_file(write(ok))[0] == "x"
    with pytest.raises(ValueError, match="no holes"):
        P.ring_from_file(write(dict(ok, holes=[ring])))
    with pytest.raises(ValueError, match="counter-clockwise"):
        P.ring_from_file(write(dict(ok, ring=ring[::-1])))


def test_the_committed_ireland_region():
    name, poly, sha = P.ring_from_file(os.path.join(ROOT, "tools", "coast", V.REGIONS["ie"]["file"]))
    assert name == "ie" and sha == V.REGIONS["ie"]["sha256"]
    assert not poly.interiors
    for lon, lat, _ in V.IE_PROBES:                       # every Irish probe inside the region
        assert poly.contains(shapely.Point(lon, lat))
    for lon, lat in [(-5.75, 55.35), (-4.86, 54.64), (-6.2, 55.65), (-4.5, 54.2)]:   # Kintyre, Galloway, Islay, Isle of Man
        assert not poly.contains(shapely.Point(lon, lat))
    for lon, lat in [(-10.55, 51.77), (-10.66, 52.08), (-7.23, 55.43), (-8.23, 55.27), (-6.20, 55.29)]:
        assert poly.contains(shapely.Point(lon, lat))     # Skellig Michael, Tearaght, Inishtrahull, Tory, Rathlin
    assert set(V.SETS["v6"]["expected_changed"]) <= set(B2.cells_overlapping(poly.bounds))


def test_the_extract_must_be_the_pinned_file(tmp_path, monkeypatch):
    m = V.manifest("osm-land-1")["regions"]["ie"]
    assert m["region_sha256"] == V.REGIONS["ie"]["sha256"]
    d = tmp_path / "osm-land-1"
    d.mkdir()
    (d / m["file"]).write_bytes(gzip.compress(shapely.to_wkb(OSM), mtime=0))
    with pytest.raises(ValueError, match="not the pinned file"):
        V.load_extract("ie", str(tmp_path))


def test_the_licence_names_the_odbl_and_the_changed_cells(world):
    base, _ = world
    text = V.licence_text(base, V.SETS["v6"])
    assert text.startswith("GSHHG notice")
    assert "Open Database License (ODbL) 1.0" in text and "50_-10, 50_-15, 55_-10" in text
    assert "copyright OpenStreetMap contributors" in text


def test_upload_refuses_unpinned_and_provisional_and_calls_upload_when_pinned(world, tmp_path, monkeypatch):
    base, digests = world
    o, ix = run(world, tmp_path)
    calls = []
    monkeypatch.setattr(BC, "upload", lambda out, prefix, replace=False, license_file=None, **k: calls.append((prefix, license_file)) or True)
    monkeypatch.setattr(V, "check", lambda *a, **k: [])
    monkeypatch.setattr(V, "provisional", lambda regions: [])
    monkeypatch.setitem(V.SETS["v6"], "pin", None)
    args = ["--set", "v6", "--base", base, "--out", o, "--upload", "static/coast/v6"]
    assert V.main(args) == 1 and calls == []                       # no pin
    monkeypatch.setitem(V.SETS["v6"], "pin", "2" * 64)
    assert V.main(args) == 1 and calls == []                       # not the pin
    assert V.main(args[:-1] + ["static/coast/v7"]) == 1            # another set's prefix
    monkeypatch.setitem(V.SETS["v6"], "pin", ix["tier1"]["sha256"])
    assert V.main(["--set", "v6", "--out", o, "--upload", "static/coast/v6"]) == 1 and calls == []   # no --base
    monkeypatch.setattr(V, "provisional", lambda regions: ["osm-land-1"])
    assert V.main(args) == 1 and calls == []                       # a provisional manifest
    monkeypatch.setattr(V, "provisional", lambda regions: [])
    assert V.main(args) == 0 and calls == [("static/coast/v6", os.path.join(o, "LICENSE.txt"))]


class FakeS3:
    def __init__(self, keys=()):
        self.objs = {k: b"x" for k in keys}

    def head_object(self, Bucket, Key):
        if Key not in self.objs:
            e = Exception("404")
            e.response = {"Error": {"Code": "404"}}
            raise e
        return {}

    def put_object(self, Bucket, Key, Body, **kw):
        assert kw.get("IfNoneMatch") == "*"
        self.objs[Key] = Body

    def get_object(self, Bucket, Key):
        import io
        return {"Body": io.BytesIO(self.objs[Key])}


def _extract_dir(tmp_path):
    d = tmp_path / "ex"
    d.mkdir(exist_ok=True)
    (d / "osm_land_ie.wkb.gz").write_bytes(b"gz")
    (d / "NOTICE.txt").write_text("ODbL")
    (d / "extract.json").write_text(json.dumps({"file": "osm_land_ie.wkb.gz", "region": "ie",
                                                "region_sha256": V.REGIONS["ie"]["sha256"]}))
    return str(d)


def test_mirror_uploads_the_three_files_and_never_overwrites(tmp_path):
    s3 = FakeS3()
    keys = P.mirror(_extract_dir(tmp_path), "static/coast-src/osm-land-1", s3=s3, bucket="b")
    assert keys == ["static/coast-src/osm-land-1/osm_land_ie.wkb.gz", "static/coast-src/osm-land-1/NOTICE.txt",
                    "static/coast-src/osm-land-1/extract.json"]
    with pytest.raises(RuntimeError, match="already exists"):
        P.mirror(_extract_dir(tmp_path), "static/coast-src/osm-land-1", s3=FakeS3(["static/coast-src/osm-land-1/NOTICE.txt"]), bucket="b")
    for bad in ("static/coast/v6", "static/coast-src/osm-land-1/../../coast/v6", "static/coast-src/osm-land-1/", "static/coast-src/x"):
        with pytest.raises(ValueError, match="mirror prefix"):
            P.mirror(_extract_dir(tmp_path), bad, s3=FakeS3(), bucket="b")
    with pytest.raises(ValueError, match="belongs under static/coast-src/osm-land-1"):      # the Irish extract, another source
        P.mirror(_extract_dir(tmp_path), "static/coast-src/osm-land-2", s3=FakeS3(), bucket="b")
    d = _extract_dir(tmp_path)
    json.dump({"file": "osm_land_ie.wkb.gz", "region": "gb", "region_sha256": V.REGIONS["gb"]["sha256"]},
              open(os.path.join(d, "extract.json"), "w"))
    with pytest.raises(ValueError, match="belongs under static/coast-src/osm-land-2"):      # the GB extract, under osm-land-1
        P.mirror(d, "static/coast-src/osm-land-1", s3=FakeS3(), bucket="b")
    json.dump({"file": "osm_land_ie.wkb.gz", "region": "gb", "region_sha256": "0" * 64}, open(os.path.join(d, "extract.json"), "w"))
    with pytest.raises(ValueError, match="not the pinned one"):                             # cut from a stale region file
        P.mirror(d, "static/coast-src/osm-land-2", s3=FakeS3(), bucket="b")
    json.dump({"file": "osm_land_ie.wkb.gz", "region": "gb", "region_sha256": V.REGIONS["gb"]["sha256"]},
              open(os.path.join(d, "extract.json"), "w"))
    assert P.mirror(d, "static/coast-src/osm-land-2", s3=FakeS3(), bucket="b")[0] == "static/coast-src/osm-land-2/osm_land_ie.wkb.gz"


def test_the_mercator_transforms_use_the_c_library_not_numpys_simd():
    """Dry runs #821 / #823 gave two pins for one input: numpy's tan / arcsinh / sinh / arctan loops depend on the
    runner's CPU. The transforms must equal Python's math exactly (bit for bit)."""
    import math
    lats = [51.123456789, 54.47, -33.9, 0.0, 85.06, -85.2, 12.5e-7]
    g = shapely.LineString([(-8.0 + i * 0.1, la) for i, la in enumerate(lats)])
    px = np.asarray(V.to_px(g).coords)
    for (x, y), la in zip(px, lats):
        lac = min(85.0511, max(-85.0511, la))
        assert y == (1.0 - math.asinh(math.tan(math.radians(lac))) / math.pi) / 2.0 * V.WPX
    back = np.asarray(V.to_ll(V.to_px(g)).coords)
    for (lo, la), (lo0, la0) in zip(back, g.coords):
        assert abs(lo - lo0) < 1e-9 and abs(la - min(85.0511, max(-85.0511, la0))) < 1e-9
    src = open(V.__file__, encoding="utf-8").read()
    body = src[src.index("def to_px"):src.index("def simplify_ll")]
    assert "np.tan" not in body and "np.arcsinh" not in body and "np.sinh" not in body and "np.arctan" not in body


def test_the_v6_pin_is_a_runner_hash():
    pin = V.SETS["v6"]["pin"]
    assert pin and len(pin) == 64 and int(pin, 16) >= 0
    assert pin != "ce89e1de67a00f47f1cf3cd4e6462496abc14e8ac5cf8789023956c6114bc954"   # the laptop's (Windows GEOS)


# ---------------------------------------------------------------- v7: a vector set on a vector base (Great Britain on v6)

GB_GS = sq(-6.40, 54.30, -6.00, 54.60)          # "GSHHG" Great Britain inside the gb region, too big
GB_REGION = Polygon(sq(-7.3, 54.0, -5.0, 55.0))  # next to REGION (-9.0..-7.5), not meeting it
GB_OSM = Polygon(sq(-6.35, 54.35, -6.05, 54.55))


@pytest.fixture
def world7(tmp_path, monkeypatch):
    """v5 (synthetic) -> v6 (REGION/OSM) -> the base of v7; v6's pin and tier 0 set to the synthetic build's."""
    base5 = str(tmp_path / "base5")
    index, _ = write_base(base5, {"50_-10": [ISLAND_GS, ISLAND_FAR, GB_GS], "50_-5": [sq(-4.5, 50.5, -4.0, 51.0)],
                                  "20_-160": [sq(-158.3, 21.3, -157.7, 21.7)]}, changed=["20_-160"])
    monkeypatch.setitem(B2.SETS["v5"], "pin", index["tier1"]["sha256"])
    monkeypatch.setitem(V.BASE_TIER0_SHA256, "v5", index["tier0"]["sha256"])
    monkeypatch.setattr(BC, "PROBES", [])
    base6 = str(tmp_path / "base6")
    ix6 = V.build("v6", base5, None, base6, regions_override={"ie": (REGION, OSM)}, log=lambda m: None)
    monkeypatch.setitem(V.SETS["v6"], "pin", ix6["tier1"]["sha256"])
    monkeypatch.setitem(V.BASE_TIER0_SHA256, "v6", ix6["tier0"]["sha256"])
    monkeypatch.setitem(V.BASE_FILES_SHA256, "v6", {})         # the synthetic v6, not the published one
    monkeypatch.setitem(V.SETS["v7"], "pin", None)
    d6 = {n: hashlib.sha256(open(os.path.join(base6, "f", n + ".bin"), "rb").read()).hexdigest() for n in ix6["tier1"]["cells"]}
    return base6, d6


def run7(world7, tmp_path, out="o7", region=GB_REGION, land=GB_OSM):
    base6, _ = world7
    o = str(tmp_path / out)
    ix = V.build("v7", base6, None, o, regions_override={"ie": REGION, "gb": (region, land)}, log=lambda m: None)
    return o, ix


def kw7(world7, **k):
    base6, d6 = world7
    return dict(dict(log=lambda m: None, base_digests=d6, probes=[], expected=["50_-10"], base_dir=base6, area_tol=1.0,
                     regions={"ie": REGION, "gb": GB_REGION}), **k)


def test_v7_rebuilds_a_v6_cell_and_keeps_its_irish_land_as_published(world7, tmp_path):
    base6, _ = world7
    o, ix = run7(world7, tmp_path)
    assert land_at(o, -6.20, 54.45) and not land_at(o, -6.38, 54.32)     # GB: OSM land; GSHHG's extra land now water
    assert land_at(o, -8.20, 54.40) and not land_at(o, -8.28, 54.32)     # Ireland: v6's OSM land, kept
    assert land_at(o, -5.90, 52.10)                                       # other land: kept
    ix6 = json.load(open(os.path.join(base6, "index.json")))
    g6, g7 = V.cell_geom(base6, ix6, "50_-10"), V.cell_geom(o, ix, "50_-10")
    assert shapely.symmetric_difference(g6.intersection(REGION), g7.intersection(REGION)).area == 0
    assert ix["base"]["set"] == "v6" and ix["base"]["changed_sha"].keys() == {"50_-10"}
    assert ix["changed"] == ["20_-160", "50_-10"] and ix["vector"]["cells"] == ["50_-10"]
    assert sorted(ix["vector"]["regions"]) == ["gb", "ie"] and ix["vector"]["regions"]["gb"]["set"] == "v7"
    assert ix["vector"]["regions"]["ie"] == ix6["vector"]["regions"]["ie"]
    assert ix["license"].count("inside the vector regions") == 1
    for cell in ("50_-5", "20_-160"):
        assert open(os.path.join(o, "f", cell + ".bin"), "rb").read() == open(os.path.join(base6, "f", cell + ".bin"), "rb").read()
    assert V.check("v7", o, **kw7(world7, probes=[(-6.2, 54.45, True), (-8.2, 54.4, True), (-6.38, 54.32, False)])) == []


def test_v7_credits_cover_ireland_and_great_britain(world7, tmp_path):
    _, ix = run7(world7, tmp_path)
    (cr,) = ix["credits"]
    assert cr["boxes"] == [[-8.25, 54.25, -8.0, 54.5], [-6.5, 54.25, -6.0, 54.5], [-6.5, 54.5, -6.0, 54.75]]


def test_v7_keeps_v6s_cells_it_does_not_meet_as_vector_cells(world7, tmp_path):
    reg = Polygon(sq(-4.9, 50.2, -3.5, 51.2))           # meets 50_-5 only: 50_-10 (the Irish cell of v6) stays as it was
    o, ix = run7(world7, tmp_path, region=reg, land=Polygon(sq(-4.4, 50.6, -4.1, 50.9)))
    assert ix["base"]["changed_sha"].keys() == {"50_-5"} and ix["vector"]["cells"] == ["50_-10", "50_-5"]
    assert [-8.25, 54.25, -8.0, 54.5] in ix["credits"][0]["boxes"]      # the Irish credit still there
    assert V.check("v7", o, **kw7(world7, expected=["50_-5"], regions={"ie": REGION, "gb": reg})) == []


def test_v7_still_refuses_the_bathymetry_cells(world7, tmp_path):
    with pytest.raises(ValueError, match="the base set itself changed"):
        run7(world7, tmp_path, region=Polygon(sq(-158.5, 21.0, -157.5, 22.0)), land=Polygon(sq(-158.2, 21.4, -157.9, 21.6)))


def test_v7_check_catches_irish_land_that_moved(world7, tmp_path):
    o, ix = run7(world7, tmp_path)
    g = V.cell_geom(o, ix, "50_-10")
    moved = shapely.union_all([g, Polygon(sq(-8.25, 54.30, -8.12, 54.45))])     # the Irish island grows
    body = BC.encode_file(B2.cell_pieces(moved), 5, q=V.Q2)
    open(os.path.join(o, "f", "50_-10.bin"), "wb").write(body)
    ix["tier1"]["cells"]["50_-10"][0] = len(body)
    d = {n: hashlib.sha256(open(os.path.join(o, "f", n + ".bin"), "rb").read()).hexdigest() for n in ix["tier1"]["cells"]}
    ix["tier1"]["sha256"] = BC.cells_digest(d)
    json.dump(ix, open(os.path.join(o, "index.json"), "w"))
    probs = V.check("v7", o, **kw7(world7))
    assert any("outside the regions differs" in p for p in probs)


def test_v7_check_catches_a_dropped_vector_cell(world7, tmp_path):
    reg = Polygon(sq(-4.9, 50.2, -3.5, 51.2))
    o, ix = run7(world7, tmp_path, region=reg, land=Polygon(sq(-4.4, 50.6, -4.1, 50.9)))
    ix["vector"]["cells"] = ["50_-5"]                    # the Irish cell of v6 no longer listed: its credit would go
    json.dump(ix, open(os.path.join(o, "index.json"), "w"))
    probs = V.check("v7", o, **kw7(world7, expected=["50_-5"], regions={"ie": REGION, "gb": reg}))
    assert any("vector.cells" in p for p in probs)


def test_v7_refuses_a_base_that_is_not_v6(world7, tmp_path):
    base6, _ = world7
    ix6 = json.load(open(os.path.join(base6, "index.json")))
    ix6["vector"]["regions"]["gb"] = dict(ix6["vector"]["regions"]["ie"])
    json.dump(ix6, open(os.path.join(base6, "index.json"), "w"))
    with pytest.raises(ValueError, match="vector regions"):
        run7(world7, tmp_path)


def test_the_chain_and_pins():
    assert V.chain_regions("v6") == ["ie"] and V.chain_regions("v7") == ["ie", "gb"]
    assert V.base_pin("v6") == V.SETS["v6"]["pin"] and V.base_pin("v5") == B2.SETS["v5"]["pin"]
    assert V.BASE_TIER0_SHA256["v6"] == V.BASE_TIER0_SHA256["v5"]          # v6 copied the tier 0 of v5
    assert V.REGIONS["gb"]["source"] == "osm-land-2" and V.SOURCES["osm-land-2"]["prefix"] == "static/coast-src/osm-land-2"


def test_region_files_with_several_rings(tmp_path):
    def write(doc):
        p = tmp_path / "r.json"
        p.write_text(json.dumps(doc))
        return str(p)
    a = (np.asarray(sq(0, 0, 1, 1)) * P.Q).astype(int).tolist()
    b = (np.asarray(sq(2, 0, 3, 1)) * P.Q).astype(int).tolist()
    c = (np.asarray(sq(0.5, 0.5, 1.5, 1.5)) * P.Q).astype(int).tolist()
    ok = {"format": P.REGION_FORMAT, "name": "x", "q": P.Q, "rings": [a, b]}
    _, g, _ = P.ring_from_file(write(ok))
    assert g.geom_type == "MultiPolygon" and len(g.geoms) == 2
    with pytest.raises(ValueError, match="meet or overlap"):
        P.ring_from_file(write(dict(ok, rings=[a, c])))
    with pytest.raises(ValueError, match="not a"):
        P.ring_from_file(write(dict(ok, ring=a)))                       # "ring" and "rings" both
    with pytest.raises(ValueError, match="counter-clockwise"):
        P.ring_from_file(write(dict(ok, rings=[a, b[::-1]])))


def test_the_committed_great_britain_region():
    name, poly, sha = P.ring_from_file(os.path.join(ROOT, "tools", "coast", V.REGIONS["gb"]["file"]))
    assert name == "gb" and sha == V.REGIONS["gb"]["sha256"]
    assert all(not p.interiors for p in poly.geoms)
    _, ie, _ = P.ring_from_file(os.path.join(ROOT, "tools", "coast", V.REGIONS["ie"]["file"]))
    assert not poly.intersects(ie)                                      # never meets the Irish region
    inside = [(-5.71, 50.07), (-6.32, 49.92), (-8.57, 57.81), (-13.687, 57.597), (-5.82, 59.12), (-6.16, 59.10),
              (-4.41, 59.08), (-4.51, 59.02), (-7.59, 58.29), (-6.64, 56.13), (-5.67, 51.72), (-1.62, 59.53),
              (-2.06, 60.13), (-0.86, 60.79), (-3.07, 58.98), (-6.2, 58.3), (-5.62, 55.45), (-5.10, 54.85),
              (1.32, 51.12), (-4.25, 53.30), (-1.30, 50.68), (-7.64, 56.78)]
    # Land's End, St Mary's (Isles of Scilly), St Kilda, Rockall, North Rona, Sula Sgeir, Sule Skerry, Sule Stack, the
    # Flannan Isles, Dubh Artach, the Smalls, Fair Isle, Foula, Unst, Orkney, Lewis, Kintyre, the Rhins of Galloway,
    # Dover, Anglesey, the Isle of Wight, Berneray (Barra Head)
    for lon, lat in inside:
        assert poly.contains(shapely.Point(lon, lat)), (lon, lat)
    outside = [(-4.50, 54.22), (-2.13, 49.21), (-2.58, 49.45), (-2.20, 49.71), (1.85, 50.95), (-5.93, 54.60),
               (-6.20, 55.29), (-7.0, 62.0)]
    # the Isle of Man, Jersey, Guernsey, Alderney, Calais, Belfast, Rathlin Island, the Faroe Islands
    for lon, lat in outside:
        assert not poly.contains(shapely.Point(lon, lat)), (lon, lat)
    for lon, lat, _ in V.IE_PROBES:
        assert not poly.contains(shapely.Point(lon, lat))


@pytest.mark.skipif(not V.SETS["v7"]["pin"], reason="v7 not pinned yet (runner dry runs after G86)")
def test_the_v7_pin_is_a_runner_hash():
    pin = V.SETS["v7"]["pin"]
    assert pin and len(pin) == 64 and int(pin, 16) >= 0
    assert pin not in ("c458d481dfc1de32e260aebd8c2c6ae1ddafd41767656d617c46f34e8a6aeac1",   # laptop builds (Windows GEOS)
                       "32c4673d47550599554b2f12a4af3dd9ccd4d12855ff377218d07b693dafa27d",
                       "3060d8a64bf920188119ab2ab7e551de10bb140ea7f38eb2b5ce0e59d5e967f7")   # the runner's before G86
    assert not V.manifest("osm-land-2").get("provisional")                              # built from the runner's mirror


def test_v7_snaps_its_pieces_valid_on_the_grid(world7, tmp_path):
    """G86 P2: a v6 piece that quantising made self-intersecting (a bow tie) is repaired once; v7's pieces as written
    are valid, so a later set re-reads them unchanged; --check refuses an invalid piece in a snapped set."""
    base6, d6 = world7
    t = np.linspace(0, 2 * np.pi, 3000, endpoint=False)                  # a fine wiggly shore: quantising can cross edges
    wig = Polygon(np.column_stack([-6.2 + 0.1 * np.cos(t) + 3e-6 * np.sin(97 * t), 54.45 + 0.07 * np.sin(t)]))
    o, ix = run7(world7, tmp_path, land=wig)
    assert ix["vector"]["snapped"] is True
    for n in ix["base"]["changed_sha"]:
        assert V.invalid_pieces(o, ix, n) == []
    fig8 = (np.rint(np.array([-6.2, -5.9, -5.9, -6.2]) * 1e4).astype(np.int64),     # two crossing edges, unequal lobes
            np.rint(np.array([54.6, 54.7, 54.6, 54.65]) * 1e4).astype(np.int64))
    body = BC.encode_file([[fig8]], 5)
    open(os.path.join(o, "f", "50_-10.bin"), "wb").write(body)
    assert V.invalid_pieces(o, ix, "50_-10")
    ix["tier1"]["cells"]["50_-10"][0] = len(body)
    json.dump(ix, open(os.path.join(o, "index.json"), "w"))
    assert any("invalid rebuilt pieces as written" in p for p in V.check("v7", o, **kw7(world7)))


def test_v7_check_counts_the_land_outside(world7, tmp_path):
    """A dropped islet outside the region (under the area tolerance) is caught by the polygon count."""
    base6, d6 = world7
    o, ix = run7(world7, tmp_path)
    g = V.cell_geom(o, ix, "50_-10")
    islet = Polygon(sq(-5.85, 52.25, -5.8499, 52.2501))                  # 1e-8 sq deg... too big: use a tiny one
    tiny = Polygon(sq(-5.85, 52.25, -5.84998, 52.25002))                 # 4e-10 sq deg, under OUTSIDE_TOL_SQDEG
    assert tiny.area < V.OUTSIDE_TOL_SQDEG < islet.area
    body = BC.encode_file(B2.cell_pieces(shapely.union_all([g, tiny])), 5, q=V.Q2)
    open(os.path.join(o, "f", "50_-10.bin"), "wb").write(body)
    ix["tier1"]["cells"]["50_-10"][0] = len(body)
    d = {n: hashlib.sha256(open(os.path.join(o, "f", n + ".bin"), "rb").read()).hexdigest() for n in ix["tier1"]["cells"]}
    ix["tier1"]["sha256"] = BC.cells_digest(d)
    json.dump(ix, open(os.path.join(o, "index.json"), "w"))
    probs = V.check("v7", o, **kw7(world7))
    assert any("land polygons outside the regions" in p for p in probs)
    assert not any("outside the regions differs" in p for p in probs)


def test_v7_check_wants_the_index_lists_exactly(world7, tmp_path):
    o, ix = run7(world7, tmp_path)
    assert V.check("v7", o, **kw7(world7)) == []
    for key, val, msg in (("vector", dict(ix["vector"], cells=["20_-160", "50_-10"]), "bathymetry cell"),
                          ("changed", ix["changed"] + ["50_-5"], "changed list"),
                          ("split", dict(ix["split"], cells=ix["split"]["cells"] + ["50_-5"]), "split.cells")):
        bad = dict(ix, **{key: val})
        json.dump(bad, open(os.path.join(o, "index.json"), "w"))
        assert any(msg in p for p in V.check("v7", o, **kw7(world7))), msg
    json.dump(ix, open(os.path.join(o, "index.json"), "w"))


def test_a_vector_base_whose_index_or_licence_is_not_the_published_one_is_refused(world7, tmp_path, monkeypatch):
    base6, _ = world7
    monkeypatch.setitem(V.BASE_FILES_SHA256, "v6", {"LICENSE.txt": "0" * 64})
    with pytest.raises(ValueError, match="LICENSE.txt is not the pinned one"):
        run7(world7, tmp_path)
    assert set(V.BASE_FILES_SHA256["v6"]) == {"LICENSE.txt"}
    monkeypatch.undo()
    assert set(V.BASE_FILES_SHA256["v6"]) == {"index.json", "LICENSE.txt"}      # the real pins: both files


def test_tile_cost_uses_no_numpy_transcendentals():
    src = open(V.__file__, encoding="utf-8").read()
    body = src[src.index("def tile_cost"):src.index("# ---------------------------------------------------------------- build")]
    assert "np.tan" not in body and "np.arcsinh" not in body


def test_v7_copies_the_v6_pieces_clear_of_great_britain_as_written(world7, tmp_path):
    base6, _ = world7
    o, ix = run7(world7, tmp_path)
    ix6 = json.load(open(os.path.join(base6, "index.json")))
    kept, rest = V.base_pieces_split(base6, ix6, "50_-10", GB_REGION)
    assert kept and rest                                   # the Irish island and the far island kept; GSHHG's GB replaced
    have = {V.piece_key(r) for r, _ in V._pieces_q(o, ix, "50_-10")}
    assert all(V.piece_key(k) in have for k in kept)
