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
                    expected=["50_-10"])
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
    probs = V.check("v6", o, log=lambda m: None, base_digests=digests, probes=[], expected=["50_-10"])
    assert any("not the base set" in p for p in probs)


def test_check_catches_a_wrong_probe_and_wrong_changed_list(world, tmp_path):
    _, digests = world
    o, _ = run(world, tmp_path)
    probs = V.check("v6", o, log=lambda m: None, base_digests=digests, probes=[(-8.28, 54.32, True)], expected=["50_-10", "55_-10"])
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
    assert ix["vector"]["split"]["cells"] == ["50_-10"]
    assert land_at(o, -8.2, 54.5) and land_at(o, -8.05, 54.42)


def test_specks_go_and_the_simplify_keeps_the_shape():
    t = np.linspace(0, 2 * np.pi, 2000, endpoint=False)
    ring = Polygon(np.column_stack([-8.2 + 0.01 * np.cos(t), 54.4 + 0.006 * np.sin(t)]))
    speck = Polygon(sq(-8.0, 54.0, -8.0 + 2e-5, 54.0 + 1e-5))          # ~1.3 x 1.1 m: under 2 zoom-15 px²
    g, n_land, _ = V.simplify_ll(shapely.MultiPolygon([ring, speck]))
    assert n_land == 1
    assert shapely.get_num_coordinates(g) < 400
    assert abs(g.area - ring.area) / ring.area < 0.01


def test_the_index_credits_openstreetmap_over_the_region(world, tmp_path):
    _, ix = run(world, tmp_path)
    (cr,) = ix["credits"]
    assert cr["text"] == "© OpenStreetMap" and cr["url"] == "https://www.openstreetmap.org/copyright"
    assert cr["boxes"] == [[-9.0, 54.0, -7.5, 55.0]] and cr["min_zoom"] == 7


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


def test_upload_refuses_an_unpinned_set(tmp_path):
    assert V.SETS["v6"]["pin"] is None or len(V.SETS["v6"]["pin"]) == 64
    if V.SETS["v6"]["pin"] is None:
        assert V.main(["--set", "v6", "--out", str(tmp_path), "--upload", "static/coast/v7"]) == 1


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
        self.objs[Key] = Body

    def get_object(self, Bucket, Key):
        import io
        return {"Body": io.BytesIO(self.objs[Key])}


def _extract_dir(tmp_path):
    d = tmp_path / "ex"
    d.mkdir(exist_ok=True)
    (d / "osm_land_ie.wkb.gz").write_bytes(b"gz")
    (d / "NOTICE.txt").write_text("ODbL")
    (d / "extract.json").write_text(json.dumps({"file": "osm_land_ie.wkb.gz"}))
    return str(d)


def test_mirror_uploads_the_three_files_and_never_overwrites(tmp_path):
    s3 = FakeS3()
    keys = P.mirror(_extract_dir(tmp_path), "static/coast-src/osm-land-1", s3=s3, bucket="b")
    assert keys == ["static/coast-src/osm-land-1/osm_land_ie.wkb.gz", "static/coast-src/osm-land-1/NOTICE.txt",
                    "static/coast-src/osm-land-1/extract.json"]
    with pytest.raises(RuntimeError, match="already exists"):
        P.mirror(_extract_dir(tmp_path), "static/coast-src/osm-land-1", s3=FakeS3(["static/coast-src/osm-land-1/NOTICE.txt"]), bucket="b")
    with pytest.raises(ValueError, match="mirror prefix"):
        P.mirror(_extract_dir(tmp_path), "static/coast/v6", s3=FakeS3(), bucket="b")
