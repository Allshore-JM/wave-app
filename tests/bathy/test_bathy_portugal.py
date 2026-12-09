"""Plan section 122: Portugal's 2011 coastal lidar. The prep leaves out the false seabed, the region ends at Quiaios, and
`upload --test-list` never touches the list the live site reads."""
import json
import os
import sys
import zipfile

import numpy as np
import pytest

pytest.importorskip("scipy")          # build_bathy -> bathy_water needs it at import

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "tools", "bathy"))
import bathy_prep as P          # noqa: E402
import bathy_sources as S       # noqa: E402
import build_bathy as B         # noqa: E402

ND = -9999.0


def coast(floor=None, rows=80):
    """A strip of 60 cells: dry land in the east, the bed falling 0.3 m a cell seaward, flat past `floor` metres; a gap
    and no data west of it."""
    z = np.minimum(3.0, 3.0 - 0.3 * np.arange(59, -1, -1.0))
    if floor:
        z = np.maximum(z, -floor)
    h = np.full((rows, 90), ND, np.float32)
    h[:, 30:] = z
    return h


def test_a_sloping_strip_is_kept_whole():
    h = coast()
    assert np.array_equal(P.pt_keep(h, np.float32(ND), 39.0), h != ND)


def test_the_flat_false_floor_goes_and_the_slope_stays():
    h = coast(floor=8.0)
    keep = P.pt_keep(h, np.float32(ND), 39.0)
    assert not keep[10:-10, 30:46].any()                  # the level part, 8 m deep to the strip's end
    assert keep[:, 58:].all() and keep[h >= 0].all()      # the slope and the land


def test_a_piece_not_joined_to_land_goes():
    h = coast()
    h[:, 45:48] = ND
    keep = P.pt_keep(h, np.float32(ND), 39.0)
    assert not keep[:, :45].any() and keep[:, 50:].all()


def test_the_text_grid_becomes_heights_north_up_with_the_drop_box_left_out(tmp_path):
    import rasterio
    h = coast()
    x0, y0 = round(-9.1 / P.PT_CELL), round(39.0 / P.PT_CELL)
    rows = ["%.8f;%.8f;0;0;%.2f;0;1;;;;x;;" % ((x0 + c + .5) * P.PT_CELL, (y0 - r + .5) * P.PT_CELL, -h[r, c])
            for r, c in zip(*np.nonzero(h != ND))]
    with zipfile.ZipFile(tmp_path / "a.zip", "w") as z:
        z.writestr("a.emo", "\r\n".join(rows) + "\r\n")
    drop = [-9.2, (y0 - 9) * P.PT_CELL, -8.0, 39.1]        # the ten northern rows
    pl = dict(kind="ptlidar", crs="EPSG:4326", nodata=ND, boxes=[[-9.6, 36.9, -7.35, 40.45]], drop=[drop])
    with rasterio.open(P.prep_ptlidar(str(tmp_path / "a.zip"), str(tmp_path), pl, "a", log=lambda *a: None)) as d:
        a, t = d.read(1), d.transform
    assert a.shape == (80, 60) and abs(t.c - (x0 + 30) * P.PT_CELL) < 1e-9 and abs(t.f - (y0 + 1) * P.PT_CELL) < 1e-9
    assert (a[:10] == ND).all() and np.allclose(a[10:], h[10:, 30:], atol=0.006)


def test_the_region_its_shift_and_its_list():
    r, s = S.REGIONS["pt-lidar"], S.SOURCES["pt-lidar11"]
    assert r["box"][3] == 40.26 and r["seed_m"] == 300.0 and r["prio"] > S.REGIONS["eu-atlantic-s"]["prio"]
    assert s["offset"] == -2.0 and s["zmax"] == 14
    pl = P.load_list(os.path.join(ROOT, "tools", "bathy", "prep_pt_lidar.json"))
    assert [f["name"] for f in pl["files"]] == ["Centro", "Sul", "Algarve"] and all(f["sha256"] for f in pl["files"])


class Store:
    def __init__(self, live):
        self.d = {B.REGIONS_KEY: json.dumps(live).encode()}

    def get_json(self, k):
        return json.loads(self.d[k]) if k in self.d else None

    def put(self, k, body, ct=None, cache=None):
        self.d[k] = body


@pytest.fixture
def built(tmp_path):
    (tmp_path / "t" / "8" / "1").mkdir(parents=True)
    (tmp_path / "t" / "8" / "1" / "2.png").write_bytes(b"x")
    (tmp_path / "LICENSE.txt").write_text("x")
    (tmp_path / "index.json").write_text(json.dumps(dict(region="pt-lidar", version=1, digest="d" * 64, zmin=8, zmax=14,
                                                         box=[-9.6, 36.9, -7.35, 40.26], built_utc="x")))
    return str(tmp_path)


def test_the_test_list_leaves_the_live_list_alone(built):
    live = {"format": "bathy-regions-v1", "regions": {"hawaii": {"v": 2}}}
    st = Store(live)
    st.d[B.TEST_REGIONS_KEY] = json.dumps({"regions": {"hawaii": {"v": 1}, "waiting": {"v": 1}}}).encode()
    before = st.d[B.REGIONS_KEY]
    assert B.upload(built, store=st, log_fn=lambda *a: None, test_list=True)
    assert st.d[B.REGIONS_KEY] == before
    got = st.get_json(B.TEST_REGIONS_KEY)
    assert set(got["regions"]) == {"hawaii", "waiting", "pt-lidar"} and got["regions"]["hawaii"] == {"v": 2}
    with pytest.raises(ValueError):
        B.upload(built, store=st, log_fn=lambda *a: None, test_list=True, replace=True)
    assert B.upload(built, store=st, log_fn=lambda *a: None)                     # going live: only the list is written
    assert set(st.get_json(B.REGIONS_KEY)["regions"]) == {"hawaii", "pt-lidar"}
    with pytest.raises(ValueError):
        B.upload(built, store=st, log_fn=lambda *a: None, test_list=True)        # live already
