"""The read-back's source sampling (tools/bathy/bathy_readback.py, plan section 111): a source the builder enlarges
(its cell over 1.25 tile pixels) is read bilinearly, as the builder's warp does (G82: nearest reads of EMODnet's 115 m
grid gave |median| 0.08-0.16 m with no bias at all)."""
import os
import sys

import numpy as np
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "tools", "bathy"))
rasterio = pytest.importorskip("rasterio")
import bathy_readback as R  # noqa: E402


def _plane(tmp_path, nd=9999.0, hole=None):
    from rasterio.transform import from_origin
    cs = 0.01
    rows, cols = np.mgrid[0:20, 0:20]
    a = (-10.0 - 2.0 * cols - 3.0 * rows).astype(np.float32)        # a plane: bilinear reads it exactly
    if hole:
        a[hole] = nd
    p = str(tmp_path / "plane.tif")
    with rasterio.open(p, "w", driver="GTiff", width=20, height=20, count=1, dtype="float32", crs="EPSG:4326",
                       transform=from_origin(-9.0, 45.0, cs, cs), nodata=nd) as d:
        d.write(a, 1)
    return [(p, (-9.0, 44.8, -8.8, 45.0))]


def test_a_coarse_source_is_read_bilinearly_and_a_hole_beside_the_point_gives_none(tmp_path):
    files = _plane(tmp_path)
    # a quarter of the way from the centre of column 4 / row 6 towards column 5 / row 7
    lon, lat = -9.0 + (4.5 + 0.25) * 0.01, 45.0 - (6.5 + 0.25) * 0.01
    want = -10.0 - 2.0 * 4.25 - 3.0 * 6.25
    assert R.read_at(files, [(lon, lat)], 9999.0, bilinear=True)[0] == pytest.approx(want, abs=1e-4)
    assert R.read_at(files, [(lon, lat)], 9999.0)[0] == pytest.approx(-10.0 - 2.0 * 4 - 3.0 * 6)   # the nearest
    holed = _plane(tmp_path, hole=(7, 5))
    assert np.isnan(R.read_at(holed, [(lon, lat)], 9999.0, bilinear=True)[0])


def test_the_bilinear_read_matches_the_builder_s_warp_on_a_curved_field(tmp_path):
    """G82 R6: the claim is "as the builder's warp does": a curved 0.01-degree field warped onto a block grid by
    build_bathy._warp (bilinear) and read at the block's pixel centres by read_at agree to the millimetre."""
    from rasterio.enums import Resampling
    from rasterio.transform import from_origin
    import bathy_tiles as T
    import build_bathy as B
    rows, cols = np.mgrid[0:40, 0:40]
    a = (-20.0 + 0.03 * (cols - 17.0) ** 2 - 0.02 * (rows - 22.0) ** 2 + 0.5 * np.sin(cols / 3.0)).astype(np.float32)
    p = str(tmp_path / "curved.tif")
    with rasterio.open(p, "w", driver="GTiff", width=40, height=40, count=1, dtype="float32", crs="EPSG:4326",
                       transform=from_origin(-9.0, 45.0, 0.01, 0.01), nodata=9999.0) as d:
        d.write(a, 1)
    x0, y0 = T.lonlat_to_xy(-8.9, 44.7)
    x1, y1 = T.lonlat_to_xy(-8.7, 44.9)
    size = 64
    w = B._warp(p, (x0, y0, x1, y1), size, Resampling.bilinear, key="test")
    pts, want = [], []
    for r in range(4, size - 4, 7):
        for c in range(4, size - 4, 7):
            pts.append(T.xy_to_lonlat(x0 + (c + 0.5) * (x1 - x0) / size, y1 - (r + 0.5) * (y1 - y0) / size))
            want.append(float(w[r, c]))
    got = R.read_at([(p, (-9.0, 44.6, -8.6, 45.0))], pts, 9999.0, bilinear=True)
    assert np.isfinite(got).all() and np.abs(got - np.array(want)).max() < 0.005
