"""Where is the 2011 lidar seabed believable? The step at the strip's seaward edge, per
0.1 degree of coast: the depths the site shows now 150 m and 450 m beyond the edge (surveyed separately), carried back
to the edge on their own slope, minus the grid's edge depth. A real seabed gives about 0-2 m; a false one 5-8 m.

    python tools/bathy/pt_lidar_edge.py <folder of the prepared Centro.tif, Sul.tif, Algarve.tif>   (reads the site's public
                                                                       zoom-11 tiles; plan section 122)
"""
import os
import sys
import urllib.error
import urllib.request

import numpy as np
import rasterio

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bathy_tiles as T                     # noqa: E402

FILES, CELL, NODATA, MSL_ABOVE_ZERO = ("Centro", "Sul", "Algarve"), 1 / 7680, -9999.0, 2.0
URL = "https://models.allshoresurf.com/static/bathy/eu-atlantic-s/v1/t/11/%d/%d.png"
_tiles = {}


def shown_now(lon, lat):
    """The published layer's depth below mean sea level (NaN: none)."""
    x, y = T.lonlat_to_xy(lon, lat)
    p = T.WORLD / 2 ** 11 / 256
    px, py = int((x + T.WORLD / 2) / p), int((T.WORLD / 2 - y) / p)
    k = (px // 256, py // 256)
    if k not in _tiles:
        try:
            req = urllib.request.Request(URL % k, headers={"User-Agent": "allshoresurf-bathy-build/1.0"})
            with urllib.request.urlopen(req, timeout=30) as r:
                _tiles[k] = T.unpack_tile(r.read())[0]
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
            _tiles[k] = None
    c = 0 if _tiles[k] is None else _tiles[k][1 + py % 256, 1 + px % 256]
    return float(T.DECODE[c]) if c else np.nan


def main(tifs):
    for n in FILES:
        with rasterio.open(os.path.join(tifs, n + ".tif")) as d:
            g, w, t = d.read(1), d.bounds.left, d.bounds.top
        south = n == "Algarve"                           # the sea lies south of the Algarve, west of the rest
        a = g[::-1].T if south else g                    # every 4th line, from its seaward end
        rows = []
        for i in range(0, a.shape[0], 4):
            j = np.flatnonzero(a[i] != NODATA)
            if not j.size or a[i, j[0]] >= 0:
                continue
            r, c = (g.shape[0] - 1 - j[0], i) if south else (i, j[0])
            lon, lat, edge = w + (c + .5) * CELL, t - (r + .5) * CELL, MSL_ABOVE_ZERO - a[i, j[0]]
            near, far = (shown_now(lon, lat - m / 111200) if south else
                         shown_now(lon - m / 111200 / np.cos(np.radians(lat)), lat) for m in (150, 450))
            rows.append((lon if south else lat, edge, near - (far - near) / 2 - edge))
        q = np.array(rows)
        q = q[np.isfinite(q[:, 2])]
        print(n)
        for b in np.unique(np.floor(q[:, 0] * 10)):
            m = np.floor(q[:, 0] * 10) == b
            if m.sum() > 8:
                print("  %5.1f  edge %4.1f m deep, step %4.1f m, over 3 m on %3.0f %% of lines" % (
                    b / 10, np.median(q[m, 1]), np.median(q[m, 2]), 100 * np.mean(q[m, 2] > 3)))


if __name__ == "__main__":
    main(sys.argv[1]) if len(sys.argv) == 2 else sys.exit(__doc__)
