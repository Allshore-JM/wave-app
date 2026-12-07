"""Trial only (feat/bathy-portugal, 2026-12-07): EMODnet's four grids of Portugal's 2011 coastal lidar through the bathy
builder, on the laptop. Nothing here registers a region for the site, uploads or runs a workflow; findings in
TRIAL_PORTUGAL.md.

    python -I -X utf8 trial_portugal.py prep  <zips dir> <tif dir>      # the .emo text grids -> GeoTIFF heights
    python -X utf8 trial_portugal.py build <tif dir> <out dir>          # region "pt-lidar-trial", all the coast

The zips are 590_HR_Lidar_{Norte,Centro,Sul,Algarve}.emo.zip saved as <name>.zip. Depths are positive down from the
Portuguese chart zero (about Lowest Astronomical Tide), 2.0 m below mean sea level.
"""
import io
import os
import sys
import zipfile

import numpy as np

FILES = ("Norte", "Centro", "Sul", "Algarve")
CELL = 1 / 7680            # degrees: 1/128 arc-minute, 14.5 m north-south, about 11 m east-west
NODATA = -9999.0
MSL_ABOVE_ZERO = 2.0       # metres, the trial's constant (good to about 0.2 m)
REGION, SOURCE = "pt-lidar-trial", "emodnet-pt-lidar11"


def read_emo(path, name):
    """(height above the file's zero, west, north) of one zip's text grid: lon;lat;min;max;mean;..., depths down."""
    with zipfile.ZipFile(path) as z, z.open("590_HR_Lidar_%s.emo" % name) as f:
        a = np.array([[float(v) for i, v in enumerate(line.split(";", 5)) if i in (0, 1, 4)]
                      for line in io.TextIOWrapper(f, "latin-1")])
    x, y = np.floor(a[:, 0] / CELL).astype(int), np.floor(a[:, 1] / CELL).astype(int)
    g = np.full((y.max() - y.min() + 1, x.max() - x.min() + 1), NODATA, np.float32)
    g[y.max() - y, x - x.min()] = -a[:, 2]
    return g, x.min() * CELL, (y.max() + 1) * CELL


def prep(zips, tifs):
    import rasterio
    from rasterio.transform import from_origin
    os.makedirs(tifs, exist_ok=True)
    for n in FILES:
        g, w, t = read_emo(os.path.join(zips, n + ".zip"), n)
        with rasterio.open(os.path.join(tifs, n + ".tif"), "w", driver="GTiff", height=g.shape[0], width=g.shape[1],
                           count=1, dtype="float32", crs="EPSG:4326", transform=from_origin(w, t, CELL, CELL),
                           nodata=NODATA, tiled=True, compress="deflate", predictor=3) as d:
            d.write(g, 1)
        print(n, g.shape, int((g != NODATA).sum()), "cells")


def register(S):
    S.SOURCES[SOURCE] = dict(
        kind="tilezip", id=1, zmax=14, res_m=14, offset=-MSL_ABOVE_ZERO, clip=True, nodata=NODATA, crs="EPSG:4326",
        year="2011", name="Portugal coastal lidar", short="DGT / IH", licence="CC BY 4.0",
        datum="Portuguese chart zero (about Lowest Astronomical Tide) to mean sea level: 2.0 m",
        credit="Direcao-Geral do Territorio / Agencia Portuguesa do Ambiente lidar 2011, gridded by Instituto "
               "Hidrografico for EMODnet Bathymetry, CC BY 4.0")
    # the strip is only ~550 m wide: the default seed distance (1 km from the shoreline file) would find no open water
    S.REGIONS[REGION] = dict(box=(-9.6, 36.9, -7.35, 42.1), sources=[SOURCE], mhhw="grid:eu", zmin=8, prio=20, cut=True,
                             seed="sea", seed_m=300.0, reach=S.INTL_REACH)


def main(argv):
    if len(argv) == 3 and argv[0] == "prep":
        return prep(argv[1], argv[2])
    if len(argv) == 3 and argv[0] == "build":
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        import bathy_sources as S
        import build_bathy as B
        register(S)
        ix = B.build(REGION, argv[2], workers=6, local={SOURCE: [os.path.join(argv[1], n + ".tif") for n in FILES]})
        return B.check(os.path.join(argv[2], REGION, "v%d" % ix.get("v", 1)))
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(1 if main(sys.argv[1:]) else 0)
