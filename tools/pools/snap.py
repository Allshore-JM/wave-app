"""A satellite picture around a point, with a labelled grid, for placing a wave pool venue by eye (plan section 119).

Used when a venue is added to wave_pools.json (by hand or by the two-monthly refresh): the position goes on the pool
itself (or the hall of an indoor wave, or the site of one being built), coord_src "hand". Needs requests and Pillow
(tools only, not in requirements.txt).

    python snap.py LAT LON ZOOM OUT.png [N]     # N x N Esri World Imagery tiles centred on the point (default 3)
    python snap.py --px OUT.png.json X Y       # the lat, lon of pixel (X, Y) of a picture made before

The picture has a red cross at LAT, LON and a yellow grid every 128 px labelled A0, A1 ... (columns letters, rows
numbers) at the cell corners, so a pixel can be read off: column letter = x // 128, row = y // 128. The picture's
geometry is saved beside it (OUT.png.json) for --px.
"""
import json
import math
import sys

from io import BytesIO

import requests
from PIL import Image, ImageDraw

URL = "https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}"
S = requests.Session()
S.headers["User-Agent"] = "pool-placement/1.0"


def world_px(lat, lon, z):
    n = 256 * 2 ** z
    x = (lon + 180.0) / 360.0 * n
    s = math.sin(math.radians(lat))
    y = (0.5 - math.log((1 + s) / (1 - s)) / (4 * math.pi)) * n
    return x, y


def latlon(x, y, z):
    n = 256 * 2 ** z
    lon = x / n * 360.0 - 180.0
    lat = math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * y / n))))
    return lat, lon


def snap(lat, lon, z, out, n=3):
    cx, cy = world_px(lat, lon, z)
    tx0, ty0 = int(cx // 256) - n // 2, int(cy // 256) - n // 2
    img = Image.new("RGB", (256 * n, 256 * n))
    for i in range(n):
        for j in range(n):
            r = S.get(URL.format(z=z, y=ty0 + j, x=tx0 + i), timeout=30)
            r.raise_for_status()
            img.paste(Image.open(BytesIO(r.content)).convert("RGB"), (256 * i, 256 * j))
    d = ImageDraw.Draw(img)
    for k in range(0, 256 * n + 1, 128):
        d.line([(k, 0), (k, 256 * n)], fill=(255, 230, 0), width=1)
        d.line([(0, k), (256 * n, k)], fill=(255, 230, 0), width=1)
    for a in range(0, 256 * n, 128):
        for b in range(0, 256 * n, 128):
            d.text((a + 2, b + 1), "%s%d" % (chr(65 + a // 128), b // 128), fill=(255, 255, 0))
    px, py = cx - tx0 * 256, cy - ty0 * 256
    d.line([(px - 10, py), (px + 10, py)], fill=(255, 0, 0), width=2)
    d.line([(px, py - 10), (px, py + 10)], fill=(255, 0, 0), width=2)
    img.save(out)
    json.dump({"z": z, "x0": tx0 * 256, "y0": ty0 * 256, "size": 256 * n}, open(out + ".json", "w"))
    m = 156543.03392 * math.cos(math.radians(lat)) / 2 ** z
    print("%s: %d px square, %.2f m per px, cross at (%d, %d)" % (out, 256 * n, m, px, py))


def px(meta_path, x, y):
    m = json.load(open(meta_path))
    lat, lon = latlon(m["x0"] + float(x), m["y0"] + float(y), m["z"])
    print("%.5f %.5f" % (lat, lon))


if __name__ == "__main__":
    if sys.argv[1] == "--px":
        px(sys.argv[2], sys.argv[3], sys.argv[4])
    else:
        snap(float(sys.argv[1]), float(sys.argv[2]), int(sys.argv[3]), sys.argv[4], int(sys.argv[5]) if len(sys.argv) > 5 else 3)
