"""Where a tide icon is drawn: open water next to the place it represents (plan section 116, owner 2026-11-28:
"tide stations should appear over water for locations they represent"; icons 1.5 km off the real shoreline).

Water is decided by OpenStreetMap's land polygons (osmdata.openstreetmap.de land-polygons-split-4326, ODbL,
(c) OpenStreetMap contributors): the ocean coastline only, so a lake or a river counts as land. The 0.9 GB download is
cached in tools/tides/.osm_land/ (gitignored) and never committed; only the moved positions are (tide_display.json,
coast_points.json), and they carry the ODbL credit.

seaward(lat, lon) for one point, in a local km frame about it (G82: the nearest spot BY WATER, so an icon stays in the
water its place is in; never across a barrier island into the sea beyond):
- a point already CLEAR_KM or more from land: not moved ("clear");
- a point on land: its nearest water, if that is within max_inland_km (else "land": an upriver gauge, a lagoon gauge
  whose lagoon OSM counts as land, an island's interior);
- from there, on a grid of cells (max_move_km / 100, at least 50 m), the cell nearest along a path through the water
  that is CLEAR_KM from land and at most max_move_km from the point ("moved"); where no water joined to the point is
  that clear (a harbour, a lagoon, a strait), the nearest with NARROW_SHARE of the best clearance within max_move_km
  (its middle); from land, clear water joined to it only beyond max_move_km: "land" (left, reported; G82-2: not 0.8
  of a ring clipped by the reach).

Tools-only: needs shapely and pyshp (never the site or its CI).
"""
import math
import os
import struct

import numpy as np
import shapely
from shapely.geometry import Point, box, shape as geo_shape
from shapely.ops import nearest_points

HERE = os.path.dirname(os.path.abspath(__file__))
OSM_DIR = os.path.join(HERE, ".osm_land")
OSM_ZIP = os.path.join(OSM_DIR, "land-polygons-split-4326.zip")
OSM_URL = "https://osmdata.openstreetmap.de/download/land-polygons-split-4326.zip"
OSM_SHP = os.path.join(OSM_DIR, "land-polygons-split-4326", "land_polygons.shp")
CREDIT = "OpenStreetMap land polygons (c) OpenStreetMap contributors, ODbL (osmdata.openstreetmap.de)"
KM_DEG = 111.195                          # km in one degree of latitude (mean Earth radius 6371 km)
CLEAR_KM = 1.5                            # owner 2026-11-28
MAX_MOVE_KM = 5.0
NARROW_SHARE = 0.8
MIN_CLEAR_KM = 0.05                       # less water than this: "land"
MAX_INLAND_KM = 0.5                       # a point farther inside land is left ("land"): G82, most gauges this
                                          # deep are on a creek, sound or lagoon OSM counts as land (Ocean City 0.59)
MIN_CELL_KM = 0.05                        # the path grid's cell: max_move_km / 100, at least this
MIN_MOVE_KM = 0.005                       # a move shorter than this is no move ("clear")
SIMPLIFY_DEG = 0.0001                     # ~11 m: far below the 1.5 km rule, keeps memory small


def _wrap(dlon):
    return (dlon + 180.0) % 360.0 - 180.0


class Frame:
    """An equirectangular km frame about (lat0, lon0): x east, y north."""

    def __init__(self, lat0, lon0):
        self.lat0, self.lon0 = float(lat0), float(lon0)
        self.kx = KM_DEG * max(math.cos(math.radians(self.lat0)), 0.02)

    def to_km(self, geom):
        def f(c):
            return np.column_stack([_wrap(c[:, 0] - self.lon0) * self.kx, (c[:, 1] - self.lat0) * KM_DEG])
        return shapely.transform(geom, f)

    def to_deg(self, x, y):
        return self.lat0 + y / KM_DEG, _wrap(self.lon0 + x / self.kx)


class Land:
    """Land polygons (lon/lat shapely geometries) with an STRtree."""

    def __init__(self, polys):
        self.polys = list(polys)
        self.tree = shapely.STRtree(self.polys)

    def near(self, frame, reach_km):
        """The land within reach_km of the frame's centre, in its km frame (None: open sea)."""
        dlat = reach_km / KM_DEG
        dlon = min(reach_km / frame.kx, 180.0)
        boxes = [box(frame.lon0 - dlon, frame.lat0 - dlat, frame.lon0 + dlon, frame.lat0 + dlat)]
        if frame.lon0 - dlon < -180.0:
            boxes.append(box(frame.lon0 - dlon + 360.0, frame.lat0 - dlat, 180.0, frame.lat0 + dlat))
        if frame.lon0 + dlon > 180.0:
            boxes.append(box(-180.0, frame.lat0 - dlat, frame.lon0 + dlon - 360.0, frame.lat0 + dlat))
        idx = set()
        for b in boxes:
            idx.update(int(i) for i in self.tree.query(b))
        if not idx:
            return None
        disk = Point(0.0, 0.0).buffer(reach_km, 64)
        parts = [frame.to_km(self.polys[i]).intersection(disk) for i in sorted(idx)]
        parts = [p for p in parts if not p.is_empty]
        if not parts:
            return None
        return shapely.union_all(parts)


def _relax(dist, mask, step_km):
    """Path lengths (km) through the cells of `mask` from the seeded (finite) cells: 8-neighbour steps, relaxed until
    nothing changes. A diagonal step between two land cells is not taken (no leak through a corner)."""
    diag = step_km * math.sqrt(2.0)
    moves = [(-1, 0, step_km), (1, 0, step_km), (0, -1, step_km), (0, 1, step_km),
             (-1, -1, diag), (-1, 1, diag), (1, -1, diag), (1, 1, diag)]
    h, w = mask.shape
    while True:
        before = dist.copy()
        for dy, dx, c in moves:
            src = dist[max(0, -dy):h - max(0, dy), max(0, -dx):w - max(0, dx)] + c
            ys = slice(max(0, dy), h - max(0, -dy))
            xs = slice(max(0, dx), w - max(0, -dx))
            if dy and dx:                              # not between two land cells
                side = mask[ys, max(0, -dx):w - max(0, dx)] | mask[max(0, -dy):h - max(0, dy), xs]
                src = np.where(side, src, np.inf)
            dist[ys, xs] = np.where(mask[ys, xs], np.minimum(dist[ys, xs], src), dist[ys, xs])
        if np.array_equal(before, dist):
            return dist


def seaward(land, lat, lon, clear_km=CLEAR_KM, max_move_km=MAX_MOVE_KM, max_inland_km=MAX_INLAND_KM):
    """(lat, lon, moved_km, status) with status "clear", "moved" or "land" (see the module text)."""
    frame = Frame(lat, lon)
    here = Point(0.0, 0.0)
    big = max_move_km + clear_km + 0.1
    near = land.near(frame, big + clear_km + 0.5)
    if near is None:
        return float(lat), float(lon), 0.0, "clear"
    d_here = near.distance(here)
    if d_here >= clear_km:
        return float(lat), float(lon), 0.0, "clear"
    shapely.prepare(near)
    step = max(MIN_CELL_KM, max_move_km / 100.0)
    n = int(math.ceil(big / step))
    ax = np.arange(-n, n + 1) * step
    X, Y = np.meshgrid(ax, ax)
    straight = np.hypot(X, Y)
    water = (straight <= big) & ~shapely.contains_xy(near, X, Y)
    if not water.any():
        return float(lat), float(lon), 0.0, "land"
    if d_here > 0.0:                                  # in the water: start from its own cell
        seed = np.where(water, straight, np.inf)
    else:                                              # on land: from the nearest water, if near enough
        wpoly = Point(0.0, 0.0).buffer(big, 128).difference(near)
        if wpoly.is_empty or wpoly.distance(here) > max_inland_km:
            return float(lat), float(lon), 0.0, "land"
        seed = np.where(water, straight, np.inf)
    i0 = np.unravel_index(int(np.argmin(seed)), seed.shape)
    dist = np.full(water.shape, np.inf)
    dist[i0] = 0.0
    dist = _relax(dist, water, step)
    joined = np.isfinite(dist)

    def clear_of(t):
        buf = near.buffer(t, 16)
        shapely.prepare(buf)
        return joined & ~shapely.contains_xy(buf, X, Y)

    target = clear_km + 0.02
    ok = clear_of(target)
    if ok.any() and d_here == 0.0 and not (ok & (straight <= max_move_km)).any():
        return float(lat), float(lon), 0.0, "land"     # from land, clear water only beyond the reach: left
    ok &= straight <= max_move_km
    if not ok.any():                                   # no clear water joined in reach: the narrow rule, its middle
        inreach = joined & (straight <= max_move_km)
        if not (inreach & clear_of(MIN_CLEAR_KM)).any():
            return float(lat), float(lon), 0.0, "land"
        best, hi = MIN_CLEAR_KM, target               # the best clearance joined to the point and in reach, to ~10 m
        while hi - best > 0.01:
            mid = (best + hi) / 2.0
            if (inreach & clear_of(mid)).any():
                best = mid
            else:
                hi = mid
        t = max(MIN_CLEAR_KM, NARROW_SHARE * best)
        if d_here >= t:
            return float(lat), float(lon), 0.0, "clear"
        ok = inreach & clear_of(t)
    score = np.where(ok, dist + 1e-6 * straight, np.inf)
    j = np.unravel_index(int(np.argmin(score)), score.shape)
    x, y = float(X[j]), float(Y[j])
    moved = math.hypot(x, y)
    if moved < MIN_MOVE_KM:
        return float(lat), float(lon), 0.0, "clear"
    la, lo = frame.to_deg(x, y)
    return round(la, 5), round(lo, 5), round(moved, 3), "moved"


def _bboxes(shp_path):
    """[(xmin, ymin, xmax, ymax)] of every record, read from the .shx offsets (44 bytes a record, not the shapes)."""
    shx = shp_path[:-4] + ".shx"
    with open(shx, "rb") as fh:
        fh.seek(100)
        idx = fh.read()
    n = len(idx) // 8
    offs = struct.unpack(">" + "ii" * n, idx)[0::2]
    out = []
    with open(shp_path, "rb") as fh:
        for o in offs:
            fh.seek(o * 2 + 8)
            st, x0, y0, x1, y1 = struct.unpack("<i4d", fh.read(36))
            out.append((x0, y0, x1, y1) if st else None)
    return out


def load_land(queries, reach_km=12.0, shp_path=OSM_SHP):
    """Land with only the polygons whose box comes within about reach_km of a query point [(lat, lon), ...]."""
    import shapefile                                   # pyshp
    if not os.path.exists(shp_path):
        raise SystemExit("extract land_polygons.shp from %s (%s) into %s" % (OSM_ZIP, OSM_URL, OSM_DIR))
    pad = 1 + int(reach_km // 100.0)
    cells = set()
    for la, lo in queries:
        cy, cx = math.floor(la), math.floor(lo)
        for dy in range(-pad, pad + 1):
            for dx in range(-pad - 1, pad + 2):        # a degree of longitude is short at high latitude
                cells.add((cy + dy, (cx + dx + 180) % 360 - 180))
    keep = []
    for i, bb in enumerate(_bboxes(shp_path)):
        if bb is None:
            continue
        x0, y0, x1, y1 = bb
        hit = False
        for cy in range(math.floor(y0), math.floor(y1) + 1):
            for cx in range(math.floor(x0), math.floor(x1) + 1):
                if (cy, (cx + 180) % 360 - 180) in cells:
                    hit = True
                    break
            if hit:
                break
        if hit:
            keep.append(i)
    polys = []
    with shapefile.Reader(shp_path) as r:
        for i in keep:
            g = geo_shape(r.shape(i).__geo_interface__)
            g = g.simplify(SIMPLIFY_DEG, preserve_topology=True)
            if not g.is_empty:
                polys.append(g)
    return Land(polys)


def file_note(path=OSM_ZIP):
    """The land data's date and sha256 for an output's source text."""
    import hashlib
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    readme = os.path.join(OSM_DIR, "land-polygons-split-4326", "README.txt")
    date = ""
    if os.path.exists(readme):
        for line in open(readme, encoding="utf-8"):
            if line.startswith("Date of the data used is"):
                date = line.split("is", 1)[1].strip()
    return "%s, data %s, zip sha256 %s" % (CREDIT, date or "?", h.hexdigest()[:16])
