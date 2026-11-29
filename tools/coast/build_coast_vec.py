"""Coast sets v6+ (plan section 118): a published coast set (the base: v5, the bathymetry shoreline in the US; or an
earlier vector set) with GSHHG replaced, inside whole-country regions, by a vector shoreline. v6 = v5 + the island of
Ireland from the OpenStreetMap land polygons (ODbL); v7 = v6 + Great Britain (the rest of the United Kingdom), the same.

Inputs:
  * the base set as published (static/coast/<base>/, fetched with --fetch): its tier-1 hash must be the base's pin
    (build_coast_v2.SETS[base]["pin"]), recomputed from the files themselves;
  * per region, its committed polygon tools/coast/region_<name>.json (coast_vec_prep.py region; pinned by sha256: one
    ring, no holes, at least a country: the OpenStreetMap Foundation's Regional Cuts guideline, 2014-06-06);
  * per region, its frozen extract from the bucket mirror static/coast-src/<source>/ (coast_vec_prep.py extract on a
    runner, coast-build.yml set osm-land-<n>-<region>; mirror_<source>.json pins its size and sha256).
The changed cells (those the regions meet): land = (the extract, specks under SPECK_PX2 zoom-15 px² dropped, normalised,
Douglas-Peucker at TOL_PX zoom-15 px in Web-Mercator pixel space, back to lon/lat) inside the region, joined with the
base cell's own land outside the region (for a vector base, its own regions' land too, kept as published), one GEOS
union per cell, cut to the cell, pieces over SPLIT_VERTS cut on the
SPLIT_DEG grid (client fill only: edges along those lines are not coast; index "split"), quantised at Q2 = 1e5. Every
other file is the base's, byte for byte (--check proves it from the base's pin). A base cell a bathymetry set changed
(the US cells) is never touched: such a cell meeting a region is refused; a cell an earlier vector set changed (Ireland's
in v6) may be rebuilt, its land outside the new regions kept (--check proves that too).

Usage:
  python tools/coast/build_coast_vec.py --set v6 --base build/coast/base-v5 --src build/coast-src --fetch --out build/coast/v6
  python tools/coast/build_coast_vec.py --set v6 --base build/coast/base-v5 --check build/coast/v6
  python tools/coast/build_coast_vec.py --set v6 --base build/coast/base-v5 --out build/coast/v6 --upload static/coast/v6
         (R2 env as build_coast.py; refuses a provisional manifest, a failed --check or a build that is not the set's pin)
Needs numpy and shapely (pinned: the GEOS joins are not bit-exact across platforms; the runner's build is the pin).
"""
import argparse
import gzip
import hashlib
import json
import math
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import shapely
from shapely.geometry import box as sbox

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import build_coast as BC       # noqa: E402
import build_coast_v2 as B2    # noqa: E402
import coast_vec_prep as P     # noqa: E402

KIND = "land2"
Q2 = B2.Q2
Z = 15
WPX = 256 * 2 ** Z
SPECK_PX2 = 2.0                     # section 103's settings: the island of Ireland fits them (step 1: worst cell 217k vertices)
TOL_PX = 0.7                        # (a region may set its own: REGIONS[name]["speck"] / ["tol"], see region_settings)
SPLIT_DEG, SPLIT_VERTS = 0.25, 20000
# gates per changed cell (sections 104-105) and per zoom-12 tile (live v4's worst: San Juan walk, SF Bay drawn)
MAX_CELL_BYTES, MAX_CELL_VERTS, MAX_PIECE_VERTS = 2_000_000, 600_000, 150_000
MAX_Z12_WALK, MAX_Z12_DRAWN = 58_700, 14_900
AREA_TOL = 0.06                     # the regions' land against GSHHG's there (step 1: GSHHG is 70-360 m off at beaches)
PUBLIC = B2.PUBLIC
OSM_CREDIT = {"text": "© OpenStreetMap", "url": "https://www.openstreetmap.org/copyright"}
CREDIT_DEG = 0.25                   # the credit's boxes: runs of these squares holding the regions' land, none holding other land
OUTSIDE_TOL_SQDEG = 1e-9            # --check: a changed cell's land outside the regions = the base's (sym. difference at most;
                                    # v7: v6's 50_-10 held 3 self-intersecting quantised pieces (Achill, Connemara) that the
                                    # re-read repairs, ~8e-10 sq deg; the polygon count must match exactly as well)
# a vector base's index.json and LICENSE.txt as published, pinned too (G86 P3-2): its vector regions, split and changed
# lists and its licence text are carried into the next set
BASE_FILES_SHA256 = {"v6": {"index.json": "24baa6abfe629ff894512d76da40395e8f21fd2035a9562f2da1dc8411d906ae",
                            "LICENSE.txt": "780fde22f9517a0f4b7fb335bec404e25844de957f731b533730d5365882d97a"}}
# the base sets' tier 0, pinned in code (G85 P3-4), not only read from the fetched index: GSHHG 2.3.7 world-i.bin
# (v6 copied v5's byte for byte)
BASE_TIER0_SHA256 = {"v5": "aabbff516107953c42915a11c70941682030ee3aecc29b0d0456d33b3ef9cebc",
                     "v6": "aabbff516107953c42915a11c70941682030ee3aecc29b0d0456d33b3ef9cebc"}

# The frozen extracts (mirrored once; mirror_<source>.json, committed after the mirror run: per region its file, bytes,
# sha256, the OSM data date and the zip's sha256).
SOURCES = {
    "osm-land-1": dict(prefix="static/coast-src/osm-land-1", manifest="mirror_osm_land_1.json",
                              licence="ODbL 1.0", credit=OSM_CREDIT,
                              notice="OpenStreetMap land polygons (osmdata.openstreetmap.de, OSMCoastline), "
                                     "copyright OpenStreetMap contributors, Open Database License (ODbL) 1.0"),
    "osm-land-2": dict(prefix="static/coast-src/osm-land-2", manifest="mirror_osm_land_2.json",
                              licence="ODbL 1.0", credit=OSM_CREDIT,
                              notice="OpenStreetMap land polygons (osmdata.openstreetmap.de, OSMCoastline), "
                                     "copyright OpenStreetMap contributors, Open Database License (ODbL) 1.0"),
}
REGIONS = {
    "ie": dict(file="region_ie.json", sha256="d738bf1997dd0d42b66a126594e0e880caed4e4627ada00caf7f60c81d2c35d7",
               source="osm-land-1"),
    # Great Britain at sections 104-105's settings (speck 32 zoom-15 px², DP 1.0 px; plan section 118 design 4): at
    # Ireland's (2 / 0.7) the salt marsh of Hamford Water, Essex, drew 18.1k vertices in one zoom-12 tile (gate 14.9k);
    # at 32 / 1.0 12.8k (v7 step 1)
    "gb": dict(file="region_gb.json", sha256="cf54356cf44e211742d69c6b7f17371023c3cba559bb9f3022a5f12dedb07e85",
               source="osm-land-2", speck=32.0, tol=1.0),
}
# step 1 probes (side-session notes coast118-step1.md): water = GSHHG land that is OSM water with EMODnet water there;
# land = OSM land at least 157 m from EMODnet's satellite MHW line, or INFOMAR's own land mark (Strandhill)
IE_PROBES = [
    (-8.26947, 54.49395, False), (-8.47193, 54.46345, False), (-8.21942, 54.56058, False), (-8.61047, 54.27593, False),
    (-9.09930, 54.21661, False), (-9.35223, 52.93376, False), (-9.97273, 52.13001, False), (-6.65819, 55.20263, False),
    (-8.30, 51.84, False), (-9.38, 52.59, False), (-6.10, 53.33, False),
    (-8.29789, 54.47650, True), (-8.45027, 54.45576, True), (-8.59148, 54.27746, True), (-8.94444, 54.29071, True),
    (-9.12056, 54.20813, True), (-9.34516, 52.94550, True), (-10.00214, 52.14857, True), (-7.94, 53.42, True),
    (-6.42, 54.62, True),
]
# Great Britain inside the changed cells stays v5's GSHHG (G85 P2-1): Kintyre, Islay, Lewis, Land's End, St Davids, the
# Rhins of Galloway (land); the Firth of Lorn, the Irish Sea off Wicklow, the North Channel (water)
GB_PROBES = [(-5.62, 55.45, True), (-6.20, 55.78, True), (-6.60, 58.20, True), (-5.65, 50.08, True), (-5.25, 51.89, True),
             (-5.10, 54.85, True), (-5.75, 56.30, False), (-5.60, 53.00, False), (-5.65, 55.05, False)]
# v7 step 1 probes (side-session notes coast-v7-step1.md): water = GSHHG land that is OSM water with EMODnet's DTM water
# there, >= 60 m from EMODnet's satellite MHW line (Fistral Beach Newquay, Bude, Rest Bay Porthcawl, Freshwater West,
# Rhossili, Machrihanish, Balevullin Tiree, Thurso, Tynemouth, Scarborough, Bournemouth); land = GSHHG water that is OSM
# land >= 74 m from that line (Fistral Beach, Bude, Croyde, Thurso, Scarborough); then open water and inland land far
# from any coast error (the Minch, the Moray Firth, Scapa Flow, the Wash, the Solent, the Thames Estuary; Loch Ness and
# Birmingham, lakes being land, Mainland Shetland, Hirta)
GB7_PROBES = [
    (-5.0757, 50.42045, False), (-4.55724, 50.84776, False), (-3.72616, 51.48806, False), (-5.05754, 51.65015, False),
    (-4.30155, 51.56023, False), (-5.72108, 55.43488, False), (-6.98022, 56.51477, False), (-3.51966, 58.59831, False),
    (-1.42939, 55.01119, False), (-0.39600, 54.27861, False), (-1.87766, 50.71335, False),
    (-5.09143, 50.40321, True), (-4.55298, 50.82871, True), (-4.22981, 51.14447, True), (-3.54960, 58.60971, True),
    (-0.38791, 54.29012, True),
    (-6.00, 58.00, False), (-3.60, 57.70, False), (-3.05, 58.88, False), (0.30, 52.95, False), (-1.30, 50.77, False),
    (1.00, 51.50, False),
    (-4.45, 57.30, True), (-1.90, 52.48, True), (-1.25, 60.30, True), (-8.58, 57.815, True),
]
# Outside Great Britain inside v7's changed cells: the base's GSHHG, kept (the Isle of Man, Jersey, Guernsey, Cap
# Gris-Nez, Calais; the Strait of Dover between)
GB7_OUTSIDE_PROBES = [(-4.50, 54.22, True), (-2.13, 49.21, True), (-2.58, 49.45, True), (1.70, 50.80, True),
                      (1.90, 50.93, True), (1.45, 51.00, False)]
SETS = {
    "v6": dict(base="v5", regions=["ie"], expected_changed=["50_-10", "50_-15", "55_-10"],
               # the runner's build (dry runs #825 and #826 on 410b0330, both on an Intel Xeon 6975P; #821 the same
               # hash; the laptop's (Windows GEOS) is ce89e1de, the same coast a few bytes apart)
               pin="d28c7ef14079b3fddeb8cdff9bbb03888f50c307466fc8341ee5aed1ec65c373", probes=IE_PROBES + GB_PROBES),
    # the runner's build after the G86 fixes (snap + copied base pieces): dry runs #849 (Intel Xeon Platinum 8573C)
    # and #850 (AMD EPYC 9V74) on 14684f23 agree; #846 / #847 gave 3060d8a6 before the fixes; the laptop's is 32c4673d
    "v7": dict(base="v6", regions=["gb"], snap=True, pin="07ec52d561b9be08fe3dd4d3187fba7ac4555014737ed4118677a0b4934e46d7",
               expected_changed=["45_-10", "50_-10", "50_-5", "50_0", "55_-10", "55_-15", "55_-5", "60_-5"],
               probes=IE_PROBES + GB_PROBES + GB7_PROBES + GB7_OUTSIDE_PROBES),
}


def log(msg):
    print(msg, flush=True)


# ---------------------------------------------------------------- inputs

def base_pin(base):
    """The pin of a base set: a vector set of this module (v6) or a bathymetry set of build_coast_v2 (v2-v5)."""
    return SETS[base]["pin"] if base in SETS else B2.SETS[base]["pin"]


def chain_regions(set_name):
    """Every vector region a set holds: its base's (when the base is a vector set) and then its own."""
    st = SETS[set_name]
    return (chain_regions(st["base"]) if st["base"] in SETS else []) + list(st["regions"])


def vector_cells(index):
    """The cells a vector set's index says hold vector-region land: vector.cells (v7 on), else, for v6, the cells it
    changed. A bathymetry set has none."""
    v = index.get("vector")
    if not v:
        return set()
    return set(v["cells"]) if "cells" in v else set(index["base"]["changed_sha"])


def fetch_base(base, base_dir):
    """Download the published static/coast/<base> set into base_dir (skipping files already there)."""
    url = PUBLIC + "/static/coast/" + base
    raw = B2._get(url + "/index.json")
    index = json.loads(raw.decode("utf-8"))
    os.makedirs(os.path.join(base_dir, index["tier1"]["dir"]), exist_ok=True)
    rels = [index["tier0"]["file"], "LICENSE.txt"] + ["%s/%s.bin" % (index["tier1"]["dir"], n) for n in sorted(index["tier1"]["cells"])]

    def one(rel):
        p = os.path.join(base_dir, rel)
        if not os.path.exists(p):
            data = B2._get(url + "/" + rel)
            open(p + ".part", "wb").write(data)
            os.replace(p + ".part", p)
    with ThreadPoolExecutor(16) as ex:
        list(ex.map(one, rels))
    open(os.path.join(base_dir, "index.json"), "wb").write(raw)
    log("fetch base %s: %d files" % (base, len(rels)))


def load_base(base, base_dir):
    """The base set's index, after proving its files are the pinned build: tier-1 hash recomputed = the pin, tier 0's
    sha256 = the index's."""
    index = json.load(open(os.path.join(base_dir, "index.json")))
    if index.get("format") != "coast-v1" or index.get("kind") != KIND or index.get("set") != base:
        raise ValueError("%s is not coast set %s" % (base_dir, base))
    digests = {}
    for name in index["tier1"]["cells"]:
        digests[name] = hashlib.sha256(open(os.path.join(base_dir, index["tier1"]["dir"], name + ".bin"), "rb").read()).hexdigest()
    got = BC.cells_digest(digests)
    if got != index["tier1"]["sha256"] or got != base_pin(base):
        raise ValueError("base %s: tier-1 files hash %s, index %s, pin %s" % (base, got[:12], index["tier1"]["sha256"][:12],
                                                                           base_pin(base)[:12]))
    t0 = open(os.path.join(base_dir, index["tier0"]["file"]), "rb").read()
    if hashlib.sha256(t0).hexdigest() != index["tier0"]["sha256"] or index["tier0"]["sha256"] != BASE_TIER0_SHA256.get(base):
        raise ValueError("base %s: tier 0 is not the pinned one" % base)
    for fn, sha in sorted((BASE_FILES_SHA256.get(base) or {}).items()):
        if hashlib.sha256(open(os.path.join(base_dir, fn), "rb").read()).hexdigest() != sha:
            raise ValueError("base %s: %s is not the pinned one" % (base, fn))
    index["_digests"] = digests
    return index


def manifest(source):
    return json.load(open(os.path.join(HERE, SOURCES[source]["manifest"])))


def provisional(regions):
    """The sources whose committed manifest is still the laptop's (G85 P3-5): never a release build, never uploaded."""
    return sorted({REGIONS[n]["source"] for n in regions if manifest(REGIONS[n]["source"]).get("provisional")})


def fetch_extracts(regions, src_dir):
    for name in regions:
        s = REGIONS[name]["source"]
        m = manifest(s)["regions"][name]
        p = os.path.join(src_dir, s, m["file"])
        if os.path.exists(p) and hashlib.sha256(open(p, "rb").read()).hexdigest() == m["sha256"]:
            continue
        os.makedirs(os.path.dirname(p), exist_ok=True)
        data = B2._get(PUBLIC + "/" + SOURCES[s]["prefix"] + "/" + m["file"], timeout=120)
        open(p, "wb").write(data)
        log("fetch extract %s/%s: %d bytes" % (s, m["file"], len(data)))


def load_region(name):
    rn, poly, sha = P.ring_from_file(os.path.join(HERE, REGIONS[name]["file"]))
    if rn != name or sha != REGIONS[name]["sha256"]:
        raise ValueError("region %s: file %s (sha %s) is not the pinned one" % (name, REGIONS[name]["file"], sha[:12]))
    return poly


def load_extract(name, src_dir):
    s = REGIONS[name]["source"]
    m = manifest(s)["regions"][name]
    if m.get("region_sha256") != REGIONS[name]["sha256"]:
        raise ValueError("extract %s/%s was cut from another region file" % (s, m["file"]))
    raw = open(os.path.join(src_dir, s, m["file"]), "rb").read()
    if len(raw) != m["bytes"] or hashlib.sha256(raw).hexdigest() != m["sha256"]:
        raise ValueError("extract %s/%s is not the pinned file" % (s, m["file"]))
    return shapely.from_wkb(gzip.decompress(raw)), m


# ---------------------------------------------------------------- geometry

# The Web-Mercator transforms use Python's math (the C library), not numpy's tan / arcsinh / sinh / arctan: numpy picks
# its SIMD loops by the CPU it runs on (AVX-512 machines take other code), so two GitHub runners gave two different
# tier-1 hashes for the same inputs (dry runs #821 / #823, plan section 118). The pin must not depend on the runner's CPU.
_Y_OF_LAT = lambda lat: (1.0 - math.asinh(math.tan(math.radians(min(85.0511, max(-85.0511, lat))))) / math.pi) / 2.0 * WPX  # noqa: E731
_LAT_OF_Y = lambda y: math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * y / WPX))))                                    # noqa: E731


def to_px(g):
    def f(c):
        return np.column_stack([(c[:, 0] + 180) / 360 * WPX, np.fromiter(map(_Y_OF_LAT, c[:, 1].tolist()), np.float64, len(c))])
    return shapely.transform(g, f)


def to_ll(g):
    def f(c):
        return np.column_stack([c[:, 0] / WPX * 360 - 180, np.fromiter(map(_LAT_OF_Y, c[:, 1].tolist()), np.float64, len(c))])
    return shapely.transform(g, f)


def simplify_ll(land, speck=SPECK_PX2, tol=TOL_PX):
    """-> (simplified lon/lat land, land specks dropped, hole specks filled): section 103's pixel-space recipe."""
    kept, n_land, n_hole = B2.drop_specks(to_px(land), speck)
    if not kept:
        return shapely.MultiPolygon(), n_land, n_hole
    g = to_ll(shapely.normalize(shapely.MultiPolygon(kept)).simplify(tol, preserve_topology=True))
    return (g if g.is_valid else shapely.make_valid(g)), n_land, n_hole


def base_cell_geom(base_dir, index, name):
    raw, g, rings = B2.v1_cell_geom(base_dir, index, name, cache={})      # no cache across builds (G85 P3-2)
    return raw, g


def cell_geom(d, index, name):
    """A cell's land (shapely, lon/lat) in a set directory, or an empty geometry."""
    if name not in index["tier1"]["cells"]:
        return shapely.MultiPolygon()
    _, g, _ = B2.v1_cell_geom(d, index, name, cache={})
    return g if g is not None else shapely.MultiPolygon()


def _parts(g):
    """The single polygons of a geometry, a collection or a list of them (lines and points dropped)."""
    todo, out = list(g) if isinstance(g, (list, tuple)) else [g], []
    while todo:
        x = todo.pop()
        if x is None or x.is_empty:
            continue
        if x.geom_type == "Polygon":
            out.append(x)
        elif x.geom_type in ("MultiPolygon", "GeometryCollection"):
            todo.extend(x.geoms)
    return out


def _squares_holding(parts, squares):
    """Per square: does the union of parts cover some area of it? (= some part does: the parts' interiors are
    disjoint, or at worst overlap, so the union has area there iff one of them has.) STRtree, then exact areas."""
    hit = np.zeros(len(squares), bool)
    if not parts or not len(squares):
        return hit
    tree = shapely.STRtree(parts)
    si, pi = tree.query(squares, predicate="intersects")
    if len(si):
        a = shapely.area(shapely.intersection(np.asarray(parts, dtype=object)[pi], squares[si]))
        hit[np.unique(si[a > 0])] = True
    return hit


def _pieces_q(d, index, name):
    """A cell's pieces as written: [(rings at Q2 as (ix, iy) int64 pairs, the piece as a lon/lat polygon made valid)]."""
    if name not in index["tier1"]["cells"]:
        return []
    dec = BC.decode_file(open(os.path.join(d, index["tier1"]["dir"], name + ".bin"), "rb").read())
    if Q2 % dec["q"]:
        raise ValueError("%s: q %s does not divide %d" % (name, dec["q"], Q2))
    k = Q2 // dec["q"]
    out = []
    for pc in dec["pieces"]:
        rings = [(np.asarray(ix, np.int64) * k, np.asarray(iy, np.int64) * k) for ix, iy in pc["rings"]]
        ll = [np.column_stack([ix / Q2, iy / Q2]) for ix, iy in rings]
        g = shapely.Polygon(ll[0], ll[1:])
        out.append((rings, g if g.is_valid else shapely.make_valid(g)))
    return out


def base_pieces_split(base_dir, base, name, area):
    """(the base cell's pieces that do not meet area, as written at Q2; the others as lon/lat polygons)."""
    kept, rest = [], []
    for rings, g in _pieces_q(base_dir, base, name):
        if g.intersects(area):
            rest.append(g)
        else:
            kept.append(rings)
    return kept, rest


def piece_key(rings):
    return tuple((np.asarray(ix, np.int64).tobytes(), np.asarray(iy, np.int64).tobytes()) for ix, iy in rings)


def sort_pieces(pieces):
    """build_coast_v2.cell_pieces' order, over pieces from both paths (rebuilt and copied)."""
    return sorted(pieces, key=lambda rs: (int(rs[0][0].min()), int(rs[0][1].min()), len(rs[0][0]), int(rs[0][0][0]),
                                          int(rs[0][1][0])))


def snap_pieces(geom):
    """Each polygon part snap-rounded to the files' grid (1 / Q2 degree) on its own (the parts of a split cell share
    their cut edges; one call over all would join them again). -> a MultiPolygon holding the pieces."""
    out = []
    for p in B2.polygons(geom):
        out.extend(B2.polygons(shapely.set_precision(p, 1.0 / Q2)))
    return shapely.MultiPolygon(out) if out else shapely.MultiPolygon()


def invalid_pieces(d, index, name):
    """The pieces of a cell as written that are not valid polygons (no repair). -> [(piece index, reason)]."""
    if name not in index["tier1"]["cells"]:
        return []
    dec = BC.decode_file(open(os.path.join(d, index["tier1"]["dir"], name + ".bin"), "rb").read())
    out = []
    for k, pc in enumerate(dec["pieces"]):
        rings = [np.column_stack([ix / dec["q"], iy / dec["q"]]) for ix, iy in pc["rings"]]
        g = shapely.Polygon(rings[0], rings[1:])
        if not g.is_valid:
            out.append((k, shapely.is_valid_reason(g)))
    return out


def cell_pieces_geom(d, index, name):
    """A cell's pieces as written (shapely polygons, lon/lat), not unioned: each piece holds at most SPLIT_VERTS
    vertices where the cell was split."""
    if name not in index["tier1"]["cells"]:
        return []
    dec = BC.decode_file(open(os.path.join(d, index["tier1"]["dir"], name + ".bin"), "rb").read())
    out = []
    for pc in dec["pieces"]:
        rings = [np.column_stack([ix / dec["q"], iy / dec["q"]]) for ix, iy in pc["rings"]]
        g = shapely.Polygon(rings[0], rings[1:])
        out.extend(_parts(g if g.is_valid else shapely.make_valid(g)))
    return out


def credit_boxes(land_in, land_out, deg=CREDIT_DEG):
    """The credit's boxes (G85 P2-3): per row of deg-squares, the runs of squares that hold land_in (the regions' land as
    written), merged. A square that also holds land_out (other land: Kintyre, the Rhins of Galloway) is refused, so the
    credit never shows where only other data is drawn. land_in / land_out: a geometry or a list of polygons (the cells'
    pieces: v7's Great Britain made one polygon of a million vertices too slow to cut per square). -> sorted
    [[w, s, e, n], ...]."""
    pin, pout = _parts(land_in), _parts(land_out)
    if not pin:
        return []
    x0, y0, x1, y1 = shapely.total_bounds(np.asarray(pin, dtype=object))
    i0, i1, j0, j1 = math.floor(x0 / deg), math.ceil(x1 / deg), math.floor(y0 / deg), math.ceil(y1 / deg)
    ij = [(i, j) for j in range(j0, j1) for i in range(i0, i1)]
    sqs = np.asarray([sbox(i * deg, j * deg, (i + 1) * deg, (j + 1) * deg) for i, j in ij], dtype=object)
    hin = dict(zip(ij, _squares_holding(pin, sqs).tolist()))
    hout = dict(zip(ij, _squares_holding(pout, sqs).tolist()))
    out = []
    for j in range(j0, j1):
        run = None
        for i in range(i0, i1 + 1):
            sq = sbox(i * deg, j * deg, (i + 1) * deg, (j + 1) * deg) if i < i1 else None
            hit = sq is not None and hin[(i, j)]
            if hit and hout[(i, j)]:
                raise ValueError("credit square %s holds the region's land and other land" % [round(v, 3) for v in sq.bounds])
            if hit and run is None:
                run = i
            if not hit and run is not None:
                out.append([round(run * deg, 5), round(j * deg, 5), round(i * deg, 5), round((j + 1) * deg, 5)])
                run = None
    return sorted(out)


def chain_area(set_name, regions_override=None):
    """The union of every vector region the set holds (the base's too). regions_override: {name: (polygon, land) or
    polygon} for tests: those replace the pinned files of the same name."""
    polys = []
    for n in chain_regions(set_name):
        o = (regions_override or {}).get(n)
        polys.append((o[0] if isinstance(o, tuple) else o) if o is not None else load_region(n))
    return shapely.union_all(polys)


def credit_of(out_dir, index, area):
    """The credits an index must carry: OSM_CREDIT over credit_boxes of the vector cells' land as written (all the
    regions of the chain: area), from the zoom the client draws tier 1 at (tier 0's max_zoom + 1; G85 P3-10)."""
    pieces = [p for n in sorted(vector_cells(index)) for p in cell_pieces_geom(out_dir, index, n)]
    arr = np.asarray(pieces, dtype=object)
    shapely.prepare(area)
    land_in = shapely.intersection(arr, area).tolist() if pieces else []
    land_out = shapely.difference(arr, area).tolist() if pieces else []
    return [dict(OSM_CREDIT, boxes=credit_boxes(land_in, land_out), min_zoom=index["tier0"]["max_zoom"] + 1)]


def tile_cost(pieces_dec, z=12):
    """(worst walk, worst drawn) over the zoom-z tiles: walk = vertices of every piece whose bbox meets the tile (the
    client's landPathsForTile walks them all), drawn = vertices inside it."""
    n = 2 ** z
    drawn, walk = {}, {}
    for p in pieces_dec["pieces"]:
        q = pieces_dec["q"]
        xs = np.concatenate([r[0] for r in p["rings"]]) / q
        ys = np.concatenate([r[1] for r in p["rings"]]) / q
        X = np.floor((xs + 180) / 360 * n).astype(np.int64)
        Y = np.floor(np.fromiter(map(_Y_OF_LAT, ys.tolist()), np.float64, len(ys)) / WPX * n).astype(np.int64)   # CPU-proof (G86 P3-6)
        k, c = np.unique(X * 1_000_000 + Y, return_counts=True)
        for kk, cc in zip(k.tolist(), c.tolist()):
            drawn[kk] = drawn.get(kk, 0) + cc
        for a in range(int(X.min()), int(X.max()) + 1):
            for b in range(int(Y.min()), int(Y.max()) + 1):
                walk[a * 1_000_000 + b] = walk.get(a * 1_000_000 + b, 0) + len(xs)
    return (max(walk.values()) if walk else 0), (max(drawn.values()) if drawn else 0)


# ---------------------------------------------------------------- build

def region_settings(name):
    """(speck zoom-15 px², DP tolerance zoom-15 px) of a region: its own, else the module's (Ireland's)."""
    r = REGIONS.get(name, {})
    return r.get("speck", SPECK_PX2), r.get("tol", TOL_PX)


def format_key(st):
    # v6's key (one region at the module settings) is unchanged; a region with its own settings names them
    def reg(n):
        k = "%s:%s:%s:%s" % (n, REGIONS[n]["sha256"][:16], REGIONS[n]["source"],
                             manifest(REGIONS[n]["source"])["regions"][n]["sha256"][:16])
        sp, tl = region_settings(n)
        return k if (sp, tl) == (SPECK_PX2, TOL_PX) else k + ":speck=%g:tol=%g" % (sp, tl)
    return ("coast-v1-vec|base=%s:%s|regions=%s|speck=%g|tol=%g|q=%d|split=%g>%d|shapely=%s" % (
        st["base"], base_pin(st["base"])[:16], ";".join(reg(n) for n in st["regions"]),
        SPECK_PX2, TOL_PX, Q2, SPLIT_DEG, SPLIT_VERTS, ".".join(shapely.__version__.split(".")[:2])))


def licence_text(base_dir, st):
    text = open(os.path.join(base_dir, "LICENSE.txt"), encoding="utf-8").read().rstrip("\n") + "\n\n"
    for s in sorted({REGIONS[n]["source"] for n in st["regions"]}):
        names = [n for n in st["regions"] if REGIONS[n]["source"] == s]
        m = manifest(s)
        text += ("Coastline inside %s: %s. Data date %s. The tier-1 cells %s hold that coastline (joined with GSHHG "
                 "outside the regions) and are a derivative database available under the Open Database License "
                 "(ODbL) 1.0: https://opendatacommons.org/licenses/odbl/1-0/ ; https://www.openstreetmap.org/copyright . "
                 "The regions are whole countries (the OpenStreetMap Foundation's Regional Cuts guideline): %s.\n" % (
                     ", ".join(P.REGION_DEFS[n]["title"] for n in names), SOURCES[s]["notice"],
                     ", ".join(sorted({m["regions"][n]["osm_date"] for n in names})),
                     ", ".join(st["expected_changed"]),
                     "; ".join("%s = tools/coast/%s" % (n, REGIONS[n]["file"]) for n in names)))
    return text


def build(set_name, base_dir, src_dir, out_dir, regions_override=None, log=log, allow_provisional=False):
    """regions_override: {name: (polygon, land)} for tests (skips the pinned files). allow_provisional: a laptop build from
    the laptop's manifest (never a release)."""
    st = SETS[set_name]
    if not regions_override and provisional(st["regions"]) and not allow_provisional:
        raise ValueError("the manifest of %s is provisional (the laptop's): mirror the runner's extract first"
                         % provisional(st["regions"]))
    t0 = time.time()
    base = load_base(st["base"], base_dir)
    deg = base["tier1"]["cell"]
    tdir = base["tier1"]["dir"]
    os.makedirs(os.path.join(out_dir, tdir), exist_ok=True)
    regs, rstats = {}, {}
    for name in st["regions"]:
        if regions_override:
            poly, land = regions_override[name]
            m = {"osm_date": "test", "sha256": "test"}
        else:
            poly = load_region(name)
            land, m = load_extract(name, src_dir)
        raw_v = int(shapely.get_num_coordinates(land))
        land = land.intersection(poly)
        sp, tl = region_settings(name)
        simp, n_land, n_hole = simplify_ll(land, speck=sp, tol=tl)
        simp = simp.intersection(poly)
        regs[name] = (poly, simp)
        rstats[name] = {"speck_px2": sp, "tol_px": tl, "extract_vertices": raw_v, "vertices": int(shapely.get_num_coordinates(simp)),
                        "specks_dropped": [n_land, n_hole], "osm_date": m["osm_date"], "extract_sha256": m["sha256"]}
        log("region %s: extract %d -> %d vertices (specks: %d land, %d holes) %.0f s" % (
            name, raw_v, rstats[name]["vertices"], n_land, n_hole, time.time() - t0))
    area = shapely.union_all([p for p, _ in regs.values()])
    candidates = sorted({c for p, _ in regs.values() for c in B2.cells_overlapping(p.bounds)
                         if sbox(*_cell_box(c, deg)).intersects(area)})
    base_vec = vector_cells(base)
    base_changed = set(base.get("changed", [])) - base_vec      # the bathymetry sets' cells: never touched
    clash = sorted(base_changed & set(candidates))
    if clash:
        raise ValueError("regions meet cells the base set itself changed: %s" % clash)
    listing, digests, changed, changed_sha, cell_stats, split_cells = {}, {}, [], {}, {}, []
    for name in sorted(set(base["tier1"]["cells"]) | set(candidates)):
        buf = None
        if name in candidates:
            lo, la, _, _ = _cell_box(name, deg)
            cbox = sbox(*_cell_box(name, deg))
            raw, g_base = base_cell_geom(base_dir, base, name) if name in base["tier1"]["cells"] else (None, None)
            here = [simp.intersection(cbox) for poly, simp in regs.values() if poly.intersects(cbox)]
            outside = g_base.difference(area) if g_base is not None else None
            geom = shapely.union_all(here + ([outside] if outside is not None else [])).intersection(cbox)
            g_cmp = g_base.intersection(cbox) if g_base is not None else shapely.MultiPolygon()
            if shapely.symmetric_difference(geom, g_cmp).area > 1e-12:
                kept = []
                if st.get("snap") and g_base is not None:
                    # G86 P2: the base's pieces clear of the new regions are copied as written (their integer rings: v6's
                    # Irish land exactly, its 3 self-intersecting quantised pieces included); only the rest is rebuilt,
                    # snap-rounded on the files' grid so its pieces are valid and the next set can copy them the same way
                    kept, rest = base_pieces_split(base_dir, base, name, area)
                    out_rest = shapely.union_all(rest).difference(area) if rest else None
                    geom = shapely.union_all(here + ([out_rest] if out_rest is not None else [])).intersection(cbox)
                    geom = shapely.set_precision(geom, 1.0 / Q2)
                geom, n_cut = B2.split_big(geom, SPLIT_DEG, SPLIT_VERTS)
                if st.get("snap"):          # the cut lines' new vertices onto the grid too, piece by piece
                    geom = snap_pieces(geom)
                if n_cut:
                    split_cells.append(name)
                pieces = sort_pieces(B2.cell_pieces(geom) + kept)
                changed.append(name)
                changed_sha[name] = base["_digests"].get(name)
                if pieces:
                    buf = BC.encode_file(pieces, deg, q=Q2)
                nv = [sum(len(r[0]) for r in pc) for pc in pieces]
                cell_stats[name] = {"pieces": len(pieces), "holes": sum(len(pc) - 1 for pc in pieces),
                                    "vertices": int(sum(nv)), "biggest_piece": int(max(nv) if nv else 0),
                                    "bytes": len(buf) if buf else 0}
                log("cell %s: %d pieces, %d holes, %d vertices (biggest %d), %d bytes (base %s bytes)" % (
                    name, len(pieces), cell_stats[name]["holes"], sum(nv), cell_stats[name]["biggest_piece"],
                    len(buf) if buf else 0, len(raw) if raw else "-"))
        if buf is None and name not in changed and name in base["tier1"]["cells"]:
            buf = open(os.path.join(base_dir, tdir, name + ".bin"), "rb").read()
        if buf is None:
            continue
        open(os.path.join(out_dir, tdir, name + ".bin"), "wb").write(buf)
        d = BC.decode_file(buf)
        listing[name] = [len(buf), sum(len(r[0]) for pc in d["pieces"] for r in pc["rings"])]
        digests[name] = hashlib.sha256(buf).hexdigest()
    t0f = base["tier0"]["file"]
    open(os.path.join(out_dir, t0f), "wb").write(open(os.path.join(base_dir, t0f), "rb").read())
    index = {k: v for k, v in base.items() if not k.startswith("_") and k not in ("tier1", "stats", "built_utc")}
    boxes = [[round(v, 5) for v in regs[n][0].bounds] for n in st["regions"]]
    base_vr = dict((base.get("vector") or {}).get("regions") or {})
    if sorted(base_vr) != sorted(chain_regions(st["base"]) if st["base"] in SETS else []) or set(base_vr) & set(st["regions"]):
        raise ValueError("the base's vector regions %s are not %s's" % (sorted(base_vr), st["base"]))
    split = dict(base.get("split") or {"deg": SPLIT_DEG, "min_vertices": SPLIT_VERTS, "cells": [],
                                         "note": "pieces cut on these lines in these cells: edges along them are not coast"})
    if split_cells:          # one list for every reader (the alert builder's dissolve_cuts): 0.25-deg cuts lie on 0.125 lines
        if (SPLIT_DEG / split["deg"]) % 1:
            raise ValueError("split %g is not a multiple of the base's %g" % (SPLIT_DEG, split["deg"]))
        split["cells"] = sorted(set(split["cells"]) | set(split_cells))
        split["vector"] = {"deg": SPLIT_DEG, "min_vertices": SPLIT_VERTS, "cells": sorted(split_cells)}
    index.update({
        "kind": KIND, "set": set_name, "format": "coast-v1", "q": Q2,
        "format_key": format_key(st) if not regions_override else "test",
        "license": index.get("license", "") + ("" if "(ODbL 1.0) inside the vector regions" in index.get("license", "")
                                                else "; OpenStreetMap contributors (ODbL 1.0) inside the vector regions"),
        "built_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "base": {"set": st["base"], "tier1_sha": base["tier1"]["sha256"], "tier0_sha": base["tier0"]["sha256"],
                 "changed_sha": changed_sha},
        "vector": {"regions": dict(base_vr, **{n: {"region_sha256": REGIONS[n]["sha256"] if not regions_override else "test",
                                                   "source": REGIONS[n]["source"], "box": boxes[i], "set": set_name,
                                                   "speck_px2": region_settings(n)[0], "tol_px": region_settings(n)[1]}
                                               for i, n in enumerate(st["regions"])}),
                   "speck_px2": SPECK_PX2, "tol_px": TOL_PX, "z": Z, "snapped": bool(st.get("snap")),
                   "settings_note": "speck_px2 / tol_px here are the module defaults (Ireland's); a region with its own "
                                    "lists them in vector.regions",
                   # cumulative over the chain: every cell holding vector-region land, every cell cut on SPLIT_DEG
                   "cells": sorted(base_vec | set(changed)),
                   "split_cells": sorted(set((base.get("vector") or {}).get("split_cells", [])) | set(split_cells))},
        "split": split,
        "changed": sorted(set(base.get("changed", [])) | set(changed)),
        "stats": {"regions": rstats, "cells": cell_stats},
        "versions": {"shapely": shapely.__version__, "numpy": np.__version__},
        "tier1": {"dir": tdir, "res": base["tier1"]["res"], "cell": deg, "min_zoom": base["tier1"].get("min_zoom"),
                  "cells": listing, "bytes": sum(v[0] for v in listing.values()),
                  "vertices": sum(v[1] for v in listing.values()), "sha256": BC.cells_digest(digests)},
    })
    index["credits"] = credit_of(out_dir, index, chain_area(set_name, regions_override))
    with open(os.path.join(out_dir, "index.json"), "w") as fh:
        json.dump(index, fh, separators=(",", ":"), sort_keys=True)
    with open(os.path.join(out_dir, "LICENSE.txt"), "w", encoding="utf-8", newline="\n") as fh:
        fh.write(licence_text(base_dir, st) if not regions_override else "test\n")
    log("%s: %d cells changed %s; tier 1 %d cells, %d vertices, %d bytes, sha %s (%.0f s)" % (
        set_name, len(changed), changed, len(listing), index["tier1"]["vertices"], index["tier1"]["bytes"],
        index["tier1"]["sha256"], time.time() - t0))           # the full hash: the pin comes from the runner's log
    return index


def _cell_box(name, deg):
    la, lo = (int(v) for v in name.split("_"))
    return lo, la, lo + deg, la + deg


# ---------------------------------------------------------------- check

def check(set_name, out_dir, log=log, base_dir=None, base_digests=None, probes=None, expected=None, regions=None,
          area_tol=AREA_TOL):
    """Problems (list of strings; empty = ok). base_dir: the base set as fetched (required for a real set: the changed
    cells' land outside the regions must be the base's, and the regions' land area is compared with it).
    base_digests / probes / expected / regions ({name: polygon}): test hooks."""
    st = SETS[set_name]
    probs = []
    index = json.load(open(os.path.join(out_dir, "index.json")))
    if index.get("format") != "coast-v1" or index.get("kind") != KIND or index.get("set") != set_name:
        return ["index is not coast set %s" % set_name]
    tdir, deg = index["tier1"]["dir"], index["tier1"]["cell"]
    changed = set(index["base"]["changed_sha"])
    exp = set(expected if expected is not None else st["expected_changed"])
    if changed != exp:
        probs.append("changed cells %s, expected %s" % (sorted(changed), sorted(exp)))
    digests = {}
    for name, (nb, nv) in index["tier1"]["cells"].items():
        buf = open(os.path.join(out_dir, tdir, name + ".bin"), "rb").read()
        digests[name] = hashlib.sha256(buf).hexdigest()
        if len(buf) != nb:
            probs.append("%s: %d bytes, index %d" % (name, len(buf), nb))
        if name in changed:
            lo, la, _, _ = _cell_box(name, deg)
            probs += ["%s: %s" % (name, p) for p in BC.check_file(buf, deg, (la, lo, deg), ccw_only=False)]
            d = BC.decode_file(buf)
            for k, pc in enumerate(d["pieces"]):
                for j, (ix, iy) in enumerate(pc["rings"]):
                    if (BC.signed_area(ix.astype(np.float64), iy.astype(np.float64)) > 0) != (j == 0):
                        probs.append("%s: piece %d ring %d: shells counter-clockwise, holes clockwise" % (name, k, j))
            if d["q"] != Q2:
                probs.append("%s: q %s, not %d" % (name, d["q"], Q2))
            nvs = [sum(len(r[0]) for r in pc["rings"]) for pc in d["pieces"]]
            if len(buf) > MAX_CELL_BYTES or sum(nvs) > MAX_CELL_VERTS or (nvs and max(nvs) > MAX_PIECE_VERTS):
                probs.append("%s: %d bytes / %d vertices / biggest piece %d over the gates" % (name, len(buf), sum(nvs),
                                                                                              max(nvs) if nvs else 0))
            walk, drawn = tile_cost(d)
            log("check %s: %d vertices, %d bytes, z12 walk %d drawn %d" % (name, sum(nvs), len(buf), walk, drawn))
            if walk > MAX_Z12_WALK or drawn > MAX_Z12_DRAWN:
                probs.append("%s: zoom-12 tile walk %d / drawn %d over %d / %d" % (name, walk, drawn, MAX_Z12_WALK, MAX_Z12_DRAWN))
    if BC.cells_digest(digests) != index["tier1"]["sha256"]:
        probs.append("tier-1 files do not hash to the index's sha256")
    # every cell but the changed ones is the base's: put the base's digests back and the base's pin must come out
    back = dict(digests)
    for name, sha in index["base"]["changed_sha"].items():
        if sha is None:
            back.pop(name, None)
        else:
            back[name] = sha
    want = index["base"]["tier1_sha"] if base_digests is None else BC.cells_digest(base_digests)
    if BC.cells_digest(back) != want or (base_digests is None and want != base_pin(st["base"])):
        probs.append("the unchanged cells are not the base set's (%s)" % st["base"])
    t0 = open(os.path.join(out_dir, index["tier0"]["file"]), "rb").read()
    if hashlib.sha256(t0).hexdigest() != index["base"]["tier0_sha"]:
        probs.append("tier 0 is not the base's")
    # probes: build_coast's world probes (outside the regions) + the set's own
    for lon, lat, land in list(BC.PROBES) + list(probes if probes is not None else st["probes"]):
        cell = "%d_%d" % (math.floor(lat / deg) * deg, math.floor(lon / deg) * deg)
        if cell not in index["tier1"]["cells"]:
            got = False
        else:
            d = BC.decode_file(open(os.path.join(out_dir, tdir, cell + ".bin"), "rb").read())
            got = BC.point_in_pieces(lon, lat, d["pieces"], q=d["q"])
        if got != land:
            probs.append("probe %.5f,%.5f should be %s" % (lon, lat, "land" if land else "water"))
    # the index's other published facts (G85 P2-2): the regions, the base, the credits, the split list
    test = regions is not None
    # area = the set's own regions (outside them the changed cells must be the base's); the credits cover the chain's
    area = shapely.union_all([regions[n] for n in st["regions"]] if test else [load_region(n) for n in st["regions"]])
    vr = (index.get("vector") or {}).get("regions") or {}
    if sorted(vr) != sorted(chain_regions(set_name)) or (
            not test and any(vr[n].get("region_sha256") != REGIONS[n]["sha256"] for n in vr)):
        probs.append("index vector.regions are not the set's pinned regions")
    if not set(changed) <= vector_cells(index) or (base_dir is not None and not vector_cells(
            json.load(open(os.path.join(base_dir, "index.json")))) <= vector_cells(index)):
        probs.append("index vector.cells miss changed cells or the base's vector cells")
    if index["base"].get("set") != st["base"] or (base_digests is None and index["base"].get("tier1_sha") != base_pin(st["base"])):
        probs.append("index base is not %s's pin" % st["base"])
    if base_digests is None and index["base"].get("tier0_sha") != BASE_TIER0_SHA256.get(st["base"]):
        probs.append("index base tier 0 is not the pinned one")
    try:
        want_cr = credit_of(out_dir, index, chain_area(set_name, regions))
    except ValueError as exc:
        want_cr = None
        probs.append("credits: %s" % exc)
    if want_cr is not None and index.get("credits") != want_cr:
        probs.append("index credits %s are not %s" % (str(index.get("credits"))[:160], str(want_cr)[:160]))
    if not set((index.get("vector") or {}).get("split_cells", [])) <= set((index.get("split") or {}).get("cells", [])):
        probs.append("split cells missing from the top-level split list")
    # the changed cells' land outside the regions is the base's own (G85 P2-1); the regions' land against GSHHG's there
    # (a lost island or a flooded county shows up)
    if base_dir is not None:
        bix = json.load(open(os.path.join(base_dir, "index.json")))
    if st.get("snap"):
        for name in sorted(changed):
            new = _pieces_q(out_dir, index, name)
            kept = base_pieces_split(base_dir, bix, name, area)[0] if base_dir is not None else []
            have = {piece_key(r) for r, _ in new}
            missing = [k for k in kept if piece_key(k) not in have]
            if missing:
                probs.append("%s: %d of the base's pieces clear of the new regions are not kept as written" % (name, len(missing)))
            keys = {piece_key(k) for k in kept}
            bad = [i for i, k in enumerate(invalid_pieces(out_dir, index, name)) if piece_key(new[k[0]][0]) not in keys]
            if bad:
                probs.append("%s: %d invalid rebuilt pieces as written" % (name, len(bad)))
    if base_dir is not None:
        # the index's lists exactly: the base's and the new (G86 P3-1)
        bvec = vector_cells(bix)
        if vector_cells(index) != bvec | changed:
            probs.append("index vector.cells %s are not the base's + the changed" % sorted(vector_cells(index)))
        if vector_cells(index) & (set(bix.get("changed", [])) - bvec):
            probs.append("index vector.cells name a bathymetry cell")
        if set(index.get("changed", [])) != set(bix.get("changed", [])) | changed:
            probs.append("index changed list is not the base's + the changed cells")
        want_split = set((bix.get("split") or {}).get("cells", [])) | set((index.get("vector") or {}).get("split_cells", []))
        if set((index.get("split") or {}).get("cells", [])) != want_split:
            probs.append("index split.cells is not the base's + the vector split cells")
        if not test:
            lic = open(os.path.join(out_dir, "LICENSE.txt"), encoding="utf-8").read()
            if lic != licence_text(base_dir, st):
                probs.append("LICENSE.txt is not the base's licence + this set's paragraph")
        grown = area.buffer(5e-5)        # inside the 1e-4 gap the region recipe keeps from the other region (G86 P3-5)
        new_a = old_a = 0.0
        for name in sorted(changed):
            g_new, g_old = cell_geom(out_dir, index, name), cell_geom(base_dir, bix, name)
            o_new, o_old = g_new.difference(grown), g_old.difference(grown)
            dif = shapely.symmetric_difference(o_new, o_old).area
            if dif > OUTSIDE_TOL_SQDEG:
                probs.append("%s: land outside the regions differs from %s by %.3g sq deg" % (name, st["base"], dif))
            # a dropped or added islet changes the count even under the area tolerance (G86 P2)
            n_new, n_old = len(B2.polygons(o_new)), len(B2.polygons(o_old))
            if n_new != n_old:
                probs.append("%s: %d land polygons outside the regions, %s has %d" % (name, n_new, st["base"], n_old))
            new_a += g_new.intersection(area).area
            old_a += g_old.intersection(area).area
        log("region land: %.6f sq deg (base %.6f, %+.2f %%)" % (new_a, old_a, 100 * (new_a - old_a) / old_a if old_a else 0))
        if old_a and abs(new_a - old_a) > area_tol * old_a:
            probs.append("region land %.6f sq deg vs base %.6f (over %g)" % (new_a, old_a, area_tol))
    elif not test:
        probs.append("--check needs --base (the land outside the regions is compared with the base's)")
    pin = st.get("pin")
    if pin and index["tier1"]["sha256"] != pin:
        probs.append("tier-1 sha %s is not the pin %s" % (index["tier1"]["sha256"][:12], pin[:12]))
    for p in probs:
        log("PROBLEM: " + p)
    log("check %s: %s" % (set_name, "ok" if not probs else "%d problems" % len(probs)))
    return probs


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--set", choices=sorted(SETS), default="v6")
    ap.add_argument("--base", help="the base set's directory (fetched with --fetch)")
    ap.add_argument("--src", help="the extracts' directory (fetched with --fetch)")
    ap.add_argument("--fetch", action="store_true")
    ap.add_argument("--out")
    ap.add_argument("--check", metavar="DIR")
    ap.add_argument("--upload", metavar="PREFIX")
    ap.add_argument("--replace", action="store_true")
    ap.add_argument("--allow-provisional", action="store_true", help="a laptop build from the laptop's manifest (never uploaded)")
    a = ap.parse_args(argv)
    st = SETS[a.set]
    if a.check:
        return 1 if check(a.set, a.check, base_dir=a.base) else 0
    if a.upload:
        if not a.out:
            ap.error("--upload needs --out")
        if a.upload.strip("/") != "static/coast/" + a.set:
            print("refusing to upload set %s under %r (its prefix is static/coast/%s)" % (a.set, a.upload, a.set))
            return 1
        if provisional(st["regions"]):
            print("refusing to upload a build from a provisional manifest %s" % provisional(st["regions"]))
            return 1
        if not a.base or check(a.set, a.out, base_dir=a.base):
            print("refusing to upload a directory that fails --check (with --base)")
            return 1
        index = json.load(open(os.path.join(a.out, "index.json")))
        if not st.get("pin") or index["tier1"]["sha256"] != st["pin"]:
            print("refusing to upload a build whose tier-1 hash is not the set's pin")
            return 1
        return 0 if BC.upload(a.out, a.upload.strip("/"), replace=a.replace,
                              license_file=os.path.join(a.out, "LICENSE.txt")) else 1
    if not (a.base and a.src and a.out):
        ap.error("--base, --src and --out are required to build")
    if a.fetch:
        if not os.path.exists(os.path.join(a.base, "index.json")):
            fetch_base(st["base"], a.base)
        fetch_extracts(st["regions"], a.src)
    build(a.set, a.base, a.src, a.out, allow_provisional=a.allow_provisional)
    return 1 if check(a.set, a.out, base_dir=a.base) else 0


if __name__ == "__main__":
    sys.exit(main())
