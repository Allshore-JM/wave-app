"""Inputs of the vector coast sets (plan section 118; build_coast_vec.py): the region polygons and the frozen shoreline
extracts.

  region   (laptop, once per region; the output is committed and pinned by sha256 in build_coast_vec.REGIONS)
           python tools/coast/coast_vec_prep.py region --region ie --ne ne_10m_admin_0_countries.geojson
           -> tools/coast/region_<name>.json: one lon/lat ring (q = 1e5 integers, counter-clockwise, no holes).
           "ie" = the island of Ireland: Natural Earth 10 m (public domain) Ireland + the United Kingdom's parts nearer
           Northern Ireland than Great Britain, grown 20 km into the sea (the Skelligs, Tearaght, Inishtrahull and Tory
           lie 9-13 km out), less Great Britain's land grown 9 km (Kintyre - Torr Head is about 19 km). OpenStreetMap
           Foundation, Regional Cuts guideline (2014-06-06): a clear boundary, no holes, at least a country (here the
           Republic of Ireland and Northern Ireland, one of the four countries of the United Kingdom).
  extract  (a runner, once per release: coast-build.yml set osm-land-<n>-<region>; mirrored and pinned in mirror_<source>.json)
           python tools/coast/coast_vec_prep.py extract --region ie --osm land-polygons-split-4326.zip --out DIR
           -> DIR/osm_land_<name>.wkb.gz: the OpenStreetMap land polygons (osmdata.openstreetmap.de, OSMCoastline,
           split 1-degree pieces, ODbL) meeting the region, unioned (the pieces overlap slightly at the 1-degree lines),
           cut to the region; + DIR/NOTICE.txt (ODbL) + DIR/extract.json (the zip's size and sha256, the data date from
           its README, counts).
  mirror   (the same runner job, only with the owner's go-ahead) python tools/coast/coast_vec_prep.py mirror --dir DIR
           --prefix static/coast-src/osm-land-1: the extract, NOTICE.txt and extract.json under the prefix (immutable
           caching; a key already there is never overwritten: a new extract goes under a new prefix), read back by
           sha256. R2 env as build_coast.py.
Needs numpy, shapely; region: pyproj; extract: pyshp; mirror: boto3.
"""
import argparse
import gzip
import hashlib
import io
import json
import os
import re
import sys
import zipfile

import numpy as np
import shapely
from shapely.geometry import box as sbox, shape

HERE = os.path.dirname(os.path.abspath(__file__))
Q = 100000
REGION_FORMAT = "coast-region-v1"
REGION_DEFS = {
    "ie": dict(title="the island of Ireland (Republic of Ireland and Northern Ireland)", crs="EPSG:2157",
               grow_km=20.0, other_km=9.0, box=(-11.2, 51.0, -4.9, 55.8)),
    # Great Britain = England, Scotland and Wales with all their islands (the rest of the United Kingdom: Northern Ireland
    # is in "ie"). The Isle of Man and the Channel Islands are Crown Dependencies, not the United Kingdom: they stay GSHHG.
    "gb": dict(title="Great Britain (England, Scotland and Wales: the United Kingdom without Northern Ireland)",
               crs="EPSG:27700", grow_km=20.0, other_km=9.0, box=(-14.5, 49.0, 2.5, 61.5),
               others=("IMN", "JEY", "GGY", "FRA", "BEL", "NLD", "FRO"), not_in="ie",
               # British islands the Natural Earth land misses (more than grow_km from it, or, Rockall, a polygon of no
               # area): step 1 of v7 listed the OpenStreetMap land left outside the region, and the GSHHG land its line cut
               # (Berneray at Barra Head, ~19 km from the Natural Earth Barra). Each point grown as the rest.
               islands=(("Rockall", -13.6872, 57.5965), ("North Rona", -5.8230, 59.1251),
                        ("Sula Sgeir", -6.1559, 59.0958), ("Sule Skerry", -4.4075, 59.0851),
                        ("Sule Stack", -4.5063, 59.0240), ("Flannan Isles", -7.5908, 58.2881),
                        ("Dubh Artach", -6.6433, 56.1316), ("The Smalls", -5.6692, 51.7206),
                        ("Berneray, Barra Isles", -7.6450, 56.7850))),
}
NOTICE = """OpenStreetMap land polygons for {title}, cut from osmdata.openstreetmap.de's land-polygons-split-4326
(OSMCoastline), data date {date}.

Copyright OpenStreetMap contributors. This extract is available under the Open Database License (ODbL) 1.0:
https://www.openstreetmap.org/copyright and https://opendatacommons.org/licenses/odbl/1-0/

Made by allshoresurf.com (tools/coast/coast_vec_prep.py extract): the pieces meeting the region unioned and cut to the
region polygon (tools/coast/region_{name}.json).
"""


def ring_from_file(path):
    """(name, shapely Polygon or MultiPolygon, sha256 of the file) of a committed region file: "ring" (one shell) or
    "rings" (several disjoint shells: a country's outlying islands, Great Britain's St Kilda and Rockall); refuses holes,
    a bad ring or shells that meet."""
    raw = open(path, "rb").read()
    d = json.loads(raw.decode("utf-8"))
    one, many = isinstance(d.get("ring"), list), isinstance(d.get("rings"), list)
    if d.get("format") != REGION_FORMAT or d.get("q") != Q or one == many:
        raise ValueError("%s: not a %s file" % (path, REGION_FORMAT))
    if d.get("holes"):
        raise ValueError("%s: a region has no holes (Regional Cuts guideline)" % path)
    shells = []
    for r in ([d["ring"]] if one else d["rings"]):
        p = shapely.Polygon(np.asarray(r, np.float64) / Q)
        if not p.is_valid or p.area <= 0 or not shapely.is_ccw(p.exterior):
            raise ValueError("%s: a ring is not a valid counter-clockwise polygon" % path)
        shells.append(p)
    if one:
        return d["name"], shells[0], hashlib.sha256(raw).hexdigest()
    if not shells:
        raise ValueError("%s: no rings" % path)
    mp = shapely.MultiPolygon(shells)
    if not mp.is_valid:
        raise ValueError("%s: the rings meet or overlap" % path)
    return d["name"], mp, hashlib.sha256(raw).hexdigest()


def make_region(name, ne_path, out_path):
    from pyproj import Transformer
    df = REGION_DEFS[name]
    ne = json.load(open(ne_path, encoding="utf-8"))

    def country(a3):
        for f in ne["features"]:
            p = f["properties"]
            if p.get("ADM0_A3") == a3 or p.get("ISO_A3") == a3:
                return shape(f["geometry"])
        raise KeyError(a3)
    if name not in ("ie", "gb"):
        raise ValueError("no recipe for region %r" % name)
    ie, uk = country("IRL"), country("GBR")
    uk_parts = list(getattr(uk, "geoms", [uk]))
    ni_main = max((p for p in uk_parts if p.distance(ie) < 1e-6), key=lambda p: p.area)
    gb_main = max(uk_parts, key=lambda p: p.area)
    ni = [p for p in uk_parts if p.distance(ni_main) < p.distance(gb_main)]
    fwd = Transformer.from_crs("EPSG:4326", df["crs"], always_xy=True)
    inv = Transformer.from_crs(df["crs"], "EPSG:4326", always_xy=True)

    def tf(t, g):
        return shapely.transform(g, lambda c: np.column_stack(t.transform(c[:, 0], c[:, 1])))
    if name == "ie":
        gb = [p for p in uk_parts if p not in ni and p.intersects(sbox(-8, 54, -4, 56.5))]
        island = shapely.union_all(list(getattr(ie, "geoms", [ie])) + ni)
        reg = tf(inv, tf(fwd, island).buffer(df["grow_km"] * 1000, quad_segs=64).difference(
            tf(fwd, shapely.union_all(gb)).buffer(df["other_km"] * 1000, quad_segs=64)))
        made_from = ("Natural Earth 10 m admin-0 countries (public domain): IRL + the GBR parts nearer Northern "
                     "Ireland than Great Britain, grown %g km (%s), less Great Britain grown %g km"
                     % (df["grow_km"], df["crs"], df["other_km"]))
    else:
        gb = [p for p in uk_parts if p not in ni]
        extra = [shapely.Point(lon, lat) for _, lon, lat in df["islands"]]
        others = shapely.union_all([country(a3) for a3 in df["others"]])
        _, not_in, _ = ring_from_file(os.path.join(HERE, "region_%s.json" % df["not_in"]))
        reg = tf(inv, tf(fwd, shapely.union_all(gb + extra)).buffer(df["grow_km"] * 1000, quad_segs=64).difference(
            tf(fwd, others).buffer(df["other_km"] * 1000, quad_segs=64)))
        # never overlaps the other region: cut 1e-4 deg (~10 m) clear of it, so rounding to q cannot make them meet
        # (no land lies near that line: the ie region stops other_km short of Great Britain)
        reg = reg.difference(not_in.buffer(1e-4, quad_segs=8))
        # sea the grown islands close round (the Sea of the Hebrides, the Minch) joins the region: no holes; a hole
        # holding another country's land or the other region would be refused
        filled = []
        for p in getattr(reg, "geoms", [reg]):
            for h in p.interiors:
                hp = shapely.Polygon(h)
                if hp.intersects(others) or hp.intersection(not_in).area > 0:
                    raise ValueError("region %s: a hole at %s holds other land" % (name, hp.representative_point()))
            filled.append(shapely.Polygon(p.exterior))
        reg = shapely.union_all(filled)
        made_from = ("Natural Earth 10 m admin-0 countries (public domain): the GBR parts nearer Great Britain than "
                     "Northern Ireland + %d outlying islands (%s), grown %g km (%s), less %s grown %g km, less region "
                     "%s" % (len(extra), ", ".join(n for n, _, _ in df["islands"]) or "none", df["grow_km"], df["crs"],
                             " ".join(df["others"]), df["other_km"], df["not_in"]))
    parts = list(getattr(reg, "geoms", [reg]))
    if reg.geom_type not in ("Polygon", "MultiPolygon") or any(p.interiors for p in parts) or (name == "ie" and len(parts) > 1):
        # G85 P3-12: shells without holes (ie: one ring), or the recipe is wrong
        raise ValueError("region %s is not polygons without holes (%s, %d parts, %d holes)" % (
            name, reg.geom_type, len(parts), sum(len(p.interiors) for p in parts)))
    rings = [np.rint(np.asarray(shapely.orient_polygons(p).exterior.coords)[:-1] * Q).astype(np.int64).tolist()
             for p in sorted(parts, key=lambda p: (-p.area, p.bounds))]
    if not sbox(*df["box"]).contains(reg):
        raise ValueError("region %s reaches outside its read box %s" % (name, df["box"]))
    doc = {"format": REGION_FORMAT, "name": name, "title": df["title"], "q": Q, "made_from": made_from}
    doc.update({"ring": rings[0]} if name == "ie" else {"rings": rings})
    ring = rings[0]
    with open(out_path, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(doc, fh, separators=(",", ":"))
        fh.write("\n")
    _, p, sha = ring_from_file(out_path)
    if df.get("not_in") and p.intersects(ring_from_file(os.path.join(HERE, "region_%s.json" % df["not_in"]))[1]):
        raise ValueError("region %s meets region %s" % (name, df["not_in"]))
    print("region %s: %d vertices, bounds %s, sha256 %s" % (name, len(ring), [round(v, 3) for v in p.bounds], sha))
    return sha


def extract(name, region_path, osm_zip, out_dir):
    import shapefile
    rname, region, rsha = ring_from_file(region_path)
    if rname != name:
        raise ValueError("%s holds region %r, not %r" % (region_path, rname, name))
    os.makedirs(out_dir, exist_ok=True)
    h = hashlib.sha256()
    with open(osm_zip, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    z = zipfile.ZipFile(osm_zip)
    root = "land-polygons-split-4326/"
    readme = z.read(root + "README.txt").decode("utf-8", "replace")
    m = re.search(r"Date of the data used is (\S+)", readme)
    date = m.group(1) if m else "unknown"
    if "Open Database License" not in readme:
        raise ValueError("the zip's README does not name the ODbL")
    shp = io.BytesIO(z.read(root + "land_polygons.shp"))
    shx = io.BytesIO(z.read(root + "land_polygons.shx"))
    dbf = io.BytesIO(z.read(root + "land_polygons.dbf"))
    sf = shapefile.Reader(shp=shp, shx=shx, dbf=dbf)
    polys, n = [], 0
    for s in sf.iterShapes(bbox=list(region.bounds)):
        n += 1
        g = shape(s.__geo_interface__)
        if not g.is_valid:
            g = shapely.make_valid(g)
        parts = [p for p in getattr(g, "geoms", [g]) if p.geom_type in ("Polygon", "MultiPolygon")]
        g = shapely.union_all(parts) if parts else shapely.MultiPolygon()
        if not g.is_empty and g.intersects(region):        # G85 P3-13: polygon parts only (make_valid may add lines)
            polys.append(g)
    land = shapely.union_all(polys).intersection(region)
    land = shapely.normalize(land)
    wkb = shapely.to_wkb(land, byte_order=1)
    gz = gzip.compress(wkb, compresslevel=9, mtime=0)
    fn = "osm_land_%s.wkb.gz" % name
    open(os.path.join(out_dir, fn), "wb").write(gz)
    open(os.path.join(out_dir, "NOTICE.txt"), "w", encoding="utf-8", newline="\n").write(
        NOTICE.format(title=REGION_DEFS[name]["title"], date=date, name=name))
    info = {"region": name, "region_sha256": rsha, "osm_zip_bytes": os.path.getsize(osm_zip), "osm_zip_sha256": h.hexdigest(),
            "osm_date": date, "pieces_read": n, "pieces_used": len(polys),
            "polygons": len(getattr(land, "geoms", [land])), "vertices": int(shapely.get_num_coordinates(land)),
            "file": fn, "bytes": len(gz), "sha256": hashlib.sha256(gz).hexdigest(),
            "versions": {"shapely": shapely.__version__, "numpy": np.__version__}}
    json.dump(info, open(os.path.join(out_dir, "extract.json"), "w"), indent=1, sort_keys=True)
    print(json.dumps(info, sort_keys=True))
    return info


def mirror(src_dir, prefix, s3=None, bucket=None):
    """Upload src_dir's extract files under prefix/; refuses any key that exists. -> the uploaded keys."""
    if not re.fullmatch(r"static/coast-src/osm-land-[0-9]+", prefix):            # G85 P3-6: no "..", nothing else
        raise ValueError("mirror prefix must be static/coast-src/osm-land-<n>")
    sys.path.insert(0, HERE)
    import build_coast as BC
    s3 = s3 or BC.r2_client()
    bucket = bucket or os.environ["R2_BUCKET"]
    info = json.load(open(os.path.join(src_dir, "extract.json")))
    import build_coast_vec as V
    want = V.SOURCES.get((V.REGIONS.get(info.get("region")) or {}).get("source"), {}).get("prefix")
    if want != prefix:                                    # a region's extract goes under its own source's prefix only
        raise ValueError("the extract of region %r belongs under %s, not %s" % (info.get("region"), want, prefix))
    if info.get("region_sha256") != V.REGIONS[info["region"]]["sha256"]:      # cut from the pinned region file (G86 P3-3)
        raise ValueError("the extract was cut from region file %s, not the pinned one" % str(info.get("region_sha256"))[:12])
    files = [info["file"], "NOTICE.txt", "extract.json"]
    for fn in files:
        try:
            s3.head_object(Bucket=bucket, Key="%s/%s" % (prefix, fn))
        except Exception as exc:                          # noqa: BLE001
            code = getattr(exc, "response", {}).get("Error", {}).get("Code", "")
            if str(code) in ("404", "NoSuchKey", "NotFound"):
                continue
            raise
        raise RuntimeError("refusing: %s/%s already exists (use a new prefix)" % (prefix, fn))
    types = {".gz": "application/gzip", ".txt": "text/plain; charset=utf-8", ".json": "application/json"}
    done = []
    for fn in files:
        body = open(os.path.join(src_dir, fn), "rb").read()
        key = "%s/%s" % (prefix, fn)
        s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType=types[os.path.splitext(fn)[1]],
                      CacheControl="public, max-age=31536000, immutable", IfNoneMatch="*")   # never overwrite, server side too
        back = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        if hashlib.sha256(back).hexdigest() != hashlib.sha256(body).hexdigest():
            raise RuntimeError("%s read back differs" % key)
        done.append(key)
        print("mirrored %s (%d bytes, sha256 %s)" % (key, len(body), hashlib.sha256(body).hexdigest()))
    return done


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("region")
    r.add_argument("--region", required=True, choices=sorted(REGION_DEFS))
    r.add_argument("--ne", required=True, help="ne_10m_admin_0_countries.geojson")
    r.add_argument("--out", help="default tools/coast/region_<name>.json")
    e = sub.add_parser("extract")
    e.add_argument("--region", required=True, choices=sorted(REGION_DEFS))
    e.add_argument("--osm", required=True, help="land-polygons-split-4326.zip")
    e.add_argument("--out", required=True)
    mi = sub.add_parser("mirror")
    mi.add_argument("--dir", required=True)
    mi.add_argument("--prefix", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "mirror":
        mirror(a.dir, a.prefix)
        return 0
    if a.cmd == "region":
        make_region(a.region, a.ne, a.out or os.path.join(HERE, "region_%s.json" % a.region))
    else:
        extract(a.region, os.path.join(HERE, "region_%s.json" % a.region), a.osm, a.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
