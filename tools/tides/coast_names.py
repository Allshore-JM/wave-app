"""Names and time zones of the coast points (plan section 116 round 2; build_coast_points.py uses them).

Names (owner, 2026-11-27: a proper place name, never a surf spot; 2026-11-28: "name by island / sea" where no town is
near), the first rule that applies:

  1. "Off <town>"                   a GeoNames town within OFF_KM (cities1000)
  2. "Off <island>"                 a Natural Earth island (not a group) of at most ISLAND_MAX_KM2 within ISLAND_KM
  3. "<km> km <dir> of <town>"      a town within TOWN_KM
  4. "<feature>"                    a named Natural Earth island group (within ISLAND_KM of its islands) or a bay, gulf,
                                    strait, channel, sound, fjord, inlet or lagoon (within MARINE_KM of it); the
                                    smaller feature first (the Bali Strait before the Indian Ocean's gulfs)
  5. "<km> km <dir> of <town>"      a town within FAR_KM
  6. "Coast <lat>, <lon>"

Every name is unique: "Off X" twice, the nearest keeps it and the others get "<km> km <dir> of X"; an island twice,
"Off X (<dir>)" (the side of the island, from its label point; two on one side: "<km> km <dir> of <town>" by the far
town rule); a feature twice, "<feature> (<km> km <dir> of <town>)" (the town within FAR_KM), else "<feature> (<lat>,
<lon>)"; anything still the same gets its position.

Zones: the civil zone of the point's own coast (its walked Natural Earth spot, from its id: the coast it stands for, so
a point off Java is never given Bali's zone across the strait, G-Land 2026-11-28), else of the moved point itself, else
the live buoys' nearest-civil rule; UTC south of 60 S (the nearest-zone rule names zones a continent away there).

Sources (pinned, sha256-checked, cached beside this file, never committed): Natural Earth (public domain) @ NE_COMMIT
ne_10m_geography_regions_polys (islands: the section 115 rules and spellings of tools/places/build_islands.py) and
ne_10m_geography_marine_polys.
"""
import hashlib
import json
import math
import os
import sys
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.normpath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "tools", "places"))
import build_islands as BI  # noqa: E402

NE_COMMIT = "ca96624a56bd078437bca8184e78163e5039ad19"
NE_BASE = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/%s/geojson/" % NE_COMMIT
REGIONS = ("ne_10m_geography_regions_polys.geojson", BI.NE_SHA256)
MARINE = ("ne_10m_geography_marine_polys.geojson",
          "53f865e8ffa966cdd402145c82c5cd14ee7ce974cd0eb9a3f59f03a4cfd2d66c")
OFF_KM = 15.0                 # "Off <town>"
ISLAND_KM = 10.0              # "Off <island>": the island's edge this near
ISLAND_MAX_KM2 = 20000.0      # a larger island (Java, Borneo, Timor) is no name for a point off it
TOWN_KM = 50.0                # "<km> km <dir> of <town>" before a feature's name
MARINE_KM = 5.0               # a point 1.5 km off the real shore can lie just outside Natural Earth's marine polygon
FAR_KM = 300.0                # "<km> km <dir> of <town>" after a feature's name
REGIONAL_GROUPS = frozenset(("Greater Sunda Islands", "Lesser Sunda Islands", "Maluku Islands", "Greater Antilles",
                             "Lesser Antilles", "Caroline Islands"))   # a region, not a place: no name for a point
MARINE_CLASSES = ("bay", "gulf", "strait", "channel", "sound", "fjord", "inlet", "lagoon")
DIRS = ("N", "NE", "E", "SE", "S", "SW", "W", "NW")


def ne_file(spec):
    """The pinned Natural Earth file's bytes (downloaded once beside this file, sha256 checked)."""
    name, sha = spec
    path = os.path.join(HERE, "." + name)
    if not os.path.exists(path):
        print("downloading", NE_BASE + name)
        req = urllib.request.Request(NE_BASE + name, headers={"User-Agent": "allshoresurf.com tools"})
        with urllib.request.urlopen(req, timeout=300) as r:
            body = r.read()
        if hashlib.sha256(body).hexdigest() != sha:
            raise SystemExit("%s is not the pinned file (sha256)" % name)
        with open(path, "wb") as fh:
            fh.write(body)
    with open(path, "rb") as fh:
        body = fh.read()
    if hashlib.sha256(body).hexdigest() != sha:
        raise SystemExit("%s is not the pinned file (sha256)" % path)
    return body


def bearing(lat1, lon1, lat2, lon2):
    """The 8-wind direction from point 1 to point 2."""
    y = math.sin(math.radians(lon2 - lon1)) * math.cos(math.radians(lat2))
    x = (math.cos(math.radians(lat1)) * math.sin(math.radians(lat2))
         - math.sin(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.cos(math.radians(lon2 - lon1)))
    return DIRS[int(((math.degrees(math.atan2(y, x)) + 360.0) % 360.0 + 22.5) // 45) % 8]


class Features:
    """Named polygons (label, kind, area km2, label lat, label lon, shapely geometry): kind "island", "group" or
    "marine"; near(lat, lon) -> [(km to the edge, 0 inside), feature] within each kind's reach."""

    def __init__(self, feats):
        import shapely
        self.feats = feats
        self.tree = shapely.STRtree([f[5] for f in feats])

    def near(self, lat, lon, kinds, reach_km):
        import shapely
        from shapely.geometry import Point
        dlat = reach_km / 111.2
        dlon = reach_km / (111.2 * max(0.05, math.cos(math.radians(lat))))
        k = math.cos(math.radians(lat))
        here = Point(0.0, 0.0)
        best = {}
        # G84-6: a box over the date line is asked again shifted a turn, so an island just across it is found
        for lon0 in [lon] + [lon + s for s in (-360.0, 360.0) if -180.0 <= lon + s + math.copysign(dlon, -s) <= 180.0]:
            box = shapely.box(lon0 - dlon, lat - dlat, lon0 + dlon, lat + dlat)
            for i in self.tree.query(box):
                f = self.feats[int(i)]
                if f[1] not in kinds:
                    continue
                g = shapely.transform(f[5].intersection(box), lambda xy, o=lon0: ((xy - (o, lat)) * (111.2 * k, 111.2)))
                if g.is_empty:
                    continue
                d = 0.0 if g.contains(here) else g.distance(here)
                if d <= reach_km and d < best.get(int(i), (float("inf"),))[0]:
                    best[int(i)] = (d, f)
        return sorted(best.values(), key=lambda x: (x[0], x[1][2], x[1][0]))


def load_features(regions=None, marine=None):
    """Features from the pinned Natural Earth files: the islands and groups as tools/places/build_islands.py keeps
    them (its spellings, its left-out lists; a name repeating a country is kept here: it names an island), and the
    marine areas of MARINE_CLASSES with a name."""
    from shapely.geometry import shape
    regions = json.loads((regions or ne_file(REGIONS)).decode("utf-8"))
    marine = json.loads((marine or ne_file(MARINE)).decode("utf-8"))
    feats = []
    for f in regions["features"]:
        p = f["properties"]
        if p.get("FEATURECLA") not in BI.CLASSES or p["NAME"] in BI.SKIP or p["NAME"] in BI.NOT_ISLANDS:
            continue
        en = BI.english(p)
        label = BI.NAME_FIXES.get(en, en)
        kind = "group" if BI.kind_of(label) == 0 else "island"
        area = BI.geometry_area_km2(f["geometry"])
        if (kind == "island" and area > ISLAND_MAX_KM2) or label in REGIONAL_GROUPS:
            continue
        lon, lat = BI.label_point(f["geometry"])
        feats.append((label, kind, area, lat, lon, shape(f["geometry"]).buffer(0)))
    for f in marine["features"]:
        p = f["properties"]
        name = (p.get("name_en") or p.get("name") or "").strip()
        if p.get("featurecla") not in MARINE_CLASSES or not name:
            continue
        g = shape(f["geometry"]).buffer(0)
        area = BI.geometry_area_km2(f["geometry"])
        c = g.representative_point()
        feats.append((name, "marine", area, c.y, c.x, g))
    return Features(feats)


def first_name(lat, lon, town_at, feats):
    """(kind, name parts) by the module's rules 1-6: ("off", town, km), ("island", feature, km), ("town", km, town),
    ("feature", feature), ("coords",). town_at(lat, lon, km) -> (km, (lat, lon, name, ...)) of the nearest town within
    km, or None."""
    town = town_at(lat, lon, TOWN_KM)
    isl = feats.near(lat, lon, ("island",), ISLAND_KM) if feats else []
    if town and town[0] <= OFF_KM:
        return ("off", town[1], town[0])
    if isl:
        return ("island", isl[0][1], isl[0][0])
    if town:
        return ("town", town[0], town[1])
    if feats:
        cand = feats.near(lat, lon, ("group",), ISLAND_KM) + feats.near(lat, lon, ("marine",), MARINE_KM)
        if cand:
            return ("feature", min(cand, key=lambda x: (x[1][2], x[1][0]))[1])
    got = town_at(lat, lon, FAR_KM)
    if got:
        return ("town", got[0], got[1])
    return ("coords",)


def names(points, town_at, feats):
    """{id: name} for [(id, lat, lon), ...]: unique names by the module's rules (town_at: first_name's)."""
    out, groups = {}, {}
    for pid, lat, lon in points:
        r = first_name(lat, lon, town_at, feats)
        if r[0] == "off":
            out[pid] = "Off %s" % r[1][2]
            groups.setdefault(("off", out[pid]), []).append((r[2], pid, lat, lon, r[1]))
        elif r[0] == "island":
            out[pid] = "Off %s" % r[1][0]
            groups.setdefault(("island", out[pid]), []).append((r[2], pid, lat, lon, r[1]))
        elif r[0] == "town":
            d, p = r[1], r[2]
            out[pid] = "%d km %s of %s" % (max(1, int(round(d))), bearing(p[0], p[1], lat, lon), p[2])
        elif r[0] == "feature":
            out[pid] = r[1][0]
            groups.setdefault(("feature", out[pid]), []).append((0.0, pid, lat, lon, r[1]))
        else:
            out[pid] = "Coast %.2f, %.2f" % (lat, lon)
    for (kind, name), group in groups.items():
        if len(group) < 2:
            continue
        group.sort(key=lambda g: (g[0], g[1]))
        for d, pid, lat, lon, f in (group[1:] if kind != "feature" else group):
            if kind == "off":
                out[pid] = "%d km %s of %s" % (max(1, int(round(d))), bearing(f[0], f[1], lat, lon), f[2])
            elif kind == "island":
                out[pid] = "Off %s (%s)" % (f[0], bearing(f[3], f[4], lat, lon))
            else:
                got = town_at(lat, lon, FAR_KM)
                out[pid] = ("%s (%d km %s of %s)" % (name, max(1, int(round(got[0]))), bearing(got[1][0], got[1][1], lat, lon),
                                                     got[1][2]) if got else "%s (%.2f, %.2f)" % (name, lat, lon))
        if kind == "island":                           # the first of the island's points takes its side too when any
            d, pid, lat, lon, f = group[0]             # other has it (two "Off Siberut (NW)" never stand beside a bare one)
            out[pid] = "Off %s (%s)" % (f[0], bearing(f[3], f[4], lat, lon))
            sides = {}
            for d, pid, lat, lon, f in group:
                sides.setdefault(out[pid], []).append((d, pid, lat, lon))
            for same in sides.values():                # two on one side: the farther ones by the far town rule
                for d, pid, lat, lon in sorted(same)[1:]:
                    got = town_at(lat, lon, FAR_KM)
                    if got:
                        out[pid] = "%d km %s of %s" % (max(1, int(round(got[0]))), bearing(got[1][0], got[1][1], lat, lon),
                                                       got[1][2])
    seen = {}
    pos = {pid: (la, lo) for pid, la, lo in points}
    for pid in sorted(out):                            # anything still the same (two points one km apart): its position
        if out[pid] in seen:
            out[pid] = "%s (%.2f, %.2f)" % (out[pid], pos[pid][0], pos[pid][1])
        seen[out[pid]] = pid
    return out


def walked_spot(pid):
    """The walked Natural Earth spot a coast point's id was made from (build_coast_points.point_id, 1/100 degree)."""
    s = pid.split(":c", 1)[1]
    return int(s[:5]) / 100.0 - 90.0, (int(s[5:]) / 100.0) % 360.0 - 180.0


def zone(pid, lat, lon, lookup, nearest_civil):
    """The point's zone: its own coast's civil zone, else the moved point's, else nearest_civil(lat, lon); UTC south of
    60 S. lookup(lat, lon) -> a zone name or None (timezonefinder: "Etc/..." at sea)."""
    if lat < -60.0:
        return "UTC"
    for la, lo in (walked_spot(pid), (lat, lon)):
        z = lookup(la, lo)
        if z and not z.startswith("Etc/"):
            return z
    return nearest_civil(lat, lon)
