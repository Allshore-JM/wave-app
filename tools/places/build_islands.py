"""Island names for the map (plan section 115), built from Natural Earth's geography regions (Island, Island group).

Writes static_ui/islands.json, a small UI asset the page serves beside countries.json (no bucket prefix):

  {"format": "islands-v1", "source": {...}, "license": ..., "rules": ..., "count": N,
   "islands": [[label, lat, lon, start10, end10, kind], ...]}

  label    the English name (Natural Earth's NAME_EN, else NAME), then NAME_FIXES: the formal spelling with its local
           diacritics where the formal English name has them (Hawaiian ʻokina and kahakō: Oʻahu, Lānaʻi; Honshū;
           Galápagos), Natural Earth's wrong or odd English names corrected; a label longer than WRAP_CHARS is cut onto
           two lines as the country names are
  lat/lon  the label point: the pole of inaccessibility of the feature's largest polygon (so a crescent island's name
           sits on land; a group's polygon is its hull), degrees, 3 decimals
  start10  the map zoom (x 10, absolute) from which the name shows: Natural Earth's MIN_LABEL (owner, 2026-11-28)
  end10    the map zoom (x 10) from which it has gone: once the island (or the group's hull) is about END_PX across on
           screen, at least MIN_SPAN10 after it came, never after END_CAP10
  kind     0 an island group (drawn in letter-spaced capitals), 1 an island (owner: white italic for both)

Left out (owner, 2026-11-28): a name that repeats a country label (static_ui/countries.json, or ALIAS_DUPES), the
ocean-wide regions (SKIP), and features that are not islands (NOT_ISLANDS). Kahoʻolawe, missing from Natural Earth, is
added (ADD). Two records with one label within DUPE_KM of each other are one (the larger is kept).

More islands (plan section 117, owner 2026-11-28: "numerous small pacific islands without names", worldwide): the
committed Wikidata snapshot (tools/places/islands_wikidata.json, CC0, from fetch_islands_wikidata.py; pinned WD_SHA256)
adds every sea island of WD_MIN_KM2 or more and every atoll, after Natural Earth's names:
  - label: Wikidata's English label (a ", qualifier" dropped, a lower-case generic word capitalised), WD_NAME_FIXES;
    left out: WD_SKIP_RE / WD_SKIP_NAMES, a label (or its base: "Taiwan Island") repeating a country
  - left out: a point inside the largest part of one of Natural Earth's single islands (the same island or an islet of
    it; a point in another part is another island), a lake or river island (inside a land polygon of the country
    polygons more than LAND_RATIO times its area and not within reach of that polygon's sea coast), a name whose base
    ("Atoll", "Island" ... dropped) is already given within WD_DUPE_KM (WD_GROUP_DUPE_KM against a group), a record
    within WD_NEAR_KM of a kept one of a like area (the same island under another label), WD_SKIP_QIDS / WD_SKIP_DELTA
  - area: Wikidata's, but the land polygon's where Wikidata's is over AREA_TRUST times it; for an island in no land
    polygon (60 S - 75 N, not an atoll), checked against a polygon within AREA_NEAR_KM that is plausibly the island
    itself, else at most AREA_AT_SEA_MAX; an atoll without an area counts WD_ATOLL_KM2
  - start10 by area (WD_TIERS), one tier sooner when no other named island lies within ISOLATED_KM; end10 as above
Long labels are cut onto two lines by island_wrap (no break after a one- or two-letter word, a "/" is a break).

Records are sorted by area (largest first; a group by its outline's), then label: the order the map places them in, so a
large island's name is never crowded out by an islet's (G84 B-2, owner: "largest first, islets yield").

Usage:
  python tools/places/build_islands.py --ne ne_10m_geography_regions_polys.geojson --land ne_10m_admin_0_countries.geojson \
         --out static_ui/islands.json
  python tools/places/build_islands.py --check static_ui/islands.json [--ne ... --land ...]
         (with --ne: the file must equal a rebuild byte for byte)
The source file: https://raw.githubusercontent.com/nvkelso/natural-earth-vector/<NE_COMMIT>/geojson/<NE_FILE>
"""
import argparse
import hashlib
import heapq
import json
import math
import os
import re
import sys
import unicodedata

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_countries import NE_COMMIT, M_PER_PX_Z0, END_PX, MIN_SPAN10, WRAP_CHARS, geometry_area_km2, wrap  # noqa: E402
from build_countries import NE_FILE as LAND_FILE, NE_SHA256 as LAND_SHA256  # noqa: E402  (the country polygons: land)

FORMAT = "islands-v1"
NE_FILE = "ne_10m_geography_regions_polys.geojson"
NE_SHA256 = "b7b26e50ea917d3696aec87f932def2bf5f890f5770e441d59c162c6f4c92a77"
COUNTRIES = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "static_ui", "countries.json")
CLASSES = ("Island", "Island group")
END_CAP10 = 120                                      # never after zoom 12 (a tiny atoll would otherwise stay to 15)
DUPE_KM = 500

# ---- the Wikidata islands (plan section 117, owner 2026-11-28: sea islands of 1 km2 and up, and every atoll, worldwide)
WD_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "islands_wikidata.json")
WD_FORMAT = "wikidata-islands-v1"
WD_SHA256 = "2972860a9d38a568d93d2937e74af42ac246f2f0fcfb04f886ba1f881da49703"   # the committed snapshot's pin
WD_MIN_KM2 = 1.0
# start (zoom x 10) by area (km2): an island named sooner than Natural Earth names one its size (Natural Earth starts
# nearly every island under 1,000 km2 at 6.0), one tier sooner when it is isolated (no other named island within
# ISOLATED_KM: Easter Island, Wake, Pitcairn ...); an atoll without an area is taken as 10 km2
WD_TIERS = ((1000.0, 50), (100.0, 54), (10.0, 60), (0.0, 67))
WD_ATOLL_KM2 = 10.0
ISOLATED_KM = 300
# a Wikidata island lying inside a land polygon (the country polygons) more than LAND_RATIO times its own area, and
# farther than max(COAST_KM, COAST_K x its size across) from that polygon's sea coast (its outer ring, the borders it
# shares with another country left out), is a lake or river island (Manitoulin, Titicaca's, Majuli): left out. Near the
# sea coast it is a sea island the 10 m land merged into the mainland (Salsette, São Luís, Riesco, Ramree: G84 A-2), when
# it is at least COAST_MIN_KM2 (smaller ones there are mostly river-delta and estuary islands).
LAND_RATIO = 20.0
COAST_KM, COAST_K, COAST_MIN_KM2 = 8.0, 0.75, 20.0
# one name (its base, "Atoll" / "Island" ... dropped) within WD_DUPE_KM is one; WD_GROUP_DUPE_KM when either is a group
# (Midway Atoll beside Midway Islands); and a record within WD_NEAR_KM of a kept one, of a like area (within NEAR_RATIO;
# or either without one), is the same island under another label (Aix Island / Île-d'Aix: G84 A-5, A-6), so distinct
# neighbours (Gili Meno beside Gili Trawangan) stay
WD_DUPE_KM, WD_GROUP_DUPE_KM, WD_NEAR_KM, NEAR_RATIO = 15, 100, 1.0, 2.5
BASE_RE = re.compile(r"\s+(Atoll|Island|Islands|Isles|Isle|Islet|Is\.|Cay|Key|Group)$", re.I)
# an island in no land polygon: Wikidata's area is checked against the polygon within AREA_NEAR_KM that is plausibly the
# island itself (AREA_TRUST times smaller to LAND_RATIO times larger: Lemnos, whose point is in a bay); with none, it is
# too small for the 10 m land and its area is at most AREA_AT_SEA_MAX, below the 10 km2 tier (Roca Partida, a rock given
# 1,126 km2: G84 A-4)
AREA_TRUST, AREA_AT_SEA_MAX, AREA_NEAR_KM = 5.0, 9.99, (3.0, 6.0)
# numbered or bracketed labels, bare generics, two places listed as one ("Howland and Baker Islands", "Nalongo and
# Nupani"; WD_AND_NAMES are one place), and what is not an island's name (a park, a lagoon, a submerged bank)
# (a trailing bracketed qualifier is dropped first; a "/" joins a formal dual name: Campbell Island/Motu Ihupuku)
WD_SKIP_RE = re.compile(r"[0-9()\[\]]|^(Island|Islet|Atoll)$|\b(and|och|et)\b|\b(Park|Reserve|Sanctuary|Conservation|Lagoon|Banks?|"
                        r"Reefs?|Shoals?|Spit|Cape|Point|Area)$|Proteção|Protect|^(Cape|Cabo|Capo|Pointe|Punta|Point|Ponta|Ras|Rt|"
                        r"Estaca|Rock of) (?!.*\bIsland$)", re.I)
WD_AND_NAMES = frozenset(("Pearl and Hermes Atoll", "Lewis and Harris"))
# reefs that are atolls with islands (cays) on them, kept
WD_REEF_NAMES = frozenset(("Glover's Reef", "Lighthouse Reef", "French Frigate Shoals", "Helen Reef"))
# "<country> Island" that is not the country: an Arctic islet; Hong Kong Island, the island, not the territory
WD_KEEP_NAMES = frozenset(("Norway Island", "Hong Kong Island"))
# items left out by Wikidata id (a name others share): river islands of the Columbia, the St Lawrence, the East River
# and the Sacramento-San Joaquin delta, and a second record of an atoll (G84 A-5, A-7)
WD_SKIP_QIDS = frozenset(("Q49670685", "Q116477889", "Q49653253", "Q1199913", "Q4976655", "Q128172", "Q31892920",
                          # second records of one island (Illas Ons beside Ons Island, Inagua the district beside Great Inagua)
                          "Q23994125", "Q1353668",
                          # river-mouth and river islands (owner, G84: saltwater lagoon and estuary islands only): the
                          # Yangtze's Chongming, Changxing and Hengsha, the Mekong's Cù Lao Linh, the Orinoco's Isla
                          # Mariusa, the East River's Rikers, the St Lawrence's Grosse Isle, Lake Maracaibo's Providencia
                          "Q378223", "Q287380", "Q1834296", "Q32176547", "Q31923973", "Q120119", "Q3117068", "Q5922162",
                          # a Donegal headland filed as an island ("Oileán Ruaidh", 37 km2)
                          "Q7081481"))
# river-delta and inland islands near the coast, an island no more (Wieringen, joined to the mainland in 1924), a salt
# dome and a village, by name (G84 A-2 / A-7: the coast rule lets them through)
WD_SKIP_DELTA = frozenset(("Arga-Muora-Sise", "Richards Island", "Letea Island", "Lulu Island", "Isla Calero", "Guanzhou",
                           "Södertörn", "Wieringen", "Avery Island", "Kodiyampalayam", "Borgo San Giovanni",
                           "Isla del Trocadero"))
# names left out by hand: Orkney's and Shetland's "Mainland" (their groups are named), Taiwan's old name, a peninsula
# and a headland filed as islands, two items whose area is wrong by far (an islet off Ibiza given 1.67 million km2), and
# the lake and river islands the land test misses because the 10 m land draws them as their own polygons (owner: sea
# islands only; Wikidata's own lake / river island classes were checked and mark sea islands too, so they are not used)
WD_SKIP_NAMES = frozenset(("Mainland", "Formosa", "North Jutlandic Island", "Kaliakra", "Illa des Bosc", "Islets of Porto Santo",
                           # Åland's main island (the country name names it, as "Mauritius" in ALIAS_DUPES)
                           "Fasta Åland",
                           # river and lake islands
                           "Manhattan", "Randalls Island", "Île Jésus", "Île Perrot", "Île Bizard", "Île des Soeurs",
                           "Île Notre-Dame", "Île Dowker", "Ilha Grande do Gurupá", "Santay Island", "Changzhou Island",
                           "Juncal Island", "Brazilian Island", "Rhinplate", "Moose Factory Island", "Likoma Island",
                           "Island of Montreal", "Island of Venice"))
GENERIC_RE = re.compile(r"\b(island|islands|islet|atoll|île|îles|isla)\b")   # a generic word written in lower case
# Wikidata English label -> the formal name (as NAME_FIXES); a build refuses a key that matches no item
WD_NAME_FIXES = {
    # Samoan ʻokina (U+02BB)
    "Nu'ulopa": "Nuʻulopa", "Nu'utele": "Nuʻutele",
    # a qualifier run into the label
    "Isla San Lorenzo  Baja california Sur": "Isla San Lorenzo",
    # a generic word in another language (G84 A-10)
    "Kõinastu laid": "Kõinastu", "Hovgaard Ø": "Hovgaard Island", "Ostrov Perlamutrovyy": "Perlamutrovyy Island",
    "Fasdhūtherē-Atoll": "Fasdhūtherē Atoll",
    # the English or formal form (G84 B-5)
    "Ýdra": "Hydra", "Scyros": "Skyros", "Icaria": "Ikaria", "Atolls d'Entrecasteaux": "D'Entrecasteaux Reefs",
    "Lido di Venezia": "Lido", "Addu Atholh": "Addu Atoll", "Jyddö ön": "Jyddö", "Danoe": "Danö", "Askoe": "Askö",
    "Kurahashi jima": "Kurahashijima", "Mohon Pulau Island": "Mohon Island", "Saint Andrew": "San Andrés",
    "Ile Marc": "Île Marc",
    "Oshima Ōshima": "Oshima-Ōshima",                     # (the name doubled)
    "Atoll d'Ouvéa et Beautemps-Beaupré": "Ouvéa",        # (two atolls listed as one; Ouvéa, the Loyalty Islands)
}
ELISION_RE = re.compile(r"\b([dDlL])[’ʼ‘]")             # French d’ / l’ with a curly quote -> a plain apostrophe

# Ocean-wide regions (owner, 2026-11-28) and NE features that are not islands. Keys are Natural Earth's NAME.
SKIP = frozenset(("POLYNESIA", "MELANESIA", "MICRONESIA", "WEST INDIES", "MALAY ARCHIPELAGO", "BRITISH ISLES",
                  "ARCTIC ARCHIPELAGO"))
NOT_ISLANDS = frozenset(("LABRADOR", "Nova Scotia", "Darien Gap", "Pelopónnisos"))
# Island groups that are a country under another spelling (the label rule catches the exact repeats).
ALIAS_DUPES = frozenset(("ILHAS DE CABO VERDE", "Maldive Islands", "BAHAMA ISLANDS", "Mauritius"))
# English label -> the formal name (diacritics, Natural Earth's wrong or odd NAME_EN). Keys are the label before fixes.
NAME_FIXES = {
    # Hawaiʻi (U+02BB ʻokina, kahakō)
    "Hawaii": "Hawaiʻi", "Oahu": "Oʻahu", "Kauai": "Kauaʻi", "Lanai": "Lānaʻi",
    # Samoa
    "Savai'i": "Savaiʻi",
    # Japan
    "Honshu": "Honshū", "Kyushu": "Kyūshū", "Ryukyu Islands": "Ryūkyū Islands",
    # local diacritics in the English name
    "Galapagos Islands": "Galápagos Islands",
    # Natural Earth's NAME_EN wrong or odd
    "Mainland Tasmania": "Tasmania", "Channel Islands of California": "Channel Islands",
    "Hiva-Oa": "Hiva Oa", "Ua Pu": "Ua Pou", "Tuamotus": "Tuamotu Archipelago", "Chuk-to": "Jeju Island",
    "Ryan Bullard": "Utupua", "Billiton": "Belitung", "Kolepom": "Yos Sudarso Island",
    "Aru Islands Regency": "Aru Islands", "Babuyan Island": "Babuyan Islands", "Whitsunday Island": "Whitsunday Islands",
    "Zanzibar Archipelago": "Zanzibar Island", "Disko Island": "Qeqertarsuaq", "Chuuk Lagoon": "Chuuk",
    "Stewart Island / Rakiura": "Stewart Island/Rakiura",            # the New Zealand Gazetteer form
    "Isla Salas y Gómez": "Salas y Gómez Island",
    # G81 A-4: the English or formal form of a transliterated or abbreviated name
    "Zemlya Georga": "George Land", "Arkticheskiy Institut Islands": "Arctic Institute Islands",
    "Iwo Jima": "Iōtō",                                                # the official name since 2007 (as Honshū)
    "St. Lawrence Island": "Saint Lawrence Island", "St. Matthew Island": "Saint Matthew Island",   # GNIS
}
# The one feature whose NAME_EN names another place: Natural Earth's "Bear Is." (Medvezhyi) says "Batu Islands".
NAME_EN_FIXES = {"Bear Is.": "Bear Islands"}
# Missing from Natural Earth (owner, 2026-11-28): (label, lat, lon, start10, area km2)
ADD = (("Kahoʻolawe", 20.55, -156.61, 54, 116.0),)
# A group is a name that says so; the rest are single islands (Natural Earth files Maui, Tahiti, Viti Levu ... as groups).
GROUP_RE = re.compile(r"\b(Islands|Isles|Archipelago|Group|Chain|Antilles|Shoals)\b")
GROUP_NAMES = frozenset(("Svalbard", "Novaya Zemlya", "Severnaya Zemlya", "Franz Josef Land", "Cyclades",
                         "Outer Hebrides", "Tokelau", "Chuuk", "Azores", "Yap", "New Georgia", "Lofoten", "Vesterålen", "Wallis",
                         "Maluku Islands"))
RULES = ("NE MIN_LABEL start; end %dpx min %d cap %d; wrap %d; dupes within %d km; Wikidata sea islands >= %g km2 + atolls, "
         "start by area %s, isolated %d km one tier sooner, land ratio %g, base dupes %d km"
         % (END_PX, MIN_SPAN10, END_CAP10, WRAP_CHARS, DUPE_KM, WD_MIN_KM2, "/".join("%g:%d" % t for t in WD_TIERS),
            ISOLATED_KM, LAND_RATIO, WD_DUPE_KM))
# (label, kind, start10, end10 range or None): landmarks a build from the pinned file must reproduce
PROBES = [("Hawaiian Islands", 0, 30, (65, 75)), ("Oʻahu", 1, 53, (110, 120)), ("Kahoʻolawe", 1, 54, None),
          ("Maui", 1, 40, None), ("Hawaiʻi", 1, 30, None), ("Lānaʻi", 1, 54, None), ("Sicily", 1, 40, None),
          ("Galápagos Islands", 0, 40, None), ("Canary Islands", 0, 40, None), ("Azores", 0, 40, None), ("Bali", 1, 54, None),
          ("Honshū", 1, 40, None), ("Tahiti", 1, 40, None),
          # the Wikidata islands (plan section 117)
          ("Rarotonga", 1, 60, None), ("Easter Island", 1, 50, None), ("Majuro Atoll", 1, 60, None), ("Funafuti", 1, 67, None),
          ("Vavaʻu", 1, 60, None), ("Kure Atoll", 1, 67, None), ("Laysan", 1, 67, None), ("Wake Island", 1, 60, None),
          ("Lord Howe Island", 1, 54, None), ("Rangiroa", 1, 50, None), ("Kosrae", 1, 54, None), ("Isle of Skye", 1, 50, None),
          ("Salas y Gómez Island", 1, 47, None), ("Stewart Island/Rakiura", 1, 54, None)]
ABSENT = ("Polynesia", "Melanesia", "West Indies", "British Isles", "Japan", "Cuba", "Fiji", "Cape Verde", "Labrador",
          "Oahu", "Hawaii", "Chuk-to",
          "Manhattan", "Taiwan Island", "Singapore Island", "Mainland", "Formosa", "Bora-Bora", "Chuuk Lagoon", "Illa des Bosc",
          "Howland and Baker Islands", "Midway Atoll", "Aitutaki Atoll", "Cape Cod")
COUNT_RANGE = (5600, 5900)


def log(*a):
    print(*a, file=sys.stderr)


def country_labels(path=COUNTRIES):
    """The country labels (unwrapped, lower case) the islands must not repeat."""
    d = json.load(open(path, encoding="utf-8"))
    return {r[0].replace("\n", " ").lower() for r in d["countries"]}


def kind_of(label):
    return 0 if (GROUP_RE.search(label) or label in GROUP_NAMES) else 1


def _ring_dist(x, y, rings):
    """Signed distance from (x, y) to the polygon's rings (positive inside), in the projected plane."""
    inside, best = False, float("inf")
    for ring in rings:
        n = len(ring)
        j = n - 1
        for i in range(n):
            ax, ay = ring[i]
            bx, by = ring[j]
            if (ay > y) != (by > y) and x < (bx - ax) * (y - ay) / (by - ay) + ax:
                inside = not inside
            dx, dy = bx - ax, by - ay
            t = 0.0 if dx == 0 and dy == 0 else max(0.0, min(1.0, ((x - ax) * dx + (y - ay) * dy) / (dx * dx + dy * dy)))
            ex, ey = ax + t * dx - x, ay + t * dy - y
            best = min(best, ex * ex + ey * ey)
            j = i
    return (1 if inside else -1) * math.sqrt(best)


def polylabel(polygon, precision_frac=0.002):
    """The pole of inaccessibility (lon, lat) of a GeoJSON polygon (rings of [lon, lat]): the inside point farthest from
    the edges (Mapbox's polylabel), computed with longitude scaled by cos(latitude) so distances are true."""
    lat0 = sum(p[1] for p in polygon[0]) / len(polygon[0])
    k = math.cos(math.radians(lat0)) or 1e-6
    rings = [[(p[0] * k, p[1]) for p in r] for r in polygon]
    xs, ys = [p[0] for p in rings[0]], [p[1] for p in rings[0]]
    x0, y0, x1, y1 = min(xs), min(ys), max(xs), max(ys)
    size = min(x1 - x0, y1 - y0)
    if size <= 0:
        return polygon[0][0][0], polygon[0][0][1]
    precision = max(size * precision_frac, 1e-5)
    h = size / 2.0
    heap, n = [], 0

    def cell(x, y, hh):
        d = _ring_dist(x, y, rings)
        return (-(d + hh * math.sqrt(2)), n, x, y, hh, d)

    x = x0
    while x < x1:
        y = y0
        while y < y1:
            n += 1
            heapq.heappush(heap, cell(x + h, y + h, h))
            y += size
        x += size
    # the centroid of the outer ring as the first best
    a = cx = cy = 0.0
    r0 = rings[0]
    for i in range(len(r0)):
        ax, ay = r0[i]
        bx, by = r0[i - 1]
        f = ax * by - bx * ay
        cx += (ax + bx) * f
        cy += (ay + by) * f
        a += f * 3
    best = (r0[0][0], r0[0][1], _ring_dist(r0[0][0], r0[0][1], rings))
    if a:
        c = (cx / a, cy / a, _ring_dist(cx / a, cy / a, rings))
        if c[2] > best[2]:
            best = c
    while heap:
        neg_max, _, x, y, hh, d = heapq.heappop(heap)
        if d > best[2]:
            best = (x, y, d)
        if -neg_max - best[2] <= precision:
            continue
        hh /= 2.0
        for ddx in (-hh, hh):
            for ddy in (-hh, hh):
                n += 1
                heapq.heappush(heap, cell(x + ddx, y + ddy, hh))
    return best[0] / k, best[1]


def label_point(geom):
    """The label point of the feature's largest polygon (by area)."""
    polys = geom["coordinates"] if geom["type"] == "MultiPolygon" else [geom["coordinates"]]
    big = max(polys, key=lambda p: geometry_area_km2({"type": "Polygon", "coordinates": p}))
    return polylabel(big)


def end10_of(area, lat, start10):
    """The zoom (x 10) from which the island is about END_PX across, at least MIN_SPAN10 after it came, never after
    END_CAP10."""
    across_m = math.sqrt(max(area, 0.01)) * 1000.0
    z = math.log2(END_PX * M_PER_PX_Z0 * math.cos(math.radians(lat)) / across_m)
    return int(min(END_CAP10, max(math.floor(z * 10 + 1e-9), start10 + MIN_SPAN10)))


class Land:
    """Point-in-land tests against the country polygons: the area (km2) of the smallest polygon holding a point, and a
    point's distance to that polygon's sea coast (its outer ring without the edges it shares with another polygon: the
    land borders). Edges are filed by 0.25-degree latitude band, so a test reads only the edges near it."""
    BAND = 0.25

    def __init__(self, geojson_bytes):
        self.parts = []
        rings = []
        for f in json.loads(geojson_bytes.decode("utf-8"))["features"]:
            g = f["geometry"]
            polys = g["coordinates"] if g["type"] == "MultiPolygon" else [g["coordinates"]]
            for p in polys:
                rings.append(p)
        seen = {}                                            # an edge (rounded, unordered) -> how many rings have it
        for p in rings:
            for i in range(len(p[0]) - 1):
                k = self._key(p[0][i], p[0][i + 1])
                seen[k] = seen.get(k, 0) + 1
        for p in rings:
            xs = [pt[0] for pt in p[0]]
            ys = [pt[1] for pt in p[0]]
            bands, coast = {}, {}
            for r, ring in enumerate(p):
                for i in range(len(ring) - 1):
                    (x1, y1), (x2, y2) = ring[i][:2], ring[i + 1][:2]
                    lo, hi = int(math.floor(min(y1, y2) / self.BAND)), int(math.floor(max(y1, y2) / self.BAND))
                    if y1 != y2:
                        for b in range(lo, hi + 1):
                            bands.setdefault(b, []).append((x1, y1, x2, y2))
                    if r == 0 and seen[self._key(ring[i], ring[i + 1])] == 1:          # the outer ring, not a border
                        for b in range(lo, hi + 1):
                            coast.setdefault(b, []).append((x1, y1, x2, y2))
            area = geometry_area_km2({"type": "Polygon", "coordinates": p})
            self.parts.append((min(xs), min(ys), max(xs), max(ys), area, bands, coast))
        self.index = {}                                      # (floor lat, floor lon) -> the parts whose box covers it
        for k, part in enumerate(self.parts):
            for i in range(int(math.floor(part[1])), int(math.floor(part[3])) + 1):
                for j in range(int(math.floor(part[0])), int(math.floor(part[2])) + 1):
                    self.index.setdefault((i, j), []).append(k)

    @staticmethod
    def _key(a, b):
        a, b = (round(a[0], 6), round(a[1], 6)), (round(b[0], 6), round(b[1], 6))
        return (a, b) if a <= b else (b, a)

    def _holding(self, lon, lat):
        best = None
        for k in self.index.get((int(math.floor(lat)), int(math.floor(lon))), ()):
            part = self.parts[k]
            x0, y0, x1, y1, area, bands, coast = part
            if not (x0 <= lon <= x1 and y0 <= lat <= y1):
                continue
            inside = False
            for ax, ay, bx, by in bands.get(int(math.floor(lat / self.BAND)), ()):
                if (ay > lat) != (by > lat) and lon < ax + (lat - ay) * (bx - ax) / (by - ay):
                    inside = not inside
            if inside and (best is None or area < best[4]):
                best = part
        return best

    def area_at(self, lon, lat):
        part = self._holding(lon, lat)
        return None if part is None else part[4]

    def coast_km(self, lon, lat, limit_km):
        """The distance (km) from (lon, lat) to the sea coast of the polygon holding it, at most limit_km (limit_km when
        none is that near; None outside the land)."""
        part = self._holding(lon, lat)
        if part is None:
            return None
        kx = 111.32 * math.cos(math.radians(lat))
        best = limit_km
        span = int(math.ceil(limit_km / 111.0 / self.BAND))
        b0 = int(math.floor(lat / self.BAND))
        done = set()
        for b in range(b0 - span, b0 + span + 1):
            for e in part[6].get(b, ()):
                if e in done:
                    continue
                done.add(e)
                ax, ay = (e[0] - lon) * kx, (e[1] - lat) * 110.57
                bx, by = (e[2] - lon) * kx, (e[3] - lat) * 110.57
                dx, dy = bx - ax, by - ay
                t = 0.0 if dx == 0 and dy == 0 else max(0.0, min(1.0, -(ax * dx + ay * dy) / (dx * dx + dy * dy)))
                best = min(best, math.hypot(ax + t * dx, ay + t * dy))
        return best

    def near_areas(self, lon, lat, radii_km):
        """The areas of the polygons found at radii_km around (lon, lat), eight directions each."""
        out = set()
        kx = 111.32 * max(0.05, math.cos(math.radians(lat)))
        for r in radii_km:
            for k in range(8):
                a = math.radians(45 * k)
                found = self.area_at(lon + r * math.cos(a) / kx, lat + r * math.sin(a) / 110.57)
                if found is not None:
                    out.add(found)
        return sorted(out)


def fold(label):
    """A label for comparing: one line, no diacritics, ʻokina or hyphens (Bora-Bora = Bora Bora), lower case."""
    s = unicodedata.normalize("NFKD", label.replace("\n", " "))
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", re.sub(r"[ʻ'‘’ʼ`]", "", s).replace("-", " ")).lower().strip()


def base_name(label):
    return BASE_RE.sub("", fold(label)) or fold(label)


def wd_start10(area, atoll, isolated):
    a = area if area is not None else (WD_ATOLL_KM2 if atoll else 0.0)
    tiers = [t[1] for t in WD_TIERS]
    k = next(i for i, (lo, _z) in enumerate(WD_TIERS) if a >= lo)
    return tiers[max(0, k - 1)] if isolated else tiers[k]


def _in_ring(x, y, ring):
    inside, n = False, len(ring)
    for i in range(n):
        x1, y1 = ring[i][0], ring[i][1]
        x2, y2 = ring[(i + 1) % n][0], ring[(i + 1) % n][1]
        if (y1 > y) != (y2 > y) and x < x1 + (y - y1) * (x2 - x1) / (y2 - y1):
            inside = not inside
    return inside


def in_geometry(lon, lat, geom):
    """Whether (lon, lat) lies in the Polygon / MultiPolygon (in an outer ring, in no hole)."""
    polys = geom["coordinates"] if geom["type"] == "MultiPolygon" else [geom["coordinates"]]
    return any(_in_ring(lon, lat, p[0]) and not any(_in_ring(lon, lat, h) for h in p[1:]) for p in polys)


def _grid_add(points, lat, lon, cell=5.0):
    span = int(round(360 / cell))
    j = int(math.floor(lon / cell))
    points.setdefault((int(math.floor(lat / cell)), ((j + span // 2) % span) - span // 2), []).append((lat, lon))


def wikidata_rows(wd, land, ne_rows, ne_isles, countries):
    """The Wikidata snapshot's islands to add: [start10, -area, label, lat, lon] rows, after Natural Earth's (ne_rows:
    its kept rows; ne_isles: the geometries of its single islands). Left out: a label repeating a country or skipped by
    WD_SKIP_RE, an island under WD_MIN_KM2 that is not an atoll, a point inside one of Natural Earth's single islands (the
    same island, or an islet of it), a lake or river island (LAND_RATIO), and a name (its base) already given within
    WD_DUPE_KM (Natural Earth's first, then the larger)."""
    if not wd or wd.get("format") != WD_FORMAT:
        raise ValueError("not a %s snapshot" % WD_FORMAT)
    named = {}                                       # base name -> [(lat, lon, group)]
    kept_pts = {}                                    # a grid of every kept point (Natural Earth's and these)
    areas = {}                                       # a kept point -> its area (None: not known)
    for r in ne_rows:
        named.setdefault(base_name(r[2]), []).append((r[3], r[4], kind_of(r[2]) == 0))
        _grid_add(kept_pts, r[3], r[4])
        areas[(r[3], r[4])] = -r[1]
    # only the largest part of a Natural Earth island is that island: a point in another part is another island
    # (Hoste and Navarino in "Tierra del Fuego", Little Nicobar, Sant'Antioco: G84 A-1)
    isle_boxes = []
    for g in ne_isles:
        polys = g["coordinates"] if g["type"] == "MultiPolygon" else [g["coordinates"]]
        big = max(polys, key=lambda p: geometry_area_km2({"type": "Polygon", "coordinates": p}))
        xs = [pt[0] for pt in big[0]]
        ys = [pt[1] for pt in big[0]]
        isle_boxes.append((min(xs), min(ys), max(xs), max(ys), {"type": "Polygon", "coordinates": big}))
    used, cands = set(), []
    for qid, label, lat, lon, area, atoll in wd["items"]:
        if qid in WD_SKIP_QIDS or label.strip() in WD_SKIP_DELTA:
            continue
        label = ELISION_RE.sub(r"\1'", label.strip())
        label = label.split(",")[0].strip()                    # "San Marcos, Baja California Sur" -> "San Marcos"
        label = re.sub(r"\s*\([^()]*\)$", "", label)             # "Woody Island (South China Sea)" -> "Woody Island"
        label = re.sub(r"\s*/\s*", "/", label)                  # "Campbell Island / Motu Ihupuku" (the NZ Gazetteer form)
        label = GENERIC_RE.sub(lambda m: m.group(1).capitalize(), label)   # "Ongael island" -> "Ongael Island"
        label = label[:1].upper() + label[1:]
        if label in WD_NAME_FIXES:
            used.add(label)
            label = WD_NAME_FIXES[label]
        if ((WD_SKIP_RE.search(label) and label not in WD_AND_NAMES and label not in WD_REEF_NAMES) or label in WD_SKIP_NAMES
                or fold(label) in countries
                or (base_name(label) in countries and label not in WD_KEEP_NAMES)):   # "Taiwan Island", "Singapore Island"
            continue
        if not atoll and (area is None or area < WD_MIN_KM2):
            continue
        cands.append((-(area if area is not None else 0.0), qid, label, lat, lon, area, atoll))
    missing = set(WD_NAME_FIXES) - used
    if missing:
        raise ValueError("WD_NAME_FIXES that match no item: %s" % ", ".join(sorted(missing)))
    out = []
    for neg, qid, label, lat, lon, area, atoll in sorted(cands):     # the larger first
        if any(x0 <= lon <= x1 and y0 <= lat <= y1 and in_geometry(lon, lat, g) for x0, y0, x1, y1, g in isle_boxes):
            continue
        if land is not None:
            held = land.area_at(lon, lat)
            # Wikidata's area checked against the land: more than AREA_TRUST times the polygon the island lies in is a
            # wrong figure (Socorro 141,864 km2 in a 169 km2 polygon) -> the polygon's; for an island in no polygon,
            # against the polygon near it that is plausibly itself, else at most AREA_AT_SEA_MAX (an atoll's area counts
            # its lagoon, the polar islands' outlines are incomplete: both kept as given)
            if held is not None and area is not None and area > AREA_TRUST * held:
                area = held
            elif held is None and area is not None and not atoll and -60 < lat < 75:
                own = [a for a in land.near_areas(lon, lat, AREA_NEAR_KM) if area / AREA_TRUST <= a <= LAND_RATIO * area]
                if not own:
                    area = min(area, AREA_AT_SEA_MAX)
            size = max(area or WD_ATOLL_KM2, WD_MIN_KM2)
            if held is not None and held > LAND_RATIO * size:
                reach = max(COAST_KM, COAST_K * math.sqrt(size))
                if size < COAST_MIN_KM2 or land.coast_km(lon, lat, reach + 1.0) > reach:
                    continue
        if any(a is None or area is None or max(a, area) <= NEAR_RATIO * min(a, area)
               for a in (areas.get(p) for p in _near_points(kept_pts, lat, lon, WD_NEAR_KM))):
            continue
        b, group = base_name(label), kind_of(label) == 0
        if any(_km(lat, lon, la, lo) < (WD_GROUP_DUPE_KM if (group or g) else WD_DUPE_KM) for la, lo, g in named.get(b, ())):
            continue
        named.setdefault(b, []).append((lat, lon, group))
        _grid_add(kept_pts, lat, lon)
        areas[(lat, lon)] = area
        out.append([label, lat, lon, area, atoll])
    # isolation: no other named island (Natural Earth's or these) within ISOLATED_KM
    grid = {}
    for r in ne_rows:
        _grid_add(grid, r[3], r[4])
    for label, lat, lon, area, atoll in out:
        _grid_add(grid, lat, lon)
    rows = []
    for label, lat, lon, area, atoll in out:
        alone = not _near_except(grid, lat, lon, ISOLATED_KM)
        rows.append([wd_start10(area, atoll, alone), -(area if area is not None else (WD_ATOLL_KM2 if atoll else 0.0)),
                     label, lat, lon])
    return rows


def _near_points(points, lat, lon, km, cell=5.0):
    """The points of the grid within km of (lat, lon) (itself included)."""
    out = []
    i0, j0 = int(math.floor(lat / cell)), int(math.floor(lon / cell))
    span = int(round(360 / cell))
    for i in range(i0 - 1, i0 + 2):
        for j in range(j0 - 1, j0 + 2):
            for la, lo in points.get((i, ((j + span // 2) % span) - span // 2), ()):
                if _km(lat, lon, la, lo) <= km:
                    out.append((la, lo))
    return out


def _near_except(points, lat, lon, km, cell=5.0, exclude_self=True):
    """Whether another of points (a {(i, j): [(lat, lon), ...]} grid of `cell` degrees) lies within km of (lat, lon); with
    exclude_self False, a point at (lat, lon) itself counts too."""
    i0, j0 = int(math.floor(lat / cell)), int(math.floor(lon / cell))
    dl = int(math.ceil(km / 111.0 / cell)) + 1
    dj = int(math.ceil(km / (111.0 * max(0.05, math.cos(math.radians(min(85.0, abs(lat) + dl * cell))))) / cell)) + 1
    span = int(round(360 / cell))
    for i in range(i0 - dl, i0 + dl + 1):
        for j in range(j0 - dj, j0 + dj + 1):
            for la, lo in points.get((i, ((j + span // 2) % span) - span // 2), ()):
                if (not exclude_self or (la, lo) != (lat, lon)) and _km(lat, lon, la, lo) <= km:
                    return True
    return False


def island_wrap(label):
    """A label over WRAP_CHARS characters -> two lines at the break nearest its middle (as the country names' wrap), where
    a break is a space not right after a word of one or two letters ("Salas y Gómez" / "Island", "Prince of Wales" /
    "Island", not "Salas y" / "Gómez Island") or the point after a "/" ("Stewart Island/" / "Rakiura"): plan section 117,
    the owner's G81 leftovers. Falls back to the country rule when no such break exists."""
    if len(label) <= WRAP_CHARS:
        return label
    cuts = []                                                    # (index of the line break, characters dropped)
    for i, ch in enumerate(label):
        if ch == " ":
            word = label[:i].rsplit(" ", 1)[-1].rsplit("/", 1)[-1]
            if len(word.rstrip(".")) > 2:
                cuts.append((i, 1))
        elif ch == "/" and 0 < i < len(label) - 1 and label[i + 1] != " ":
            cuts.append((i + 1, 0))
    if not cuts:
        return wrap(label)
    mid = len(label) / 2.0
    cut, drop = min(cuts, key=lambda c: (abs(c[0] - mid), c[1], c[0]))   # a tie: after the "/" first
    return label[:cut] + "\n" + label[cut + drop:]


def english(p):
    nm = p["NAME"]
    if nm in NAME_EN_FIXES:
        return NAME_EN_FIXES[nm]
    return (p.get("NAME_EN") or nm).strip()


def build(src_bytes, countries=None, wd_bytes=None, land=None):
    """The islands file: Natural Earth's islands (src_bytes), then, with wd_bytes (the Wikidata snapshot), its sea islands
    (land: a Land of the country polygons, for the lake / river test; None skips that test)."""
    countries = country_labels() if countries is None else countries
    d = json.loads(src_bytes.decode("utf-8"))
    rows, used = [], set()
    seen_skip, seen_not, seen_alias, seen_en = set(), set(), set(), set()
    for f in d["features"]:
        p = f["properties"]
        if p.get("FEATURECLA") not in CLASSES:
            continue
        nm = p["NAME"]
        if nm in SKIP:
            seen_skip.add(nm)
            continue
        if nm in NOT_ISLANDS:
            seen_not.add(nm)
            continue
        if nm in ALIAS_DUPES:
            seen_alias.add(nm)
            continue
        if nm in NAME_EN_FIXES:
            seen_en.add(nm)
        en = english(p)
        if en.lower() in countries or nm.lower() in countries:
            continue
        label = NAME_FIXES.get(en, en)
        if en in NAME_FIXES:
            used.add(en)
        area = geometry_area_km2(f["geometry"])
        lon, lat = label_point(f["geometry"])
        start10 = int(round(float(p["MIN_LABEL"]) * 10))
        rows.append([start10, -area, label, lat, lon, f["geometry"]])
    for label, lat, lon, start10, area in ADD:
        rows.append([start10, -area, label, lat, lon, None])
    missing = ((set(NAME_FIXES) - used) | (SKIP - seen_skip) | (NOT_ISLANDS - seen_not) | (ALIAS_DUPES - seen_alias) |
               (set(NAME_EN_FIXES) - seen_en))
    if missing:
        raise ValueError("hand-list names that match no island: %s" % ", ".join(sorted(missing)))
    kept = []
    for r in sorted(rows, key=lambda r: (r[1], r[2])):         # the larger first, so a duplicate keeps the larger
        if any(k[2] == r[2] and _km(k[3], k[4], r[3], r[4]) < DUPE_KM for k in kept):
            continue
        kept.append(r)
    if wd_bytes is not None:
        ne_isles = [r[5] for r in kept if r[5] is not None and kind_of(r[2]) == 1]
        kept = [r[:5] for r in kept] + wikidata_rows(json.loads(wd_bytes.decode("utf-8")), land, kept, ne_isles,
                                                     {c.lower() for c in countries} | {fold(c) for c in countries})
    out_rows = []
    for start10, neg_area, label, lat, lon in (r[:5] for r in kept):
        out_rows.append((start10, neg_area, island_wrap(label), round(lat, 3), round(lon, 3),
                         end10_of(-neg_area, lat, start10), kind_of(label)))
    out_rows.sort(key=lambda r: (r[1], r[2], r[0]))                # the largest first (G84 B-2)
    source = {"natural_earth": {"commit": NE_COMMIT, "file": NE_FILE, "sha256": hashlib.sha256(src_bytes).hexdigest()}}
    license_ = "Natural Earth: public domain"
    if wd_bytes is not None:
        source["wikidata"] = {"file": os.path.basename(WD_FILE), "sha256": hashlib.sha256(wd_bytes).hexdigest()}
        license_ += "; Wikidata: CC0"
    out = {"format": FORMAT, "source": source, "license": license_, "rules": RULES, "count": len(out_rows)}
    head = json.dumps(out, ensure_ascii=False, separators=(",", ":"))[:-1]
    body = ",\n".join(json.dumps([r[2], r[3], r[4], r[0], r[5], r[6]], ensure_ascii=False, separators=(",", ":")) for r in out_rows)
    return (head + ',"islands":[\n' + body + "\n]}\n").encode("utf-8")


def _km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    c = math.sin(p1) * math.sin(p2) + math.cos(p1) * math.cos(p2) * math.cos(dl)
    return 6371.0088 * math.acos(max(-1.0, min(1.0, c)))


def check(data, real=True, countries=None):
    """Problems of an islands file (a list of strings; empty = good). real: the pinned build's counts and probes."""
    try:
        d = json.loads(data.decode("utf-8"))
    except ValueError as exc:
        return ["not JSON: %s" % exc]
    if not isinstance(d, dict):
        return ["not an islands object"]
    problems = []
    if d.get("format") != FORMAT:
        problems.append("format %r" % d.get("format"))
    rows = d.get("islands") or []
    if not isinstance(rows, list):
        return ["islands is not a list"]
    if d.get("count") != len(rows):
        problems.append("count %r != %d records" % (d.get("count"), len(rows)))
    for k, r in enumerate(rows):
        if not (isinstance(r, list) and len(r) == 6):
            problems.append("record %d: not 6 values" % k)
            continue
        label, lat, lon, s10, e10, kind = r
        if not isinstance(label, str) or not label.strip() or label.count("\n") > 1 or any(not x.strip() for x in label.split("\n")):
            problems.append("record %d: bad label %r" % (k, label))
            continue
        # an ʻokina written as a quote mark (G81 A-5): a curly or modifier quote anywhere; a straight one between vowels in
        # the Pacific box (Savai'i), where Polynesian names have the ʻokina; elsewhere it is the name's own apostrophe
        # (Arabic Sir Abu Nu'ayr, Indonesian Nisa Na'e; French d'Entrecasteaux is never between vowels)
        pacific = type(lat) in (int, float) and type(lon) in (int, float) and -30 <= lat <= 30 and (lon >= 160 or lon <= -120)
        if re.search("[‘’ʼ`]", label) or (pacific and re.search(r"[aeiouAEIOU]'[aeiou]", label)):
            problems.append("record %d (%s): an apostrophe for an ʻokina" % (k, label))
        if "\n" not in label and len(label) > WRAP_CHARS and (" " in label or "/" in label):
            problems.append("record %d (%s): long label not wrapped" % (k, label))
        if not (type(lat) in (int, float) and type(lon) in (int, float) and -90 <= lat <= 90 and -180 <= lon <= 180):
            problems.append("record %d (%s): position out of range" % (k, label))
        if not (type(s10) is int and type(e10) is int and 10 <= s10 <= 80 and s10 + MIN_SPAN10 <= e10 <= END_CAP10):
            problems.append("record %d (%s): zooms %r..%r out of rule" % (k, label, s10, e10))
        if type(kind) is not int or kind not in (0, 1):
            problems.append("record %d (%s): kind %r" % (k, label, kind))

    if real:
        src = (d.get("source") or {}).get("natural_earth") or {}
        if src.get("commit") != NE_COMMIT or src.get("sha256") != NE_SHA256:
            problems.append("source is not the pinned Natural Earth file")
        if ((d.get("source") or {}).get("wikidata") or {}).get("sha256") != WD_SHA256:
            problems.append("source is not the pinned Wikidata snapshot")
        if not COUNT_RANGE[0] <= len(rows) <= COUNT_RANGE[1]:
            problems.append("%d records, expected %d..%d" % (len(rows), COUNT_RANGE[0], COUNT_RANGE[1]))
        by = {}
        for r in rows:
            if isinstance(r, list) and r and isinstance(r[0], str):
                by.setdefault(r[0].replace("/\n", "/").replace("\n", " "), r)   # ("Stewart Island/" / "Rakiura")
        for label, kind, s10, erange in PROBES:
            r = by.get(label)
            if r is None:
                problems.append("probe: no %r" % label)
                continue
            if r[5] != kind or r[3] != s10:
                problems.append("probe: %s is kind %r from %r, expected kind %d from %d" % (label, r[5], r[3], kind, s10))
            if erange and not (erange[0] <= r[4] <= erange[1]):
                problems.append("probe: %s ends at %d, expected %d..%d" % (label, r[4], erange[0], erange[1]))
        for label in ABSENT:
            if label in by:
                problems.append("probe: %r should not be named" % label)
        countries = country_labels() if countries is None else countries
        for label in by:
            if label.lower() in countries:
                problems.append("probe: %r repeats a country name" % label)
    return problems


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--ne", help="ne_10m_geography_regions_polys.geojson (the pinned file)")
    ap.add_argument("--out", help="write the islands file here")
    ap.add_argument("--check", help="check this islands file")
    ap.add_argument("--list", help="also write every label to this text file (for review)")
    ap.add_argument("--wd", default=WD_FILE, help="the Wikidata snapshot (default: the committed one)")
    ap.add_argument("--land", help="%s (the pinned country polygons, for the lake / river island test)" % LAND_FILE)
    a = ap.parse_args(argv)
    src = None
    if a.ne:
        src = open(a.ne, "rb").read()
        sha = hashlib.sha256(src).hexdigest()
        if sha != NE_SHA256:
            log("refusing: %s has sha256 %s, not the pinned %s" % (a.ne, sha, NE_SHA256))
            return 2
    wd_bytes = land = None
    if src is not None:
        if not a.land:
            ap.error("--ne needs --land")
        wd_bytes = open(a.wd, "rb").read()
        if hashlib.sha256(wd_bytes).hexdigest() != WD_SHA256:
            log("refusing: %s is not the pinned Wikidata snapshot" % a.wd)
            return 2
        land_bytes = open(a.land, "rb").read()
        if hashlib.sha256(land_bytes).hexdigest() != LAND_SHA256:
            log("refusing: %s is not the pinned %s" % (a.land, LAND_FILE))
            return 2
        land = Land(land_bytes)
    if a.out:
        if src is None:
            ap.error("--out needs --ne")
        data = build(src, wd_bytes=wd_bytes, land=land)
        problems = check(data)
        if problems:
            log("\n".join(problems))
            return 1
        with open(a.out, "wb") as fh:
            fh.write(data)
        log("wrote %s: %d B, %d islands" % (a.out, len(data), json.loads(data)["count"]))
        if a.list:
            rows = json.loads(data)["islands"]
            with open(a.list, "w", encoding="utf-8") as fh:
                for r in rows:
                    fh.write("%s\t%s\t%d-%d\t%.3f,%.3f\n" % ("G" if r[5] == 0 else "I", r[0].replace("\n", " / "), r[3], r[4], r[1], r[2]))
    if a.check:
        data = open(a.check, "rb").read()
        problems = check(data)
        if src is not None and data != build(src, wd_bytes=wd_bytes, land=land):
            problems.append("%s differs from a rebuild of the pinned file" % a.check)
        log("check %s: %d B; rebuild compared: %s; %d problems" % (a.check, len(data), "yes" if src else "no", len(problems)))
        for p in problems:
            log("  " + p)
        return 1 if problems else 0
    if not a.out and not a.check:
        ap.error("nothing to do: give --out or --check")
    return 0


if __name__ == "__main__":
    sys.exit(main())
