"""Island and atoll records from Wikidata (CC0) for the island names (plan section 117): fetch, then assemble a snapshot.

The snapshot tools/places/islands_wikidata.json is committed and pinned (build_islands.WD_SHA256); the build never asks
Wikidata. The data comes from QLever's copy of Wikidata (University of Freiburg; owner, 2026-11-28: Wikidata's own query
service was degraded to one slow request a minute), in one world query:

  python tools/places/fetch_islands_wikidata.py fetch RAW.json
  python tools/places/fetch_islands_wikidata.py assemble RAW.json --out tools/places/islands_wikidata.json --date YYYY-MM-DD

Each item: an instance (P31) of one of CLASSES with an English label and a coordinate (P625), kept when it is an atoll
or its area (P2046, normalised to m2) is at least MIN_AREA_M2. Lake and river islands are not asked for by class; the
builder also drops an island lying inside a much larger land polygon.

Snapshot: {"format": "wikidata-islands-v1", "source": {...}, "count": n, "items": [[qid, label, lat, lon, area_km2 or
null, atoll 0/1], ...]} sorted by the item's number. An item with several coordinates is placed at their mean (they lie
together), with several areas at the largest.
"""
import argparse
import json
import re
import sys
import urllib.parse
import urllib.request

ENDPOINT = "https://qlever.cs.uni-freiburg.de/api/wikidata"
UA = "wave-app-places-builder/1.0 (island names build script)"
FORMAT = "wikidata-islands-v1"
ATOLL = "Q42523"
# island (Q23442), atoll, islet, coral island, barrier island, tidal island, volcanic island, ... (P31 values)
CLASSES = ["Q23442", "Q42523", "Q207524", "Q1361008", "Q1066286", "Q1047307", "Q1074", "Q12659473", "Q1121466",
           "Q15209143", "Q185113", "Q2581649"]
MIN_AREA_M2 = 1000000
QUERY = """PREFIX wd: <http://www.wikidata.org/entity/>
PREFIX wdt: <http://www.wikidata.org/prop/direct/>
PREFIX p: <http://www.wikidata.org/prop/>
PREFIX psn: <http://www.wikidata.org/prop/statement/value-normalized/>
PREFIX wikibase: <http://wikiba.se/ontology#>
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
SELECT ?item ?label ?area ?coord ?cls WHERE {
  VALUES ?cls { %(classes)s }
  ?item wdt:P31 ?cls .
  ?item wdt:P625 ?coord .
  ?item rdfs:label ?label . FILTER(LANG(?label) = "en")
  OPTIONAL { ?item p:P2046/psn:P2046/wikibase:quantityAmount ?area . }
  FILTER(?cls = wd:%(atoll)s || (BOUND(?area) && ?area >= %(min_area)d))
}"""
POINT_RE = re.compile(r"^POINT\(\s*(-?[0-9.eE+]+)\s+(-?[0-9.eE+]+)\s*\)$")


def query_text():
    return QUERY % {"classes": " ".join("wd:" + c for c in CLASSES), "atoll": ATOLL, "min_area": MIN_AREA_M2}


def fetch(raw_path):
    url = ENDPOINT + "?" + urllib.parse.urlencode({"query": query_text()})
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/sparql-results+json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        body = r.read()
    rows = json.loads(body.decode("utf-8"))["results"]["bindings"]
    open(raw_path, "wb").write(body)
    print("%d rows, %d B" % (len(rows), len(body)))


def assemble(raw_bytes, date):
    """The raw answer -> the snapshot bytes."""
    items = {}
    for r in json.loads(raw_bytes.decode("utf-8"))["results"]["bindings"]:
        qid = r["item"]["value"].rsplit("/", 1)[-1]
        label = r["label"]["value"].strip()
        m = POINT_RE.match(r["coord"]["value"].strip())
        if not m or not label or not re.match(r"^Q[0-9]+$", qid):
            continue
        lon, lat = float(m.group(1)), float(m.group(2))
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            continue
        it = items.setdefault(qid, {"label": label, "pts": set(), "area": None, "atoll": 0})
        it["pts"].add((lat, lon))
        if "area" in r:
            a = float(r["area"]["value"]) / 1e6
            it["area"] = a if it["area"] is None else max(it["area"], a)
        if r["cls"]["value"].rsplit("/", 1)[-1] == ATOLL:
            it["atoll"] = 1
    rows = []
    for qid, it in items.items():
        pts = sorted(it["pts"])
        ref = pts[0][1]
        lat = sum(p[0] for p in pts) / len(pts)
        lon = sum(p[1] + 360.0 * round((ref - p[1]) / 360.0) for p in pts) / len(pts)   # around the first (antimeridian)
        lon = ((lon + 180.0) % 360.0) - 180.0
        rows.append([qid, it["label"], round(lat, 4), round(lon, 4), None if it["area"] is None else round(it["area"], 3), it["atoll"]])
    rows.sort(key=lambda r: int(r[0][1:]))
    out = {"format": FORMAT, "source": {"endpoint": ENDPOINT, "data": "Wikidata (QLever copy)", "fetched": date,
                                        "license": "CC0 (Wikidata)", "classes": CLASSES, "min_area_m2": MIN_AREA_M2,
                                        "query": query_text()},
           "count": len(rows)}
    head = json.dumps(out, ensure_ascii=False, separators=(",", ":"))[:-1]
    body = ",\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in rows)
    return (head + ',"items":[\n' + body + "\n]}\n").encode("utf-8")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("step", choices=("fetch", "assemble"))
    ap.add_argument("raw")
    ap.add_argument("--out")
    ap.add_argument("--date")
    a = ap.parse_args(argv)
    if a.step == "fetch":
        fetch(a.raw)
        return 0
    data = assemble(open(a.raw, "rb").read(), a.date)
    open(a.out, "wb").write(data)
    print("wrote %s: %d B, %d items" % (a.out, len(data), json.loads(data)["count"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
