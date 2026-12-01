"""Capture the plan-section-120 fixtures once from the real feeds (python -I tests/capture_kma_cache_fixtures.py).

Writes tests/fixtures/kma_cache/:
  list.xml                  the WIS2 global cache's listing of KMA's moored-buoy files, cut to three buoys: two that
                            report waves (0-410-0-22101, 0-22000-0-2200193) and one whose files hold no wave height
                            (0-22000-0-2200306); one file of each older than 26 h stays in the listing
  WIGOS_<id>_<time>.bufr4   those buoys' files of the newest three hours
  expected.json             their eccodes decoding (when eccodes is here)
  node_<variable>.json      KMA's wis2box node, the same hours, its features cut to the same three buoys
"""
import json
import os
import re
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "fixtures", "kma_cache")
UA = {"User-Agent": "allshoresurf.com test fixtures"}
BUCKET = "https://wis2globalcache.s3.amazonaws.com/"
PREFIX = "data/kr-kma/data/core/ocean/surface-based-observations/moored-buoys-and-moorings/"
NODE = ("https://wis2box.kma.go.kr/oapi/collections/"
        "urn:wmo:md:kr-kma:core.surface-based-observations.moored-buoys-and-moorings/items")
BUOYS = ("0-410-0-22101", "0-22000-0-2200193", "0-22000-0-2200306")
VARS = ("significant_wave_height", "spectral_peak_wave_period", "average_wave_period",
        "direction_from_which_dominant_waves_are_coming", "maximum_wave_height", "sea_surface_temperature")


def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as r:
        return r.read()


def w(name, body):
    with open(os.path.join(OUT, name), "wb") as f:
        f.write(body if isinstance(body, bytes) else body.encode("utf-8"))


def main():
    os.makedirs(OUT, exist_ok=True)
    keys, token = [], None
    while True:
        url = BUCKET + "?list-type=2&max-keys=1000&prefix=" + urllib.parse.quote(PREFIX, safe="/")
        if token:
            url += "&continuation-token=" + urllib.parse.quote(token, safe="")
        page = get(url).decode("utf-8")
        keys += re.findall(r"<Key>([^<]+)</Key>", page)
        m = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", page)
        if "<IsTruncated>true</IsTruncated>" not in page or not m:
            break
        token = m.group(1)
    mine = sorted(k for k in keys if any("WIGOS_%s_" % b in k for b in BUOYS))
    times = sorted({k.rsplit("_", 1)[-1][:15] for k in mine})
    newest = times[-3:]
    old = (datetime.strptime(newest[-1], "%Y%m%dT%H%M%S") - timedelta(hours=30)).strftime("%Y%m%dT%H%M%S")
    listed = [k for k in mine if k.rsplit("_", 1)[-1][:15] in newest or k.rsplit("_", 1)[-1][:15] == old]
    w("list.xml", '<?xml version="1.0" encoding="UTF-8"?>\n<ListBucketResult xmlns="http://s3.amazonaws.com/doc/'
                  '2006-03-01/"><Name>wis2globalcache</Name><IsTruncated>false</IsTruncated>'
      + "".join("<Contents><Key>%s</Key></Contents>" % k for k in listed) + "</ListBucketResult>\n")
    expected = {}
    for k in listed:
        if k.rsplit("_", 1)[-1][:15] not in newest:
            continue                                  # the old file stays listed only (never asked: outside 26 h)
        name = k.rsplit("/", 1)[-1]
        body = get(BUCKET + k)
        w(name, body)
        try:
            import eccodes
            h = eccodes.codes_new_from_message(body)
            eccodes.codes_set(h, "unpack", 1)

            def one(key):
                try:
                    v = eccodes.codes_get(h, key)
                except Exception:
                    return None
                return None if v in (eccodes.CODES_MISSING_LONG, eccodes.CODES_MISSING_DOUBLE) else v
            expected[name] = {k2: one(k2) for k2 in (
                "#1#significantWaveHeight", "#1#maximumWaveHeight", "#1#averageWavePeriod",
                "#1#spectralPeakWavePeriod", "#1#directionFromWhichDominantWavesAreComing",
                "#1#seaSurfaceTemperature", "#1#latitude", "#1#longitude", "#1#year", "#1#month", "#1#day",
                "#1#hour", "#1#minute", "#1#wigosLocalIdentifierCharacter", "#1#stationOrSiteName")}
            eccodes.codes_release(h)
        except ImportError:
            pass
    if expected:
        json.dump(expected, open(os.path.join(OUT, "expected.json"), "w", encoding="utf-8"), indent=1)
    since = datetime.strptime(newest[0], "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for var in VARS:
        doc = json.loads(get("%s?f=json&name=%s&datetime=%s/..&limit=5000" % (NODE, var, since)))
        doc["features"] = [f for f in doc.get("features") or []
                           if (f.get("properties") or {}).get("wigos_station_identifier") in BUOYS]
        doc["numberMatched"] = doc["numberReturned"] = len(doc["features"])
        doc.pop("links", None)
        w("node_%s.json" % var, json.dumps(doc))
        time.sleep(0.5)
    print("wrote", OUT, len(listed), "listed,", len(expected), "files")


if __name__ == "__main__":
    main()
