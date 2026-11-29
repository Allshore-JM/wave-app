"""Where the page draws each tide icon (plan section 116, owner 2026-11-28: "tide stations should appear over water for
locations they represent"; 1.5 km off the real shoreline).

    python tools/tides/build_display_positions.py [--report report.txt]

For every tide point the site lists, except the coast points (build_coast_points.py places those over the water
itself): NOAA's stations (tide_stations.json), TICON's gauges (tide_global.json), the agencies' stations
(tide_national.json); and, only while fes_points.FORECAST_TIDES is on, the forecast points that may carry a model tide
(model:<id>; off since section 116 round 2).
Each goes through seaward.seaward() against OpenStreetMap's land polygons; the points that move are written to the
committed tide_display.json {id: drawn lat, lon}. The site draws those icons there (app._tide_display); every lookup,
distance and window keeps the real position. A point more than seaward.MAX_INLAND_KM inside land (an upriver gauge, a
lagoon gauge: OSM's land polygons count a river or a closed lagoon as land) or with no clear water joined to it within
seaward.MAX_MOVE_KM is not moved and is listed in the report for the owner.
"""
import argparse
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.normpath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, ROOT)
sys.path.insert(0, HERE)
import fes_points as F  # noqa: E402
import seaward as SW  # noqa: E402

OUT = os.path.join(ROOT, "tide_display.json")
FAR_REPORT_KM = 3.0


def tide_points():
    """[(id, name, kind, lat, lon)] for every tide point but the coast points."""
    out = []
    for name, kind in (("tide_stations.json", "noaa"), ("tide_global.json", "ticon"), ("tide_national.json", "agency")):
        path = os.path.join(ROOT, name)
        if not os.path.exists(path):
            continue
        d = json.load(open(path, encoding="utf-8"))
        f = d["fields"]
        for r in d["stations"]:
            sid = str(r[f.index("id")])
            out.append((sid, r[f.index("name")], kind if kind != "agency" else sid.split(":", 1)[0],
                        float(r[f.index("lat")]), (float(r[f.index("lon")]) + 180.0) % 360.0 - 180.0))
    if F.FORECAST_TIDES:
        out += [(p["id"], p["src"], "model", p["lat"], p["lon"]) for p in F.forecast_points()]
    return out


def build(points, land=None, clear_km=SW.CLEAR_KM, max_move_km=SW.MAX_MOVE_KM, results=None):
    """(rows [[id, lat, lon, moved_m]] for the points that move, the report lines, counts by kind and status).
    results: seaward()'s answer for each point (seaward_many), else worked out here against land."""
    rows, report, counts = [], [], Counter()
    for k, (sid, name, kind, lat, lon) in enumerate(points):
        if results is not None:
            la, lo, moved_km, status = results[k]
        else:
            la, lo, moved_km, status = SW.seaward(land, lat, lon, clear_km=clear_km, max_move_km=max_move_km)
        counts[(kind, status)] += 1
        if status == "moved":
            rows.append([sid, la, lo, int(round(moved_km * 1000))])
            if moved_km > FAR_REPORT_KM:
                report.append("far move %.1f km: %s %s (%s) %.4f, %.4f" % (moved_km, kind, sid, name, lat, lon))
        elif status == "land":
            report.append("left on land (no sea within %g km): %s %s (%s) %.4f, %.4f" % (max_move_km, kind, sid, name,
                                                                                       lat, lon))
    rows.sort()
    return rows, report, counts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--report", help="also write the report here")
    args = ap.parse_args()
    points = tide_points()
    print("placing %d tide points (worker processes, each with the land near its points)" % len(points), flush=True)
    results = SW.seaward_many([(p[3], p[4]) for p in points], reach_km=SW.MAX_MOVE_KM + 2 * SW.CLEAR_KM + 1.0,
                              progress=lambda d, a: print("  %d of %d" % (d, a), flush=True))
    rows, report, counts = build(points, results=results)
    doc = {"source": "Tide icons moved %g km off the shore (at most %g km) by %s (tools/tides/build_display_positions.py)"
                     % (SW.CLEAR_KM, SW.MAX_MOVE_KM, SW.file_note()),
           "built": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
           "fields": ["id", "lat", "lon", "moved_m"], "rows": rows}
    with open(OUT, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(doc, fh, separators=(",", ":"), ensure_ascii=False)
    lines = ["%-8s %-6s %d" % (k, s, n) for (k, s), n in sorted(counts.items())]
    lines += ["moved %d of %d -> %s" % (len(rows), len(points), OUT)] + sorted(report)
    print("\n".join(lines))
    if args.report:
        with open(args.report, "w", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
