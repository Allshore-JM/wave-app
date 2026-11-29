"""Check wave_pools.json and print it for review (plan section 119).

    python tools/pools/check_pools.py              # the rules, then the table (name, country, machine, status)
    python tools/pools/check_pools.py --stale 180  # also list the venues last checked more than 180 days ago

The list is our own, kept by hand: facts only, each from the venue's or the manufacturer's own pages (src_url), with
the day it was checked (verified). To refresh it: read the manufacturers' news (Wavegarden's projects page; Endless
Surf, American Wave Machines, Kelly Slater Wave Co., Surf Lakes, Surf Loch, Citywave, UNIT), add a venue that opened or
started building, flip a venue that opened from "building" to "open" (opens -> null), drop one that closed, update
verified, run this, run the tests. Trade directories may be read as a checklist only, never copied. No network here.
"""
import argparse
import datetime
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(os.path.dirname(HERE)))
import wave_pools as W  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--file", default=W.PATH)
    ap.add_argument("--stale", type=int, default=None, help="list venues checked more than this many days ago")
    args = ap.parse_args(argv)
    doc = json.load(open(args.file, encoding="utf-8"))
    bad = W.problems(doc, max_age_days=args.stale)
    for b in bad:                                    # the problems first: a broken file never stops the report (G87 P2-7)
        print("PROBLEM:", b)
    good = [r for r in (doc.get("rows", []) if isinstance(doc, dict) and isinstance(doc.get("rows"), list) else [])
            if not W.row_problems(r)]
    rows = sorted((dict(zip(W.FIELDS, r)) for r in good), key=lambda r: (r["country"], r["name"]))
    for r in rows:
        status = r["status"] + (" %s" % r["opens"] if r["opens"] else "")
        access = "" if r["access"] == "public" else " (%s)" % r["access"]
        print("%-34s %-14s %-40s %s%s" % (r["name"][:34], r["country"][:14], " + ".join(r["tech"])[:40], status, access))
    kinds = {k: sum(1 for r in rows if r["kind"] == k) for k in W.KINDS}
    print("\n%d venues: %d surf pools, %d standing waves; %d open, %d being built" % (
        len(rows), kinds["pool"], kinds["standing"], sum(r["status"] == "open" for r in rows),
        sum(r["status"] == "building" for r in rows)))
    if args.stale is not None:
        today = datetime.date.today()
        old = [r for r in rows if (today - datetime.date.fromisoformat(r["verified"])).days > args.stale]
        print("%d checked more than %d days ago: %s" % (len(old), args.stale, ", ".join(r["name"] for r in old) or "none"))
    if bad:
        print("%d problem(s) above; rows with a problem are not in the table" % len(bad))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
