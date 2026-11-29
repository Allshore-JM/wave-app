"""Wave pools on the map (plan section 119).

wave_pools.json is our own hand-curated list of surf pools and deep-water standing waves (open, or being built with an
announced opening year): facts only, each taken from the venue's or the manufacturer's own pages, with the page that
confirms it (src_url) and the day it was checked (verified). Positions on the pool itself (or the hall that houses an
indoor wave, or the site of one being built): placed by eye on Esri World Imagery ("hand"), or from Wikidata (CC0), the
operator, or OpenStreetMap ("osm"; the page credits OpenStreetMap while the icons are drawn) (coord_src). Trade
directories were used only as a checklist that nothing is missing, never copied. tools/pools/check_pools.py checks the
file and prints it for review.

The site sends the list to the page (/api/pools); the page draws a small wave icon per venue from zoom 6 and a click
opens a small window with the technology, the address and the venue's website. WAVE_POOLS=0 switches the layer off.
"""
import datetime
import json
import os
import re

PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "wave_pools.json")

FIELDS = ["id", "name", "lat", "lon", "kind", "tech", "status", "opens", "access", "address", "country", "website",
          "wikidata", "coord_src", "src_url", "verified"]
# what the page gets: no source bookkeeping
CLIENT_FIELDS = ["id", "name", "lat", "lon", "kind", "tech", "status", "opens", "access", "address", "country", "website"]

KINDS = ("pool", "standing")
STATUSES = ("open", "building")
ACCESS = ("public", "members", "private")
COORD_SRC = ("wikidata", "operator", "osm", "hand")
# the machines, by the names their makers use; a standing-wave machine only on a "standing" row and the other way round
POOL_TECH = ("Wavegarden Cove", "Wavegarden Lagoon", "Endless Surf", "Kelly Slater Wave Co.",
             "American Wave Machines PerfectSwell", "Surf Lakes", "Surf Loch", "Murphys Waves", "Wavepool Co.",
             "SwellMFG", "SURFWRLD", "Surf Center GT3K")
# deep-water standing waves only: FlowSurf is WhiteWater's deep-water machine, not the thin-sheet FlowRider (left out)
STANDING_TECH = ("Citywave", "UNIT Surf Pool", "Yourwave", "AWM SurfStream", "FlowSurf", "Surf Brothers")
ID_RE = re.compile(r"pool:[a-z0-9]+(?:-[a-z0-9]+)*")
QID_RE = re.compile(r"Q[1-9][0-9]*")
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
HTTPS_RE = re.compile(r"https://[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?:[/?#][^\s<>\"']*)?")
MAX_TEXT = 200


def problems(doc, today=None, max_age_days=None):
    """Every rule the file breaks, as text (empty = good). max_age_days: a row checked longer ago is a problem too."""
    out = []
    if not isinstance(doc, dict) or doc.get("fields") != FIELDS or not isinstance(doc.get("rows"), list):
        return ["the file is not {source, built, fields: %s, rows: [...]}" % FIELDS]
    if not str(doc.get("source") or "").strip():
        out.append("no source text")
    today = today or datetime.date.today()
    seen = set()
    for i, row in enumerate(doc["rows"]):
        if not isinstance(row, list) or len(row) != len(FIELDS):
            out.append("row %d: %d values, not %d" % (i, len(row) if isinstance(row, list) else -1, len(FIELDS)))
            continue
        r = dict(zip(FIELDS, row))
        where = "row %d (%s)" % (i, r.get("id"))
        if not isinstance(r["id"], str) or not ID_RE.fullmatch(r["id"]):
            out.append(where + ": id is not pool:<slug>")
        elif r["id"] in seen:
            out.append(where + ": id twice")
        seen.add(r["id"])
        for f in ("name", "address", "country"):
            if not isinstance(r[f], str) or not r[f].strip() or len(r[f]) > MAX_TEXT or r[f] != r[f].strip():
                out.append(where + ": %s empty, too long or padded" % f)
        if not (isinstance(r["lat"], (int, float)) and -80 <= r["lat"] <= 80 and not isinstance(r["lat"], bool)):
            out.append(where + ": lat")
        if not (isinstance(r["lon"], (int, float)) and -180 <= r["lon"] <= 180 and not isinstance(r["lon"], bool)):
            out.append(where + ": lon")
        if r["kind"] not in KINDS:
            out.append(where + ": kind")
        allowed = POOL_TECH if r["kind"] == "pool" else STANDING_TECH
        tech = r["tech"]
        if (not isinstance(tech, list) or not tech or len(set(tech)) != len(tech)
                or not all(t in POOL_TECH + STANDING_TECH for t in tech) or not any(t in allowed for t in tech)):
            out.append(where + ": tech must be a list of known machines, one of them a %s machine" % r["kind"])
        if r["status"] not in STATUSES:
            out.append(where + ": status")
        if r["status"] == "building":
            if not (isinstance(r["opens"], int) and not isinstance(r["opens"], bool)
                    and today.year <= r["opens"] <= today.year + 5):
                out.append(where + ": a pool being built needs its opening year (this year to five years on)")
        elif r["opens"] is not None:
            out.append(where + ": an open pool has no opening year")
        if r["access"] not in ACCESS:
            out.append(where + ": access")
        for f in ("website", "src_url"):                  # a venue with no website of its own: website null (no link)
            if f == "website" and r[f] is None:
                continue
            if not isinstance(r[f], str) or not HTTPS_RE.fullmatch(r[f]) or len(r[f]) > 300:
                out.append(where + ": %s is not an https address" % f)
        if r["wikidata"] is not None and not (isinstance(r["wikidata"], str) and QID_RE.fullmatch(r["wikidata"])):
            out.append(where + ": wikidata")
        if r["coord_src"] not in COORD_SRC:
            out.append(where + ": coord_src")
        if not (isinstance(r["verified"], str) and DATE_RE.fullmatch(r["verified"])):
            out.append(where + ": verified is not a date")
        else:
            try:
                day = datetime.date.fromisoformat(r["verified"])
            except ValueError:
                out.append(where + ": verified is not a date")
            else:
                if day > today:
                    out.append(where + ": verified in the future")
                elif max_age_days is not None and (today - day).days > max_age_days:
                    out.append(where + ": last checked %s, more than %d days ago" % (r["verified"], max_age_days))
    return out


def load(path=None):
    """The committed file as a dict; raises when it cannot be read or breaks a rule (the caller logs and sends none)."""
    with open(path or PATH, encoding="utf-8") as fh:
        doc = json.load(fh)
    bad = problems(doc)
    if bad:
        raise ValueError("wave_pools.json: " + "; ".join(bad[:5]))
    return doc


def client_doc(doc):
    """What /api/pools sends: the page's fields only."""
    idx = [FIELDS.index(f) for f in CLIENT_FIELDS]
    return {"source": doc["source"], "built": doc.get("built"), "fields": CLIENT_FIELDS,
            "pools": [[row[i] for i in idx] for row in doc["rows"]]}
