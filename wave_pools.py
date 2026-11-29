"""Wave pools on the map (plan section 119).

wave_pools.json is our own hand-curated list of surf pools and deep-water standing waves (open, or being built with an
announced opening year): facts only, each taken from the venue's or the manufacturer's own pages, with the page that
confirms it (src_url) and the day it was checked (verified). Positions on the pool itself (or the hall that houses an
indoor wave, or the site of one being built): placed by eye on Esri World Imagery ("hand"), or from Wikidata (CC0), the
operator, or OpenStreetMap ("osm"; the page credits OpenStreetMap while the icons are drawn) (coord_src). Trade
directories were used only as a checklist that nothing is missing, never copied. tools/pools/check_pools.py checks the
file and prints it for review.

The site sends the list to the page (/api/pools); the page draws a small wave icon per venue from zoom 5 and a click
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
# the same rule as the page's (static_ui/pools.js LINK_RE): https, an ASCII host with a letter TLD, no spaces, quotes,
# angle brackets or backslashes after it
HTTPS_RE = re.compile(r"https://[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?:[/?#][^\s<>\"'\\]*)?")
# control and direction-changing characters never belong in a name or an address
BAD_CHARS_RE = re.compile("[\u0000-\u001f\u007f-\u009f\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]")
MAX_TEXT = 200
MAX_URL = 300
OPENS_RANGE = (2020, 2100)      # a sanity range that never depends on the day (the day's rules are in clock_problems)


def _number(v, lo, hi):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and lo <= v <= hi   # NaN and inf fail the range


def _url(v):
    return isinstance(v, str) and len(v) <= MAX_URL and bool(HTTPS_RE.fullmatch(v))


def row_problems(row):
    """What is wrong with one row, by rules that never depend on the day (the site loads a row that passes these)."""
    if not isinstance(row, list) or len(row) != len(FIELDS):
        return ["%d values, not %d" % (len(row) if isinstance(row, list) else -1, len(FIELDS))]
    r = dict(zip(FIELDS, row))
    out = []
    if not isinstance(r["id"], str) or not ID_RE.fullmatch(r["id"]):
        out.append("id is not pool:<slug>")
    for f in ("name", "address", "country"):
        v = r[f]
        if (not isinstance(v, str) or not v.strip() or len(v) > MAX_TEXT or v != v.strip()
                or BAD_CHARS_RE.search(v)):
            out.append("%s empty, too long, padded or with control characters" % f)
    if not _number(r["lat"], -80, 80):
        out.append("lat")
    if not _number(r["lon"], -180, 180):
        out.append("lon")
    if r["kind"] not in KINDS:
        out.append("kind")
    allowed = POOL_TECH if r["kind"] == "pool" else STANDING_TECH
    tech = r["tech"]
    if (not isinstance(tech, list) or not tech or not all(isinstance(t, str) for t in tech)
            or len(set(tech)) != len(tech) or not all(t in POOL_TECH + STANDING_TECH for t in tech)
            or not any(t in allowed for t in tech)):
        out.append("tech must be a list of known machines, one of them a %s machine" % r["kind"])
    if r["status"] not in STATUSES:
        out.append("status")
    if r["status"] == "building":
        if not _number(r["opens"], *OPENS_RANGE) or not isinstance(r["opens"], int):
            out.append("a pool being built needs its opening year")
    elif r["opens"] is not None:
        out.append("an open pool has no opening year")
    if r["access"] not in ACCESS:
        out.append("access")
    if r["website"] is not None and not _url(r["website"]):   # a venue with no website of its own: null (no link)
        out.append("website is not an https address")
    if not _url(r["src_url"]):
        out.append("src_url is not an https address")
    if r["wikidata"] is not None and not (isinstance(r["wikidata"], str) and QID_RE.fullmatch(r["wikidata"])):
        out.append("wikidata")
    if r["coord_src"] not in COORD_SRC:
        out.append("coord_src")
    if not _date(r["verified"]):
        out.append("verified is not a date")
    return out


def _date(v):
    if not (isinstance(v, str) and DATE_RE.fullmatch(v)):
        return None
    try:
        return datetime.date.fromisoformat(v)
    except ValueError:
        return None


def clock_problems(row, today, max_age_days=None):
    """The rules that depend on the day, for the check tool and the tests only (never for loading: G87 P1-1, a year
    turning must not take a row off the map): an opening year already past, a check dated in the future or too old."""
    r = dict(zip(FIELDS, row))
    out = []
    if r["status"] == "building" and isinstance(r["opens"], int) and not today.year <= r["opens"] <= today.year + 5:
        out.append("opening year %s is not this year to five years on: check the venue and update it" % r["opens"])
    day = _date(r["verified"])
    if day and day > today:
        out.append("verified in the future")
    elif day and max_age_days is not None and (today - day).days > max_age_days:
        out.append("last checked %s, more than %d days ago" % (r["verified"], max_age_days))
    return out


def problems(doc, today=None, max_age_days=None, clock=True):
    """Every rule the file breaks, as text (empty = good). clock=False: only the rules that never depend on the day.
    max_age_days: a row checked longer ago is a problem too."""
    if not isinstance(doc, dict) or doc.get("fields") != FIELDS or not isinstance(doc.get("rows"), list):
        return ["the file is not {source, built, fields: %s, rows: [...]}" % FIELDS]
    out = []
    if not isinstance(doc.get("source"), str) or not doc["source"].strip():
        out.append("no source text")
    today = today or datetime.date.today()
    seen_ids, seen_names = set(), set()
    for i, row in enumerate(doc["rows"]):
        rid = row[0] if isinstance(row, list) and row and isinstance(row[0], str) else None
        where = "row %d (%s)" % (i, rid)
        bad = row_problems(row)
        out += [where + ": " + b for b in bad]
        if bad:
            continue
        name = row[FIELDS.index("name")]
        if rid in seen_ids:
            out.append(where + ": id twice")
        if name in seen_names:
            out.append(where + ": name twice")
        seen_ids.add(rid)
        seen_names.add(name)
        if clock:
            out += [where + ": " + b for b in clock_problems(row, today, max_age_days)]
    return out


def load(path=None, log=None):
    """The committed file as a dict with the rows that pass the day-free rules (a broken row is left out and logged, the
    rest are kept: G87 P1-1); raises when the file cannot be read or is not the list at all."""
    with open(path or PATH, encoding="utf-8") as fh:
        doc = json.load(fh)
    head = problems(dict(doc, rows=[]) if isinstance(doc, dict) else doc, clock=False)
    if head:
        raise ValueError("wave_pools.json: " + "; ".join(head))
    keep, ids, names = [], set(), set()
    for row in doc["rows"]:
        bad = row_problems(row)
        if not bad and (row[0] in ids or row[1] in names):
            bad = ["id or name twice"]
        if bad:
            if log:
                log("wave pools: row %r left out: %s" % (row[0] if isinstance(row, list) and row else row, "; ".join(bad)))
            continue
        ids.add(row[0])
        names.add(row[1])
        keep.append(row)
    return dict(doc, rows=keep)


def client_doc(doc):
    """What /api/pools sends: the page's fields only."""
    idx = [FIELDS.index(f) for f in CLIENT_FIELDS]
    return {"source": doc["source"], "built": doc.get("built"), "fields": CLIENT_FIELDS,
            "pools": [[row[i] for i in idx] for row in doc["rows"]]}
