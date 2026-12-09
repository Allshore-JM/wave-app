"""The GFS table's calibration: each swell's height times a factor read from its GFS height, its period, its direction and
the lead hour.

The factors come from years of GFS runs against the stations' own buoys (tools/calib: collect.py, fit.py --write), in
gfs_calib.json. Only the stations in that file can be calibrated: it is the single list. Periods and directions stay
GFS's. The rule is fit.py's height_factors / apply (tests/test_gfs_calib.py holds the two together):

  - the file holds HEIGHT factors on a grid of sizes x periods x 8 directions (format v2; v1 has no sizes: the same at every
    size); their squares (energy) are interpolated, sizes on a log scale between the GFS swell heights in "sizes" and held
    beyond them. Each size node's energy is at least the one below it / (1 + 2 ln(ratio of the two sizes)), so a bigger
    GFS swell never comes out smaller than a smaller one;
  - a swell's factor is held inside limits.swell, a wind sea's inside limits.wind_sea;
  - three grids are blended by lead hour and fade to no correction at fade_end;
  - the correction fades out as the hour's GFS wind goes from limits.wind[0] to limits.wind[1] (m/s);
  - "gfs" names the GFS version the factors were learned from ("v16"): another major version means no checkbox;
  - total = sqrt(total^2 + sum((factor^2 - 1) x swell^2)): the energy outside the listed swells stays as it is.
"""
import json
import math
import re

FORMAT = "gfs-calib-v2"
FORMATS = ("gfs-calib-v1", FORMAT)
VERSION_URL = "https://nomads.ncep.noaa.gov/pub/data/nccf/com/gfs/"      # NOAA's folders "prod/" and "v16.3/"


def newest_version(page):
    """(major, minor) of the newest version folder in NOAA's listing, None when the page is not that listing. While NOAA
    changes over, both folders are there: the new one counts from its first day."""
    found = [(int(a), int(b)) for a, b in re.findall(r'href="v(\d{1,3})\.(\d{1,3})[^"/]*/"', page or "")]
    return max(found) if found and 'href="prod/"' in page else None


def _numbers(v, n=None):
    return (isinstance(v, list) and (n is None or len(v) == n)
            and all(isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) for x in v))


def check(doc):
    """None when doc is a whole factors file, else what is wrong with it."""
    if not isinstance(doc, dict) or doc.get("format") not in FORMATS:
        return f"not a {FORMAT} file"
    periods, leads, limits, stations = (doc.get(k) for k in ("periods", "lead_hours", "limits", "stations"))
    if not _numbers(periods) or len(periods) < 2 or any(a >= b for a, b in zip(periods, periods[1:])) or doc.get("directions") != 8:
        return "bad grid"
    sz = doc.get("sizes")
    if doc["format"] == FORMAT and (not _numbers(sz) or len(sz) < 2 or sz[0] <= 0 or any(a >= b for a, b in zip(sz, sz[1:]))):
        return "bad sizes"
    if doc["format"] != FORMAT and sz is not None:
        return "sizes in a v1 file"
    n = len(sizes(doc)) * 8 * len(periods)
    if not _numbers(leads, 3) or not _numbers([doc.get("fade_end")]) or any(
            a >= b for a, b in zip(leads, leads[1:] + [doc["fade_end"]])):
        return "bad lead hours"
    if not isinstance(limits, dict) or not _numbers(limits.get("wind"), 2) or not limits["wind"][0] < limits["wind"][1] or any(
            not _numbers(limits.get(k), 2) or not 0 < limits[k][0] <= 1 <= limits[k][1] for k in ("swell", "wind_sea")):
        return "bad limits"
    if not isinstance(stations, dict) or not stations:
        return "no stations"
    for sid, grids in stations.items():
        if not isinstance(grids, list) or len(grids) != 3 or any(not _numbers(g, n) or min(g) < 0 for g in grids):
            return f"bad factors for {sid}"
        if not ordered(doc, grids):
            return f"{sid}: a bigger swell would come out smaller"
    if not isinstance(doc.get("gfs"), str) or not re.fullmatch(r"v\d{1,3}", doc["gfs"]):
        return "no GFS version"
    trained = doc.get("trained")
    if not isinstance(trained, dict) or set(trained) != set(stations) or any(
            not isinstance(t, dict) or not _numbers([t.get("hours")]) or not re.fullmatch(r"\d{10}", str(t.get("last"))) for t in trained.values()):
        return "bad training record"
    return None


def sizes(doc):
    """The size nodes (m); one node (no size axis) in a v1 file."""
    return doc.get("sizes") or [1.0]


def ordered(doc, grids):
    """Does every grid keep a bigger GFS swell bigger (see the module text)?"""
    sz, k = sizes(doc), 8 * len(doc["periods"])
    for g in grids:
        for s in range(1, len(sz)):
            most = 1 + 2 * math.log(sz[s] / sz[s - 1])
            if any(g[(s - 1) * k + i] ** 2 > most * g[s * k + i] ** 2 + 1e-9 for i in range(k)):
                return False
    return True


def size_shares(doc, hs):
    """[(size node, weight)] of a GFS swell height."""
    sz = sizes(doc)
    if len(sz) == 1 or hs <= sz[0]:
        return [(0, 1.0)]
    if hs >= sz[-1]:
        return [(len(sz) - 1, 1.0)]
    i = max(k for k in range(len(sz) - 1) if sz[k] <= hs)
    a = math.log(hs / sz[i]) / math.log(sz[i + 1] / sz[i])
    return [(i, 1 - a), (i + 1, a)]


def load(path):
    """The checked factors file; raises (OSError, ValueError) on a missing or damaged one."""
    with open(path, encoding="utf-8") as f:
        doc = json.load(f)
    why = check(doc)
    if why:
        raise ValueError(why)
    return doc


def lead_shares(doc, lead):
    """Each grid's share at a lead hour: 1 in all up to the last lead hour, falling to 0 at fade_end."""
    x = doc["lead_hours"] + [doc["fade_end"]]
    if lead <= x[0]:
        return (1.0, 0.0, 0.0)
    for i in range(3):
        if lead < x[i + 1]:
            b = (lead - x[i]) / (x[i + 1] - x[i])
            return tuple((1 - b if k == i else b if k == i + 1 else 0.0) for k in range(3))
    return (0.0, 0.0, 0.0)


def factor(doc, grids, shares, tp, direction, wind_sea, hs=1.0):
    """A swell's height factor; hs: its GFS height (m)."""
    periods = doc["periods"]
    i = max(0, min(sum(p <= tp for p in periods) - 1, len(periods) - 2))
    a = max(0.0, min(1.0, (tp - periods[i]) / (periods[i + 1] - periods[i])))
    x = (direction % 360) / 45
    j, b = int(x) % 8, x - int(x)
    k = 8 * len(periods)
    corners = [(s * k + c, ws * w) for s, ws in size_shares(doc, hs)
               for c, w in ((i * 8 + j, (1 - a) * (1 - b)), (i * 8 + (j + 1) % 8, (1 - a) * b),
                            ((i + 1) * 8 + j, a * (1 - b)), ((i + 1) * 8 + (j + 1) % 8, a * b))]
    low, high = doc["limits"]["wind_sea" if wind_sea else "swell"]
    out = 1 - sum(shares)
    for grid, share in zip(grids, shares):
        if share:
            out += share * max(low, min(high, math.sqrt(sum(w * grid[k] ** 2 for k, w in corners))))
    return out


def wind_hold(doc, wind):
    """The share of the correction kept in the hour's GFS wind (m/s; None = unknown)."""
    calm, strong = doc["limits"]["wind"]
    return 1.0 if wind is None else max(0.0, min(1.0, (strong - wind) / (strong - calm)))


def calibrate(doc, station_id, steps, winds):
    """The station's decoded table ([(total m, [(hs m, tp s, dir FROM, wind_sea) ...]) or None] by lead hour) with every
    height calibrated. winds: the GFS wind (m/s, or None when unknown) by lead hour."""
    grids, out = doc["stations"][station_id], []
    for lead, step in enumerate(steps):
        shares = lead_shares(doc, lead)
        hold = wind_hold(doc, winds[lead] if lead < len(winds) else None)
        if step is None or not any(shares) or not hold:
            out.append(step)
            continue
        total, parts = step
        energy, scaled = total ** 2, []
        for hs, tp, direction, wind_sea in parts:
            f = 1 + (factor(doc, grids, shares, tp, direction, wind_sea, hs) - 1) * hold
            energy += (f * f - 1) * hs ** 2
            scaled.append((hs * f, tp, direction, wind_sea))
        out.append((math.sqrt(max(energy, 0.0)), scaled))
    return out
