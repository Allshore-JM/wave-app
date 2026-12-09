"""The live part of the GFS calibration: the next hours' long NW swells of a calibrated table follow the buoys.

GFS's error in the swell at 51101 / 51001 (NW of Kauai) reaches Oahu half a day later; the error at the station's own buoy
lasts a few hours. tools/calib/live.py measured both on years of runs and wrote the weights (gfs_calib_live.json; only the
stations that passed its gate). The rule, the same in both places (tests/test_gfs_calib_live.py holds them together):

  - an hour's error at a buoy is x = share x ln(buoy height / table height) of the energy over 12.5 s. Buoy: the mean of
    its spectra within 1.5 h (at least 2). Table: each swell's energy x the share of it that usually lies over 12.5 s, by
    its period. `share`: the part of that energy from the NW (270 over N to 40 deg, whole from 290 to 10);
  - the readings' centre c is one hour before the newest reading. A later hour takes x at c, c - 3 (own buoy) and c, c - 3
    .. c - 12 (upstream) with the weights of its age, hour - c; the weights end at `end`. An hour up to c is its own centre;
  - exp(weights . x), held inside `limits`, multiplies the height of the long NW share of the hour's swells;
  - short holes in x are filled (`filled`). One silent side: the other's weights alone. No reading in the last STALE_H hours on either side: no correction.

The short part (format v2, stations with "rest" weights; plan 2026-12-09): the same for the energy UNDER 12.5 s, any
direction (trade-wind sea, short and mid swells), from the station's own buoy alone:

  - x_rest = ln(buoy height / table height) of that energy. Buoy: its whole energy less the long part (the same readings).
    Table: total squared less each swell's long share;
  - its centre is one hour before the own buoy's newest reading; an hour takes x_rest at c and c - 3 with the "rest"
    weights of its age (a constant first); exp(...), held inside `rest_limits`, multiplies the height of the short share of
    every swell (and of the energy no swell holds). A station may have the short part alone.
"""
import json
import math
import re
from datetime import datetime

FORMAT = "gfs-calib-live-v2"
FORMATS = ("gfs-calib-live-v1", FORMAT)
LONG_HZ = 0.08                                           # 12.5 s
HALF_H = 1.5
STALE_H = 3.0
UP_LAGS, OWN_LAGS = (0, 3, 6, 9, 12), (0, 3)
MODES = {"both": 8, "up": 6, "own": 3}                   # weights per age: the constant, own x 2, upstream x 5
EPOCH = datetime(1970, 1, 1)


def _numbers(v, n):
    return (isinstance(v, list) and len(v) == n
            and all(isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) for x in v))


def check(doc):
    """None when doc is a whole weights file, else what is wrong with it."""
    if not isinstance(doc, dict) or doc.get("format") not in FORMATS:
        return f"not a {FORMAT} file"
    ages, limits, sh, st = (doc.get(k) for k in ("ages", "limits", "share", "stations"))
    if not isinstance(ages, list) or not ages or not _numbers(ages + [doc.get("end")], len(ages) + 1) or ages[0] != 0 or any(
            a >= b for a, b in zip(ages, ages[1:] + [doc["end"]])) or doc["end"] > 48:
        return "bad ages"
    if not _numbers(limits, 2) or not 0 < limits[0] <= 1 <= limits[1] <= 2 or not _numbers([doc.get("floor")], 1) or doc["floor"] <= 0:
        return "bad limits"
    if not isinstance(sh, list) or len(sh) < 2 or any(not _numbers(p, 2) or not 0 <= p[1] <= 1 for p in sh) or any(
            a[0] >= b[0] for a, b in zip(sh, sh[1:])):
        return "bad shares"
    if not isinstance(doc.get("gfs"), str) or not re.fullmatch(r"v\d{1,3}", doc["gfs"]):
        return "no GFS version"
    up = doc.get("upstream")
    if not isinstance(up, list) or not up or any(not isinstance(s, str) or not re.fullmatch(r"\d{5}", s) for s in up):
        return "no upstream buoys"
    if not isinstance(st, dict) or not st or any(not re.fullmatch(r"\d{5}", s) for s in st):
        return "no stations"
    v2 = doc["format"] == FORMAT
    if v2 and (not _numbers(doc.get("rest_limits"), 2) or not 0 < doc["rest_limits"][0] <= 1 <= doc["rest_limits"][1] <= 2):
        return "bad limits"
    for sid, modes in st.items():
        if not isinstance(modes, dict):
            return f"bad weights for {sid}"
        want = {m: n for m, n in MODES.items() if not v2 or m in modes}
        if v2 and "rest" in modes:
            want["rest"] = 3
        if not want or set(modes) != set(want) or (v2 and 0 < len(set(MODES) & set(modes)) < len(MODES)) or any(
                not isinstance(modes[m], list) or len(modes[m]) != len(ages) or any(not _numbers(w, n) for w in modes[m])
                for m, n in want.items()):
            return f"bad weights for {sid}"
    return None


def load(path):
    """The checked weights file; raises (OSError, ValueError) on a missing or damaged one."""
    with open(path, encoding="utf-8") as f:
        doc = json.load(f)
    why = check(doc)
    if why:
        raise ValueError(why)
    return doc


# ---- the buoys ----
def read_spectra(text):
    """[(hours since 1970, m2 over 12.5 s, (frequencies, energy) to 0.12 Hz, m2 in all)], oldest first, of the head of an NDBC
    data_spec file (newest first; the last line may be cut off, and is dropped). A line that is not a sound spectrum, or stands alone far off its neighbours, is
    left out."""
    out = {}
    for line in text.split("\n")[:-1]:
        p = line.replace("(", " ").replace(")", " ").split()
        if line.startswith("#") or len(p) < 60 or len(p) % 2:
            continue
        try:
            t = (datetime(*map(int, p[:5])) - EPOCH).total_seconds() / 3600
            e, f = [float(x) for x in p[6::2]], [float(x) for x in p[7::2]]
        except (ValueError, OverflowError):
            continue
        if not all(0 <= x < 900 for x in e) or any(a >= b for a, b in zip(f, f[1:])) or f[0] <= 0 or f[0] > 0.05 or f[-1] < 0.3:
            continue
        mid = [(a + b) / 2 for a, b in zip(f, f[1:])]
        lo, hi = [2 * f[0] - mid[0]] + mid, mid + [2 * f[-1] - mid[-1]]
        whole = sum(x * (b - a) for x, a, b in zip(e, lo, hi))
        if not 0.1 < 4 * math.sqrt(whole) < 25:          # m; a stuck sensor sends zeros
            continue
        n = sum(x < 0.12 for x in f)
        exact = tuple(x - .0005 if round(x * 1000) % 5 == 3 else x for x in f[:n])       # NDBC writes .0425 as .043
        out[t] = sum(x * (min(b, LONG_HZ) - a) for x, a, b in zip(e, lo, hi) if a < LONG_HZ), (exact, e[:n]), whole
    rows = [(t, m) for t, (m, *_) in sorted(out.items())]

    def spike(t, m):                                     # far above, or far below, every reading within 2 h
        h, near = 4 * math.sqrt(m), [4 * math.sqrt(v) for s, v in rows if s != t and abs(s - t) <= 2]
        return len(near) >= 2 and (h > max(1.6 * max(near), max(near) + 0.5) or h < min(min(near) / 1.6, min(near) - 0.5))
    return [(t, m, out[t][1], out[t][2]) for t, m in rows if not spike(t, m)]


def mean_at(buoys, hour, part=1):
    """The buoys' mean long energy (m2; part=3: all of it) around an hour, from those with at least 2 readings; None without any."""
    got = []
    for rows in buoys:
        v = [r[part] for r in rows if hour - HALF_H <= r[0] <= hour + HALF_H]
        if len(v) >= 2:
            got.append(sum(v) / len(v))
    return sum(got) / len(got) if got else None


def spectrum_at(rows, hour):
    """(frequencies, the mean energy) of a buoy around an hour, from at least 2 readings; None without (the period part)."""
    v = [r[2] for r in rows if hour - HALF_H <= r[0] <= hour + HALF_H]
    v = [e for f, e in v if f == v[-1][0]]
    return (next(r[2][0] for r in rows[::-1] if r[0] <= hour + HALF_H), [sum(x) / len(v) for x in zip(*v)]) if len(v) >= 2 else None


# ---- the table ----
def long_share(doc, tp):
    sh = doc["share"]
    if tp <= sh[0][0]:
        return sh[0][1]
    for (a, x), (b, y) in zip(sh, sh[1:]):
        if tp < b:
            return x + (y - x) * (tp - a) / (b - a)
    return sh[-1][1]


def from_nw(direction):
    x = (direction - 270.0) % 360
    return max(0.0, min(1.0, x / 20, (130 - x) / 30)) if x <= 130 else 0.0


def error(doc, step, energy):
    """x of one table hour (total, [(hs, tp, dir, wind_sea) ...]) and the buoy's long energy; None without either."""
    if step is None or energy is None:
        return None
    whole = nw = 0.0
    for hs, tp, direction, _ in step[1]:
        e = hs * hs * long_share(doc, tp)
        whole, nw = whole + e, nw + e * from_nw(direction)
    floor = doc["floor"]
    return nw / max(whole, 1e-6) * math.log(max(4 * math.sqrt(energy), floor) / max(math.sqrt(whole), floor))


def rest_error(doc, step, whole, long):
    """x_rest of one table hour and the own buoy's whole and long energy (m2); None without any of them."""
    if step is None or whole is None or long is None:
        return None
    table = step[0] ** 2 - sum(hs * hs * long_share(doc, tp) for hs, tp, _, _ in step[1])
    buoy = 16 * (whole - long)
    floor = doc["floor"]
    return math.log(max(math.sqrt(max(buoy, 0.0)), floor) / max(math.sqrt(max(table, 1e-4)), floor))


def rest_errors(doc, steps, start, rows, to):
    """{hour: x_rest} of a table that starts at hour `start`, up to hour `to`; rows: the own buoy's readings."""
    out = {}
    for lead, step in enumerate(steps):
        if start + lead > to:
            break
        x = rest_error(doc, step, mean_at([rows], start + lead, 3), mean_at([rows], start + lead))
        if x is not None:
            out[start + lead] = x
    return out


def errors(doc, steps, start, buoys, to):
    """{hour: x} of a table that starts at hour `start`, up to hour `to`."""
    out = {}
    for lead, step in enumerate(steps):
        if start + lead > to:
            break
        x = error(doc, step, mean_at(buoys, start + lead))
        if x is not None:
            out[start + lead] = x
    return out


def filled(xs):
    """{hour: x} with short holes closed: a straight line between hours up to 6 apart, the last x kept for 2 more hours
    (else a missed reading would switch a side off each time a lag lands on it, and the table would zigzag)."""
    out, known = dict(xs), sorted(xs)
    for a, b in zip(known, known[1:]):
        if b - a <= 6:
            out.update({h: xs[a] + (xs[b] - xs[a]) * (h - a) / (b - a) for h in range(a + 1, b)})
    if known:
        out.update({known[-1] + k: xs[known[-1]] for k in (1, 2)})
    return out


def _gain(doc, station, own, up, centre, age, own_ok, up_ok):
    """(ln height factor, mode) of an hour `age` after the readings' centre; (0, None) when neither side has them."""
    a = [own.get(centre - k) for k in OWN_LAGS] if own_ok else [None]
    b = [up.get(centre - k) for k in UP_LAGS] if up_ok else [None]
    mode = ("both" if None not in b else "own") if None not in a else "up" if None not in b else None
    if mode is None or age >= doc["end"]:
        return 0.0, mode
    x = [1.0] + (a if mode != "up" else []) + (b if mode != "own" else [])
    low, high = (math.log(v) for v in doc["limits"])
    nodes = [max(low, min(high, sum(w * v for w, v in zip(ws, x)))) for ws in doc["stations"][station][mode]] + [0.0]
    ages = doc["ages"] + [doc["end"]]
    i = max(k for k in range(len(doc["ages"])) if ages[k] <= age)
    return nodes[i] + (nodes[i + 1] - nodes[i]) * (age - ages[i]) / (ages[i + 1] - ages[i]), mode


def _rest_gain(doc, station, xr, centre, age):
    """ln height factor of the short part an hour `age` after its centre; None without the readings."""
    x = [xr.get(centre - k) for k in OWN_LAGS]
    if None in x:
        return None
    if age >= doc["end"]:
        return 0.0
    low, high = (math.log(v) for v in doc["rest_limits"])
    nodes = [max(low, min(high, sum(w * v for w, v in zip(ws, [1.0] + x)))) for ws in doc["stations"][station]["rest"]] + [0.0]
    ages = doc["ages"] + [doc["end"]]
    i = max(k for k in range(len(doc["ages"])) if ages[k] <= age)
    return nodes[i] + (nodes[i + 1] - nodes[i]) * (age - ages[i]) / (ages[i + 1] - ages[i])


def fresh(rows, now):
    """The newest reading's hour when it is recent enough to use, else None."""
    return rows[-1][0] if rows and -0.5 <= now - rows[-1][0] <= STALE_H else None


def correct(doc, station, steps, start, own_rows, up_rows, own_before, up, now, hold=None, rest_before=None):
    """(the calibrated steps with the live correction, {"mode": the buoy sides used, "to": the hour of the newest reading
    used}) or (steps, None) when no buoy side can be used. start: the table's first hour; own_rows: the station buoy's
    readings; up_rows: each upstream buoy's; own_before: {hour: x} of hours before `start` (older runs); up: {hour: x}
    upstream; now: the clock; hold: the share of the correction kept, by lead (strong wind); rest_before: {hour: x_rest}
    of hours before `start` (the short part)."""
    weights = doc["stations"][station]
    newest_own = fresh(own_rows, now)
    newest_up = max((t for t in (fresh(r, now) for r in up_rows) if t is not None), default=None)
    mode = None
    if "both" in weights:                                # the long NW part
        own = dict(own_before)
        if newest_own is not None:
            own.update(errors(doc, steps, start, [own_rows], math.floor(newest_own)))
        own, up = filled(own), filled(up)
        for own_ok, up_ok in ((True, True), (False, True), (True, False)):   # both, else upstream alone, else the own buoy
            sides = [t for t, ok in ((newest_own, own_ok), (newest_up, up_ok)) if ok]
            if None in sides:
                continue
            centre = math.floor(min(sides) - 1)
            mode = _gain(doc, station, own, up, centre, 0, own_ok, up_ok)[1]
            if mode == ("both" if own_ok and up_ok else "up" if up_ok else "own"):
                break
            mode = None
    rest = None
    if "rest" in weights and newest_own is not None:     # the short part
        xr = dict(rest_before or {})
        xr.update(rest_errors(doc, steps, start, own_rows, math.floor(newest_own)))
        xr, rc = filled(xr), math.floor(newest_own - 1)
        if _rest_gain(doc, station, xr, rc, 0) is not None:
            rest = xr
    if mode is None and rest is None:
        return steps, None
    out = []
    for lead, step in enumerate(steps):
        hour, h = start + lead, (hold[lead] if hold else 1.0)
        g = r = 0.0
        if mode is not None and hour - centre < doc["end"]:
            g = _gain(doc, station, own, up, min(hour, centre), max(0, hour - centre), own_ok, up_ok)[0]
        if rest is not None and hour - rc < doc["end"]:
            r = _rest_gain(doc, station, rest, min(hour, rc), max(0, hour - rc)) or 0.0     # hours before the readings: none
        if step is None or (g == 0.0 and r == 0.0):
            out.append(step)
            continue
        k, j = math.exp(2 * g * h) - 1, math.exp(2 * r * h) - 1
        total, parts = step
        shares = [long_share(doc, tp) for _, tp, _, _ in parts]
        nw = sum(hs * hs * q * from_nw(d) for (hs, _, d, _), q in zip(parts, shares))
        short = max(total ** 2 - sum(hs * hs * q for (hs, *_), q in zip(parts, shares)), 1e-4)  # what no long swell holds (the tool's floor)
        out.append((math.sqrt(max(total ** 2 + k * nw + j * short, 0.0)),
                    [(hs * math.sqrt(1 + k * q * from_nw(d) + j * (1 - q)), tp, d, ws) for (hs, tp, d, ws), q in zip(parts, shares)]))
    own_used = mode in ("both", "own") or rest is not None
    up_used = mode in ("both", "up")
    used = [t for t, ok in ((newest_own, own_used), (newest_up, up_used)) if ok]
    return out, {"mode": "both" if own_used and up_used else "own" if own_used else "up", "to": min(used)}
