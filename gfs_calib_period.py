"""The period part of the GFS calibration: GFS's swells arrive at the Hawaii buoys about half a second too short.

tools/calib/period.py measured it against the buoys' spectra and wrote gfs_calib_period.json; it uses the functions below,
so the site and the proof cannot differ. Heights are never touched, and the height factors keep reading GFS's own periods.

  - fixed: a swell's period grows by its station's shift for the direction it comes from (one number for NW, one for NE-E,
    a straight line between, none from the south), whole from 6.5 s up, none at 5 s; whole to day 3, gone by day 6;
  - live (stations with weights): how far GFS's main long NW swell was off at the buoys, less the fixed shift: at the
    station's own buoy at the readings' centre c, at the upstream buoys at c, c - 6 and c - 12. Times the weights of an
    hour's age (hour - c), it is added to the long NW swells: whole for the hour's main one, less for smaller ones. An
    error that is missing or over 3 s (GFS and the buoy see different swells) counts as none.
"""
import json
import math
import re

FORMAT = "gfs-calib-period-v1"
NEAR = 3.0                                               # s: further apart, the two are not the same swell
LONG_HZ = 0.1
LAGS = (0, 6, 12)                                        # hours, upstream
FULL_H, END_H = 72.0, 144.0
LOW, HIGH = -1.0, 2.0                                    # s: fixed + live is held in here


def _numbers(v, n):
    return (isinstance(v, list) and len(v) == n
            and all(isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) for x in v))


def check(doc):
    """None when doc is a whole shifts file, else what is wrong with it."""
    if not isinstance(doc, dict) or doc.get("format") != FORMAT:
        return f"not a {FORMAT} file"
    if not isinstance(doc.get("gfs"), str) or not re.fullmatch(r"v\d{1,3}", doc["gfs"]):
        return "no GFS version"
    ages = doc.get("ages")
    if not isinstance(ages, list) or not ages or not _numbers(ages + [doc.get("end")], len(ages) + 1) or ages[0] != 0 or any(
            a >= b for a, b in zip(ages, ages[1:] + [doc["end"]])) or doc["end"] > 48:
        return "bad ages"
    if not isinstance(doc.get("stations"), dict) or not doc["stations"]:
        return "no stations"
    for sid, s in doc["stations"].items():
        if not re.fullmatch(r"\d{5}", sid) or not isinstance(s, dict) or not _numbers(s.get("shift"), 2) or not all(0 <= x <= 1 for x in s["shift"]):
            return f"bad shifts for {sid}"
        if "live" in s and (not isinstance(s["live"], list) or len(s["live"]) != len(ages) or not all(_numbers(w, 1 + len(LAGS)) for w in s["live"])):
            return f"bad weights for {sid}"
    return None


def load(path):
    """The checked shifts file; raises (OSError, ValueError) on a missing or damaged one."""
    with open(path, encoding="utf-8") as f:
        doc = json.load(f)
    why = check(doc)
    if why:
        raise ValueError(why)
    return doc


def _line(x, points):
    """Straight lines through [(x, y)], held beyond the ends."""
    if x <= points[0][0]:
        return points[0][1]
    for (a, p), (b, q) in zip(points, points[1:]):
        if x < b:
            return p + (q - p) * (x - a) / (b - a)
    return points[-1][1]


def fixed(shift, tp, direction):
    """The shift (s) of a swell in the first three days."""
    nw, ne = shift
    return _line((direction - 180.0) % 360, ((90, 0.0), (110, nw), (170, nw), (210, ne), (280, ne), (310, 0.0))) * _line(tp, ((5, 0.0), (6.5, 1.0)))


def long_nw(tp, direction):
    """0-1: is it a long swell from the NW (whole from 290 over N to 10 deg and from 11 s)?"""
    return _line((direction - 180.0) % 360, ((90, 0.0), (110, 1.0), (190, 1.0), (220, 0.0))) * _line(tp, ((9, 0.0), (11, 1.0)))


# ---- the error at a buoy ----
def main_swell(parts):
    """(hs, tp, dir) of an hour's main long swell when it comes from the NW and is 0.7 m or more, else None."""
    best = max(((hs * hs * tp, hs, tp, d) for hs, tp, d, wind_sea in parts if tp >= 10 and not wind_sea), default=None)
    return best[1:] if best and best[1] >= 0.7 and (best[3] - 280) % 360 <= 100 else None


def peak(freqs, e):
    """The period of a spectrum's highest peak over 10 s: a parabola through its top three bins in log-log, as the table's
    periods are made (partition2d._parabolic_peak); None without one."""
    low = [k for k, f in enumerate(freqs) if f <= LONG_HZ]
    k = max(low, key=lambda i: e[i], default=0)
    if not 0 < k < len(e) - 1 or e[k] <= 0 or e[k] < e[k + 1] or e[k - 1] <= 0 or e[k + 1] <= 0:
        return None
    (a, b, c), (p, q, r) = ([math.log(v) for v in x[k - 1:k + 2]] for x in (freqs, e))
    s, t = (q - p) / (b - a), (r - q) / (c - b)
    bend = (t - s) / (c - a)
    top = b if bend >= 0 else (a + b) / 2 - s / (2 * bend)
    return math.exp(-max(a, min(c, top)))


def error(parts, buoys):
    """How much longer (s) the buoys' main long swell is than the table hour's: the mean over buoys ([(freqs, energy)]);
    None without one, or when they do not see the same swell."""
    m = main_swell(parts)
    if m is None:
        return None
    x = [p - m[1] for p in (peak(f, e) for f, e in buoys) if p is not None and abs(p - m[1]) < NEAR]
    return sum(x) / len(x) if x else None


# ---- the table ----
def errors(steps, start, spectra, to):
    """{hour: error} of a table that starts at hour `start`, up to hour `to`. spectra(hour): the buoys' [(freqs, energy)]."""
    out = {}
    for lead, step in enumerate(steps[:max(0, to - start + 1)]):
        x = error(step[1], spectra(start + lead)) if step else None
        if x is not None:
            out[start + lead] = x
    return out


def correct(doc, station, steps, start=0, own=None, up=None, centre=None, hold=None):
    """The table's steps with their new periods. centre: the hour the readings stand for (None = the fixed shifts alone);
    an hour up to it takes its own errors."""
    s, out = doc["stations"][station], []
    for lead, step in enumerate(steps):
        if step is not None:
            hour = start + lead
            live = 0.0 if centre is None else live_part(doc, station, own, up, min(hour, centre), max(0, hour - centre))
            step = (step[0], shifted(s["shift"], step[1], lead, live, hold[lead] if hold else 1.0))
        out.append(step)
    return out


def live_part(doc, station, own, up, centre, age):
    """The live shift (s) of an hour `age` after the readings' centre. own, up: {hour: error}."""
    s = doc["stations"][station]
    if age >= doc["end"] or "live" not in s:
        return 0.0
    z = [x - s["shift"][0] if x is not None else 0.0 for x in [own.get(centre)] + [up.get(centre - k) for k in LAGS]]
    nodes = [(a, sum(w * v for w, v in zip(ws, z))) for a, ws in zip(doc["ages"], s["live"])] + [(doc["end"], 0.0)]
    return _line(age, nodes)


def shifted(shift, parts, lead, live=0.0, hold=1.0):
    """An hour's swells with their new periods."""
    fade = _line(lead, ((FULL_H, 1.0), (END_H, 0.0)))
    power = [hs * hs * tp * long_nw(tp, d) for hs, tp, d, _ in parts]
    top = max(power, default=0)
    out = []
    for (hs, tp, d, wind_sea), p in zip(parts, power):
        add = fade * fixed(shift, tp, d) + (live * long_nw(tp, d) * p / top if top > 0 else 0.0)
        out.append((hs, tp + hold * max(LOW, min(HIGH, add)), d, wind_sea))
    return out
