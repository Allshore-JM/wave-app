"""The period part of the GFS calibration: GFS's swells arrive at the Hawaii buoys about half a second too short.

tools/calib/period.py measured it against the buoys' spectra and wrote gfs_calib_period.json; it uses the functions below,
so the site and the proof cannot differ. Heights are never touched, and the height factors keep reading GFS's own periods.

  - fixed: a swell's period grows by its station's shift for the direction it comes from (one number for NW, one for NE-E,
    a straight line between, none from the south), whole from 6.5 s up, none at 5 s; whole to day 3, gone by day 6;
  - live (stations with weights): how much more than usual GFS's main long NW swell is short at the buoys, a mean over the
    last 6 hours (a buoy's peak can flip between two close swells): at the station's own buoy at the readings' centre c, at
    the upstream buoys at c, c - 6 and c - 12. Times the weights of an hour's age (hour - c), it is added to the long NW
    swells: whole for the hour's main one, less for smaller ones. With one side silent, the other side's own weights.
"""
import json
import math
import re

FORMAT = "gfs-calib-period-v1"
USUAL = 0.46                                             # s: GFS's usual error for NW swells, at every buoy checked
NEAR, FAR = 1.8, 3.5                                     # s: buoy energy counts whole / not at all this far from where GFS's swell belongs
LONG_HZ = 0.105
MEMORY = (2, 2, 2, 1, 1, 1)                              # weights of an hour and the five before it
MODES = {"both": 4, "up": 3, "own": 1}                   # weights an age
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
        if "live" in s and (not isinstance(s["live"], dict) or not all(
                isinstance(s["live"].get(m), list) and len(s["live"][m]) == len(ages) and all(_numbers(w, n) for w in s["live"][m]) for m, n in MODES.items())):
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


def off(tp, freqs, e):
    """How much longer than usual (s) a buoy's swell is than GFS's at tp: the mean distance of its energy, cubed so that the
    peak decides, from where GFS's swell belongs. Energy far from there is another swell; when that is the higher one, the
    answer goes to 0. No cut anywhere: a small change of the spectrum is a small change here."""
    top = got = sum_ = 0.0
    for f, v in zip(freqs, e):
        if f <= LONG_HZ and v > 0:
            x, w = 1 / f - tp - USUAL, v ** 3 / f
            top = max(top, w)
            w *= max(0.0, min(1.0, (FAR - abs(x)) / (FAR - NEAR)))
            got, sum_ = got + w, sum_ + w * x
    return sum_ / max(got, top / 2) if top else 0.0


def error(parts, buoys):
    """The mean of off() over the buoys ([(freqs, energy)]); 0 without a main long NW swell, None without a reading."""
    if not buoys:
        return None
    m = main_swell(parts)
    return sum(off(m[1], f, e) for f, e in buoys) / len(buoys) if m else 0.0


def errors(steps, start, spectra, to):
    """{hour: error} of a table that starts at hour `start`, up to hour `to`. spectra(hour): the buoys' [(freqs, energy)]."""
    out = {}
    for lead, step in enumerate(steps[:max(0, to - start + 1)]):
        x = error(step[1], spectra(start + lead)) if step else None
        if x is not None:
            out[start + lead] = x
    return out


def recent(get, hour):
    """The mean error of an hour and the five before it; None with less than half of them. get: hour -> error or None."""
    v = [(w, x) for w, x in ((w, get(hour - k)) for k, w in enumerate(MEMORY)) if x is not None]
    n = sum(w for w, _ in v)
    return sum(w * x for w, x in v) / n if 2 * n >= sum(MEMORY) else None


# ---- the table ----
def side(doc, station, own, up, newest_own, newest_up):
    """(mode, centre) the live part can use now, (None, None) without. newest_*: the newest fresh reading's hour or None."""
    if "live" in doc["stations"][station]:
        for mode, times in (("both", (newest_own, newest_up)), ("up", (newest_up,)), ("own", (newest_own,))):
            if None not in times:
                centre = math.floor(min(times) - 1)
                if (mode == "up" or recent(own.get, centre) is not None) and (mode == "own" or recent(up.get, centre) is not None):
                    return mode, centre
    return None, None


def live_part(doc, station, own, up, mode, centre, age):
    """The live shift (s) of an hour `age` after the readings' centre. own, up: {hour: error}."""
    if age >= doc["end"]:
        return 0.0
    z = ([recent(own.get, centre)] if mode != "up" else []) + ([recent(up.get, centre - k) for k in LAGS] if mode != "own" else [])
    nodes = [(a, sum(w * (v or 0.0) for w, v in zip(ws, z))) for a, ws in zip(doc["ages"], doc["stations"][station]["live"][mode])]
    return _line(age, nodes + [(doc["end"], 0.0)])


def correct(doc, station, steps, start=0, own=None, up=None, newest_own=None, newest_up=None, hold=None):
    """The table's steps with their new periods; without usable readings the fixed shifts alone. An hour up to the readings'
    centre takes its own errors."""
    mode, centre = side(doc, station, own or {}, up or {}, newest_own, newest_up)
    s, out = doc["stations"][station], []
    for lead, step in enumerate(steps):
        if step is not None:
            hour = start + lead
            live = live_part(doc, station, own or {}, up or {}, mode, min(hour, centre), max(0, hour - centre)) if mode else 0.0
            step = (step[0], shifted(s["shift"], step[1], lead, live, hold[lead] if hold else 1.0))
        out.append(step)
    return out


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
