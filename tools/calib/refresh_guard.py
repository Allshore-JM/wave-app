"""The gate for the quarterly retraining of gfs_calib.json (owner, 2026-12-08: new factors may go to production without
asking when ALL of these hold; otherwise they wait on a branch and an issue asks the owner).

  python tools/calib/refresh_guard.py --data DIR --old gfs_calib.json --new NEW.json      # exit 0 = may publish

  - the same stations (fit.py writes only those that pass its held-out gate), and nothing but their factors changed;
  - no factor moved by more than MOVE;
  - over the last 12 months the new factors do no worse than the current ones (to TIE);
  - on the hours since the last training, which the current factors never saw, they still beat raw GFS. A buoy off the
    air has none and is let through, but at least one station must have NEW_HOURS of them: none anywhere means that the
    collecting failed (a changed file layout, a buoy server down);
  - the training data did not shrink: the hours up to the last training are all still there (to 1 %);
  - NOAA still runs the GFS version the factors are learned from (read again now; unreadable = no).
That no other file changes is the publishing job's own check.
"""
import argparse
import json
import os
import sys
from datetime import datetime

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.dirname(os.path.dirname(HERE))]
import fit as F  # noqa: E402
import gfs_calib  # noqa: E402

MOVE = 0.10
LEADS_AGREE = 0.3                # the three lead grids of one swell (tests/test_gfs_calib.py holds the file to it)
TIE = 0.005                      # m
KEPT = 0.99
NEW_HOURS = 100                  # fewer unseen hours than this say nothing
NAMES = "N NE E SE S SW W NW".split()


def same_at_every_size(doc, grids):
    """Does a station's file give every size the same factors (fit.py found no gain from sizes)?"""
    k = 8 * len(doc["periods"])
    return all(g[i] == g[s * k + i] for g in grids for s in range(1, len(gfs_calib.sizes(doc))) for i in range(k))


def check(old, new, data, version):
    """(may it publish?, the report's lines). data: {station: fit.Data}; version: NOAA's newest (major, minor) or None."""
    bad, lines = [], []
    why = gfs_calib.check(new)
    if why:
        return False, [f"NO: the new file is damaged: {why}"]
    if not version or f"v{version[0]}" != new["gfs"]:
        bad.append(f"NOAA's GFS version is {'v%d.%d' % tuple(version) if version else 'unreadable'}; the factors are for {new['gfs']}")
    if any(old.get(k) != new.get(k) for k in (set(old) | set(new)) - {"stations", "trained"}):
        bad.append("the factors file's rules changed, not only its factors")
        return False, lines + [f"NO: {b}" for b in bad]           # a new format or grid is the owner's to publish
    if set(old["stations"]) != set(new["stations"]):
        bad.append(f"the stations changed: {', '.join(sorted(old['stations']))} -> {', '.join(sorted(new['stations']))}")
    for sid in sorted(set(old["stations"]) & set(new["stations"])):
        if same_at_every_size(new, old["stations"][sid]) != same_at_every_size(new, new["stations"][sid]):
            bad.append(f"{sid}: the size axis was switched {'off' if same_at_every_size(new, new['stations'][sid]) else 'on'}")
    judged = 0
    today = max((D.hour.max() for D in data.values()), default=0)
    for sid in sorted(set(old["stations"]) & set(new["stations"])):
        D, a, b, was = data[sid], np.array(old["stations"][sid]), np.array(new["stations"][sid]), old["trained"][sid]
        move = abs(b - a)
        g, n = np.unravel_index(move.argmax(), move.shape)
        k = 8 * len(new["periods"])
        tp, side, size = new["periods"][n % k // 8], NAMES[n % 8], gfs_calib.sizes(new)[n // k]
        if move.max() > MOVE + 1e-9:
            bad.append(f"{sid}: {(move > MOVE + 1e-9).sum()} of {move.size} factors moved by more than {MOVE:.2f}")
        if np.ptp(b, axis=0).max() > LEADS_AGREE:
            bad.append(f"{sid}: a swell's factor changes by more than {LEADS_AGREE} from day to day")
        last = (datetime.strptime(was["last"], "%Y%m%d%H") - F.EPOCH).total_seconds() / 3600
        kept = int((D.hour <= last).sum())
        if kept < KEPT * was["hours"]:
            bad.append(f"{sid}: the training data shrank: {kept} hours up to {was['last']}, {was['hours']} at the last training")
        near = D.day <= 5
        ho, hn = (F.apply(D, F.height_factors(D, list(x ** 2)))[0] for x in (a, b))
        lines.append(f"{sid}: {len(D.hour)} hours ({was['hours']} before). Largest factor change {move.max():.2f} "
                     f"({tp:g} s from {side}{f', GFS swell {size:g} m' if 'sizes' in new else ''}: {a[g, n]:.2f} -> {b[g, n]:.2f}). In past forecasts the total height changes by "
                     f"{np.quantile(abs(hn - ho)[near], .99) * 3.2808:.1f} ft or less in 99 % of hours, {abs(hn - ho)[near].max() * 3.2808:.1f} ft at most.")
        year = near & (D.hour > today - 365 * 24)
        fresh = near & (D.hour > last)
        if year.any():
            r, o, w = (F.rmse(x[year], D.obs_hs[year]) for x in (D.hs, ho, hn))
            lines.append(f"  last 12 months ({year.sum()} hours), typical error: raw {r:.3f} m, current factors {o:.3f}, new {w:.3f}")
            if w > o + TIE:
                bad.append(f"{sid}: the new factors do worse than the current ones over the last 12 months")
        else:
            lines.append("  no buoy data in the last 12 months")
        if fresh.sum() >= NEW_HOURS:
            judged += 1
            r, o = (F.rmse(x[fresh], D.obs_hs[fresh]) for x in (D.hs, ho))
            lines.append(f"  since the last training ({fresh.sum()} hours): raw {r:.3f} m, current factors {o:.3f}")
            if o >= r:
                bad.append(f"{sid}: since the last training the current factors no longer beat raw GFS")
        else:
            lines.append("  too little new buoy data to judge the current factors")
    if not judged:
        bad.append(f"no station has {NEW_HOURS} new hours to judge the factors on")
    return not bad, lines + [f"NO: {b}" for b in bad]


def main():
    ap = argparse.ArgumentParser()
    for k in ("--data", "--old", "--new"):
        ap.add_argument(k, required=True)
    a = ap.parse_args()
    import watch
    old, new = (json.load(open(p, encoding="utf-8")) for p in (a.old, a.new))
    data = {s: F.Data(os.path.join(a.data, f"{s}.npz")) for s in set(old["stations"]) & set(new["stations"])}
    ok, lines = check(old, new, data, watch.read_version())
    print("\n".join(lines))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
