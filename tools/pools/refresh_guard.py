"""The gate for the scheduled two-monthly refresh of wave_pools.json (plan section 119; owner 2026-11-29: the refresh may
publish to production on its own when this gate passes).

    python tools/pools/refresh_guard.py BASE            # BASE = the production commit the refresh started from

Exit 0 = the refresh may publish; exit 1 = it must not (it pushes a branch and reports instead). Prints the change
summary (added / removed / opened / changed) used for the commit message and the report. The gate:
  - only wave_pools.json differs from BASE (no code, tests or anything else);
  - the new file breaks no rule, the day's rules included (an opening year passed, a check over a year old);
  - every added or changed row was checked in the last 14 days (verified), with its source (src_url);
  - at most max(3, 10%) of BASE's venues are removed, and at least 40 venues remain (never an emptied map);
  - no id changes its name or moves more than 2 km without saying so (a re-placed venue is fine, a swapped one is not):
    a move over 2 km or a renamed id fails the gate.
"""
import datetime
import json
import math
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, ROOT)
import wave_pools as W  # noqa: E402

FILE = "wave_pools.json"
MIN_ROWS = 40
FRESH_DAYS = 14
MOVE_KM = 2.0


def km(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371.0 * math.asin(min(1.0, math.sqrt(h)))


def git(*args):
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, encoding="utf-8", check=True).stdout


def check(old_doc, new_doc, changed_files, today):
    """(ok, lines): the gate's verdict and the summary."""
    lines, bad = [], []
    if [f for f in changed_files if f != FILE]:
        bad.append("files other than %s changed: %s" % (FILE, ", ".join(sorted(f for f in changed_files if f != FILE))))
    bad += ["rule: " + p for p in W.problems(new_doc, today=today, max_age_days=365)]
    rows = lambda d: {r[0]: dict(zip(W.FIELDS, r)) for r in d.get("rows", []) if isinstance(r, list) and r}  # noqa: E731
    old, new = rows(old_doc), rows(new_doc)
    added = sorted(set(new) - set(old))
    removed = sorted(set(old) - set(new))
    kept = sorted(set(old) & set(new))
    changed = [i for i in kept if old[i] != new[i]]
    opened = [i for i in changed if old[i]["status"] == "building" and new[i]["status"] == "open"]
    cap = max(3, len(old) // 10)
    if len(removed) > cap:
        bad.append("%d venues removed (at most %d in one refresh)" % (len(removed), cap))
    if len(new) < MIN_ROWS:
        bad.append("%d venues left (at least %d)" % (len(new), MIN_ROWS))
    for i in added + changed:
        day = W._date(new[i].get("verified"))
        if not day or (today - day).days > FRESH_DAYS:
            bad.append("%s: added or changed but not checked in the last %d days (verified %s)"
                       % (i, FRESH_DAYS, new[i].get("verified")))
    for i in changed:
        if old[i]["name"] != new[i]["name"]:
            bad.append("%s: renamed %r -> %r (a new venue needs a new id)" % (i, old[i]["name"], new[i]["name"]))
        d = km((old[i]["lat"], old[i]["lon"]), (new[i]["lat"], new[i]["lon"]))
        if d > MOVE_KM:
            bad.append("%s: moved %.1f km (more than %.0f km: a swapped venue?)" % (i, d, MOVE_KM))
    lines.append("%d venues before, %d after: %d added, %d removed, %d opened, %d other changes"
                 % (len(old), len(new), len(added), len(removed), len(opened), len(changed) - len(opened)))
    for i in added:
        r = new[i]
        lines.append("  + %s (%s; %s; %s%s)" % (r["name"], r["country"], " + ".join(r["tech"]), r["status"],
                                                " %s" % r["opens"] if r["opens"] else ""))
    for i in removed:
        lines.append("  - %s (%s)" % (old[i]["name"], old[i]["country"]))
    for i in opened:
        lines.append("  * %s opened" % new[i]["name"])
    for i in changed:
        if i in opened:
            continue
        diff = [f for f in W.FIELDS if old[i][f] != new[i][f] and f != "verified"]
        if diff:
            lines.append("  ~ %s: %s" % (new[i]["name"], ", ".join("%s %r -> %r" % (f, old[i][f], new[i][f]) for f in diff)))
    return (not bad), lines + ["GATE FAILED: " + b for b in bad]


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 1:
        print(__doc__)
        return 2
    base = argv[0]
    old_doc = json.loads(git("show", "%s:%s" % (base, FILE)))
    new_doc = json.load(open(os.path.join(ROOT, FILE), encoding="utf-8"))
    changed = [f for f in git("diff", "--name-only", base, "--").splitlines() if f.strip()]
    changed += [f for f in git("ls-files", "--others", "--exclude-standard").splitlines() if f.strip()]
    ok, lines = check(old_doc, new_doc, changed, datetime.date.today())
    print("\n".join(lines))
    print("GATE PASSED" if ok else "GATE FAILED: do not publish; push a branch and report")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
