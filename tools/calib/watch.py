"""The weekly watch for a GFS upgrade (.github/workflows/gfs-calib.yml).

  python tools/calib/watch.py            # in the workflow: GITHUB_TOKEN, GITHUB_REPOSITORY, GITHUB_OUTPUT
  python tools/calib/watch.py --show     # what it reads now; nothing written

Reads NOAA's version folder and the NWS change notices. A new version or a new GFS notice opens a GitHub issue (GitHub
mails it); so does a page that could not be read on UNREAD_WEEKS runs in a row. What was seen before is kept in the body
of one closed issue, STATE_TITLE, opened by the first run. A newer minor version of the factors' own major version also
asks the workflow for an early retraining. Standard library only: the job that can write issues installs nothing.
"""
import html
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)
import gfs_calib  # noqa: E402

NOTICES_URL = "https://www.weather.gov/notification/"
STATE_TITLE = "GFS upgrade watch: what it has seen (kept by the weekly job)"
BOT = "github-actions[bot]"
UNREAD_WEEKS = 3
# the AI model and the MOS / LAMP station guidance are other products
NOT_GFS = re.compile(r"Artificial Intelligence Global (Ensemble )?Forecast System|\b(AIGFS|AIGEFS|HGEFS)\b|"
                     r"GFS(-based)? (MOS|Model Output Statistics)", re.I)
IS_GFS = re.compile(r"\bGFS|Global Forecast System", re.I)


def fetch(url, tries=4):
    """The page's text, or None."""
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; gfs-upgrade-watch)"})
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read(5_000_000).decode("utf-8", "replace")
        except (OSError, ValueError) as exc:
            print(f"{url}: {exc!r}", flush=True)
            if k + 1 < tries:
                time.sleep(20 * (k + 1))
    return None


def read_version():
    return gfs_calib.newest_version(fetch(gfs_calib.VERSION_URL))


def gfs_notices(page):
    """{file name: (title, address)} of the notices about the GFS; None when the page is not the notices list. An updated
    notice has a new file name, so it counts as new."""
    items = [(href, re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", li))).strip())
             for li in re.findall(r"<li\b[^>]*>(.*?)</li>", page or "", flags=re.S | re.I)
             for href in re.findall(r'href="([^"]*/notification/[^"]+\.pdf)"', li, flags=re.I)[:1]]
    if len(items) < 50:
        return None
    return {href.rsplit("/", 1)[1]: (title.replace("@", "")[:250], urllib.parse.urljoin(NOTICES_URL, href)) for href, title in items
            if IS_GFS.search(NOT_GFS.sub("", title))}


def decide(state, version, notices, factors):
    """(the new state, [(issue title, body)], retrain early?). state None = the first run: everything there is known."""
    first = state is None
    state = {"version": None, "notices": [], "unread": {}, **(state or {})}
    out = {"version": state["version"], "notices": sorted(set(state["notices"]) | set(notices or {})), "unread": {}}
    issues, retrain = [], False
    if version:
        out["version"], old = list(version), state["version"]
        if old and list(old) != list(version):
            name = "v%d.%d" % tuple(version)
            title = f"NOAA's GFS is now {name} (was v%d.%d)" % tuple(old)
            if f"v{version[0]}" != factors:
                issues.append((title, f"The Calibration factors were learned from GFS {factors}, so the site hides the Calibration checkbox "
                                      "by itself (within a day). If it is still there tomorrow, remove GFS_CALIB in Render. The factors need training on the new "
                                      "version, and the site's other GFS readers need a check."))
            else:
                retrain = list(version) > list(old)
                issues.append((title, "The same major version: the Calibration checkbox stays." +
                               (" An early retraining check has started; its result comes as its own issue." if retrain else "")))
    if not first:
        for key in sorted(set(notices or {}) - set(state["notices"])):
            title, url = notices[key]
            issues.append((f"NWS notice about the GFS: {title}"[:200], f"{title}\n\n{url}\n\nCheck whether it changes the wave "
                           "model, its files or its folders."))
    for what, got, url in (("version", version, gfs_calib.VERSION_URL), ("notices", notices, NOTICES_URL)):
        out["unread"][what] = 0 if got is not None else state["unread"].get(what, 0) + 1
        if out["unread"][what] == UNREAD_WEEKS:
            issues.append((f"GFS upgrade watch: a NOAA page could not be read {UNREAD_WEEKS} weeks running",
                           f"{url}\n\nIt is down or its layout changed. Until this is fixed the watch may miss an upgrade."))
    return out, issues, retrain


def state_body(state):
    return ("The weekly job keeps its memory here. Leave this issue closed and its text as it is; new alerts come as their own "
            f"issues.\n\n```json\n{json.dumps(state)}\n```\n")


def read_state(body):
    return json.loads(re.search(r"```json\s*(.*?)\s*```", body, flags=re.S).group(1))


class GitHub:
    def __init__(self):
        self.repo, self.token = os.environ["GITHUB_REPOSITORY"], os.environ["GITHUB_TOKEN"]
        self.owner = self.repo.split("/")[0]

    def call(self, method, path, data=None):
        req = urllib.request.Request(f"https://api.github.com/repos/{self.repo}/{path}", method=method,
                                     data=None if data is None else json.dumps(data).encode(),
                                     headers={"Authorization": f"Bearer {self.token}", "Accept": "application/vnd.github+json",
                                              "User-Agent": "gfs-upgrade-watch"})
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.load(r)

    def state_issue(self):
        """Only the job's own issue counts: anybody can open one with the same title."""
        for page in range(1, 11):
            got = self.call("GET", f"issues?state=all&creator={BOT.replace('[', '%5B').replace(']', '%5D')}&per_page=100&page={page}")
            for i in got:
                if i["title"] == STATE_TITLE and i["user"]["login"] == BOT:
                    return i
            if len(got) < 100:
                return None
        return None

    def open(self, title, body):
        return self.call("POST", "issues", {"title": title, "body": f"{body}\n\n@{self.owner}", "assignees": [self.owner]})


def main():
    factors = gfs_calib.load(os.path.join(ROOT, "gfs_calib.json"))["gfs"]
    version, notices = read_version(), gfs_notices(fetch(NOTICES_URL))
    print("GFS version:", version, "- factors:", factors, "- GFS notices on the page:", notices and len(notices))
    if "--show" in sys.argv:
        print("\n".join(f"  {k}: {v[0]}" for k, v in (notices or {}).items()))
        return
    gh = GitHub()
    held = gh.state_issue()
    if held is None and (version is None or notices is None):
        sys.exit("first run: both pages are needed to start from")
    state, issues, retrain = decide(read_state(held["body"]) if held else None, version, notices, factors)
    for title, body in issues:                  # before the state: a failure repeats an alert, it never loses one
        print("issue:", gh.open(title, body)["html_url"])
    if held is None:
        held = gh.open(STATE_TITLE, "The GFS upgrade watch is running. " + state_body(state))
    gh.call("PATCH", f"issues/{held['number']}", {"body": state_body(state), "state": "closed"})
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as f:
        f.write(f"retrain={'true' if retrain else 'false'}\n")


if __name__ == "__main__":
    main()
