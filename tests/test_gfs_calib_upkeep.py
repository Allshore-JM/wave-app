"""The calibration's upkeep: the server's GFS version check, the weekly watch, the publish guard and the publish script.
Nothing reaches the network."""
import copy
import json
import os
import shutil
import subprocess
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path[:0] = [ROOT, os.path.join(ROOT, "tools", "calib")]
import app as A  # noqa: E402
import gfs_calib as C  # noqa: E402
import watch as W  # noqa: E402

DOC = C.load(os.path.join(ROOT, "gfs_calib.json"))
NG = len(C.sizes(DOC)) * 8 * len(DOC["periods"])            # values in one lead grid


def listing(*versions, prod=True):
    """NOAA's page as it was on 2026-12-08, with these version folders."""
    rows = (['<a href="prod/">prod/</a>                   08-Dec-2026 07:02    -   '] if prod else []) + [
        f'<a href="{v}/">{v}/</a>                  08-Dec-2026 07:02    -   ' for v in versions]
    return ('<html><head><title>Index of /pub/data/nccf/com/gfs</title></head><body><pre>'
            '<a href="/pub/data/nccf/com/">Parent Directory</a>   -\n' + "\n".join(rows) + "\n</pre></body></html>")


def test_the_newest_version_folder():
    assert C.newest_version(listing("v16.3")) == (16, 3)
    assert C.newest_version(listing("v16.3", "v16.4")) == (16, 4)
    assert C.newest_version(listing("v9.9", "v16.3", "v17.0")) == (17, 0), "both there: the new one counts"
    assert C.newest_version(listing("v17.0.1")) == (17, 0)
    for page in (None, "", "<html>Service unavailable</html>", listing(), listing("v16.3", prod=False), listing("gfs.20261208")):
        assert C.newest_version(page) is None


# ------------------------------------------------------------------------------------------------ the server
@pytest.fixture
def server(monkeypatch):
    site = {"page": listing("v16.3"), "asked": 0}

    def get(url, *a, **k):
        assert url == C.VERSION_URL
        site["asked"] += 1
        if site["page"] is None:
            raise IOError("down")
        return site["page"].encode()
    monkeypatch.setattr(A, "_capped_get", get)
    monkeypatch.setattr(A, "GFS_CALIB", True)
    monkeypatch.setattr(A, "NOMADS_DISABLED", False)
    monkeypatch.setattr(A, "_GFS_VERSION", {"now": None, "asked": 0.0, "read": 0.0, "error": None, "thread": None})
    return site


def test_a_new_major_version_takes_the_checkbox_away(server):
    assert A.gfs_calib_listed("51201"), "before the first read: as the file says"
    for page, offered in ((listing("v16.3"), True), (listing("v16.3", "v16.4"), True), (listing("v16.4", "v17.0"), False),
                          (None, False), ("<html>garbled</html>", False), (listing("v17.0"), False), (listing("v16.4"), True), (None, True)):
        server["page"] = page
        A._gfs_version_refresh()
        assert A.gfs_calib_listed("51201") is offered, page
        assert A._gfs_calib_stations() == (sorted(DOC["stations"]) if offered else [])
        assert bool(A._GFS_VERSION["error"]) is (page is None or "garbled" in page)


def test_the_version_is_read_once_a_day_in_the_background_and_sooner_after_a_failure(server, monkeypatch):
    now = {"t": 1e9}
    monkeypatch.setattr(A.time, "time", lambda: now["t"])

    def tick(after):
        now["t"] += after
        started = A._gfs_version_tick()
        if started:
            A._GFS_VERSION["thread"].join(10)
        return started
    assert tick(0) and not tick(3600) and not tick(82000) and tick(900) and server["asked"] == 2
    server["page"] = None
    assert tick(86400) and not tick(600) and tick(301)
    server["page"] = listing("v16.3")
    assert tick(900) and not tick(900)
    health = A._gfs_version_health()
    assert (health["factors"], health["now"], health["error"], health["age_s"]) == ("v16", "v16.3", None, 900)
    assert health["trained_to"] == {s: t["last"] for s, t in DOC["trained"].items()}
    monkeypatch.setattr(A, "GFS_CALIB", False)
    assert not tick(1e6), "flag off: NOAA is not asked"


def test_a_file_without_its_version_or_training_record_is_refused():
    for change in (lambda d: d.pop("gfs"), lambda d: d.update(gfs="16"), lambda d: d.pop("trained"), lambda d: d["trained"].pop("51201"),
                   lambda d: d["trained"]["51201"].update(last="soon"), lambda d: d["trained"]["51201"].update(hours=None)):
        d = copy.deepcopy(DOC)
        change(d)
        assert C.check(d)


# ------------------------------------------------------------------------------------------------ the watch
def notices_page(*more, n=60):
    rows = [f'<li>Jan 2: <a href="/media/notification/pdf_2026/scn26-{k}_radar.pdf"><strong>SCN26-{k}</strong>: A radar</a></li>' for k in range(n)]
    return "<ul>" + "\n".join(rows + [f'<li>Dec&nbsp;9:&nbsp;<a href="/media/notification/pdf_2026/{f}"><strong>X</strong>: {t}</a>&nbsp;</li>'
                                      for f, t in more]) + "</ul>"


def test_only_notices_about_the_gfs_count():
    got = W.gfs_notices(notices_page(
        ("a.pdf", "Proposed Upgrade to the Global Forecast System"), ("b.pdf", "Upgrade GFSv17 &amp; GDAS @someone"),
        ("c.pdf", "Implementation of the Artificial Intelligence Global Forecast System (AIGFS) upgrade"),
        ("d.pdf", "Changes to GFS MOS and LAMP Guidance"), ("e.pdf", "Changes to the GFS-based Model Output Statistics (MOS)"),
        ("f.pdf", "Upgrade of the GEFS")))
    assert sorted(got) == ["a.pdf", "b.pdf"]
    assert got["b.pdf"] == ("Dec 9: X: Upgrade GFSv17 & GDAS someone", "https://www.weather.gov/media/notification/pdf_2026/b.pdf")
    assert W.gfs_notices(None) is None and W.gfs_notices("<html>maintenance</html>") is None and W.gfs_notices(notices_page(n=3)) is None


def test_the_watch_tells_once_and_asks_for_a_retraining_on_a_minor_version():
    a, b = {"a.pdf": ("A", "u/a")}, {"a.pdf": ("A", "u/a"), "b.pdf": ("B", "u/b")}
    s, issues, retrain = W.decide(None, (16, 3), a, "v16")
    assert not issues and not retrain, "the first run only remembers"
    s = W.read_state(W.state_body(s))
    assert W.decide(s, (16, 3), a, "v16") == (s, [], False)
    s2, issues, retrain = W.decide(s, (16, 4), b, "v16")
    assert [t for t, _ in issues] == ["NOAA's GFS is now v16.4 (was v16.3)", "NWS notice about the GFS: B"] and retrain
    assert W.decide(s2, (16, 4), b, "v16")[1:] == ([], False)
    _, issues, retrain = W.decide(s2, (17, 0), b, "v16")
    assert len(issues) == 1 and "hides the Calibration checkbox" in issues[0][1] and not retrain
    assert W.decide(s2, (16, 3), b, "v16")[2] is False, "a step back is told, not trained on"


def test_an_unreadable_page_is_told_after_three_weeks_and_forgets_nothing():
    s, _, _ = W.decide(None, (16, 3), {"a.pdf": ("A", "u")}, "v16")
    told = []
    for week in range(5):
        s, issues, retrain = W.decide(s, None, None if week < 4 else {"a.pdf": ("A", "u")}, "v16")
        told.append(len(issues))
        assert not retrain and s["version"] == [16, 3] and s["notices"] == ["a.pdf"]
    assert W.decide(s, (16, 3), {}, "v16")[0]["unread"] == {"version": 0, "notices": 0}, "a page without GFS notices is read"
    assert told == [0, 0, 2, 0, 0] and s["unread"] == {"version": 5, "notices": 0}


def test_the_watchs_run_opens_issues_before_it_saves(monkeypatch, tmp_path):
    calls = []
    held = {"number": 7, "title": W.STATE_TITLE, "user": {"login": W.BOT},
            "body": W.state_body({"version": [16, 3], "notices": [], "unread": {}})}
    fake = {"number": 6, "title": W.STATE_TITLE, "user": {"login": "somebody"}, "body": "x"}

    def call(self, method, path, data=None):
        calls.append((method, path.split("?")[0], data))
        return [fake, held] if method == "GET" else {"number": 8, "html_url": "u"}
    monkeypatch.setattr(W.GitHub, "call", call)
    monkeypatch.setattr(W, "fetch", lambda url: listing("v16.4") if url == C.VERSION_URL else notices_page())
    monkeypatch.setattr(sys, "argv", ["watch.py"])
    for k, v in (("GITHUB_REPOSITORY", "Owner/repo"), ("GITHUB_TOKEN", "t"), ("GITHUB_OUTPUT", str(tmp_path / "out"))):
        monkeypatch.setenv(k, v)
    W.main()
    assert [(m, p) for m, p, _ in calls] == [("GET", "issues"), ("POST", "issues"), ("PATCH", "issues/7")]
    assert calls[1][2]["assignees"] == ["Owner"] and W.read_state(calls[2][2]["body"])["version"] == [16, 4]
    assert (tmp_path / "out").read_text() == "retrain=true\n"


# ------------------------------------------------------------------------------------------------ the guard
@pytest.fixture(scope="module")
def guard():
    pytest.importorskip("numpy")
    import refresh_guard
    return refresh_guard


def made_up(G, sid, boost=1.2, more=0):
    """A station's hours: one 1.5 m, 15-s swell from NW, the buoy `boost` times higher; `more` hours after the last training."""
    import numpy as np
    from datetime import datetime
    last = (datetime.strptime(DOC["trained"][sid]["last"], "%Y%m%d%H") - G.F.EPOCH).total_seconds() / 3600

    class D:
        hour = np.r_[last - np.arange(400)[::-1], last + 1 + np.arange(more)]
        n = len(hour)
        day, lead, u = np.zeros(n, int), np.zeros(n), np.full(n, 5.0)
        hs, phs, ws = np.full(n, 1.5), np.tile([1.5, 0, 0, 0, 0, 0], (n, 1)), np.zeros((n, 6), bool)
        w8 = G.F.nodes(np.full((n, 6), 16.0), np.full((n, 6), 315.0))
        w = G.F.nodes(np.full((n, 6), 16.0), np.full((n, 6), 315.0), phs)
        e = np.zeros((n, 6, 3, G.F.NB))
        obs_hs = hs * boost
    return D


def ruling(G, change=lambda d: None, version=(16, 3), old_change=lambda d: None, more=200, **kw):
    """The guard's verdict on flat x1.2 factors after `change`."""
    old = copy.deepcopy(DOC)
    for sid in old["stations"]:
        old["stations"][sid], old["trained"][sid]["hours"] = [[1.2] * NG for _ in range(3)], 400
    old_change(old)
    new = copy.deepcopy(old)
    change(new)
    ok, lines = G.check(old, new, {s: made_up(G, s, more=more if s == "51201" else 0, **kw) for s in DOC["stations"]}, version)
    return ok, [x for x in lines if x.startswith("NO: ")]


def all_factors(value, sid="51201"):
    return lambda d: d["stations"].update({sid: [[value] * NG for _ in range(3)]})


def one_factor(value, grids=(0, 1, 2)):
    def change(d):
        for g in grids:
            d["stations"]["51201"][g][3] = d["stations"]["51201"][g][NG // 2 + 3] = value   # 6 s from SE, both sizes: no hour here uses it
    return change


def test_the_guard_lets_small_moves_through(guard):
    assert ruling(guard) == (True, [])
    assert ruling(guard, one_factor(1.3), version=(16, 4)) == (True, [])
    assert ruling(guard, all_factors(1.25), boost=1.25) == (True, [])


@pytest.mark.parametrize("why, kw", [
    ("version", dict(version=(17, 0))), ("version", dict(version=None)),
    ("rules changed", dict(change=lambda d: d["limits"].update(swell=[0.5, 2.0]))),
    ("rules changed", dict(change=lambda d: d.update(extra=1))),
    ("rules changed", dict(change=lambda d: d.update(sizes=[0.5, 1.5]))),
    ("size axis was switched on", dict(change=lambda d: d["stations"]["51201"][0].__setitem__(3, 1.25))),
    ("size axis was switched off", dict(old_change=lambda d: d["stations"]["51201"][0].__setitem__(3, 1.25),
                                        change=lambda d: d["stations"]["51201"][0].__setitem__(3, 1.2))),
    ("stations changed", dict(change=lambda d: (d["stations"].pop("51205"), d["trained"].pop("51205")))),
    ("stations changed", dict(change=lambda d: (d["stations"].update({"51208": d["stations"]["51201"]}),
                                                d["trained"].update({"51208": d["trained"]["51201"]})))),
    ("moved by more than", dict(change=one_factor(1.301))), ("moved by more than", dict(change=one_factor(1.09))),
    ("from day to day", dict(old_change=one_factor(1.45, (0,)), change=one_factor(1.51, (0,)))),
    ("do worse", dict(change=all_factors(1.15))),
    ("no longer beat raw", dict(boost=1.05)), ("new hours to judge", dict(more=99)),
    ("data shrank", dict(old_change=lambda d: d["trained"]["51202"].update(hours=410))),
    ("damaged", dict(change=lambda d: d["stations"]["51201"].pop())),
])
def test_each_rule_blocks_publishing_on_its_own(guard, why, kw):
    ok, no = ruling(guard, **kw)
    assert not ok and no and all(why in x for x in no), no


# ------------------------------------------------------------------------------------------------ the publish script
def git(cwd, *a):
    return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "core.autocrlf=false", *a], cwd=cwd,
                          capture_output=True, text=True, check=True).stdout.strip()


@pytest.fixture
def repo(tmp_path):
    """run(verdict, ...) -> the issue titles; a bare origin, a checkout of production and a stand-in for gh."""
    bash = shutil.which("bash")
    if not bash or "system32" in bash.lower():
        pytest.skip("no bash")
    origin, work, result = tmp_path / "origin", tmp_path / "work", tmp_path / "result"
    git(tmp_path, "init", "-q", "--bare", str(origin))
    git(tmp_path, "init", "-q", "-b", "Live-Buoy-Update", str(work))
    git(work, "config", "core.autocrlf", "false")
    old, new = copy.deepcopy(DOC), copy.deepcopy(DOC)
    new["trained"]["51201"]["last"] = "2027010100"
    (work / "gfs_calib.json").write_text(json.dumps(old), newline="\n")
    (work / "app.py").write_text("1\n", newline="\n")
    git(work, "add", "."), git(work, "commit", "-q", "-m", "a"), git(work, "remote", "add", "origin", origin.as_posix())
    git(work, "push", "-q", "origin", "Live-Buoy-Update")
    result.mkdir()
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "gh").write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$@" >> "$GH_LOG"\n', newline="\n")
    os.chmod(tmp_path / "bin" / "gh", 0o755)
    health = tmp_path / "healthz.json"
    health.write_text(json.dumps({"gfs": {"version": {"trained_to": {s: t["last"] for s, t in new["trained"].items()}}}}))
    script = tmp_path / "publish.sh"
    script.write_bytes(open(os.path.join(ROOT, "tools", "calib", "publish.sh"), "rb").read().replace(b"\r\n", b"\n"))

    def run(verdict, dry="false", before=lambda: None, check=True):
        if verdict:
            (result / "verdict").write_text(verdict + "\n", newline="\n")
            (result / "report.txt").write_text("the report\n", newline="\n")
            (result / "old.json").write_text(json.dumps(old), newline="\n")
            (result / "gfs_calib.json").write_text(json.dumps(new), newline="\n")
        before()
        env = dict(os.environ, RESULT=result.as_posix(), DRY=dry, GITHUB_RUN_ID="9", GITHUB_SERVER_URL="s", GITHUB_REPOSITORY="Owner/repo",
                   GITHUB_REPOSITORY_OWNER="Owner", GITHUB_STEP_SUMMARY=(tmp_path / "sum").as_posix(), GH_LOG=(tmp_path / "gh.log").as_posix(),
                   PYTHON=sys.executable.replace("\\", "/"), HEALTH=health.as_uri(), WAIT_TRIES="1", WAIT_S="0",
                   PATH=str(tmp_path / "bin") + os.pathsep + os.environ["PATH"])
        p = subprocess.run([bash, script.as_posix()], cwd=work, env=env, capture_output=True, text=True)
        assert (p.returncode == 0) is check, p.stdout + p.stderr
        log = tmp_path / "gh.log"
        said = log.read_text() if log.exists() else ""
        heads = {r.split("/", 2)[2]: h for h, r in (x.split() for x in git(origin, "show-ref").splitlines())}
        return said, heads
    run.work, run.origin, run.result = work, origin, result
    run.start = git(work, "rev-parse", "HEAD")
    return run


def test_a_pass_publishes_the_one_file_with_a_rollback_tag(repo):
    said, heads = repo("pass")
    tag = [r for r in heads if r.startswith("prod-pre-calib-")]
    assert len(tag) == 1 and heads[tag[0]] == repo.start and set(heads) == {"Live-Buoy-Update", tag[0]}
    assert git(repo.origin, "diff", "--name-only", repo.start, "Live-Buoy-Update") == "gfs_calib.json"
    assert "new factors published" in said and "The live site is using them." in said and "the report" in said and "@Owner" in said


def test_a_fail_waits_on_a_branch(repo):
    said, heads = repo("fail")
    assert heads["Live-Buoy-Update"] == repo.start and len(heads) == 2 and [r for r in heads if r.startswith("calib-refresh-")]
    assert "your decision is needed" in said


def test_no_result_changes_nothing(repo):
    said, heads = repo(None)
    assert heads == {"Live-Buoy-Update": repo.start} and "did not finish" in said


def test_a_dry_run_pushes_nothing_and_opens_no_issue(repo):
    assert repo("pass", dry="true") == ("", {"Live-Buoy-Update": repo.start})


def test_a_production_file_that_changed_meanwhile_is_never_overwritten(repo):
    def other():
        (repo.result / "old.json").write_text("{}")
    said, heads = repo("pass", before=other)
    assert heads["Live-Buoy-Update"] == repo.start and "your decision is needed" in said and "changed while this ran" in said


def test_a_production_branch_that_moved_meanwhile_refuses_the_push_and_the_tag(repo, tmp_path):
    def moved():
        git(tmp_path, "clone", "-q", "-b", "Live-Buoy-Update", repo.origin.as_posix(), "c2")
        (tmp_path / "c2" / "app.py").write_text("2\n")
        git(tmp_path / "c2", "commit", "-qam", "b"), git(tmp_path / "c2", "push", "-q", "origin", "Live-Buoy-Update")
        repo.moved = git(tmp_path / "c2", "rev-parse", "HEAD")
    said, heads = repo("pass", before=moved)
    assert heads["Live-Buoy-Update"] == repo.moved and not [r for r in heads if r.startswith("prod-pre")] and "your decision is needed" in said


def test_a_push_the_live_site_does_not_show_is_told(repo, tmp_path):
    said, heads = repo("pass", before=lambda: (tmp_path / "healthz.json").write_text("{}"))
    assert heads["Live-Buoy-Update"] != repo.start and "the live site does not show them" in said and "Check Render" in said


def test_any_other_changed_file_stops_it(repo):
    said, heads = repo("pass", before=lambda: (repo.work / "app.py").write_text("3\n"), check=False)
    assert said == "" and heads == {"Live-Buoy-Update": repo.start}


def test_the_workflow():
    text = open(os.path.join(ROOT, ".github", "workflows", "gfs-calib.yml"), encoding="utf-8").read()
    assert text.count("'37 9 * * 1'") == 1 and text.count('"37 9 * * 1"') == 1, "the job's condition names its own schedule"
    assert text.count("'17 11 1 1,4,7,10 *'") == 1 and text.count('"17 11 1 1,4,7,10 *"') == 1
    retrain, publish = text.split("\n  retrain:\n")[1].split("\n  publish:\n")
    assert "write" not in retrain.replace("--write", "") and "pip" not in publish and text.count("contents: write") == 1
    assert ("github.ref != 'refs/heads/Live-Buoy-Update' || (github.event_name != 'schedule' && inputs.publish != true && "
            "needs.watch.outputs.retrain != 'true')") in publish and "needs: [watch, retrain]" in publish
    keep = open(os.path.join(ROOT, ".github", "workflows", "model-frames-keepalive.yml"), encoding="utf-8").read()
    assert "gh workflow enable gfs-calib.yml" in keep
