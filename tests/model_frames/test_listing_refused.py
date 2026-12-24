"""A 403/404 to a public bucket's LISTING (2026-12-20 NOAA, 2026-12-23 ECMWF twice): offline tests.

It used to end the job with a traceback and a failure mail. Now it is asked again, then the tick ends quietly (exit 3),
and only a live run that has grown old makes it a failure.
"""
import json
import os
import sys
import urllib.error
from datetime import datetime, timedelta, timezone

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "tools", "model_frames"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import ecmwf as X         # noqa: E402
import ecmwf_fetch as EF  # noqa: E402
import fetch as F         # noqa: E402
import points as PT       # noqa: E402
import publish as P       # noqa: E402
import run as R           # noqa: E402
from test_job import FakeClient, _env, _listing_xml   # noqa: E402

JOBS = {"gfs": (R.main, P.PREFIX, 18), "ecmwf": (X.main, P.ECMWF_PREFIX, 30), "points": (PT.main, PT.PREFIX, 18)}


class _Answer:
    status = 200

    def __init__(self, body):
        self.body = body

    def read(self):
        return self.body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


@pytest.fixture
def net(monkeypatch):
    """urlopen answers from `script` (an int = that HTTP error; the last answer repeats); -> (script, urls, sleeps)."""
    script, urls, sleeps = [], [], []
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)     # the tests' alarms stay out of CI's own summary

    def urlopen(req, timeout=None):
        urls.append(req.full_url)
        a = script.pop(0) if len(script) > 1 else script[0]
        if isinstance(a, int):
            raise urllib.error.HTTPError(req.full_url, a, "x", {}, None)
        return _Answer(a)
    monkeypatch.setattr(F.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(F.time, "sleep", sleeps.append)          # one time module: ecmwf_fetch's too
    return script, urls, sleeps


def _live(client, prefix, age_h, run="2026122312"):
    pub = (datetime.now(timezone.utc) - timedelta(hours=age_h)).strftime("%Y-%m-%dT%H:%M:%SZ")
    client.objects[P.latest_key(prefix)] = {"body": json.dumps({"run": run, "complete": True, "published_utc": pub}).encode(), "ct": "", "cc": ""}


@pytest.mark.parametrize("request_", [None, EF._request], ids=["noaa", "ecmwf"])
@pytest.mark.parametrize("code", [403, 404])
def test_a_refused_listing_is_asked_again(net, request_, code):
    script, urls, sleeps = net
    script += [code, code, _listing_xml(["p/a", "p/b"])]
    assert F.list_keys("p/", request=request_) == ["p/a", "p/b"]
    assert len(urls) == 3 and len(set(urls)) == 1 and sleeps == list(F.LISTING_WAITS_S[:2])


def test_a_listing_refused_every_time_raises_and_is_never_read_as_empty(net):
    script, urls, sleeps = net
    script += [404]
    with pytest.raises(F.Refused, match="404 https://"):
        F.list_keys("p/")
    assert len(urls) == len(F.LISTING_WAITS_S) + 1 and sleeps == list(F.LISTING_WAITS_S) and F.LISTING_WAITS_S == (2, 5, 10, 20)


def test_a_refused_second_page_is_asked_again_too(net):
    script, urls, _sleeps = net
    script += [_listing_xml(["p/a"], truncated=True, token="t2"), 404, _listing_xml(["p/b"])]
    assert F.list_keys("p/") == ["p/a", "p/b"]
    assert len(urls) == 3 and urls[1] == urls[2] and urls[2].endswith("continuation-token=t2")


@pytest.mark.parametrize("request_,tries", [(F._request, 4), (EF._request, len(EF.OTHER_WAITS_S) + 1)], ids=["noaa", "ecmwf"])
def test_a_failing_listing_keeps_its_own_tries_only(net, request_, tries):
    script, urls, _sleeps = net
    script += [500]
    with pytest.raises(F.TransportError):
        F.list_keys("p/", request=request_)
    assert len(urls) == tries


def test_a_refused_object_is_not_asked_again(net):
    script, urls, sleeps = net
    script += [404]
    for request in (F._request, EF._request):
        with pytest.raises(F.NotReady):
            request("https://h/object")
    assert len(urls) == 2 and sleeps == []


def test_a_throttled_listing_keeps_its_own_ladder_only(net):
    script, urls, sleeps = net
    script += [503]
    with pytest.raises(EF.Throttled):
        F.list_keys("p/", request=EF._request)
    assert len(urls) == len(EF.THROTTLE_WAITS_S) + 1 and sleeps == list(EF.THROTTLE_WAITS_S)


@pytest.mark.parametrize("job", JOBS)
def test_the_tick_ends_quietly_while_the_live_run_is_fresh(net, monkeypatch, capsys, tmp_path, job):
    main, prefix, limit = JOBS[job]
    net[0].append(404)
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(tmp_path / "s.md"))
    c = FakeClient(); _env(monkeypatch, c)
    _live(c, prefix, limit - 1)
    assert main([]) == 3 and "listing refused (404" in capsys.readouterr().out
    assert "the next tick tries again" in (tmp_path / "s.md").read_text()
    assert c.log == []                                           # no failure record, no back-off, the pointer untouched


@pytest.mark.parametrize("job", JOBS)
def test_a_bucket_that_stays_refused_fails_loudly_at_most_once_in_six_hours(net, monkeypatch, capsys, job):
    main, prefix, limit = JOBS[job]
    net[0].append(404)
    c = FakeClient(); _env(monkeypatch, c)
    _live(c, prefix, limit + 1)
    assert main([]) == 1
    out = capsys.readouterr().out
    assert f"listing is refused and the live run 2026122312 is {limit + 1} h old (limit {limit} h)" in out
    assert c.log == [("put", R.stale_alarm_key(prefix))]
    assert main([]) == 3 and "already reported" in capsys.readouterr().out


@pytest.mark.parametrize("job", JOBS)
def test_a_dry_run_never_opens_the_store(net, monkeypatch, job):
    net[0].append(404)
    monkeypatch.setattr(P, "Store", lambda *a: (_ for _ in ()).throw(AssertionError("store opened")))
    assert JOBS[job][0](["--dry-run"]) == 3


def test_a_local_points_build_never_opens_the_store(net, monkeypatch, tmp_path):
    net[0].append(404)
    monkeypatch.setattr(P, "Store", lambda *a: (_ for _ in ()).throw(AssertionError("store opened")))
    assert PT.main(["--local", str(tmp_path / "out")]) == 3


@pytest.mark.parametrize("job", JOBS)
def test_a_listing_that_recovers_goes_on_to_the_live_run(net, monkeypatch, capsys, job):
    """End to end over the real discovery: one 404, then the listings of a complete run that is already live."""
    main, prefix, _limit = JOBS[job]
    mod = {"gfs": F, "ecmwf": EF, "points": PT}[job]
    newest = (F if job == "points" else mod).candidate_runs()[0]
    keys, run = mod.needed_keys(newest), P.run_key(newest)
    real, first = F.urllib.request.urlopen, [404]

    def urlopen(req, timeout=None):
        if first:
            net[0][:] = [first.pop()]
        else:
            pre = req.full_url.split("prefix=", 1)[1].split("&", 1)[0]
            net[0][:] = [_listing_xml([k for k in keys if k.startswith(pre)])]
        return real(req, timeout)
    monkeypatch.setattr(F.urllib.request, "urlopen", urlopen)
    c = FakeClient(); _env(monkeypatch, c)
    _live(c, prefix, 1, run=run)
    assert main([]) == 0 and f"run {run} already live" in capsys.readouterr().out
    assert net[2] == [F.LISTING_WAITS_S[0]]
