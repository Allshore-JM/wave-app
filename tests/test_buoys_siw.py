"""Plan section 121: South Island Waves (University of Canterbury) through Sofar's API, with the token UC gave the site;
on real answers captured once by tests/capture_siw_fixtures.py (2026-12-03 00:40 UTC). The fixtures hold no token: the
tests use a made-up one and check it goes only in the `token` header."""
import json
import os
import sys
from datetime import datetime, timezone

import pytest
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import app as A  # noqa: E402
import buoy_sources as B  # noqa: E402

FIX = os.path.join(HERE, "fixtures", "siw")
NOW = datetime(2026, 12, 3, 0, 45, tzinfo=timezone.utc).timestamp()     # just after the capture
TOKEN = "made-up-test-token-0123456789"
TASMAN, TIMARU = "SPOT-31023C", "SPOT-32773C"
QUIET = ("SPOT-31020C", "SPOT-31055C", "SPOT-31340C", "SPOT-31632C")      # no reading in the last 26 h


def fx(name):
    return open(os.path.join(FIX, name), "rb").read()


class _Resp:
    def __init__(self, body, status=200):
        self.content = body if isinstance(body, bytes) else body.encode("utf-8")
        self.status_code = status
        self.headers = {}

    def json(self):
        return json.loads(self.content.decode("utf-8"))


class FileHTTP:
    """Answers each URL from `route(url)`: a fixture name, (body, status), an Exception to raise, or None (404)."""
    def __init__(self, route):
        self.route, self.calls = route, []

    def get(self, url, **kw):
        self.calls.append((url, dict(kw.get("headers") or {})))
        got = self.route(url)
        if got is None:
            return _Resp(b'{"message": "not found"}', 404)
        if isinstance(got, Exception):
            raise got
        if isinstance(got, tuple):
            return _Resp(got[0], got[1])
        return _Resp(fx(got))


def sofar(url):
    if url.endswith("/api/devices"):
        return "devices.json"
    sid = url.split("spotterId=", 1)[1].split("&", 1)[0]
    return "wave_%s.json" % sid


class Clock:
    def __init__(self, now=NOW):
        self.now = now

    def time(self):
        return self.now

    def monotonic(self):
        return self.now


@pytest.fixture(autouse=True)
def _clock(monkeypatch):
    clock = Clock()
    monkeypatch.setattr(B, "time", clock)
    return clock


def provider(route=sofar):
    http = FileHTTP(route)
    return B.SouthIslandWavesProvider(TOKEN, http=http), http


# ------------------------------------------------------------------ the parser

def test_timaru_readings_with_peak_mean_direction_sst_and_both_partitions():
    raw = json.loads(fx("wave_%s.json" % TIMARU))["data"]
    rows, pos = B.parse_sofar_waves({"data": raw}, NOW)
    assert len(rows) == len(raw["waves"]) == 26
    assert [r["time_utc"] for r in rows] == sorted(r["time_utc"] for r in rows)
    last, w = rows[-1], raw["waves"][-1]
    assert last["time_utc"] == w["timestamp"][:19] + "Z" and last["dir_kind"] == "from"
    assert last["hs_m"] == round(w["significantWaveHeight"], 2)
    assert last["tp_s"] == round(w["peakPeriod"], 2) and last["mean_period_s"] == round(w["meanPeriod"], 2)
    assert last["dir_deg"] == round(w["peakDirection"], 1)
    assert last["dir_spread_deg"] == round(w["peakDirectionalSpread"], 1)
    assert last["sst_c"] == round(raw["surfaceTemp"][-1]["degrees"], 2)
    parts = {p["label"]: p for p in last["partitions"]}
    src = raw["partitionData"][-1]["partitions"]
    assert set(parts) == {"Swell", "Wind sea"}
    assert parts["Swell"]["hs_m"] == round(src[0]["significantWaveHeight"], 2)
    assert parts["Swell"]["period_s"] == round(src[0]["meanPeriod"], 2) > parts["Wind sea"]["period_s"]
    assert parts["Wind sea"]["dir_deg"] == round(src[1]["meanDirection"], 1)
    assert pos == (round(w["latitude"], 5), round(w["longitude"], 5))
    assert -44.5 < pos[0] < -44.3 and 171.2 < pos[1] < 171.4                  # off Timaru


def test_tasman_bay_half_hourly_without_partitions_and_sst_only_on_the_hour():
    rows, pos = B.parse_sofar_waves(json.loads(fx("wave_%s.json" % TASMAN)), NOW)
    assert len(rows) == 51 and not any("partitions" in r for r in rows)
    assert sum(1 for r in rows if "sst_c" in r) == 26
    assert -41.1 < pos[0] < -40.8 and 173.0 < pos[1] < 173.4                  # Tasman Bay, off Nelson


def test_a_quiet_buoy_answers_no_rows_and_a_broken_answer_raises():
    for sid in QUIET:
        assert B.parse_sofar_waves(json.loads(fx("wave_%s.json" % sid)), NOW) == ([], None)
    for bad in ({}, {"data": {}}, {"data": {"waves": "x"}}, []):
        with pytest.raises(ValueError):
            B.parse_sofar_waves(bad, NOW)


def test_bad_values_are_left_out_or_blanked():
    w = {"significantWaveHeight": 1.2, "peakPeriod": 30.0, "meanPeriod": 5.0, "peakDirection": 400,
         "peakDirectionalSpread": 20, "timestamp": "2026-12-02T23:00:00.000Z", "latitude": -44.38, "longitude": 171.27}
    rows, _ = B.parse_sofar_waves({"data": {"waves": [
        w,
        dict(w, significantWaveHeight=None, timestamp="2026-12-02T22:00:00.000Z"),      # no height
        dict(w, timestamp="2026-12-03T05:00:00.000Z"),                                   # in the future
        dict(w, timestamp="2026-12-02T21:00:00"),                                        # no zone
        dict(w, significantWaveHeight=45, timestamp="2026-12-02T20:00:00.000Z"),        # impossible
    ]}}, NOW)
    assert len(rows) == 1
    assert rows[0]["tp_s"] is None                                   # a 30 s peak beside a 5 s mean is not a peak
    assert rows[0]["dir_deg"] is None


def test_device_names_fall_back_to_a_clean_place_name():
    assert B._siw_clean_name("Kaikoura (SPOT-31055C)", "x") == "Kaikoura"
    assert B._siw_clean_name("Timaru_2025_SPOT-32773C", "x") == "Timaru"
    assert B._siw_clean_name("Timaru (2025_Primeport) 31340C", "x") == "Timaru (Primeport)"
    assert B._siw_clean_name("SPOT-31020C (Pegasus Bay)", "x") == "Pegasus Bay"
    assert B._siw_clean_name("SPOT-1234", "SPOT-1234") == "SPOT-1234"
    names = {d["spotterId"]: d["name"] for d in json.loads(fx("devices.json"))["data"]["devices"]}
    assert set(names) <= set(B.SIW_NAMES)                            # every device today has its proper name


# ------------------------------------------------------------------ the provider

def test_the_two_live_buoys_are_listed_with_their_place_names_and_the_quiet_ones_are_not():
    p, http = provider()
    st = {s["local_id"]: s for s in p._fetch_stations()}
    assert set(st) == {TASMAN, TIMARU}
    assert st[TIMARU]["name"] == "Timaru (Canterbury)" and st[TASMAN]["name"] == "Tasman Bay (Tūātea)"
    assert st[TIMARU]["latest_time"] == "2026-12-03T00:10:00Z"
    d = p.detail(TIMARU)
    assert d["latest"]["time_utc"] == "2026-12-03T00:10:00Z" and len(d["recent"]) == 25   # 24 h of hourly rows
    assert p.latest(TASMAN)["time_utc"] == "2026-12-02T23:55:00Z"
    assert p.detail("SPOT-31020C") == {"latest": None, "recent": []}
    assert len(http.calls) == 7                                     # the list, then each of the six devices


def test_the_token_goes_only_in_the_token_header():
    p, http = provider()
    lst = p.list_stations()
    for url, headers in http.calls:
        assert url.startswith("https://api.sofarocean.com/api/") and TOKEN not in url
        assert headers.get("token") == TOKEN and "allshoresurf.com" in headers.get("User-Agent", "")
        assert "Referer" not in headers
    assert TOKEN not in json.dumps(lst) and TOKEN not in json.dumps(p.status()) and TOKEN not in repr(p)
    assert {s["id"] for s in lst} == {"siw:" + TASMAN, "siw:" + TIMARU}
    assert all(s["source"] == "SIW" for s in lst)


def test_a_refused_token_is_access_denied_and_the_held_list_stays(_clock):
    p, http = provider()
    assert len(p.list_stations()) == 2
    http.route = lambda u: (b'{"message": "Unauthorized"}', 401)
    with pytest.raises(B.AccessDenied):
        p._fetch_stations()
    _clock.now += p.list_ttl_sec + 1
    p.refresh()
    assert len(p.list_stations()) == 2                                  # kept for keep_on_failure_sec
    s = p.status()
    assert "AccessDenied" in (s["last_error"] or "") and TOKEN not in json.dumps(s)


def test_one_buoy_failing_keeps_its_held_entry_and_all_failing_raises(_clock):
    p, http = provider()
    p._fetch_stations()
    held = p.detail(TIMARU)["latest"]
    http.route = lambda u: (requests.exceptions.ConnectTimeout("x") if TIMARU in u else sofar(u))
    st = {s["local_id"] for s in p._fetch_stations()}
    assert st == {TASMAN, TIMARU} and p.detail(TIMARU)["latest"] == held
    http.route = lambda u: (requests.exceptions.ConnectTimeout("x") if "spotterId" in u else sofar(u))
    with pytest.raises(RuntimeError):
        p._fetch_stations()


def test_a_buoy_that_never_answered_is_not_invented_when_it_fails():
    p, _ = provider(lambda u: (b"oops", 500) if TIMARU in u else sofar(u))
    assert {s["local_id"] for s in p._fetch_stations()} == {TASMAN}


def test_dedup_keeps_tasmans_own_hilltop_marker():
    assert B._station_priority({"source": "SIW"}) < B._station_priority({"source": "HILLTOP"})
    km = 1.0 / 111.195
    siw = {"id": "siw:" + TASMAN, "source": "SIW", "name": "Tasman Bay (Tūātea)", "lat": -41.15, "lon": 173.2,
           "capabilities": {}}
    hill = {"id": "hilltop:tasman:Tuatea", "source": "HILLTOP", "name": "Tuatea Buoy", "lat": -41.15 + 0.17 * km,
            "lon": 173.2, "capabilities": {}}
    merged = B.merge_stations([[siw], [hill]])
    assert [m["id"] for m in merged] == ["hilltop:tasman:Tuatea"]


def test_the_provider_is_built_only_with_its_token(monkeypatch):
    monkeypatch.setattr(A, "_BUOY_PROVIDERS", None)
    monkeypatch.delenv("SIW_SOFAR_TOKEN", raising=False)
    assert "SIW" not in {p.source for p in A._build_buoy_providers()}
    monkeypatch.setattr(A, "_BUOY_PROVIDERS", None)
    monkeypatch.setenv("SIW_SOFAR_TOKEN", " " + TOKEN + " ")
    siw = [p for p in A._build_buoy_providers() if p.source == "SIW"]
    assert len(siw) == 1 and siw[0]._token == TOKEN
    monkeypatch.setattr(A, "_BUOY_PROVIDERS", None)
