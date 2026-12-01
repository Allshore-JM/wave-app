"""Plan section 120: Korea's KMA buoys through the WMO WIS2 global cache when KMA's own wis2box node cannot be read (BUFR
template 301150 + 315008, read without eccodes); on real answers captured once by tests/capture_kma_cache_fixtures.py
(2026-12-01 19:22 UTC): the cache's files and the node's answers for the same three buoys and hours."""
import json
import os
import sys
from datetime import datetime, timezone

import pytest
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import buoy_sources as B  # noqa: E402

FIX = os.path.join(HERE, "fixtures", "kma_cache")
SPC_FIX = os.path.join(HERE, "fixtures", "buoys_pacific")
NOW = datetime(2026, 12, 1, 19, 30, tzinfo=timezone.utc).timestamp()     # just after the capture
FILES = sorted(n for n in os.listdir(FIX) if n.endswith(".bufr4"))
WAVES = ("0-22000-0-2200193", "0-410-0-22101")
EMPTY = "0-22000-0-2200306"                       # its files hold no wave height


def fx(name, where=FIX):
    return open(os.path.join(where, name), "rb").read()


class _Resp:
    def __init__(self, body, status=200):
        self.content = body if isinstance(body, bytes) else body.encode("utf-8")
        self.status_code = status
        self.headers = {}

    def json(self):
        return json.loads(self.content.decode("utf-8"))


class FileHTTP:
    """Answers each URL from `route(url)`: a fixture name, bytes, an Exception to raise, or None (404)."""
    def __init__(self, route):
        self.route, self.calls = route, []

    def get(self, url, **kw):
        self.calls.append(url)
        name = self.route(url)
        if name is None:
            return _Resp(b"<Error><Code>NoSuchKey</Code></Error>", 404)
        if isinstance(name, Exception):
            raise name
        return _Resp(name if isinstance(name, bytes) else fx(name))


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


def node_route(url):
    for var in B.WIS2_WAVE_VARS:
        if "name=%s&" % var in url:
            return "node_%s.json" % var
    return None


def cache_route(url):
    if "list-type=2" in url:
        return "list.xml"
    name = url.rsplit("/", 1)[-1]
    return name if name in FILES else None


def dead_node(url):
    if "kma.go.kr" in url:
        return requests.exceptions.ConnectTimeout("connect timeout=10")
    return cache_route(url)


def both(url):
    return node_route(url) if "kma.go.kr" in url else cache_route(url)


def node_calls(http):
    return [u for u in http.calls if "kma.go.kr" in u]


# ------------------------------------------------------------------ the decoder

def test_moored_decoder_equals_eccodes_on_real_messages():
    exp = json.loads(fx("expected.json"))
    assert len(FILES) == 9 and set(exp) == set(FILES)
    codes = {22070: "#1#significantWaveHeight", 22073: "#1#maximumWaveHeight", 22074: "#1#averageWavePeriod",
             22071: "#1#spectralPeakWavePeriod", 22076: "#1#directionFromWhichDominantWavesAreComing",
             22049: "#1#seaSurfaceTemperature", 5001: "#1#latitude", 6001: "#1#longitude", 4001: "#1#year",
             4002: "#1#month", 4003: "#1#day", 4004: "#1#hour", 4005: "#1#minute",
             1128: "#1#wigosLocalIdentifierCharacter", 1015: "#1#stationOrSiteName"}
    for n in FILES:
        subsets = B.decode_bufr_moored(fx(n))
        assert len(subsets) == 1
        first = {}
        for d, v in subsets[0]:
            first.setdefault(d, v)
        for d, key in codes.items():
            e, got = exp[n][key], first.get(d)
            if e is None or isinstance(e, str):
                assert got == e, (n, key)
            else:
                assert got == pytest.approx(e), (n, key)


def test_moored_reading_fields_and_a_file_without_waves():
    n = "WIGOS_0-22000-0-2200193_20261201T190000.bufr4"
    wsi, lat, lon, o = B.bufr_moored_reading(B.decode_bufr_moored(fx(n))[0], NOW)
    e = json.loads(fx("expected.json"))[n]
    assert wsi == "0-22000-0-2200193" and (lat, lon) == (round(e["#1#latitude"], 5), round(e["#1#longitude"], 5))
    assert o["time_utc"] == "2026-12-01T19:00:00Z" and o["dir_kind"] == "from"
    assert o["hs_m"] == round(e["#1#significantWaveHeight"], 2) and o["hmax_m"] == round(e["#1#maximumWaveHeight"], 2)
    assert o["mean_period_s"] == round(e["#1#averageWavePeriod"], 2)
    assert o["sst_c"] == round(e["#1#seaSurfaceTemperature"] - 273.15, 2) and 0 < o["sst_c"] < 35
    for t in ("170000", "180000", "190000"):
        assert B.bufr_moored_reading(B.decode_bufr_moored(fx("WIGOS_%s_20261201T%s.bufr4" % (EMPTY, t)))[0],
                                     NOW) is None
    assert B.bufr_moored_reading([(1125, 0)], NOW) is None


def test_each_decoder_refuses_the_other_template_and_broken_messages():
    kma = fx(FILES[0])
    spc = fx(sorted(n for n in os.listdir(SPC_FIX) if n.startswith("spc_WIGOS_"))[0], SPC_FIX)
    with pytest.raises(ValueError):
        B.decode_bufr_wave(kma)
    with pytest.raises(ValueError):
        B.decode_bufr_moored(spc)
    with pytest.raises(ValueError):
        B.decode_bufr_moored(kma[:-6] + b"7777")                        # cut short
    p = 8 + int.from_bytes(kma[8:11], "big")
    p += int.from_bytes(kma[p:p + 3], "big")                             # section 3 (no section 2)
    l4 = int.from_bytes(kma[p:p + 3], "big")
    longer = bytearray(kma[:-4]) + b"\0\0\0\0" + b"7777"                # a data section longer than the template
    longer[4:7] = len(longer).to_bytes(3, "big")
    longer[p:p + 3] = (l4 + 4).to_bytes(3, "big")
    with pytest.raises(ValueError):
        B.decode_bufr_moored(bytes(longer))


# ------------------------------------------------------------------ the provider

def test_node_first_when_it_answers():
    http = FileHTTP(both)
    p = B.KmaBuoyProvider(http=http)
    st = p._fetch_stations()
    assert {s["local_id"] for s in st} == set(WAVES)
    assert not [u for u in http.calls if "wis2globalcache" in u]          # the cache is not asked
    assert p.status()["route"] == "node" and p.status()["node_error"] is None


def test_a_dead_node_falls_back_to_the_cache_with_the_same_buoys_and_readings():
    node = B.KmaBuoyProvider(http=FileHTTP(node_route))
    by_node = {s["local_id"]: s for s in node._fetch_stations()}
    http = FileHTTP(dead_node)
    p = B.KmaBuoyProvider(http=http)
    by_cache = {s["local_id"]: s for s in p._fetch_stations()}
    assert set(by_cache) == set(by_node) == set(WAVES)                    # the buoy without waves is not listed
    for sid in WAVES:
        assert by_cache[sid]["name"] == by_node[sid]["name"] == "KMA buoy %s" % sid.rsplit("-", 1)[-1]
        assert by_cache[sid]["lat"] == pytest.approx(by_node[sid]["lat"], abs=1e-4)
        assert by_cache[sid]["lon"] == pytest.approx(by_node[sid]["lon"], abs=1e-4)
        assert p._obs[sid] == node._obs[sid]                              # every row the same, both routes
        assert len(p.detail(sid)["recent"]) == 3
    s = p.status()
    assert s["route"] == "cache" and "ConnectTimeout" in s["node_error"]
    assert s["node_retry_in_s"] == pytest.approx(B.KmaBuoyProvider.NODE_RETRY_SEC)
    assert not [u for u in http.calls if "20261130T" in u]                # the file older than 26 h is never asked


def test_the_node_is_left_alone_until_its_retry_time_then_asked_again(_clock):
    http = FileHTTP(dead_node)
    p = B.KmaBuoyProvider(http=http)
    p._fetch_stations()
    n = len(node_calls(http))
    assert n == 1
    _clock.now += 1800
    http.calls.clear()
    assert len(p._fetch_stations()) == 2 and not node_calls(http)        # inside the retry window: cache only
    assert not [u for u in http.calls if u.endswith(".bufr4")]            # files read before are not asked again
    _clock.now += B.KmaBuoyProvider.NODE_RETRY_SEC
    http.route = both                                                     # the node is back
    http.calls.clear()
    assert len(p._fetch_stations()) == 2 and node_calls(http)
    assert p.status()["route"] == "node" and p.status()["node_retry_in_s"] is None


def test_a_node_without_wave_heights_falls_back_too():
    def empty_node(url):
        if "kma.go.kr" in url:
            return b'{"type": "FeatureCollection", "features": []}'
        return cache_route(url)
    p = B.KmaBuoyProvider(http=FileHTTP(empty_node))
    assert len(p._fetch_stations()) == 2 and p.status()["route"] == "cache"


def test_both_routes_failing_raises_naming_both():
    def nothing(url):
        return requests.exceptions.ConnectTimeout("x") if "kma.go.kr" in url else None
    p = B.KmaBuoyProvider(http=FileHTTP(nothing))
    with pytest.raises(RuntimeError) as e:
        p._fetch_stations()
    assert "KMA node" in str(e.value) and "WIS2 cache" in str(e.value)
    p = B.KmaBuoyProvider(http=FileHTTP(lambda u: requests.exceptions.ConnectTimeout("x") if "kma.go.kr" in u
                                        else (cache_route(u) if "list-type=2" in u or EMPTY in u else None)))
    with pytest.raises(RuntimeError):                                     # files only of a buoy without waves
        p._fetch_stations()


def test_a_dead_node_through_list_stations_keeps_markers_from_the_cache():
    p = B.KmaBuoyProvider(http=FileHTTP(dead_node))
    lst = p.list_stations()
    assert sorted(s["id"] for s in lst) == sorted("kma:" + w for w in WAVES)
    assert p.status()["last_error"] is None and p.status()["route"] == "cache"
