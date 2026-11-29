"""Wave pools on the map (plan section 119): the committed list (wave_pools.json) and its rules (wave_pools.py), the
/api/pools route (an ETag, 304s, the kill switch, a broken file giving an empty list) and the page's layer."""
import copy
import datetime
import json
import os

import pytest

import app as A
import capture_index_golden as G
import wave_pools as W

TODAY = datetime.date(2026, 11, 29)


def _row(**kw):
    r = {"id": "pool:urbnsurf-melbourne", "name": "URBNSURF Melbourne", "lat": -37.6925, "lon": 144.8597, "kind": "pool",
         "tech": ["Wavegarden Cove"], "status": "open", "opens": None, "access": "public",
         "address": "309 Melrose Drive, Tullamarine VIC 3043", "country": "Australia",
         "website": "https://urbnsurf.co/melbourne", "wikidata": None, "coord_src": "operator",
         "src_url": "https://wavegarden.com/projects/", "verified": "2026-11-29"}
    r.update(kw)
    return [r[f] for f in W.FIELDS]


def _doc(*rows):
    return {"source": "test", "built": "2026-11-29", "fields": list(W.FIELDS), "rows": [list(r) for r in rows]}


def test_the_rules_take_a_good_row_and_name_each_broken_one():
    assert W.problems(_doc(_row()), today=TODAY) == []
    standing = _row(id="pool:arena", kind="standing", tech=["Citywave"], name="Arena")
    building = _row(id="pool:later", status="building", opens=2027, name="Later")
    no_site = _row(id="pool:no-site", name="No Site", website=None)
    both = _row(id="pool:both", name="Both", tech=["Endless Surf", "FlowSurf"])     # a park with a standing wave too
    assert W.problems(_doc(_row(), standing, building, no_site, both), today=TODAY) == []
    bad = {
        "id is not pool:<slug>": _row(id="pool:Bad Id"),
        "name empty": _row(name=" "),
        "name empty, too long, padded": _row(name="Name "),                       # padded (G87 P2-8)
        "name empty, too long, padded or with control": _row(name="A‮B"),     # a direction override
        "address empty, too long": _row(address="x" * 201),
        ": lat": _row(lat=95.0),
        ": lon": _row(lon=True),
        "row 0 (pool:urbnsurf-melbourne): lat": _row(lat=True),
        "): lat": _row(lat=float("nan")),
        "): lon": _row(lon=float("inf")),
        ": kind": _row(kind="river"),
        "tech must be": _row(tech=["FlowRider"]),
        "a pool machine": _row(tech=["Citywave"]),            # a standing-wave machine alone on a pool row
        "known machines": _row(tech=["Wavegarden Cove", "Wavegarden Cove"]),
        "list of known": _row(tech=[["Wavegarden Cove"]]),
        ": status": _row(status="planned"),
        "needs its opening year": _row(status="building", opens=None),
        "needs its opening": _row(status="building", opens=True),
        "needs its open": _row(status="building", opens=2101),
        "an open pool has no opening year": _row(opens=2027),
        ": access": _row(access="secret"),
        "website is not an https address": _row(website="http://example.com"),
        "website is not an https": _row(website="https://example.com/a" + chr(92) + "b"),   # the page's rule (G87 nit)
        "website is not an http": _row(website="https://example.com/" + "a" * 290),
        "src_url is not an https address": _row(src_url="https://exa mple.com"),
        ": wikidata": _row(wikidata="Q0"),
        ": coord_src": _row(coord_src="guess"),
        "verified is not a date": _row(verified="2026-13-01"),
        "verified in the future": _row(verified="2026-12-01"),
    }
    for needle, r in bad.items():
        got = W.problems(_doc(r), today=TODAY)
        assert any(needle in g for g in got), (needle, got)
    assert any("id twice" in g for g in W.problems(_doc(_row(), _row(name="Other")), today=TODAY))
    assert any("name twice" in g for g in W.problems(_doc(_row(), _row(id="pool:other")), today=TODAY))
    assert any("more than 30 days" in g for g in W.problems(_doc(_row(verified="2026-09-01")), today=TODAY, max_age_days=30))
    assert W.problems({"fields": ["id"], "rows": []}) and W.problems([]) and W.problems(_doc([1, 2]))
    assert W.problems(_doc(_row(id=["x"]), _row(id=["x"])), today=TODAY), "an unhashable id is named, never a crash"


def test_g87_p1_1_a_year_turning_never_takes_a_row_off_the_map(tmp_path):
    """G87 P1-1: a pool due "this year" that is still being built on 1 January stays on the map (read "being built" by
    the page); the day's rules are for the check tool and the tests only."""
    due = _row(id="pool:due", name="Due", status="building", opens=2026)
    new_year = datetime.date(2027, 1, 1)
    assert any("opening year 2026" in g for g in W.problems(_doc(_row(), due), today=new_year))
    assert W.problems(_doc(_row(), due), today=new_year, clock=False) == []
    p = tmp_path / "wave_pools.json"
    p.write_text(json.dumps(_doc(_row(), due, _row(id="pool:old", name="Old", verified="2020-01-01"))), encoding="utf-8")
    assert [r[0] for r in W.load(str(p))["rows"]] == ["pool:urbnsurf-melbourne", "pool:due", "pool:old"]


def test_load_leaves_out_only_a_broken_row_and_says_so(tmp_path):
    p = tmp_path / "wave_pools.json"
    p.write_text(json.dumps(_doc(_row(), _row(id="pool:bad", name="Bad", status="planned"),
                                 _row(id="pool:urbnsurf-melbourne", name="Twin"), [1, 2])), encoding="utf-8")
    said = []
    doc = W.load(str(p), log=said.append)
    assert [r[0] for r in doc["rows"]] == ["pool:urbnsurf-melbourne"]
    assert len(said) == 3 and "pool:bad" in said[0] and "twice" in said[1]
    p.write_text(json.dumps({"fields": ["id"], "rows": []}), encoding="utf-8")
    with pytest.raises(ValueError):
        W.load(str(p))


def test_the_client_list_carries_no_bookkeeping():
    doc = W.client_doc(_doc(_row()))
    assert doc["fields"] == W.CLIENT_FIELDS
    assert set(W.CLIENT_FIELDS) <= set(W.FIELDS) and not {"src_url", "verified", "coord_src", "wikidata"} & set(doc["fields"])
    assert doc["pools"][0][W.CLIENT_FIELDS.index("website")] == "https://urbnsurf.co/melbourne"


def test_the_link_rule_is_the_pages():
    """The site's and the page's link rules are one rule (G87 nit): the same character class after the host."""
    js = open(os.path.join(os.path.dirname(W.PATH), "static_ui", "pools.js"), encoding="utf-8").read()
    line = next(l for l in js.splitlines() if "var LINK_RE = " in l)
    js_tail = line[line.index("(?:"):line.rindex("$/")]
    py_tail = W.HTTPS_RE.pattern[W.HTTPS_RE.pattern.index("(?:"):].replace(chr(92) + '"', '"')   # a raw string's \" is "
    assert js_tail.replace("\\/", "/") == py_tail, (js_tail, py_tail)


# ---- the committed file ----
def test_the_committed_list():
    """The day's rules on the real day: a row due a check (an opening year passed, a check over a year old) fails here,
    the reminder to refresh the list (README); the site itself keeps showing it (G87 P1-1)."""
    doc = json.load(open(W.PATH, encoding="utf-8"))
    assert W.problems(doc, max_age_days=365) == [], "refresh the list: tools/pools/check_pools.py (README, Wave pools)"
    rows = [dict(zip(W.FIELDS, r)) for r in doc["rows"]]
    assert len(rows) >= 40, "about 55-60 venues (owner, 2026-11-29: surf pools + standing waves, open or being built)"
    assert any(r["kind"] == "standing" for r in rows) and any(r["status"] == "building" for r in rows)
    # two venues on one spot would hide one icon under the other
    for i, a in enumerate(rows):
        for b in rows[i + 1:]:
            assert abs(a["lat"] - b["lat"]) > 1e-4 or abs(a["lon"] - b["lon"]) > 1e-4, (a["id"], b["id"])
    if any(r["coord_src"] == "osm" for r in rows):
        assert "OpenStreetMap" in doc["source"] and "ODbL" in doc["source"], "OSM positions need their credit"
    assert all(r["website"] is None or "aventuur.com" not in r["website"] for r in rows), "the venue's own site only"


# ---- the route ----
@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(A, "_POOLS", {"list": None})
    monkeypatch.setattr(A, "WAVE_POOLS", True)
    return A.app.test_client()


def test_the_route_sends_the_list_with_an_etag_and_304s(client, monkeypatch):
    monkeypatch.setattr(A.wave_pools, "load", lambda path=None, log=None: _doc(_row()))
    r = client.get("/api/pools")
    assert r.status_code == 200 and r.headers["Cache-Control"] == "public, no-cache"
    assert r.headers["CDN-Cache-Control"] == "no-store"
    body = r.get_json()
    assert body["fields"] == W.CLIENT_FIELDS and len(body["pools"]) == 1
    r2 = client.get("/api/pools", headers={"If-None-Match": r.headers["ETag"]})
    assert r2.status_code == 304


def test_an_unreadable_file_is_a_503_asked_again_and_the_switch_a_404(client, monkeypatch, tmp_path):
    p = tmp_path / "wave_pools.json"
    p.write_text("{not json", encoding="utf-8")
    real = W.load
    monkeypatch.setattr(A.wave_pools, "load", lambda path=None, log=None: real(str(p), log=log))
    r = client.get("/api/pools")
    assert r.status_code == 503 and r.headers["Cache-Control"] == "no-store" and r.headers["CDN-Cache-Control"] == "no-store"
    p.write_text(json.dumps(_doc(_row(), _row(id="pool:bad", name="Bad", status="planned"))), encoding="utf-8")
    r = client.get("/api/pools")
    assert r.status_code == 200 and len(r.get_json()["pools"]) == 1, "read again; the broken row left out, the rest kept"
    monkeypatch.setattr(A, "WAVE_POOLS", False)
    r = client.get("/api/pools")
    assert r.status_code == 404 and r.headers["Cache-Control"] == "no-store" and r.headers["CDN-Cache-Control"] == "no-store"


def test_the_committed_list_loads_on_the_site(client):
    body = client.get("/api/pools").get_json()
    assert len(body["pools"]) == len(json.load(open(W.PATH, encoding="utf-8"))["rows"]) >= 40


# ---- the page ----
@pytest.fixture
def page(monkeypatch):
    monkeypatch.delenv("MODEL_OVERLAYS", raising=False)
    monkeypatch.delenv("POINTS_ROOT", raising=False)
    monkeypatch.delenv("MODEL_FRAMES_BASE", raising=False)
    monkeypatch.setattr(A, "get_station_list", lambda: list(G.STATIONS))
    monkeypatch.setattr(A, "compute_forecast_payload", lambda *a, **k: dict(G.PAYLOAD))
    return A.app.test_client()


def test_the_layer_on_the_page_and_the_switch_leaves_it_out(page, monkeypatch):
    monkeypatch.setattr(A, "WAVE_POOLS", True)
    body = page.get("/?station=51201").get_data(as_text=True)
    for needle in (
        "const POOLS_ON = true;", "const poolLayer = L.layerGroup();",
        "if (POOLS_ON && initialLayerVisibility.pools) poolLayer.addTo(map);",
        "pools: saved.pools !== false", "alerts: true, pools: true };",
        "pools: POOLS_ON ? map.hasLayer(poolLayer) : initialLayerVisibility.pools",
        "'<span class=\"lc-dot lc-pool\"></span>Wave pools<span class=\"lc-note\" data-pools-note aria-hidden=\"true\"></span>': poolLayer",
        "['Wave pools', poolsNoteText]", "paintPoolsNote(); paintTideNote();",
        "layer: poolLayer, tip: textTip, coarse: coarsePointer,", "obstacles: function (z) { return tideObstacles(z); },",
        "window.__allshorePools = window.AllshorePools.create(map, {",
        "if (window.__allshorePools) window.__allshorePools.draw(false);", ".lc-pool {", ".pool-icon {", ".pool-icon.pool-icon-building {",
        ".pool-popup .leaflet-popup-content {",
    ):
        assert needle in body, needle
    tag = body.index('<script src="/ui/pools.js?v=%s"></script>' % A.UI_ASSET_VERSION)
    assert body.index("const map = L.map(") < tag < body.index("(function initPools()") < body.index("Cloudflare Web Analytics")
    r = page.get("/ui/pools.js?v=" + A.UI_ASSET_VERSION)
    assert r.status_code == 200 and r.headers["Cache-Control"] == "public, max-age=31536000, immutable"

    monkeypatch.setattr(A, "WAVE_POOLS", False)
    off = page.get("/?station=51201").get_data(as_text=True)
    assert "const POOLS_ON = false;" in off
    assert "/ui/pools.js" not in off and "initPools" not in off and "Wave pools</span>" not in off


# ---- the scheduled refresh's gate (tools/pools/refresh_guard.py; owner 2026-11-29: it may publish on its own) ----
def _guard():
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "refresh_guard", os.path.join(os.path.dirname(W.PATH), "tools", "pools", "refresh_guard.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_refresh_gate_passes_a_clean_data_refresh_and_stops_everything_else():
    G_ = _guard()
    base = [_row(id="pool:p%02d" % i, name="P%02d" % i, lat=10.0 + i, verified="2026-09-01") for i in range(45)]
    old = _doc(*base)
    later = _row(id="pool:later", name="Later", status="building", opens=2027, verified="2026-11-25")
    opened = list(base[1])
    opened[W.FIELDS.index("verified")] = "2026-11-28"
    new_rows = [opened] + base[2:] + [later]                       # p00 closed, p01 changed, Later added
    ok, lines = G_.check(old, _doc(*new_rows), ["wave_pools.json"], TODAY)
    assert ok, lines
    assert lines[0].startswith("45 venues before, 45 after: 1 added, 1 removed")
    assert any(l.startswith("  + Later") for l in lines) and any(l.startswith("  - P00") for l in lines)

    def fails(rows, files=("wave_pools.json",), needle=""):
        ok, lines = G_.check(old, _doc(*rows), list(files), TODAY)
        assert not ok and any(needle in l for l in lines if l.startswith("GATE FAILED")), lines

    fails(new_rows, files=("wave_pools.json", "app.py"), needle="files other than")
    fails(base[6:], needle="venues removed")                        # 6 of 45 > max(3, 4)
    stale = list(later)
    stale[W.FIELDS.index("verified")] = "2026-10-01"
    fails(base + [stale], needle="not checked in the last 14 days")
    moved = list(base[3])
    moved[W.FIELDS.index("lat")] += 0.1
    moved[W.FIELDS.index("verified")] = "2026-11-28"
    fails(base[:3] + [moved] + base[4:], needle="moved")
    renamed = list(base[3])
    renamed[W.FIELDS.index("name")] = "Other"
    renamed[W.FIELDS.index("verified")] = "2026-11-28"
    fails(base[:3] + [renamed] + base[4:], needle="renamed")
    bad = list(base[3])
    bad[W.FIELDS.index("status")] = "planned"
    fails(base[:3] + [bad] + base[4:], needle="rule:")
    small = base[:42]                                                # 42 venues, 3 closed (within the cap): 39 left
    ok, lines = G_.check(_doc(*small), _doc(*small[3:]), ["wave_pools.json"], TODAY)
    assert not ok and any("39 venues left" in l for l in lines), lines


def test_the_placement_tool_turns_a_pixel_back_into_its_position():
    pytest.importorskip("PIL")
    pytest.importorskip("requests")
    import importlib.util
    spec = importlib.util.spec_from_file_location("snap", os.path.join(os.path.dirname(W.PATH), "tools", "pools", "snap.py"))
    S = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(S)
    for lat, lon, z in ((51.5441, -2.6048, 16), (-37.6879, 144.8674, 17), (21.33, -158.03, 15)):
        x, y = S.world_px(lat, lon, z)
        la, lo = S.latlon(x, y, z)
        assert abs(la - lat) < 1e-9 and abs(lo - lon) < 1e-9
