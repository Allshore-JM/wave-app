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
    assert W.problems(_doc(_row(), standing, building, no_site), today=TODAY) == []
    bad = {
        "id is not pool:<slug>": _row(id="pool:Bad Id"),
        "name empty": _row(name=" "),
        ": lat": _row(lat=95.0),
        ": lon": _row(lon=True),
        ": kind": _row(kind="river"),
        "tech must be": _row(tech=["FlowRider"]),
        "a pool machine": _row(tech=["Citywave"]),            # a standing-wave machine alone on a pool row
        ": status": _row(status="planned"),
        "needs its opening year": _row(status="building", opens=None),
        "an open pool has no opening year": _row(opens=2027),
        ": access": _row(access="secret"),
        "website is not an https address": _row(website="http://example.com"),
        "src_url is not an https address": _row(src_url="https://exa mple.com"),
        ": wikidata": _row(wikidata="Q0"),
        ": coord_src": _row(coord_src="guess"),
        "verified is not a date": _row(verified="2026-13-01"),
        "verified in the future": _row(verified="2026-12-01"),
    }
    for needle, r in bad.items():
        got = W.problems(_doc(r), today=TODAY)
        assert any(needle in g for g in got), (needle, got)
    assert any("id twice" in g for g in W.problems(_doc(_row(), _row()), today=TODAY))
    assert any("more than 30 days" in g for g in W.problems(_doc(_row(verified="2026-09-01")), today=TODAY, max_age_days=30))
    assert W.problems({"fields": ["id"], "rows": []}) and W.problems([]) and W.problems(_doc([1, 2]))


def test_the_client_list_carries_no_bookkeeping():
    doc = W.client_doc(_doc(_row()))
    assert doc["fields"] == W.CLIENT_FIELDS
    assert set(W.CLIENT_FIELDS) <= set(W.FIELDS) and not {"src_url", "verified", "coord_src", "wikidata"} & set(doc["fields"])
    assert doc["pools"][0][W.CLIENT_FIELDS.index("website")] == "https://urbnsurf.co/melbourne"


# ---- the committed file ----
def test_the_committed_list():
    doc = json.load(open(W.PATH, encoding="utf-8"))
    assert W.problems(doc, max_age_days=365) == [], "every row checked within a year"
    rows = [dict(zip(W.FIELDS, r)) for r in doc["rows"]]
    assert len(rows) >= 40, "about 55-60 venues (owner, 2026-11-29: surf pools + standing waves, open or being built)"
    assert any(r["kind"] == "standing" for r in rows) and any(r["status"] == "building" for r in rows)
    assert len({r["name"] for r in rows}) == len(rows), "names unique (the tooltip and the popup name the venue)"
    # two venues on one spot would hide one icon under the other
    for i, a in enumerate(rows):
        for b in rows[i + 1:]:
            assert abs(a["lat"] - b["lat"]) > 1e-4 or abs(a["lon"] - b["lon"]) > 1e-4, (a["id"], b["id"])
    assert "OpenStreetMap" not in doc["source"] or "ODbL" in doc["source"]
    if any(r["coord_src"] == "osm" for r in rows):
        assert "OpenStreetMap" in doc["source"] and "ODbL" in doc["source"], "OSM positions need their credit"


# ---- the route ----
@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(A, "_POOLS", {"list": None})
    monkeypatch.setattr(A, "WAVE_POOLS", True)
    return A.app.test_client()


def test_the_route_sends_the_list_with_an_etag_and_304s(client, monkeypatch):
    monkeypatch.setattr(A.wave_pools, "load", lambda path=None: _doc(_row()))
    r = client.get("/api/pools")
    assert r.status_code == 200 and r.headers["Cache-Control"] == "public, no-cache"
    assert r.headers["CDN-Cache-Control"] == "no-store"
    body = r.get_json()
    assert body["fields"] == W.CLIENT_FIELDS and len(body["pools"]) == 1
    r2 = client.get("/api/pools", headers={"If-None-Match": r.headers["ETag"]})
    assert r2.status_code == 304


def test_a_broken_file_gives_an_empty_list_and_the_switch_a_404(client, monkeypatch, tmp_path):
    p = tmp_path / "wave_pools.json"
    p.write_text(json.dumps(_doc(_row(status="planned"))), encoding="utf-8")
    real = W.load
    monkeypatch.setattr(A.wave_pools, "load", lambda path=None: real(str(p)))
    r = client.get("/api/pools")
    assert r.status_code == 200 and r.get_json()["pools"] == []
    monkeypatch.setattr(A, "WAVE_POOLS", False)
    r = client.get("/api/pools")
    assert r.status_code == 404 and r.headers["Cache-Control"] == "no-store"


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
        "layer: poolLayer, tip: textTip,", ".lc-pool {", ".pool-icon {", ".pool-icon.pool-icon-building {",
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
