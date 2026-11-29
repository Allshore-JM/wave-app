"""Island names builder (tools/places/build_islands.py, plan section 115): the name rule and formal spellings, the
country duplicates, skips and the addition, groups against islands, the label point, the end rule and its cap,
deterministic output, and the committed static_ui/islands.json. Synthetic sources only (no network)."""
import hashlib
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "tools", "places"))

import build_islands as B  # noqa: E402
import build_countries as C  # noqa: E402

COMMITTED = os.path.join(ROOT, "static_ui", "islands.json")
# The committed file's bytes: a change must be deliberate (rebuild from the pinned file, then update this pin).
PIN_SHA256 = "09ccea0a9ad31e154e3f7c982df28222b68a5aeb9a08103f89fd834edc8d8a50"


def square(lon, lat, half):
    return [[lon - half, lat - half], [lon + half, lat - half], [lon + half, lat + half], [lon - half, lat + half],
            [lon - half, lat - half]]


def feature(name, name_en, cla="Island", min_label=5.4, lon=0.0, lat=0.0, half=0.1, geom=None):
    return {"type": "Feature", "properties": {"FEATURECLA": cla, "NAME": name, "NAME_EN": name_en, "MIN_LABEL": min_label},
            "geometry": geom or {"type": "Polygon", "coordinates": [square(lon, lat, half)]}}


def every_hand_name():
    """One synthetic feature per hand-list entry, so a build never refuses for a missing one."""
    fs = [feature(n, n, "Island group") for n in B.SKIP] + [feature(n, n) for n in B.NOT_ISLANDS]
    fs += [feature(n, n, "Island group", lon=50 + i) for i, n in enumerate(sorted(B.ALIAS_DUPES))]
    fs += [feature(k, k, lon=-60 + 3 * i, lat=-40) for i, k in enumerate(sorted(B.NAME_FIXES))]
    fs += [feature(n, "Wrong", lon=100, lat=60) for n in B.NAME_EN_FIXES]
    return fs


def build(extra, countries=frozenset()):
    src = json.dumps({"type": "FeatureCollection", "features": every_hand_name() + extra}).encode()
    return json.loads(B.build(src, countries=set(countries)))["islands"]


def by_label(rows):
    return {r[0].replace("\n", " "): r for r in rows}


def test_names_formal_spellings_and_fixes():
    rows = by_label(build([]))
    for en, label in (("Oahu", "Oʻahu"), ("Kauai", "Kauaʻi"), ("Lanai", "Lānaʻi"), ("Hawaii", "Hawaiʻi"),
                      ("Savai'i", "Savaiʻi"), ("Honshu", "Honshū"), ("Galapagos Islands", "Galápagos Islands"),
                      ("Chuk-to", "Jeju Island"), ("Mainland Tasmania", "Tasmania"), ("Ryan Bullard", "Utupua")):
        assert label in rows and en not in rows, (en, label)
    assert "ʻ" in "Oʻahu" and all("‘" not in k for k in rows)
    assert "Bear Islands" in rows and "Wrong" not in rows, "NAME_EN_FIXES: the feature's own English name is wrong"
    assert "Kahoʻolawe" in rows and rows["Kahoʻolawe"][3] == 54, "added by hand"


def test_english_name_first_else_name():
    rows = by_label(build([feature("Sicilia", "Sicily", lon=14, lat=37.5), feature("Nias", None, lon=97, lat=1)]))
    assert "Sicily" in rows and "Sicilia" not in rows
    assert "Nias" in rows, "no NAME_EN: Natural Earth's NAME"


def test_left_out_regions_not_islands_country_repeats_and_aliases():
    rows = by_label(build([feature("CUBA", "Cuba", lon=-79, lat=21.5), feature("Gotland", "Gotland", lon=18.5, lat=57.5)],
                          countries={"cuba"}))
    assert "Cuba" not in rows, "repeats a country label"
    assert "Gotland" in rows
    for n in list(B.SKIP) + list(B.NOT_ISLANDS) + list(B.ALIAS_DUPES):
        assert n not in rows, n


def test_a_hand_name_that_matches_nothing_is_refused():
    src = json.dumps({"type": "FeatureCollection", "features": every_hand_name()[1:]}).encode()
    with pytest.raises(ValueError, match="match no island"):
        B.build(src, countries=set())


def test_group_or_island_by_the_name_not_natural_earths_class():
    rows = by_label(build([feature("Maui", "Maui", "Island group", lon=-156.3, lat=20.8),
                           feature("Pribilof Islands", "Pribilof Islands", "Island", lon=-170, lat=57),
                           feature("Svalbard", "Svalbard", "Island group", lon=20, lat=79)]))
    assert rows["Maui"][5] == 1, "Natural Earth files Maui as a group"
    assert rows["Pribilof Islands"][5] == 0 and rows["Svalbard"][5] == 0
    assert B.kind_of("Lau Group") == 0 and B.kind_of("Ralik Chain") == 0 and B.kind_of("Bali") == 1


def test_label_point_lies_on_land_for_a_crescent():
    # a C-shaped island: its centroid falls in the bay, the pole of inaccessibility on land
    c = [[0, 0], [3, 0], [3, 1], [1, 1], [1, 2], [3, 2], [3, 3], [0, 3], [0, 0]]
    lon, lat = B.polylabel([c])
    assert B._ring_dist(lon, lat, [[(x, y) for x, y in c]]) > 0, (lon, lat)
    assert lon < 1, "in the solid back of the C, not in the bay"
    sq_lon, sq_lat = B.polylabel([square(10, 20, 1)])
    assert abs(sq_lon - 10) < 0.02 and abs(sq_lat - 20) < 0.07          # a 2x2-degree "square" is taller than wide at 20 N
    mp = {"type": "MultiPolygon", "coordinates": [[square(0, 0, 0.1)], [square(50, 10, 1)]]}
    lon, lat = B.label_point(mp)
    assert abs(lon - 50) < 0.05 and abs(lat - 10) < 0.05, "the largest part"


def test_start_end_rule_min_span_and_cap():
    assert B.end10_of(1545, 21.5, 53) == pytest.approx(116, abs=1), "Oʻahu about 900 px across near zoom 11.7"
    assert B.end10_of(0.5, 0, 60) == B.END_CAP10 == 120, "a tiny atoll: never after zoom 12"
    assert B.end10_of(5_000_000, 70, 40) == 55, "a huge one: kept at least MIN_SPAN10 after it came"
    rows = by_label(build([feature("Bali", "Bali", min_label=5.4, lon=115.2, lat=-8.4, half=0.35)]))
    assert rows["Bali"][3] == 54, "start = Natural Earth's MIN_LABEL x 10"


def test_duplicates_within_500_km_are_one_the_larger_kept_far_apart_both():
    rows = build([feature("Batu Is.", "Batu Islands", "Island group", lon=98.4, lat=-0.4, half=0.3),
                  feature("Batu Is.", "Batu Islands", "Island group", lon=98.6, lat=-0.2, half=0.1),
                  feature("Flores", "Flores", lon=120.4, lat=-8.5, half=0.5),
                  feature("Flores", "Flores", min_label=6.7, lon=-31.2, lat=39.4, half=0.05)])
    batu = [r for r in rows if r[0] == "Batu Islands"]
    assert len(batu) == 1 and abs(batu[0][2] - 98.4) < 0.1, "the larger kept"
    assert len([r for r in rows if r[0] == "Flores"]) == 2, "Indonesia and the Azores"


def test_island_wrap_never_breaks_after_a_short_word_and_breaks_after_a_slash():
    assert B.island_wrap("Salas y Gómez Island") == "Salas y Gómez\nIsland"
    assert B.island_wrap("Prince of Wales Island") == "Prince of Wales\nIsland"
    assert B.island_wrap("Stewart Island/Rakiura") == "Stewart Island/\nRakiura"
    assert B.island_wrap("Queen Elizabeth Islands") == "Queen Elizabeth\nIslands", "as the country rule where it is fine"
    assert B.island_wrap("Short Isle") == "Short Isle"
    assert B.island_wrap("Abcdefghijklmnopqrstu") == "Abcdefghijklmnopqrstu", "no break point: one line"
    assert B.island_wrap("Ab of yz qr st uv wx") == C.wrap("Ab of yz qr st uv wx"), "only short words: the country rule"


def test_long_labels_wrap_as_the_country_names_do():
    rows = by_label(build([feature("Arctic Institute I.", "Arkticheskiy Institut Islands", "Island group", lon=81.7, lat=75.4)]))
    assert "Arctic Institute Islands" in rows, "the English name (G81 A-4)"
    assert rows["Arctic Institute Islands"][0] == "Arctic Institute\nIslands"
    assert B.wrap is C.wrap


def test_build_is_deterministic():
    src = json.dumps({"type": "FeatureCollection", "features": every_hand_name()}).encode()
    assert B.build(src, countries=set()) == B.build(src, countries=set())


def test_check_flags_bad_files():
    good = {"format": B.FORMAT, "count": 1, "islands": [["Bigland", 0.0, 0.0, 40, 70, 1]]}
    assert B.check(json.dumps(good).encode(), real=False) == []
    for bad, what in ((["Bigland", 0.0, 0.0, 5, 70, 1], "zooms"), (["Bigland", 0.0, 0.0, 40, 50, 1], "zooms"),
                      (["Bigland", 0.0, 0.0, 40, 125, 1], "zooms"), (["Bigland", "0", 0.0, 40, 70, 1], "position"),
                      (["Bigland", True, 0.0, 40, 70, 1], "position"), (["Bigland", 0.0, 0.0, 40, 70, 2], "kind"),
                      (["", 0.0, 0.0, 40, 70, 1], "label"), (["O‘ahu", 0.0, 0.0, 40, 70, 1], "okina"),
                      (["Savai'i", -13.6, -172.4, 40, 70, 1], "okina"),
                      (["Niuafoʼou", 0.0, 0.0, 40, 70, 1], "okina"), (["Niuafo’ou", 0.0, 0.0, 40, 70, 1], "okina"), (["Arkticheskiy Institut Islands", 0.0, 0.0, 40, 70, 0], "wrapped")):
        p = B.check(json.dumps(dict(good, islands=[bad])).encode(), real=False)
        assert any(what in x for x in p), (bad, p)
    assert B.check(json.dumps(dict(good, islands=[["D'Entrecasteaux\nIslands", 0.0, 0.0, 40, 70, 0]])).encode(), real=False) == []
    # a straight apostrophe between vowels is the name's own outside the Pacific (Arabic, Indonesian names; section 117)
    assert B.check(json.dumps(dict(good, islands=[["Nisa Na'e", -8.5, 118.0, 60, 120, 1]])).encode(), real=False) == []
    assert B.check(json.dumps(dict(good, islands=[["Sir Abu Nu'ayr", 25.2, 54.2, 60, 120, 1]])).encode(), real=False) == []
    assert B.check(b"[]", real=False) == ["not an islands object"]
    assert B.check(b"{", real=False)[0].startswith("not JSON")


def test_ne_commit_is_the_places_pin():
    import build_places as P
    assert B.NE_COMMIT == P.NE_COMMIT == C.NE_COMMIT


def test_committed_file_passes_the_real_checks_and_the_pin():
    data = open(COMMITTED, "rb").read()
    assert hashlib.sha256(data).hexdigest() == PIN_SHA256
    assert B.check(data) == []
    d = json.loads(data)
    rows = by_label(d["islands"])
    assert set(n for n in ("Oʻahu", "Maui", "Kauaʻi", "Molokaʻi", "Lānaʻi", "Niʻihau", "Kahoʻolawe", "Hawaiʻi")) <= set(rows)
    assert rows["Oʻahu"][5] == 1 and rows["Hawaiian Islands"][5] == 0
    assert 20.9 < rows["Oʻahu"][1] < 21.8 and -158.4 < rows["Oʻahu"][2] < -157.6, "the label point on the island"


# ---- the Wikidata islands (plan section 117) ----
import fetch_islands_wikidata as F  # noqa: E402


def snapshot(items):
    return json.dumps({"format": B.WD_FORMAT, "count": len(items), "items": items}).encode()


def land_of(*parts):
    """A Land from (lon, lat, half) squares."""
    fc = {"type": "FeatureCollection", "features": [{"type": "Feature", "properties": {},
                                                     "geometry": {"type": "Polygon", "coordinates": [square(lo, la, h)]}}
                                                    for lo, la, h in parts]}
    return B.Land(json.dumps(fc).encode())


def wd_build(items, extra=(), countries=frozenset(), land=None, monkeypatch=None):
    if monkeypatch is not None:
        monkeypatch.setattr(B, "WD_NAME_FIXES", {})
    src = json.dumps({"type": "FeatureCollection", "features": every_hand_name() + list(extra)}).encode()
    return by_label(json.loads(B.build(src, countries=set(countries), wd_bytes=snapshot(items), land=land))["islands"])


def test_wikidata_islands_kept_named_and_zoomed(monkeypatch):
    rows = wd_build([["Q1", "Bigrock", 10.0, 30.0, 50.0, 0],          # 50 km2 at sea: kept, from 6.0
                     ["Q2", "Neighbour Island", 10.5, 30.5, 2.0, 0],  # (keeps Bigrock from being isolated)
                     ["Q3", "Tinyrock", 10.2, 30.2, 0.5, 0],          # under 1 km2, not an atoll: out
                     ["Q4", "Ringatoll", 10.3, 30.3, None, 1],         # an atoll without an area: kept (10 km2)
                     ["Q5", "Farland", -40.0, -100.0, 50.0, 0],        # alone: one tier sooner (5.4)
                     ["Q6", "Big One", 12.0, 32.0, 2000.0, 0]], monkeypatch=monkeypatch)
    assert rows["Bigrock"][3] == 60 and rows["Bigrock"][5] == 1 and rows["Bigrock"][4] == 120
    assert "Tinyrock" not in rows
    assert rows["Ringatoll"][3] == 60
    assert rows["Farland"][3] == 54, "isolated: one tier sooner"
    assert rows["Big One"][3] == 50 and rows["Big One"][4] < 120, "2,000 km2: from 5.0, gone sooner"
    assert rows["Neighbour Island"][3] == 67


def test_wikidata_labels_cleaned_and_skipped(monkeypatch):
    items = [["Q1", "San Marcos, Baja California Sur", 1.0, 1.0, 5.0, 0], ["Q2", "ongael island", 2.0, 2.0, 5.0, 0],
             ["Q3", "Cape Somewhere", 3.0, 3.0, 5.0, 0], ["Q4", "Cape Barren Island", 4.0, 4.0, 5.0, 0],
             ["Q5", "Foo Lagoon", 5.0, 5.0, 5.0, 1], ["Q6", "Howland and Baker Islands", 6.0, 6.0, 5.0, 0],
             ["Q7", "Pearl and Hermes Atoll", 7.0, 7.0, 5.0, 1], ["Q8", "Island 7", 8.0, 8.0, 5.0, 0],
             ["Q9", "Some Marine Park", 9.0, 9.0, 5.0, 0], ["Q10", "Mainland", 10.0, 10.0, 500.0, 0],
             ["Q11", "Atoll d’Ouvéa", 11.0, 11.0, 5.0, 1], ["Q12", "Manhattan", 12.0, 12.0, 59.0, 0],
             ["Q13", "Testland", 13.0, 13.0, 5.0, 0], ["Q14", "Testland Island", 14.0, 14.0, 5.0, 0],
             ["Q15", "Norway Island", 15.0, 15.0, 5.0, 0], ["Q16", "Victory Bank", 16.0, 16.0, 5.0, 0]]
    rows = wd_build(items, countries={"testland", "norway"}, monkeypatch=monkeypatch)
    assert "San Marcos" in rows and "Ongael Island" in rows and "Cape Barren Island" in rows and "Pearl and Hermes Atoll" in rows
    assert "Atoll d'Ouvéa" in rows, "a curly elision quote made plain"
    assert "Norway Island" in rows, "WD_KEEP_NAMES"
    for gone in ("Cape Somewhere", "Foo Lagoon", "Howland and Baker Islands", "Island 7", "Some Marine Park", "Mainland",
                 "Manhattan", "Testland", "Testland Island", "Victory Bank"):
        assert gone not in rows, gone


def test_wikidata_against_natural_earth_and_the_land(monkeypatch):
    ne = [feature("Bigisle", "Bigisle", lon=50.0, lat=10.0, half=0.5), feature("FOO ISLANDS", "Foo Islands", "Island group", lon=60.0, lat=10.0, half=0.5)]
    items = [["Q1", "Inner Islet", 10.1, 50.1, 2.0, 0],                 # inside Natural Earth's Bigisle: out
             ["Q2", "Foo Atoll", 10.3, 60.3, 3.0, 1],                   # the same base as FOO ISLANDS within 100 km: out
             ["Q3", "Foo", 15.0, 60.0, 3.0, 0],                         # the same base 550 km away: kept
             ["Q4", "Bora-Bora", 10.0, 50.6, 30.0, 0],                  # (a second one below, with a space, is one name)
             ["Q5", "Bora Bora", 10.0, 50.7, 20.0, 0],
             ["Q6", "Lakeisle", 0.0, 0.0, 5.0, 0],                      # inside a 49,000 km2 land polygon: a lake island
             ["Q7", "Bogus", 20.0, 20.0, 141864.0, 0],                  # 141,864 km2 in a 169 km2 polygon: the polygon's
             ["Q8", "Seabig", 30.0, 30.0, 5000.0, 0],                   # in no polygon, not an atoll: at most 100 km2
             ["Q9", "Seaatoll", 30.5, 30.5, 1500.0, 1],                 # an atoll keeps its area (its lagoon)
             ["Q10", "Polarbig", -70.0, 30.0, 5000.0, 0],               # south of 60 S: kept as is
             ["Q11", "Bogusneighbour", 20.5, 20.5, 2.0, 0]]             # (keeps Bogus from being isolated)
    land = land_of((0.0, 0.0, 1.0), (20.0, 20.0, 0.0585))
    rows = wd_build(items, extra=ne, land=land, monkeypatch=monkeypatch)
    assert "Inner Islet" not in rows and "Foo Atoll" not in rows and "Foo" in rows
    assert ("Bora-Bora" in rows) != ("Bora Bora" in rows), "a hyphen is a space"
    assert "Lakeisle" not in rows
    assert rows["Bogus"][3] == 54, "169 km2: from 5.4, not 5.0"
    assert rows["Seabig"][3] == 54, "at most 100 km2: from 5.4, not 5.0"
    assert rows["Seaatoll"][3] in (47, 50), "1,500 km2: from 5.0 (or sooner when isolated)"
    assert rows["Polarbig"][3] in (47, 50)


def test_wikidata_name_fixes_and_refusals(monkeypatch):
    monkeypatch.setattr(B, "WD_NAME_FIXES", {"Nu'ulopa": "Nuʻulopa", "Nowhere": "X"})
    src = json.dumps({"type": "FeatureCollection", "features": every_hand_name()}).encode()
    with pytest.raises(ValueError, match="Nowhere"):
        B.build(src, countries=set(), wd_bytes=snapshot([["Q1", "Nu'ulopa", -13.8, -172.1, 2.0, 0]]))
    monkeypatch.setattr(B, "WD_NAME_FIXES", {"Nu'ulopa": "Nuʻulopa"})
    rows = by_label(json.loads(B.build(src, countries=set(), wd_bytes=snapshot([["Q1", "Nu'ulopa", -13.8, -172.1, 2.0, 0]])))["islands"])
    assert "Nuʻulopa" in rows
    with pytest.raises(ValueError, match="snapshot"):
        B.build(src, countries=set(), wd_bytes=json.dumps({"format": "x", "items": []}).encode())


def test_land_area_at():
    land = land_of((0.0, 0.0, 1.0), (0.0, 0.0, 0.2))
    a = land.area_at(0.0, 0.0)
    assert a is not None and a < 3000, "the smallest polygon holding the point (0.4 deg square, ~1,980 km2)"
    assert land.area_at(0.5, 0.5) > 40000
    assert land.area_at(3.0, 3.0) is None


def test_fold_and_base_name():
    assert B.fold("Bora-Bora") == B.fold("Bora Bora") == "bora bora"
    assert B.fold("Lānaʻi") == "lanai" and B.fold("O'ahu") == "oahu"
    assert B.base_name("Majuro Atoll") == "majuro" and B.base_name("Little Andaman Group") == "little andaman"


def test_assemble_the_snapshot():
    def b(q, label, wkt, cls="Q23442", area=None):
        r = {"item": {"value": "http://www.wikidata.org/entity/" + q}, "label": {"value": label}, "coord": {"value": wkt},
             "cls": {"value": "http://www.wikidata.org/entity/" + cls}}
        if area is not None:
            r["area"] = {"value": str(area)}
        return r
    raw = json.dumps({"results": {"bindings": [
        b("Q20", "Pulap", "POINT(149.4 7.6)", "Q42523", 31321000), b("Q20", "Pulap", "POINT(149.6 7.6)", "Q42523", 30000000),
        b("Q3", "Edge", "POINT(179.9 1)", area=2e6), b("Q3", "Edge", "POINT(-179.9 1)", area=2e6),
        b("Q7", "Bad", "POINT(200 1)", area=2e6), b("Q8", "NoPoint", "LINESTRING(1 1, 2 2)", area=2e6)]}}).encode()
    d = json.loads(F.assemble(raw, "2026-11-28"))
    assert d["format"] == B.WD_FORMAT and d["count"] == 2 and [r[0] for r in d["items"]] == ["Q3", "Q20"], "sorted by number"
    q3, q20 = d["items"]
    assert q20 == ["Q20", "Pulap", 7.6, 149.5, 31.321, 1], "the mean point, the largest area, an atoll"
    assert abs(abs(q3[3]) - 180.0) < 1e-6, "the mean taken around the antimeridian"
    assert F.assemble(raw, "2026-11-28") == F.assemble(raw, "2026-11-28")


def test_committed_snapshot_is_the_pin():
    data = open(B.WD_FILE, "rb").read()
    assert hashlib.sha256(data).hexdigest() == B.WD_SHA256
    d = json.loads(data)
    assert d["format"] == B.WD_FORMAT and d["count"] == len(d["items"]) > 6000


def test_main_refuses_a_snapshot_or_land_not_pinned(tmp_path, monkeypatch):
    ne = tmp_path / "ne.geojson"
    ne.write_bytes(b"{}")
    monkeypatch.setattr(B, "NE_SHA256", hashlib.sha256(b"{}").hexdigest())
    wd = tmp_path / "wd.json"
    wd.write_bytes(b"{}")
    land = tmp_path / "land.geojson"
    land.write_bytes(b"{}")
    assert B.main(["--ne", str(ne), "--wd", str(wd), "--land", str(land), "--check", COMMITTED]) == 2, "the snapshot"
    monkeypatch.setattr(B, "WD_SHA256", hashlib.sha256(b"{}").hexdigest())
    assert B.main(["--ne", str(ne), "--wd", str(wd), "--land", str(land), "--check", COMMITTED]) == 2, "the land"
