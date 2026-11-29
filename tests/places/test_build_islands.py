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
PIN_SHA256 = "15af4fc4fcc1da90da693333fa680bc0e43eb95470f1fb3af48ca373d0c991e7"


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
    return {r[0].replace("/\n", "/").replace("\n", " "): r for r in rows}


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
    assert rows["Seabig"][3] == 67, "no polygon near: at most 9.99 km2, from 6.7 (G84 A-4)"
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



# ---- G84 fixes (plan section 117) ----
def test_g84_a1_only_the_largest_part_of_a_natural_earth_island_is_that_island(monkeypatch):
    two = {"type": "MultiPolygon", "coordinates": [[square(50.0, 10.0, 0.5)], [square(52.0, 10.0, 0.2)]]}
    ne = [feature("Bigisle", "Bigisle", geom=two)]
    rows = wd_build([["Q1", "Innerislet", 10.1, 50.1, 2.0, 0], ["Q2", "Otherisle", 10.0, 52.0, 150.0, 0]], extra=ne,
                    monkeypatch=monkeypatch)
    assert "Innerislet" not in rows, "in the largest part: the same island (or an islet of it)"
    assert "Otherisle" in rows, "in another part: another island (Hoste in Tierra del Fuego)"


def test_g84_a2_a_sea_island_merged_into_the_mainland_is_kept_near_the_coast(monkeypatch):
    # a 4 x 4 degree mainland; one island 5 km inside its sea coast, one in its middle (a lake island), one small one
    # near the coast (an estuary islet)
    land = land_of((0.0, 0.0, 2.0))
    rows = wd_build([["Q1", "Coastisle", 0.0, 1.955, 600.0, 0], ["Q2", "Lakeisle", 0.0, 0.0, 600.0, 0],
                     ["Q3", "Estuaryislet", 1.0, 1.96, 5.0, 0]], land=land, monkeypatch=monkeypatch)
    assert "Coastisle" in rows and "Lakeisle" not in rows and "Estuaryislet" not in rows


def test_g84_a2_land_borders_are_not_sea_coast():
    # two countries side by side: their shared edge is a border, not a coast
    fc = {"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {}, "geometry": {"type": "Polygon", "coordinates": [[[0, 0], [2, 0], [2, 2], [0, 2], [0, 0]]]}},
        {"type": "Feature", "properties": {}, "geometry": {"type": "Polygon", "coordinates": [[[2, 0], [4, 0], [4, 2], [2, 2], [2, 0]]]}}]}
    land = B.Land(json.dumps(fc).encode())
    near_border = land.coast_km(1.95, 1.0, 200.0)                  # 5 km from the shared edge, 105 km from the sea
    assert 100 < near_border < 115, near_border
    assert land.coast_km(1.0, 1.95, 200.0) < 6, "5 km from the sea coast"
    assert land.coast_km(5.0, 1.0, 50.0) is None


def test_g84_a3_dual_names_brackets_and_lewis_and_harris(monkeypatch):
    rows = wd_build([["Q1", "Campbell Island / Motu Ihupuku", -52.5, 169.1, 113.0, 0],
                     ["Q2", "Woody Island (South China Sea)", 16.8, 112.3, 2.6, 0],
                     ["Q3", "Lewis and Harris", 58.0, -6.6, 2086.0, 0], ["Q4", "Hall (Something) Island", 1.0, 1.0, 5.0, 0]],
                    monkeypatch=monkeypatch)
    assert "Campbell Island/Motu Ihupuku" in rows and rows["Campbell Island/Motu Ihupuku"][0] == "Campbell Island/\nMotu Ihupuku"
    assert "Woody Island" in rows and "Lewis and Harris" in rows
    assert "Hall (Something) Island" not in rows, "a bracket inside the name: still left out"


def test_g84_a4_an_island_in_no_polygon_takes_a_plausible_neighbour_or_a_small_area(monkeypatch):
    # a 476 km2 island drawn 2 km off its point (the point in a bay), a rock given 1,126 km2 far from any polygon, and
    # an islet given 4,458 km2 next to a mainland (a unit error)
    land = land_of((25.25, 39.917 + 0.13, 0.1), (-8.0, 42.0, 3.0))
    rows = wd_build([["Q1", "Baylemnos", 39.917, 25.25, 476.0, 0], ["Q2", "Rockpartida", 19.0, -112.0, 1126.0, 0],
                     ["Q3", "Neighbour", 19.5, -112.5, 2.0, 0], ["Q4", "Unitons", 42.0, -4.95, 4458.0, 0],
                     ["Q5", "Neighbourb", 42.5, -4.5, 2.0, 0], ["Q6", "Neighbourc", 40.5, 25.25, 2.0, 0]],
                    land=land, monkeypatch=monkeypatch)
    assert rows["Baylemnos"][3] == 54, "its own polygon is near: the area trusted (from 5.4)"
    assert rows["Rockpartida"][3] == 67, "no polygon near: at most 9.99 km2 (from 6.7)"
    assert rows["Unitons"][3] == 67, "only the mainland near: not plausibly itself"


def test_g84_a5_a6_near_duplicates_and_shared_names(monkeypatch):
    rows = wd_build([["Q1", "Aix Island", 46.0167, -1.1722, 1.2, 0], ["Q2", "Île-d'Aix", 46.015, -1.175, 1.19, 0],
                     ["Q3", "Tresco", 49.95, -6.333, 3.0, 0], ["Q4", "Bryher", 49.954, -6.356, 1.3, 0],
                     ["Q5", "Nukulaelae", -9.381, 179.852, None, 1], ["Q6", "Niuoko", -9.381, 179.852, None, 1],
                     ["Q7", "Scalpay", 57.3, -5.98, 25.0, 0], ["Q8", "Scalpay", 57.87, -6.68, 6.5, 0],
                     ["Q9", "Bora-Bora", -16.5, -151.74, 30.0, 0], ["Q10", "Bora Bora", -16.51, -151.75, 20.0, 0]],
                    monkeypatch=monkeypatch)
    assert ("Aix Island" in rows) != ("Île-d'Aix" in rows), "0.3 km, a like area: one island"
    assert "Tresco" in rows and "Bryher" in rows, "1.7 km apart: two islands"
    assert ("Nukulaelae" in rows) != ("Niuoko" in rows), "one point: one island"
    assert len([k for k in rows if k == "Scalpay"]) == 1 and any(r[0] == "Scalpay" for r in rows.values())
    assert ("Bora-Bora" in rows) != ("Bora Bora" in rows)


def test_g84_a6_two_islands_of_one_name_74_km_apart_are_both_kept(monkeypatch):
    src = json.dumps({"type": "FeatureCollection", "features": every_hand_name()}).encode()
    monkeypatch.setattr(B, "WD_NAME_FIXES", {})
    d = json.loads(B.build(src, countries=set(), wd_bytes=snapshot([["Q7", "Scalpay", 57.3, -5.98, 25.0, 0],
                                                                      ["Q8", "Scalpay", 57.87, -6.68, 6.5, 0]])))
    assert len([r for r in d["islands"] if r[0] == "Scalpay"]) == 2


def test_g84_a7_reefs_spits_capes_and_hand_skips(monkeypatch):
    rows = wd_build([["Q1", "Erica Reef", 8.1, 114.1, None, 1], ["Q2", "Sabina Shoal", 9.7, 116.5, None, 1],
                     ["Q3", "Glover's Reef", 16.8, -87.8, 308.0, 1], ["Q4", "Tendra Spit", 46.24, 31.63, 12.9, 0],
                     ["Q5", "Ras Somewhere", 33.9, 10.9, 18.0, 0], ["Q6", "Capo Testa", 41.24, 9.15, 12.0, 0],
                     ["Q7", "Some Protection Area", 1.0, 1.0, 5.0, 0], ["Q49670685", "Puget Island", 46.17, -123.38, 16.0, 0],
                     ["Q8", "Wieringen", 52.9, 4.98, 26.0, 0], ["Q9", "Meganom cape", 44.8, 35.08, 5.0, 0]],
                    monkeypatch=monkeypatch)
    assert "Glover's Reef" in rows, "an atoll with cays: kept by name"
    for gone in ("Erica Reef", "Sabina Shoal", "Tendra Spit", "Ras Somewhere", "Capo Testa", "Some Protection Area",
                 "Puget Island", "Wieringen", "Meganom Cape", "Meganom cape"):
        assert gone not in rows, gone


def test_g84_a9_hong_kong_island_kept_singapore_island_not(monkeypatch):
    rows = wd_build([["Q1", "Hong Kong Island", 22.255, 114.195, 80.4, 0], ["Q2", "Singapore Island", 1.35, 103.82, 710.0, 0]],
                    countries={"hong kong", "singapore"}, monkeypatch=monkeypatch)
    assert "Hong Kong Island" in rows and "Singapore Island" not in rows


def test_g84_near_areas():
    land = land_of((0.0, 0.0, 0.1))
    assert land.near_areas(0.0, 0.13, (3.0, 6.0)) and land.near_areas(5.0, 5.0, (3.0, 6.0)) == []



def test_g84_b2_records_largest_first(monkeypatch):
    monkeypatch.setattr(B, "WD_NAME_FIXES", {})
    rows = json.loads(B.build(json.dumps({"type": "FeatureCollection", "features": every_hand_name()}).encode(), countries=set(),
                              wd_bytes=snapshot([["Q1", "Smallone", 10.0, 10.0, 2.0, 0], ["Q2", "Bigone", 20.0, 20.0, 900.0, 0],
                                                 ["Q3", "Midone", 30.0, 30.0, 50.0, 0]])))["islands"]
    order = [r[0] for r in rows if r[0] in ("Smallone", "Bigone", "Midone")]
    assert order == ["Bigone", "Midone", "Smallone"]


def test_g84_b_committed_file_order_and_skips():
    rows = json.loads(open(COMMITTED, "rb").read())["islands"]
    at = {r[0].replace("/\n", "/").replace("\n", " "): k for k, r in enumerate(rows)}
    assert at["Hawaiʻi"] < at["Oʻahu"] < at["Lānaʻi"] < at["Kahoʻolawe"], "the larger first"
    assert at["Timor"] < at["Bali"] and at["Kyūshū"] < at["Shikoku"]
    for gone in ("Chongming Island", "Changxing Island", "Hengsha Dao", "Cù Lao Linh", "Isla Mariusa", "Rikers Island",
                 "Grosse Isle", "Oileán Ruaidh", "Fasta Åland", "Ýdra", "Scyros", "Addu Atholh"):
        assert gone not in at, gone
    for kept in ("Hydra", "Skyros", "Ikaria", "Addu Atoll", "Lido", "Murano", "Île Verte", "Kulaly", "Ogurja Ada"):
        assert kept in at, kept
