"""Plan section 108e: fewer billed R2 Class A calls with nothing the site reads changed. RRFS's two prunes list cycle
folders (Delimiter "/") instead of every key below them; the satellite products (alt.py: altimetry and SAR swell)
rewrite an unchanged pointer, and prune, at most hourly. No network: the RRFS store fake pages 3 entries and honours
Delimiter as R2 does."""
import json
import os
import sys
from datetime import timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(ROOT, "tools", "model_frames"))
sys.path.insert(0, ROOT)
sys.path.insert(0, HERE)
import alt as A  # noqa: E402
import publish as P  # noqa: E402
import rrfs as J  # noqa: E402
import test_rrfs as T  # noqa: E402
import test_rrfs_frames as TF  # noqa: E402

_one_step = T._one_step                                           # autouse: the fixtures hold step 6 only


# ------------------------------------------------------------------------------------------------ Store.list_level

def test_list_level_answers_folders_and_files_and_pages():
    st = T.store()
    for k in ("a/", "a/x/1", "a/x/2", "a/y/1", "a/z/q/1", "a/top.json", "a/m.json", "b/x/1"):   # "a/": a folder marker
        st.put(k, b"1", "x", "y")
    assert st.list_level("a/") == (["x", "y", "z"], ["a/m.json", "a/top.json"])
    assert st.list_dirs("a/") == ["x", "y", "z"]
    assert st.client.lists[-1] == ("a/", "/")


def test_list_level_works_with_a_client_that_ignores_delimiter():
    class Flat(T.FakeClient):
        def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None, Delimiter=None, **kw):
            return super().list_objects_v2(Bucket, Prefix, ContinuationToken)
    st = P.Store(Flat(), "b")
    for k in ("a/x/1", "a/y/1/2", "a/m.json"):
        st.put(k, b"1", "x", "y")
    assert st.list_level("a/") == (["x", "y"], ["a/m.json"])


# ----------------------------------------------------------------------------------------------------- RRFS prunes

def _published(monkeypatch):
    st = T.store()
    monkeypatch.setattr(J, "build", TF._fake_build_frames)
    assert J.main([], head=T.BOTH, store=st, now=T.NOW, coords=T.COORDS, log=lambda s: None) == 0
    return st


def test_the_prunes_never_list_the_whole_frames_tree_or_prefix(monkeypatch):
    st = _published(monkeypatch)
    for i in range(40):                                           # a bulky kept source: 40 frame objects
        st.put(f"{J.FRAMES_PREFIX}/2026111712/hi/wind/f{i:03d}.png", b"p", "image/png", P.IMMUTABLE)
    st.client.lists = []
    ptr = T._ptr(st)
    J.prune(st, ptr, ptr)
    fp = st.get_json(P.latest_key(J.FRAMES_PREFIX))
    J.prune_frames(st, ptr, ptr, fp, fp)
    whole = [(p, d) for p, d in st.client.lists if d is None and p in (J.PREFIX + "/", J.FRAMES_PREFIX + "/")]
    assert whole == [], "no listing of every key below either prefix"
    assert not [p for p, d in st.client.lists if p.startswith(f"{J.FRAMES_PREFIX}/2026111712/hi")], "a kept folder's frames are not listed"


def test_a_dead_cycle_folder_goes_whole_and_a_kept_one_keeps_its_frames(monkeypatch):
    st = _published(monkeypatch)
    old = [f"{J.FRAMES_PREFIX}/2026111701/hi/wind/f006.png", f"{J.FRAMES_PREFIX}/2026111701/frames.json",
           f"{J.FRAMES_PREFIX}/2026111701/manifest-20261117T020000Z.json",
           f"{J.PREFIX}/2026111701/stations.bin", f"{J.PREFIX}/2026111701/hi.bin"]
    for k in old:
        st.put(k, b"x", "x", "y")
    ptr = T._ptr(st)
    fp = st.get_json(P.latest_key(J.FRAMES_PREFIX))
    J.prune(st, ptr, ptr)
    J.prune_frames(st, ptr, ptr, fp, fp)
    assert not set(old) & set(st.client.objects), "the cycle neither pointer names: every object gone"
    live = [k for k in st.client.objects if k.startswith(J.FRAMES_PREFIX + "/2026111713/hi/")]
    assert live, "the kept source's frames stay"
    assert st.get_json(fp["manifest"]) is not None, "the named manifest stays"


def test_a_dead_manifest_in_one_of_the_newest_kept_folders_goes(monkeypatch):
    st = _published(monkeypatch)
    fp = st.get_json(P.latest_key(J.FRAMES_PREFIX))
    stale = f"{J.FRAMES_PREFIX}/{fp['run']}/manifest-20261117T000000Z.json"
    st.put(stale, b"{}", "application/json", P.IMMUTABLE)
    ptr = T._ptr(st)
    assert stale in J.prune_frames(st, ptr, ptr, fp, fp)
    assert st.get_json(fp["manifest"]) is not None


def test_dropped_cell_files_of_a_kept_cycle_go_by_name_without_a_listing(monkeypatch):
    st = _published(monkeypatch)
    ptr = T._ptr(st)
    c = ptr["sources"][0]["cycle"]
    gone = [J.cells_key(c, "hi"), J.cells_index_key(c, "hi")]
    keep = {s["stations"] for s in ptr["sources"]}
    trimmed = dict(ptr, sources=[dict(s, cells={}) if s["cycle"] == c else s for s in ptr["sources"]])
    st.client.lists = []
    dead = J.prune(st, trimmed, trimmed)
    assert set(gone) <= set(dead) and not set(gone) & set(st.client.objects)
    assert keep <= set(st.client.objects), "the stations tables stay"
    assert not [p for p, d in st.client.lists if p.startswith(f"{J.PREFIX}/{c}/")], "the kept folder is not listed"


def test_a_cycle_newer_than_the_pointer_is_left_alone(monkeypatch):
    st = _published(monkeypatch)
    w = [f"{J.PREFIX}/2026111799/hi.bin", f"{J.FRAMES_PREFIX}/2026111799/hi/wind/f006.png"]
    for k in w:
        st.put(k, b"x", "x", "y")
    ptr = T._ptr(st)
    fp = st.get_json(P.latest_key(J.FRAMES_PREFIX))
    J.prune(st, ptr, ptr)
    J.prune_frames(st, ptr, ptr, fp, fp)
    assert set(w) <= set(st.client.objects)


# ------------------------------------------------------------------------------------------- the satellite pointer

NOW = T.NOW


def _p(**kw):
    return dict({"format": "alt-v1", "build": "b1", "published_utc": "2026-11-17T15:00:00Z",
                 "checked_utc": A.utc(NOW), "chunks": [{"key": "k1", "window": "20261117T12"}], "columns": [["a", 1]]}, **kw)


def test_pointer_due_only_on_a_change_or_an_hour_on():
    old = _p()
    assert not A.pointer_due(old, _p(checked_utc=A.utc(NOW + timedelta(minutes=10))), NOW + timedelta(minutes=10))
    assert not A.pointer_due(old, _p(columns=[("a", 1)]), NOW + timedelta(minutes=50)), "a tuple is the list JSON makes of it"
    assert A.pointer_due(old, _p(), NOW + timedelta(seconds=A.HEARTBEAT_S)), "an hour on: the heartbeat"
    assert A.pointer_due(old, _p(chunks=[]), NOW + timedelta(minutes=10)), "any change of content"
    assert A.pointer_due(old, _p(published_utc="x"), NOW)
    assert A.pointer_due(None, _p(), NOW) and A.pointer_due({}, _p(), NOW)
    assert A.pointer_due(_p(checked_utc="garbled"), _p(checked_utc="garbled"), NOW)
    assert A.pointer_due({k: v for k, v in old.items() if k != "checked_utc"}, _p(), NOW)
