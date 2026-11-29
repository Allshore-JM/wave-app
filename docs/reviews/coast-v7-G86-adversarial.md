# G86 — coast set v7 (Great Britain from OpenStreetMap), adversarial review (plan section 118)

Scope: `git diff origin/Live-Buoy-Update...feat/coast-v7` at dcedae27 (tools/coast/build_coast_vec.py, coast_vec_prep.py,
region_gb.json, mirror_osm_land_2.json, coast-build.yml sets osm-land-<n>-gb and coast-v7, the alert builder's v7, tests,
.gitattributes). One fresh reviewer, read-only, 2026-11-29. Result: **0 P0, 0 P1, 1 P2, 7 P3**. Every finding was fixed
or answered below. The fixes changed the build, so the pin from dry runs #846 / #847 (3060d8a6) was dropped and v7 is
re-pinned from new runner dry runs.

## P2
1. **Ireland's land in the rebuilt v6 cell 50_-10 was not kept exactly, and --check let it through.** v6's published
   50_-10 holds 3 self-intersecting pieces that quantising made (Achill -9.8233, 53.9635; Connemara -9.5619, 53.3254);
   reading them back repairs them (make_valid, union) and re-quantising moved ~8e-10 sq deg (8 vertices), under
   OUTSIDE_TOL_SQDEG = 1e-9. v7's own cells held 70 such pieces, so v8 would repeat it on Great Britain.
   FIXED (SETS["v7"]["snap"] = True; v6's build is unchanged): the base's pieces that do not meet the new regions are
   copied as written (their integer rings, rescaled to q 1e5): Ireland is v6's byte for byte, its 3 invalid pieces
   included. The rest (the new region's land + any base land straddling it) is snap-rounded on the files' grid (GEOS
   set_precision 1e-5 deg), split, and each piece snapped again, so every rebuilt piece is valid as written and the next
   set can copy it the same way. --check for a snapped set: every base piece clear of the new regions must be in the
   cell as written; no rebuilt piece may be invalid; and, for every set, the number of land polygons outside the new
   regions must equal the base's (a dropped islet under the area tolerance changes it). A first attempt (snapping the
   whole cell) moved v6's land more (9.8e-9 sq deg, +4 polygons) and was dropped. Tests: the copied pieces, an invalid
   rebuilt piece refused, a 4e-10 sq deg islet caught by the count.

## P3
1. **Index lists checked only as subsets.** FIXED: check wants vector.cells = the base's + the changed cells, no
   bathymetry cell among them, top-level changed = the base's + the changed, split.cells = the base's + the vector
   split cells, exactly. Test.
2. **LICENSE.txt never checked; the base's index and LICENSE trusted as fetched.** FIXED: BASE_FILES_SHA256 pins v6's
   index.json (24baa6ab) and LICENSE.txt (780fde22), checked in load_base; check recomputes licence_text and compares.
   Test.
3. **The mirror checked the prefix only.** FIXED: it also refuses an extract.json whose region_sha256 is not the pinned
   region's (a stale region would use up the immutable prefix). Test.
4. **The index's top-level vector.speck_px2 / tol_px and format_key's speck/tol are Ireland's, not Great Britain's.**
   ANSWERED: they are the module defaults (v6's key must stay as published); the index now says so
   (vector.settings_note) and records vector.snapped; Great Britain's 32 / 1.0 are in vector.regions.gb and in its
   format_key entry.
5. **The region gap is 9.4e-5 deg after rounding, but check grew the region by 1e-4.** FIXED: check grows it by 5e-5.
6. **tile_cost used numpy's arcsinh / tan.** FIXED: the gate uses the same Python-math transform as the build (test).
7. **Owner awareness.** Rockall is in region gb (the UK's claim; Ireland does not recognise it); the LICENSE calls the
   regions whole countries. The branch is behind production for unrelated files: production is merged in before any
   merge (fast-forward only).

## Checked and fine (reviewer)
tests/coast 116 (+ the pin test), alert 47 + 1 skip; v6's format_key, published credits (18 boxes, piece-based path)
and vector_cells fallback unchanged; the union/parts equivalence of the credit squares; the laptop v7 build's check
(8 changed cells, changed 45, vector.cells 9, 81 boxes, ie entry copied, the OSM clause once); region gb (7 shells, valid,
no holes, never meets ie; the hole fill refuses other land); ring/rings files; upload guards (prefix, provisional,
check with --base, pin, None pin refused); workflow case patterns, GSHHG skip, artifact paths, base-v6 upload, mirror
prefix; Python-math Mercator; base identity via changed_sha; the bathymetry clash guard; the alert pin test.

## After the fixes
Laptop build v7build3 (runner extract): tier-1 32c4673d (laptop GEOS; not a pin), check ok but for the unset pin:
Irish pieces kept as written, rebuilt pieces valid, outside polygon counts equal, worst cell 55_-10 459,666 vertices /
1.06 MB, worst z12 walk 34.1k (55_-10) / drawn 12.8k (Hamford Water, 50_0). tests/coast 123.
