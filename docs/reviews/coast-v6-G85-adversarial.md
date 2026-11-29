# G85 — coast set v6 (the island of Ireland from OpenStreetMap), adversarial review (plan section 118)

Scope: `git diff 9cc206b5..efdcc7c3` on feat/coast-v6 (tools/coast/build_coast_vec.py, coast_vec_prep.py, region_ie.json,
mirror_osm_land_1.json, coast-prep-once.yml, coast-build.yml set coast-v6, the alert builder's v6, the v6-v9
whitelists in app.py / templates/index.html / static_overlay/overlay.js, the "© OpenStreetMap" coast credit). One fresh
reviewer, read-only, 2026-11-28. Result: **0 P0, 0 P1, 4 P2, 16 P3**. Every finding was fixed or answered below.

## P2
1. **--check never looked at the base land outside the region inside the changed cells** (Kintyre, Islay, the
   Hebrides, Pembrokeshire, Cornwall share 50_-10 / 55_-10). FIXED: `check(base_dir=...)` compares each changed cell's
   land outside the region (grown 1e-4 deg) with the base cell's (symmetric difference <= 1e-9 sq deg); the region-land
   area gate moved into check; `--check` and `--upload` now require `--base` (the workflow passes it); 9 GB_PROBES
   (Kintyre, Islay, Lewis, Land's End, St Davids, the Rhins of Galloway; the Firth of Lorn, the Irish Sea off Wicklow,
   the North Channel). Test: a drifted island outside the region is caught.
2. **credits and the rest of index.json were not checked** (they publish immutable). FIXED: check recomputes the credits
   from the cells as written and requires them equal; checks vector.regions' region sha256, base set / tier-1 pin /
   tier-0 pin, and that the split cells are in the top-level list.
3. **the credit showed over Kintyre** (the region's bounds box). FIXED: the credit's boxes are runs of 0.25-degree
   squares holding the regions' land as written (18 boxes for Ireland); a square that also holds other land refuses the
   build. Tests: merge, refusal, a base island cut by the region line.
4. **the upload test never reached the pin guard.** FIXED: a real build, then main() with the R2 upload mocked: no pin,
   the wrong pin, another set's prefix, no --base, a provisional manifest all refuse; the pinned case calls upload with
   static/coast/v6 and the build's LICENSE.txt.

## P3
1. The real check path (base_digests=None, the index's base hash = v5's pin) is now tested.
2. Determinism tested with a warm cache: `base_cell_geom` / `cell_geom` pass `cache={}`.
3. Base land straddling the region line: tested (cut on the line, the outside part kept, check clean).
4. v5's tier 0 is pinned in code (`BASE_TIER0_SHA256`), checked at load and in check.
5. A `provisional` manifest is refused by build (unless `--allow-provisional`, laptop only) and always by upload.
6. The mirror prefix must match `static/coast-src/osm-land-<n>` exactly (`re.fullmatch`); "..", a trailing slash or
   another name are refused (tested).
7. The OSM zip curl takes `--proto '=https' --proto-redir '=https'`. (No sha to check against: the file changes daily;
   the extract's sha is pinned after the run instead.)
8. `put_object(..., IfNoneMatch="*")`: never overwrite, server side too.
9. The client credit normalises the view's longitudes first (world copies at any distance; tested).
10. `min_zoom` = tier 0's max_zoom + 1, the zoom the client starts drawing tier 1.
11. The Irish split cells join v5's top-level `split.cells` (0.25-degree cuts lie on its 0.125 grid; the alert builder's
    dissolve_cuts reads that list); `vector.split_cells` keeps the Irish list.
12. `make_region` raises unless the result is one polygon without holes.
13. `extract` keeps polygon parts only after make_valid.
14. alert_coast_v6.json: rebuilt from the runner's pinned build before it is committed (the test refuses it until then).
15. Licence wording: the region is the Republic of Ireland + Northern Ireland (one of the four countries of the United
    Kingdom); the docstring says so. Owner awareness item in the plan.
16. coast-prep-once.yml is removed after its run; test_tls_pins expects 6 curls only while it exists.

## Checked and fine (reviewer)
The base-identity proof (changed_sha + cells_digest against v5's pin: tampered, deleted, extra or mis-declared cells
all fail), the upload guards (prefix, check, pin), the pinned files' line endings (.gitattributes -text), ring
orientation, the conservative "unchanged" test, the Bathymetry credit when the coast lands late, no double credit,
escaping, zoom rounding vs Leaflet's tile zoom, the v1 fallback on a 404, the page golden with COAST_SET unset, the
workflows (no secrets, certifi + empty capath, pipefail, no matrix).

## After the fixes
Laptop build v6build2 (provisional manifest): tier-1 sha ce89e1de (unchanged by the fixes), check ok (Irish + GB probes,
outside land = v5's, credits 18 boxes, region land -0.41 % vs GSHHG). Suites: tests/coast 103 (venv), test_overlay_flag
+ test_tls_pins + test_alert_coast 84 + the expected v6-pin refusal, node coast + playback 248.
