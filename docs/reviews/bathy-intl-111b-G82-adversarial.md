# G82: adversarial review of plan section 111b (bathymetry, Europe)

Reviewed: `git diff 18974a6..7c14ab8` on feat/bathy-intl (2026-11-28), one fresh reviewer, read-only, briefed with
the change's intent and the code only. Result: **2 P1, 7 P2**, plus three defects found while checking them (one in the
datum grids, three source grids, the read-back on a coarse source). All fixed or settled below
(@ 397d281, a3305be).

The reviewer confirmed by running the code: the datum signs (`a - grid`, MSL above LAT and MSL in IGN69 both positive,
all three sources heights negative below the water); the three grids finite over their box and matching their pins; the
nodata values (-99999 Litto3D, -9999 INFOMAR, 9999 EMODnet) at prep and build; the INFOMAR list and manifest newest
first; the deep / low cuts and the window and rectangle cut; 7z and zip member names refused when unsafe; hash-named
keys never overwritten; the `gone` list; merge refusing an archive in no part; the region overlap (the client picks a
region per pixel, EMODnet beneath); the INFOMAR, EMODnet and Etalab wording; no hazard in the temporary workflows.

| # | Sev | Finding | Fix |
|---|---|---|---|
| F1 | P1 | With Ireland split at 53.3 N, survey CV10_01 (52.89-53.90 N, Wicklow-Dublin) fitted neither Irish box (+ reach 0.3), so `sheets_in_regions` stopped ie-n and ie-s at the start (dry run 1 confirmed: both failed in 1 s). | Split at 53.15 N (every one of the 210 surveys fits one box; ie-n holds 55 % of the bytes). Test `test_every_committed_european_archive_lies_inside_a_region_that_reads_it` over all four manifests. |
| F2 | P1 | INFOMAR's metadata says Celtic Voyager surveys before March 2011 are "on average 0.54m deeper" than the VORF-levelled ones; nothing shifts them. | Measured instead (median of old - newer surveys where they overlap, read from the mirror, `scratchpad .../eu/cv_offset.py`): the four surveys the note names read 0.08-0.38 m deeper (CV08_01 -0.08, CV10_SEI -0.17, CV08_02_Ocean_Energy -0.22, CV07_01_Ocean_Energy -0.38) and most surveys before 2012 within 0.3 m, so a +0.54 m shift would make them too shallow: **none shifted**. Newest first keeps an older survey to the gaps of the newer ones. Recorded in the source table, README. |
| F3 | P2 | The datum ranges were the gauges', not the grids': MSL above LAT "1.9-3.0 m" (the grid reads 0.8 by Arklow), MSL in IGN69 "+0.30-0.55" (the grid reaches 0.585 in Finistere). | Measured under the surveys' footprints: MSL 0.6-3.2 m above LAT, +0.31-0.59 m IGN69; source table, licence and notice corrected. |
| F4 | P2 | The licence printed "2 m grid" for INFOMAR (grids 1-11 m); the Litto3D line said the whole 1-m DEM is kept (only tiles reaching +6 m IGN69); the shared "Depth below the source's datum" line was wrong for the converted sources. | `res_text` "1-11 m grids"; the Litto3D line says which tiles; the shared line now reads "below the datum each source's line names". The client's "(2 m grid)" from `res_m` is left (the finest grid; no client change in 111b). |
| F5 | P2 | The upload test could not see a re-upload of the same bytes (the fake store overwrote). | `FakeStore.puts` counted: a rerun writes nothing. |
| F6 | P2 | `ZipInfo.create_system` is 0 on Windows, 3 on Linux: the same GeoTIFF zipped to other bytes on the laptop. | Written as 3; the test checks it and the fixed date. (GDAL's own version can still change the GeoTIFF bytes: the prep runs on the runner only.) |
| F7 | P2 | A stale part row (a url the list no longer has) gave a bare KeyError; a part run twice with other bytes was taken twice (sha256 differs). | ValueError naming the stale rows; a (url, member) pair twice is refused. Tests. |
| F8 | P2 | `prep_infomar` would take a grid whose empty pixels are 0 with no declared nodata as 2-3 m deep water. | It happened: see S2. `sane_survey` stops on a grid more than half exactly 0.0 or with a median over +20 m above LAT. Test. |
| F9 | P2 | The European grids were pinned by hash and extent only, not checked against their stations. | `test_the_european_grids_agree_with_their_stations_where_the_surveys_are`: every gauge inside the French boxes and on the Irish coast within 0.15 m (IGN69 ports 0.08 m); 0.001-0.010 m median. Portpatrick (Scotland, inside the Irish box but no Irish survey there) is 0.28 m off and left out of the check; the North Sea platforms Aukfield (1.1 m) and D15-A (0.45 m) sit on filled offshore cells (no shore near them). |

Found while checking the findings:

| # | Sev | Finding | Fix |
|---|---|---|---|
| S1 | P0 | EOT20 counts the Corrib at Galway (M2 1.2 cm beside 146 cm) as ocean. Inner Galway Bay took the lake's tide by nearest fill: MSL 0.2 m above LAT (the Galway gauge: 3.0) and MHHW 0.09 m (1.6): INFOMAR depths there would have come out 2.8 m too shallow and the water's edge wrong. | `build_tide_grids.lake_cells`: a computed cell with next to no tide (MHHW under 0.1 m) and under a quarter of the median of the 5 x 5 round it (that median over 0.3 m) is not used for either EOT20 field (6 cells at Galway; round 2 added the 0.1 m limit, see R1). Grids rebuilt from the cached model values, re-pinned (eu_mhhw_msl ec7654f5..., ie_msl_lat 08129420...; fr unchanged): 8 cells differ from the first grids, all at Galway. Test on the committed grids at Galway and on a made-up lake and amphidrome. |
| S2 | P0 | Three INFOMAR lidar grids are not heights above LAT: Lough Swilly 2010 (Li_10_7) 86 % exactly 0.0 and 13 m above the 2014 multibeam; Mulroy Bay 2010 (Li_10_9) +44 to +70 m everywhere (ellipsoid heights); Mulroy Bay 2005 (Li_05_1; first written "Lough Swilly", R2) 2.15 m below the 2014 multibeam throughout (MAD 0.25 m), Malin Head's MSL above LAT (2.126 m): land-datum heights. Found from every survey's value distribution and the overlap medians. | `rejected` in `prep_infomar.json` (name + reason): never fetched, dropped by merge (210 surveys). Their zips stay in the bucket unread. Tests. |
| S3 | P2 | Dry run 1 failed eu-atlantic-n / -s at the read-back (|median| 0.08 / 0.16 m) with a signed median of 0.000 and a clean build: the builder enlarges EMODnet's 115 m grid bilinearly to zoom 11, the read-back took the nearest source pixel (a slope error on Iberia's shelf). | A source whose cell is over 1.25 tile pixels (the builder's rule) is read back bilinearly; a test on a plane. |

Also from the prep run: six links INFOMAR's own index names answer 404 at GSI (Greystones 2021, Wexford South 2019,
Wexford 2015 x2, Drogheda 2015, Lough Foyle 2015; all 288 HEAD-checked 2026-11-28): kept under `gone` in the prep
list (a link listed both ways is refused), the INFOMAR part re-run without them.

## Round 2

Reviewed: `git diff 7c14ab8..8daf4f0` (the fixes above), a second fresh reviewer, read-only. Result: **no P0, no P1**;
6 P2, fixed below (@ the commit after 9df80fa). The reviewer re-ran `lake_cells` on the real EOT20 cache, diffed the
rebuilt grids against the first ones (only the dropped cells and three filled from them changed), warped a curved
115 m field with the builder's `_warp` and read it back with `read_at` (0.0000 m over 3,000 pixels; nearest reads
0.74 m), checked the mirror is the old one less the three rejected grids, `sane_survey`'s limits on all 210 kept
surveys (largest zero share 0.001, largest median +1.48 m) and the new datum ranges.

| # | Sev | Finding | Fix |
|---|---|---|---|
| R1 | P2 | The four "Kintyre lake" cells were no lake: Loch Craignish, Ford, the Sound of Jura by Loch Sween, Crinan, raw EOT20 MHHW 0.26 m like the ~25 kept cells of the Sound of Jura block and Port Ellen's gauge (0.266); dropped only as a narrow finger of that block beside the Firth of Lorn's 1.2 m. Three cells jumped +0.9-1.0 m MHHW. | `LAKE_MAX_M` 0.1 m: a lake cell also has next to no tide of its own (the Corrib: 0.025 m). The grids rebuilt: the Sound of Jura cells back to EOT20's own values; only Galway's 6 + 2 filled cells differ from the first grids. Test: an amphidrome finger beside 1.5 m stays; the committed grid reads < 0.4 m there. Only eu-atlantic-n's water's edge (zoom <= 11) reads these cells. |
| R2 | P2 | Li_05_1 is Mulroy Bay 2005 (its URL, bbox, and its partner KRY14_01 "LoughSwillyMulroyBay"), not Lough Swilly. | Reason in `prep_infomar.json`, README and S2 relabelled; the right file was rejected. |
| R3 | P2 | Six older surveys are 0.5-1.0 m off the newer ones and nothing names them. | Measured further: CV13_ULSTER_NORTH_COAST (2013) meets only the four 2004-05 Celtic Explorer grids off Inishowen (CE04_02/03/04, CE05_01: they read 0.55-1.02 m shallower), all 30-45 m deep, nothing else to tell which is off; CV05_02 (Cork Harbour) reads deeper than all three later surveys (dredging); CV09_02 (mouth of Dingle Bay, ~32 m) deeper than all six newer ones. None is surf-zone depth and the newest wins where they meet: recorded (README), none changed. |
| R4 | P2 | The read-back decided bilinear once per region (median latitude), the builder per block. | Decided per point by its own latitude. |
| R5 | P2 | `rejected` matched by name: an unnamed archive let a nameless reject through; names not checked unique; `run(names=[a rejected one])` returned an empty part silently. | A list with `rejected` must name every archive once; a reject needs a name; `run(names=)` refuses a rejected name. Tests. |
| R6 | P2 | The bilinear test compared a formula, not the builder's warp; the Galway test had lower bounds only; "1-11 m" (cells reach 11.5 m); the read-back docstring still said "nearest pixel". | A test against `build_bathy._warp` on a curved field (< 5 mm); Galway bounds both ways; "1-12 m"; the docstring. |

Aside (out of scope, recorded): the same rule on New Zealand's EOT20 cache finds 6 cells at Lake Poteriteri (Fiordland,
0.018 m), inland and unused; the NZ grid does not run `lake_cells`.
