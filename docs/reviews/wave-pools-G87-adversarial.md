# G87: adversarial review of the wave pools layer (plan section 119)

**Reviewed:** feat/wave-pools @ 1e00f5c7.
**Reviewer:** an independent read-only agent, 2026-11-29. It ran the tests, the check tool, scratch probes and a few web
checks of venues.

**Result:** no P0, one P1, eight P2s and six nits. Every finding was fixed or accepted, in the commit after 1e00f5c7
(UI 1.36.1).

| # | Finding | Disposition |
|---|---|---|
| P1-1 | On 1 Jan 2027, four rows still "building, opens 2026" made `load()` reject the whole file. Every icon went, and no note showed. | **Fixed.** The rules are split:<br>- `row_problems()` never depends on the day; it is what the site loads by.<br>- `clock_problems()` (opening year past, `verified` in the future or too old) runs only in `check_pools.py` and the tests.<br>`load()` drops only a broken row (logged) and keeps the rest. The page shows a building pool whose year has passed as "being built". Test: `test_g87_p1_1_a_year_turning_never_takes_a_row_off_the_map`. The committed-file test keeps the day's rules on purpose: it is the reminder to refresh the list (README). |
| P2-1 | Skudin Surf at American Dream: public sessions return only in January 2027. | **Fixed.** `access: private`, `src_url` is the venue's page. Re-check in January. |
| P2-2 | Pool icons covered forecast dots and My points at zooms 6-8 (Wai Kai and 51211 are 3.7 px apart at z6). | **Fixed.** The tide icons' rule: a pool copy within `9 + 8 px` (`+ 12` on touch) of a forecast dot, My point or live buoy edge is left out until the zoom parts them. `opts.obstacles` = the page's `tideObstacles(z)`. The page redraws pools whenever those dots change (hook in `rebuildTideMarkers`) and on any layer toggle. |
| P2-3 | `autoPanOnFocus` left on: tabbing to an off-screen icon panned the map and lost focus. | **Fixed.** `autoPanOnFocus: false`. |
| P2-4 | "unavailable" showed for a layer turned off while its request was failing. | **Fixed.** The note is set only while the layer is on. |
| P2-5 | The timer's retry could be refused by the clock check (coarse or stepped clock). | **Fixed.** The timer clears `failedAt` before `sync()`. |
| P2-6 | A broken file sent an empty list, which the page could not tell from "no venues", and it stayed cached for the process. | **Fixed.** An unreadable file answers 503 no-store and is read again on the next request; the page notes "unavailable" and retries. |
| P2-7 | `check_pools.py` crashed on the broken files it exists to diagnose. | **Fixed.** Problems print first; the table and the stale list use clean rows only; `problems()` never hashes a bad id. |
| P2-8 | Unpinned behaviour: bool, NaN or inf positions, `opens=True`, years past 2100, duplicate tech, padded text, length limits, the 404's CDN header, popup closing, Space key, the note and retry fixes, the 4-copy cap. | **Fixed.** Tests added for each (Python and JS). |
| nit | `Z_OFFSET` 300 equal to the wind flags'. | **Fixed.** Now 250. |
| nit | Server and page link rules differed on a backslash. | **Fixed.** The same character class; a test compares the two. |
| nit | `Number(null)` drew a broken row at 0,0. | **Fixed.** The page requires number positions. |
| nit | Control and bidi characters were allowed in names and addresses. | **Fixed.** Refused by `BAD_CHARS_RE`. |
| nit | Perth and Auckland linked to the developer's portfolio page. | **Fixed.** `website: null` until each venue has its own site; a test rejects that domain. |
| nit | Riyue Bay's `src_url` is a prnewswire preview-tool link. | **Accepted.** It is the publisher's own release page and it loads; replace it at the next refresh. |
