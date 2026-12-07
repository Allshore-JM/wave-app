# Trial: Portugal's 2011 coastal lidar from EMODnet (2026-12-07)

Verdict: good enough **south of 40.3 N (Cabo Mondego to Sagres) and along the Algarve**; **not** from 40.3 to 40.9 N;
mixed north of that. Laptop trial only: no region registered, nothing uploaded.

- Source: `590_HR_Lidar_{Norte,Centro,Sul,Algarve}.emo.zip`, downloads.emodnet-bathymetry.eu/high_resolution, 96 MB in
  all, CC BY 4.0 in the metadata. Cells 11 x 14 m. Depths positive down, land negative.
- Coverage: a strip about 550 m wide along the whole mainland coast. Median of each line's deepest cell, below the
  file's zero: 14-19 m Sagres to Sines, 8-15 m Costa da Caparica to Nazare, 5-7 m to Figueira da Foz, 5-15 m Algarve.
- Within 3 km (95th percentile / deepest, m below the file's zero): Viana do Castelo 7 / 8, Espinho 7 / 9, Figueira da
  Foz 5 / 7, Nazare 15 / 18, Peniche 16 / 19, Ericeira 13 / 14, Cascais / Guincho 15 / 17, Costa da Caparica 7 / 9,
  Sines 20 / 22, Arrifana (Aljezur) 19 / 23, Sagres 21 / 23.
- Zero level: about 2.0 m below mean sea level (chart zero / LAT, as the metadata says), not Cascais 1938. Evidence: the
  Ria Formosa and Aveiro marsh tops lie 3.0-3.4 m above the file's zero (1.0-1.4 m above MSL with the shift; impossible
  without it); in the good part, with 2.0 m, the strip's edge meets the offshore depths within about 1 m. Norte / Centro
  and Sul / Algarve agree at their seams (0.02, 0.05 m). Good to about 0.2 m.
- EMODnet's DTM 2024 (shown now) already holds this survey in most places, averaged to ~115 m (median difference
  1.85-2.0 m, the LAT shift). The gain is detail: reefs, bars, harbours, the true water's edge.
- False seabed (trial_portugal_edge.py): at 40.3-40.5 and 40.7-40.9 N (Praia de Mira, Torreira) the strip ends 3-5 m deep
  beside ~11 m of water, a 5-8 m step on an open sand coast. Also parts of 40.5-40.7, 41.0-41.2 (Espinho north to Porto)
  and 41.7-41.9 N (north of Viana do Castelo). Likely the laser did not reach the bottom. 41.2-41.7 N mostly fits.
- Artefacts: a few empty squares (Espinho, west Peniche) and ribbed patches (Peniche), filled from sparse lines.
- Build (region box 36.9-42.1 N, zooms 8-14, seed 300 m): 1,499 tiles, 17.3 MB, 130 s, check clean, 98-100 % of wet
  cells drawn. South of 40.3 N: about 1,035 tiles, 12 MB.
