"""TEMPORARY diagnostic (not for merge): checks MUR's analysed SST and the published anomaly against buoys and NOAA
OISST v2.1 (independent, AVHRR + in situ, anomaly vs. 1991-2020) for a few days. Writes out/ (npz + json) and prints
a summary. Regions: the US southeast shelf (Florida - Cape Hatteras), Ecuador / Peru, and water next to sea ice."""
import io
import json
import os
import re
import sys
import tempfile
import urllib.request
import xml.etree.ElementTree as ET

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "model_frames"))
import sst as S          # noqa: E402
import sst_tiles as T    # noqa: E402
import sst_shift as SH   # noqa: E402

OUT = "out"
UA = {"User-Agent": "allshoresurf.com sst check"}
OISST = ("https://www.ncei.noaa.gov/data/sea-surface-temperature-optimum-interpolation/v2.1/access/avhrr/"
         "{ym}/oisst-avhrr-v02r01.{day}{tail}.nc")
SE_STATIONS = ["41009", "41010", "41008", "41004", "41013", "41025", "41002", "41112", "41113", "41114", "41117",
               "41110", "41159", "41037", "41038", "41064", "41108", "41119", "41076", "41115", "41070", "41120",
               "SAUF1", "FBIS1", "FRPS1", "CHLV2", "44014", "44095", "44100", "41035", "41036", "41047", "41048",
               "41043", "42036", "42022", "42023", "42097", "41122", "41069", "41029", "41033", "41030", "41024",
               "41065", "41066", "41071", "41072", "41075", "41077", "41078", "41079", "41080", "41081", "41082",
               "41083", "41084", "LKWF1", "VAKF1", "PEGF1", "MLRF1", "SMKF1", "LONF1", "SPGF1", "FWYF1", "TRDF1",
               "MYPF1", "DUKN7", "ORIN7", "BFTN7", "WLON7", "JMPN7", "SSBN7", "MBLN7", "CLKN7", "HCGN7", "FRFN7",
               "FPSN7", "CHYV2", "YKTV2", "41001", "44056", "41040", "41041", "41044", "41046", "41049"]
SE_BOX = (24.0, 37.5, -82.5, -72.0)      # lat0, lat1, lon0, lon1
EC_BOX = (-20.0, 8.0, -100.0, -70.0)


def get(url, timeout=120):
    return urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout)


def stations():
    root = ET.fromstring(get("https://www.ndbc.noaa.gov/activestations.xml").read())
    return {s.get("id").upper(): (float(s.get("lat")), float(s.get("lon"))) for s in root.iter("station")}


def buoy_wtmp(sid):
    """-> {YYYYMMDD: [values]} of WTMP from the 45-day realtime file."""
    txt = get(f"https://www.ndbc.noaa.gov/data/realtime2/{sid}.txt").read().decode()
    lines = txt.splitlines()
    head = lines[0].lstrip("#").split()
    if "WTMP" not in head:
        return {}
    i = head.index("WTMP")
    out = {}
    for ln in lines[2:]:
        p = ln.split()
        if len(p) <= i or p[i] == "MM":
            continue
        out.setdefault(p[0] + p[1] + p[2], []).append(float(p[i]))
    return out


def oisst(day):
    import h5py
    ym = day[:6]
    for tail in ("_preliminary", ""):
        try:
            body = get(OISST.format(ym=ym, day=day, tail=tail)).read()
            break
        except Exception as exc:                                       # noqa: BLE001
            print(f"OISST {day}{tail}: {exc}")
    else:
        return None
    with h5py.File(io.BytesIO(body), "r") as f:
        def rd(name):
            v = f[name]
            a = v[0, 0].astype(np.float64)
            fill = v.attrs.get("_FillValue")
            if fill is not None:
                a[v[0, 0] == np.ravel(fill)[0]] = np.nan
            return a * float(np.ravel(v.attrs.get("scale_factor", [1.0]))[0]) + float(np.ravel(v.attrs.get("add_offset", [0.0]))[0])
        out = {"sst": rd("sst"), "anom": rd("anom"), "ice": rd("ice"), "lat": f["lat"][:], "lon": f["lon"][:]}
    print(f"OISST {day}: sst {np.nanmin(out['sst']):.2f}..{np.nanmax(out['sst']):.2f}")
    return out                                                         # south-up, lon 0.125..359.875


def at_oisst(o, name, lat, lon):
    r = np.clip(np.round((np.asarray(lat) + 89.875) / 0.25).astype(int), 0, 719)
    c = np.round(((np.asarray(lon) % 360) - 0.125) / 0.25).astype(int) % 1440
    return o[name][r, c]


def block(a, n, ok):
    """Block means of n x n (valid pixels only) on a north-up full-globe MUR array -> 0.25 deg-ish grid."""
    h, w = (a.shape[0] // n) * n, (a.shape[1] // n) * n
    v = np.where(ok[:h, :w], a[:h, :w], 0.0).reshape(h // n, n, w // n, n).sum(axis=(1, 3))
    c = ok[:h, :w].reshape(h // n, n, w // n, n).sum(axis=(1, 3))
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where(c > n * n // 4, v / c, np.nan).astype(np.float32)


def crop(arr, box, geo):
    lat0, lat1, lon0, lon1 = box
    r0, r1 = int(geo.row(round(lat1 * 100))), int(geo.row(round(lat0 * 100)))
    c0, c1 = int(geo.col(round(lon0 * 100))), int(geo.col(round(lon1 * 100)))
    return arr[r0:r1, c0:c1]


def main():
    days = sys.argv[1:] or ["20261213", "20261214", "20261215"]
    os.makedirs(OUT, exist_ok=True)
    store = S._store_from_env()
    shift, why = SH.load_status(store)
    print("shift:", "loaded" if shift else why, shift.baseline if shift else "")
    eget = S.earthdata_from_env()
    listed = {d: (n, s) for d, n, s in S.cmr_listing(S._get)}
    st = stations()
    report = {"days": {}}
    buoys = {}
    for sid in SE_STATIONS:
        try:
            buoys[sid] = buoy_wtmp(sid)
        except Exception as exc:                                       # noqa: BLE001
            print(f"buoy {sid}: {exc.__class__.__name__}")
    geo = T.Geo()
    for day in days:
        if day not in listed:
            print(f"{day}: not in CMR listing {sorted(listed)}")
            continue
        name, size = listed[day]
        tmp = tempfile.TemporaryDirectory()
        path = S.download(name, size, os.path.join(tmp.name, name), get=eget, url=f"{S.PODAAC}/{name}", exact=False)
        sst, mask, anom = S.read_mur(path, day, anomaly=True)
        tmp.cleanup()
        o = oisst(day)
        rep = report["days"][day] = {}
        sea = (mask == 1) & (sst != T.NONE)
        sst_c = sst.astype(np.float32) / 1000 + 25.0
        an_c = anom.astype(np.float32) / 1000
        ok_an = sea & (anom != T.NONE)
        d, slat0, slon0, sres, _ = shift.at(day)
        # shift at every pixel (the job's own bilinear)
        a2 = anom.copy()
        T.apply_shift(a2, geo, d, slat0, slon0, sres)
        sh_c = a2.astype(np.float32) / 1000
        del a2
        # buoys
        rows = []
        for sid, series in buoys.items():
            if sid not in st or day not in series:
                continue
            la, lo = st[sid]
            r, c = int(geo.row(round(la * 100))), int(geo.col(round(lo * 100)))
            win = (slice(max(0, r - 2), r + 3), slice(max(0, c - 2), c + 3))
            okw = sea[win]
            if not okw.any():
                continue
            vals = series[day]
            rows.append({"id": sid, "lat": la, "lon": lo, "buoy_mean": round(float(np.mean(vals)), 2),
                         "buoy_min": min(vals), "buoy_max": max(vals), "n": len(vals),
                         "mur_sst": round(float(sst_c[win][okw].mean()), 2),
                         "mur_anom_raw": round(float(an_c[win][okw & ok_an[win]].mean()), 2) if (okw & ok_an[win]).any() else None,
                         "mur_anom_pub": round(float(sh_c[win][okw & ok_an[win]].mean()), 2) if (okw & ok_an[win]).any() else None,
                         "mur_clim_implied": round(float((sst_c - an_c)[win][okw & ok_an[win]].mean()), 2) if (okw & ok_an[win]).any() else None,
                         "oi_sst": None if o is None else round(float(at_oisst(o, "sst", la, lo)), 2),
                         "oi_anom": None if o is None else round(float(at_oisst(o, "anom", la, lo)), 2)})
        rep["buoys"] = rows
        for b in rows:
            print(day, "buoy", json.dumps(b))
        # crops (1 km) for offline look: SE shelf and Ecuador
        for tag, box in (("se", SE_BOX), ("ec", EC_BOX)):
            np.savez_compressed(os.path.join(OUT, f"{tag}_{day}.npz"), sst=crop(sst, box, geo), anom=crop(anom, box, geo),
                                pub=np.rint(crop(sh_c, box, geo) * 1000).astype(np.int16), mask=crop(mask, box, geo),
                                box=np.array(box))
        # 0.25 deg block means, whole globe: MUR sst, MUR raw anom, published anom (+ OISST on its own grid)
        n = 25
        g = {"mur_sst": block(sst_c, n, sea), "mur_anom": block(an_c, n, ok_an), "pub_anom": block(sh_c, n, ok_an)}
        if o is not None:
            g.update(oi_sst=o["sst"].astype(np.float32), oi_anom=o["anom"].astype(np.float32), oi_ice=o["ice"].astype(np.float32))
        np.savez_compressed(os.path.join(OUT, f"glob_{day}.npz"), **g)
        # near-ice: open-sea pixels within ~20 px of ice-flagged sea
        ice = (mask & 8) != 0
        near = T._dilate(ice, 20) & ok_an
        if near.any():
            s, a, p = sst_c[near], an_c[near], sh_c[near]
            rep["near_ice"] = {"px": int(near.sum()), "sst_p5_p50_p95": np.percentile(s, [5, 50, 95]).round(2).tolist(),
                               "raw_anom_p5_p50_p95": np.percentile(a, [5, 50, 95]).round(2).tolist(),
                               "pub_anom_p5_p50_p95": np.percentile(p, [5, 50, 95]).round(2).tolist(),
                               "share_pub_pos_when_sst_below_-1.5": float((p[s < -1.5] > 0).mean()) if (s < -1.5).any() else None,
                               "share_raw_pos_when_sst_below_-1.5": float((a[s < -1.5] > 0).mean()) if (s < -1.5).any() else None,
                               "implied_clim_below_-1.9_share": float(((s - a) < -1.9).mean())}
        cold = ok_an & (sst_c < -1.0)
        if cold.any():
            s, a, p = sst_c[cold], an_c[cold], sh_c[cold]
            rep["cold_water"] = {"px": int(cold.sum()), "sst_min": float(s.min()),
                                 "raw_anom_p50_p95_p99_max": np.percentile(a, [50, 95, 99, 100]).round(2).tolist(),
                                 "pub_anom_p50_p95_p99_max": np.percentile(p, [50, 95, 99, 100]).round(2).tolist(),
                                 "shift_p50_p95_max": np.percentile(p - a, [50, 95, 100]).round(2).tolist(),
                                 "implied_clim_min": float((s - a).min()),
                                 "implied_pub_clim_p1_p50": np.percentile(s - p, [1, 50]).round(2).tolist()}
        print(day, json.dumps({k: v for k, v in rep.items() if k != "buoys"}))
        del sst, mask, anom, sst_c, an_c, sh_c, sea, ok_an
    with open(os.path.join(OUT, "report.json"), "w") as f:
        json.dump(report, f, indent=1)


if __name__ == "__main__":
    main()
