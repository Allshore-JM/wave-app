"""Capture the plan-section-121 fixtures once from Sofar's API (SIW_SOFAR_TOKEN=... python -I tests/capture_siw_fixtures.py).

Writes tests/fixtures/siw/:
  devices.json          the South Island Waves account's device list
  wave_<spotterId>.json each device's last 26 h (waves, partitions, sea temperature); a buoy out of the water answers
                        an empty list
The token is sent in the `token` header only; the script refuses to write a file that contains it.
"""
import json
import os
import urllib.request
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "fixtures", "siw")
API = "https://api.sofarocean.com/api/"


def main():
    token = os.environ["SIW_SOFAR_TOKEN"].strip()
    headers = {"token": token, "User-Agent": "allshoresurf.com test fixtures"}

    def get(path):
        with urllib.request.urlopen(urllib.request.Request(API + path, headers=headers), timeout=60) as r:
            return r.read().decode("utf-8")

    def w(name, body):
        assert token not in body, "the answer holds the token: not written"
        with open(os.path.join(OUT, name), "w", encoding="utf-8") as f:
            f.write(body)

    os.makedirs(OUT, exist_ok=True)
    devices = get("devices")
    w("devices.json", devices)
    start = (datetime.now(timezone.utc) - timedelta(hours=26)).strftime("%Y-%m-%dT%H:%M:%SZ")
    for d in json.loads(devices)["data"]["devices"]:
        sid = d["spotterId"]
        w("wave_%s.json" % sid, get("wave-data?spotterId=%s&startDate=%s&includeWaves=true&includeSurfaceTempData=true"
                                    "&includePartitionData=true&includeWindData=false&limit=500" % (sid, start)))
    print("wrote", OUT, "at", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))


if __name__ == "__main__":
    main()
