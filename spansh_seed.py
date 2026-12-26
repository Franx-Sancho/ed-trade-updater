import gzip
import json
import os
import re
import time
from collections import defaultdict
import requests

SPANSH_URL = "https://downloads.spansh.co.uk/galaxy_1month.json.gz"
WORKER_URL = "https://ed-trade-proxy.franx-sancho.workers.dev/"
UPLOAD_SECRET = os.environ["UPLOAD_SECRET"]
CUBE_SIZE = 100

def bucket_key(system_name: str) -> str:
    clean = re.sub(r"[^A-Z0-9]", "", (system_name or "0").upper())
    if clean.startswith("COL285SECTOR") and len(clean) >= 14:
        return clean[:14]
    if clean.startswith("SYNUEFE") and len(clean) >= 10:
        return clean[:10]
    if clean.startswith(("HIP", "HD", "HR", "GLIESE", "HYADES", "WREGOE", "PLEIAD", "PEGASI")) and len(clean) >= 6:
        return clean[:6]
    return clean[:3] if len(clean) >= 3 else (clean or "OTHER")

def cube_key(x: float, y: float, z: float, size: int = CUBE_SIZE) -> str:
    return f"{int(x // size)}_{int(y // size)}_{int(z // size)}"

def upload_with_retry(url: str, headers: dict, payload_bytes: bytes, label: str, timeout: int = 120):
    for attempt in range(1, 4):
        try:
            res = requests.post(url, headers=headers, data=payload_bytes, timeout=timeout)
            print(f"Uploaded {label} ({len(payload_bytes)/1024:.1f} KB) -> HTTP {res.status_code}")
            if res.ok:
                return
            if attempt < 3:
                print(f"Retrying {label} in 3s (attempt {attempt}/3)...")
                time.sleep(3)
            else:
                print(f"Skipping {label} after 3 failed attempts: {res.text}")
        except requests.RequestException as e:
            if attempt < 3:
                print(f"Error uploading {label} ({e}), retrying in 3s (attempt {attempt}/3)...")
                time.sleep(3)
            else:
                print(f"Skipping {label} after 3 failed attempts: {e}")

def main():
    buckets = defaultdict(dict)
    cubes = defaultdict(dict)
    system_names = set()
    station_count = 0

    print(f"Streaming {SPANSH_URL} ...")
    with requests.get(SPANSH_URL, stream=True, timeout=60) as r:
        r.raise_for_status()
        with gzip.GzipFile(fileobj=r.raw) as gz:
            for raw_line in gz:
                line = raw_line.decode("utf-8", errors="ignore").strip()
                if not line or line in ("[", "]"):
                    continue
                if line.endswith(","):
                    line = line[:-1]

                try:
                    sys_obj = json.loads(line)
                except json.JSONDecodeError:
                    continue

                sys_name = sys_obj.get("name")
                stations = sys_obj.get("stations") or []
                if not sys_name or not stations:
                    continue

                coords = sys_obj.get("coords") or {}
                cx = coords.get("x", 0)
                cy = coords.get("y", 0)
                cz = coords.get("z", 0)

                for st in stations:
                    market = st.get("market") or {}
                    commodities = market.get("commodities") or []
                    if not commodities:
                        continue

                    clean_comms = []
                    for c in commodities:
                        buy = c.get("buyPrice") or 0
                        sell = c.get("sellPrice") or 0
                        if buy <= 0 and sell <= 0:
                            continue
                        clean_comms.append({
                            "name": c.get("name"),
                            "buyPrice": buy,
                            "sellPrice": sell,
                            "stock": c.get("stock") or 0,
                            "demand": c.get("demand") or 0,
                        })

                    if not clean_comms:
                        continue

                    pads = st.get("landingPads") or {}
                    if (pads.get("large") or 0) > 0:
                        max_pad = "L"
                    elif (pads.get("medium") or 0) > 0:
                        max_pad = "M"
                    elif (pads.get("small") or 0) > 0:
                        max_pad = "S"
                    else:
                        max_pad = "?"

                    st_name = st.get("name")
                    station_key = f"{sys_name} | {st_name}"
                    station_entry = {
                        "system": sys_name,
                        "station": st_name,
                        "maxPad": max_pad,
                        "coords": {
                            "x": cx,
                            "y": cy,
                            "z": cz,
                        },
                        "timestamp": market.get("updateTime") or st.get("updateTime") or "",
                        "commodities": clean_comms,
                    }

                    bkey = bucket_key(sys_name)
                    buckets[bkey][station_key] = station_entry

                    ckey = cube_key(cx, cy, cz, size=CUBE_SIZE)
                    cubes[ckey][station_key] = station_entry

                    system_names.add(sys_name)
                    station_count += 1

    print(f"Parsed {station_count} stations with markets across {len(system_names)} systems.")

    headers = {
        "Authorization": f"Bearer {UPLOAD_SECRET}",
        "Content-Type": "application/json",
    }

    for bkey, data in sorted(buckets.items()):
        payload = json.dumps({"markets": data}, separators=(",", ":")).encode("utf-8")
        upload_with_retry(
            f"{WORKER_URL}?r2=chunks/{bkey}.json",
            headers,
            payload,
            f"chunks/{bkey}.json",
            timeout=120,
        )

    print(f"Uploading {len(cubes)} coordinate cubes ({CUBE_SIZE} Ly grid)...")
    for ckey, data in sorted(cubes.items()):
        payload = json.dumps({"markets": data}, separators=(",", ":")).encode("utf-8")
        upload_with_retry(
            f"{WORKER_URL}?r2=cubes/{ckey}.json",
            headers,
            payload,
            f"cubes/{ckey}.json",
            timeout=120,
        )

    index_payload = json.dumps(sorted(system_names), separators=(",", ":")).encode("utf-8")
    upload_with_retry(
        f"{WORKER_URL}?r2=systems_index.json",
        headers,
        index_payload,
        "systems_index.json",
        timeout=60,
    )

if __name__ == "__main__":
    main()
