import json
import os
import time
import zlib
from datetime import datetime, timezone
import zmq
import requests

EDDN_RELAY = "tcp://eddn.edcd.io:9500"
WORKER_URL = "https://ed-trade-proxy.franx-sancho.workers.dev/"
UPLOAD_SECRET = os.environ["UPLOAD_SECRET"]
LISTEN_SECONDS = 120  # Listen for 2 minutes each hour

markets = {}
try:
    existing = requests.get(WORKER_URL, timeout=15)
    if existing.ok:
        data = existing.json()
        markets = data.get("markets", {}) or {}
        print(f"Loaded {len(markets)} existing stations from Cloudflare KV.")
except Exception as e:
    print(f"Could not load existing cache: {e}")

context = zmq.Context()
subscriber = context.socket(zmq.SUB)
subscriber.setsockopt(zmq.SUBSCRIBE, b"")
subscriber.setsockopt(zmq.RCVTIMEO, 5000)
subscriber.connect(EDDN_RELAY)

end_time = time.time() + LISTEN_SECONDS
new_updates = 0
print(f"Listening to {EDDN_RELAY} for {LISTEN_SECONDS} seconds...")

try:
    while time.time() < end_time:
        try:
            raw = subscriber.recv()
        except zmq.Again:
            continue

        msg = json.loads(zlib.decompress(raw).decode("utf-8"))
        if msg.get("$schemaRef", "").endswith("/commodity/3"):
            body = msg.get("message", {})
            system = body.get("systemName")
            station = body.get("stationName")
            commodities = body.get("commodities", [])

            if system and station and commodities:
                key = f"{system} | {station}"
                markets[key] = {
                    "system": system,
                    "station": station,
                    "timestamp": body.get("timestamp"),
                    "commodities": [
                        {
                            "name": c.get("name"),
                            "buyPrice": c.get("buyPrice", 0),
                            "sellPrice": c.get("sellPrice", 0),
                            "stock": c.get("stock", 0),
                            "demand": c.get("demand", 0),
                        }
                        for c in commodities
                        if c.get("buyPrice", 0) > 0 or c.get("sellPrice", 0) > 0
                    ],
                }
                new_updates += 1
finally:
    subscriber.close()
    context.term()

print(f"Captured {new_updates} updates. Total stations cached: {len(markets)}")

# Keep only stations updated in the last 24 hours to prevent KV from hitting size limits
cutoff = time.time() - (24 * 60 * 60)
pruned_markets = {}
for k, v in markets.items():
    ts = v.get("timestamp")
    if ts:
        try:
            dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
            if dt.timestamp() >= cutoff:
                pruned_markets[k] = v
        except Exception:
            pass
markets = pruned_markets
print(f"Pruned to {len(markets)} stations updated within the last 24h.")

payload = {
    "lastUpdated": datetime.now(timezone.utc).isoformat(),
    "stationCount": len(markets),
    "markets": markets,
}
res = requests.post(
    WORKER_URL,
    data=json.dumps(payload),
    headers={
        "Content-Type": "application/json",
        "Authorization": f"Bearer {UPLOAD_SECRET}",
    },
    timeout=20,
)
print(f"Uploaded to Cloudflare -> HTTP {res.status_code}")
if not res.ok:
    print(res.text)
res.raise_for_status()
