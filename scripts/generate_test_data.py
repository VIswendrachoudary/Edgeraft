"""Post a short clearly-labelled software-only sensor stream to RAECF."""

import argparse
import json
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

parser = argparse.ArgumentParser()
parser.add_argument("--url", default="http://127.0.0.1:8000")
parser.add_argument("--count", type=int, default=20)
parser.add_argument("--interval", type=float, default=0.25)
args = parser.parse_args()

for sequence in range(1, args.count + 1):
    temperature_anomaly = sequence == max(1, args.count // 2)
    vibration_anomaly = sequence == min(args.count, max(1, args.count // 2) + 1)
    reading = {"sequence": sequence, "timestamp": datetime.now(timezone.utc).isoformat(),
               "temperature_c": 91.5 if temperature_anomaly else 30 + sequence % 7,
               "vibration_g": 2.6 if vibration_anomaly else 0.2 + (sequence % 4) / 10,
               "current_a": 1.2 + (sequence % 3) / 10, "source": "simulated"}
    request = urllib.request.Request(f"{args.url.rstrip('/')}/api/readings/simulated",
        data=json.dumps(reading).encode(), headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            print(response.read().decode())
    except urllib.error.URLError as exc:
        raise SystemExit(f"Could not post sample {sequence}: {exc}") from exc
    time.sleep(args.interval)
