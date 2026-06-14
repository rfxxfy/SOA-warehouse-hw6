#!/bin/bash
set -euo pipefail

PROMETHEUS_URL="${PROMETHEUS_URL:-http://localhost:19090}"
PRODUCER_URL="${PRODUCER_URL:-http://localhost:18082}"
CONSUMER_URL="${CONSUMER_URL:-http://localhost:18080}"

echo "Warming up HTTP metrics..."
curl -sf "$PRODUCER_URL/health" >/dev/null
curl -sf "$CONSUMER_URL/health" >/dev/null
curl -sf "$PRODUCER_URL/metrics" >/dev/null
curl -sf "$CONSUMER_URL/metrics" >/dev/null
sleep 5

echo "Checking metric definitions on service endpoints..."
for url in "$PRODUCER_URL/metrics" "$CONSUMER_URL/metrics"; do
  body=$(curl -sf "$url")
  for name in http_requests_total http_request_errors_total http_request_duration_seconds; do
    echo "$body" | grep -q "$name" || { echo "Missing $name on $url"; exit 1; }
    echo "Found $name on $url"
  done
done

echo "Verifying Prometheus targets..."
python3 - <<PY
import json
import sys
import urllib.request

url = "${PROMETHEUS_URL}/api/v1/targets"
with urllib.request.urlopen(url) as resp:
    data = json.load(resp)

active = data["data"]["activeTargets"]
bad = [t for t in active if t["health"] != "up"]
print(f"Active targets: {len(active)}, unhealthy: {len(bad)}")
for target in active:
    job = target["labels"].get("job", "unknown")
    print(f"- {job}: {target['health']}")
if bad:
    sys.exit(1)
PY

echo "Checking required Prometheus series..."
python3 - <<PY
import json
import sys
import urllib.request

required = [
    "http_requests_total",
    "http_request_duration_seconds_bucket",
    "consumer_lag",
    "events_processed_total",
]
url = "${PROMETHEUS_URL}/api/v1/label/__name__/values"
with urllib.request.urlopen(url) as resp:
    names = set(json.load(resp)["data"])

missing = [name for name in required if name not in names]
for name in required:
    if name in names:
        print(f"Found Prometheus metric: {name}")
for name in missing:
    print(f"Missing Prometheus metric: {name}")
if missing:
    sys.exit(1)
PY

echo "Metrics validation passed"
