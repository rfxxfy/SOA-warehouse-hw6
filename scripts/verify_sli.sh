#!/bin/bash
set -euo pipefail

PROMETHEUS_URL="${PROMETHEUS_URL:-http://localhost:19090}"
OUTPUT_DIR="${OUTPUT_DIR:-./artifacts/sli}"
mkdir -p "$OUTPUT_DIR"

query_scalar() {
  local expr=$1
  curl -sf --get "$PROMETHEUS_URL/api/v1/query" --data-urlencode "query=$expr" \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["data"]["result"][0]["value"][1] if d["data"]["result"] else "nan")'
}

# SLI 1: API availability (successful HTTP responses / total)
availability=$(query_scalar 'sum(rate(http_requests_total{status=~"2.."}[5m])) / sum(rate(http_requests_total[5m]))')
echo "SLI availability=$availability (SLO > 0.995, failure < 0.95)"

# SLI 2: End-to-end HTTP latency p95
latency_p95=$(query_scalar 'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket[5m])) by (le))')
echo "SLI latency_p95=${latency_p95}s (SLO < 0.5s, failure > 1.0s)"

# SLI 3: Event processing error rate
error_rate=$(query_scalar 'sum(rate(http_request_errors_total[5m])) / sum(rate(http_requests_total[5m]))')
echo "SLI error_rate=$error_rate (SLO < 0.01, failure > 0.05)"

{
  echo "availability=$availability"
  echo "latency_p95=$latency_p95"
  echo "error_rate=$error_rate"
} > "$OUTPUT_DIR/sli_report.txt"

python3 - <<PY
availability = float("$availability") if "$availability" != "nan" else float("nan")
latency_p95 = float("$latency_p95") if "$latency_p95" != "nan" else float("nan")
error_rate = float("$error_rate") if "$error_rate" != "nan" else float("nan")

failed = False
if availability == availability and availability < 0.95:
    print("FAIL: availability below failure threshold")
    failed = True
if latency_p95 == latency_p95 and latency_p95 > 1.0:
    print("FAIL: latency p95 above failure threshold")
    failed = True
if error_rate == error_rate and error_rate > 0.05:
    print("FAIL: error rate above failure threshold")
    failed = True

if failed:
    raise SystemExit(1)
print("SLI checks passed")
PY
