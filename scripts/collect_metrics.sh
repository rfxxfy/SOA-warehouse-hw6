#!/bin/bash
set -euo pipefail

PROMETHEUS_URL="${PROMETHEUS_URL:-http://localhost:19090}"
OUTPUT_DIR="${OUTPUT_DIR:-./artifacts/metrics}"
mkdir -p "$OUTPUT_DIR"

query() {
  local expr=$1
  curl -sf --get "$PROMETHEUS_URL/api/v1/query" --data-urlencode "query=$expr"
}

echo "Collecting baseline metrics..."
query 'sum(rate(http_requests_total[5m]))' > "$OUTPUT_DIR/http_requests_rate.json"
query 'sum(rate(http_request_errors_total[5m]))' > "$OUTPUT_DIR/http_errors_rate.json"
query 'histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket[5m])) by (le))' \
  > "$OUTPUT_DIR/http_latency_p95.json"
query 'max(consumer_lag)' > "$OUTPUT_DIR/consumer_lag.json"
query 'avg(consumer_health_status)' > "$OUTPUT_DIR/consumer_health.json"

echo "Metrics snapshot saved to $OUTPUT_DIR"
