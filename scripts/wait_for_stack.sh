#!/bin/bash
set -euo pipefail

PRODUCER_URL="${PRODUCER_URL:-http://localhost:18082}"
CONSUMER_URL="${CONSUMER_URL:-http://localhost:18080}"
PROMETHEUS_URL="${PROMETHEUS_URL:-http://localhost:19090}"
MAX_ATTEMPTS="${MAX_ATTEMPTS:-90}"

wait_url() {
  local url=$1
  for i in $(seq 1 "$MAX_ATTEMPTS"); do
    if curl -sf "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 5
  done
  echo "Timeout waiting for $url"
  return 1
}

echo "Waiting for stack..."
wait_url "$PRODUCER_URL/health"
wait_url "$CONSUMER_URL/health"
wait_url "$PROMETHEUS_URL/-/ready"
echo "Stack is ready"
