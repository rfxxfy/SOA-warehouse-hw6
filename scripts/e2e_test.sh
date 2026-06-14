#!/bin/bash
set -euo pipefail

PRODUCER_URL="${PRODUCER_URL:-http://localhost:18082}"
CONSUMER_URL="${CONSUMER_URL:-http://localhost:18080}"
CASSANDRA_CONTAINER="${CASSANDRA_CONTAINER:-cassandra-1}"

pass=0
fail=0

log() { echo "[TEST] $*"; }
ok() { log "PASS: $*"; pass=$((pass + 1)); }
bad() { log "FAIL: $*"; fail=$((fail + 1)); }

wait_http() {
  local url=$1
  for i in $(seq 1 60); do
    if curl -sf "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  return 1
}

send_event() {
  curl -sf -X POST "$PRODUCER_URL/events" \
    -H "Content-Type: application/json" \
    -d "$1" >/dev/null
}

cql() {
  docker exec "$CASSANDRA_CONTAINER" cqlsh -e "$1"
}

get_zone_qty() {
  local product=$1
  local zone=$2
  local field=$3
  cql "CONSISTENCY ONE; SELECT $field FROM warehouse.inventory_by_product_zone WHERE product_id = '$product' AND zone_id = '$zone';" \
    | tail -n 3 | head -n 1 | tr -d ' '
}

wait_for_qty() {
  local product=$1
  local zone=$2
  local field=$3
  local expected=$4
  for i in $(seq 1 30); do
    local value
    value=$(get_zone_qty "$product" "$zone" "$field")
    if [ "$value" = "$expected" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

log "Waiting for services..."
wait_http "$CONSUMER_URL/health"
wait_http "$PRODUCER_URL/health"

log "Resetting warehouse tables..."
cql "TRUNCATE warehouse.inventory_by_product_zone; TRUNCATE warehouse.inventory_by_product; TRUNCATE warehouse.inventory_by_zone; TRUNCATE warehouse.processed_events; TRUNCATE warehouse.entity_versions; TRUNCATE warehouse.orders; TRUNCATE warehouse.order_items; TRUNCATE warehouse.event_history;"

# Scenario 1: basic warehouse cycle
log "Scenario 1: basic cycle"
send_event '{"event_type":"PRODUCT_RECEIVED","event_id":"e2e-s1-recv","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
wait_for_qty SKU-001 ZONE-A available_quantity 100 && ok "SKU-001 received 100" || bad "SKU-001 received"

send_event '{"event_type":"PRODUCT_RESERVED","event_id":"e2e-s1-res","product_id":"SKU-001","zone_id":"ZONE-A","quantity":30}'
wait_for_qty SKU-001 ZONE-A available_quantity 70 && ok "SKU-001 reserved available=70" || bad "SKU-001 reserved available"
wait_for_qty SKU-001 ZONE-A reserved_quantity 30 && ok "SKU-001 reserved=30" || bad "SKU-001 reserved"

send_event '{"event_type":"PRODUCT_MOVED","event_id":"e2e-s1-move","product_id":"SKU-001","from_zone_id":"ZONE-A","to_zone_id":"ZONE-B","quantity":20}'
wait_for_qty SKU-001 ZONE-A available_quantity 50 && ok "ZONE-A available=50 after move" || bad "ZONE-A after move"
wait_for_qty SKU-001 ZONE-B available_quantity 20 && ok "ZONE-B available=20 after move" || bad "ZONE-B after move"

send_event '{"event_type":"PRODUCT_SHIPPED","event_id":"e2e-s1-ship","product_id":"SKU-001","zone_id":"ZONE-A","quantity":10}'
wait_for_qty SKU-001 ZONE-A available_quantity 40 && ok "ZONE-A available=40 after ship" || bad "ZONE-A after ship"

send_event '{"event_type":"ORDER_CREATED","event_id":"e2e-s1-order","order_id":"ORD-001","order_items":[{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":15}]}'
wait_for_qty SKU-001 ZONE-A reserved_quantity 45 && ok "reserved increased to 45 after order" || bad "order created reserve"

send_event '{"event_type":"ORDER_COMPLETED","event_id":"e2e-s1-complete","order_id":"ORD-001","order_items":[{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":15}]}'
wait_for_qty SKU-001 ZONE-A reserved_quantity 30 && ok "reserved decreased to 30 after complete" || bad "order completed"

# Scenario 2: idempotency
log "Scenario 2: idempotency"
send_event '{"event_type":"PRODUCT_RECEIVED","event_id":"e2e-s2-dup","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
wait_for_qty SKU-002 ZONE-A available_quantity 50 && ok "SKU-002 initial 50" || bad "SKU-002 initial"
send_event '{"event_type":"PRODUCT_RECEIVED","event_id":"e2e-s2-dup","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
wait_for_qty SKU-002 ZONE-A available_quantity 50 && ok "SKU-002 duplicate ignored" || bad "SKU-002 duplicate"

# Scenario 3: table consistency
log "Scenario 3: table consistency"
send_event '{"event_type":"PRODUCT_RECEIVED","event_id":"e2e-s3-recv","product_id":"SKU-003","zone_id":"ZONE-A","quantity":100}'
wait_for_qty SKU-003 ZONE-A available_quantity 100
product_total=$(cql "CONSISTENCY ONE; SELECT available_quantity FROM warehouse.inventory_by_product WHERE product_id = 'SKU-003' AND zone_id = 'ZONE-A';" | tail -n 3 | head -n 1 | tr -d ' ')
zone_total=$(cql "CONSISTENCY ONE; SELECT available_quantity FROM warehouse.inventory_by_zone WHERE zone_id = 'ZONE-A' AND product_id = 'SKU-003';" | tail -n 3 | head -n 1 | tr -d ' ')
if [ "$product_total" = "100" ] && [ "$zone_total" = "100" ]; then
  ok "all three inventory tables consistent for SKU-003"
else
  bad "inventory tables inconsistent product=$product_total zone=$zone_total"
fi

# Scenario 4: out-of-order events
log "Scenario 4: out-of-order"
send_event '{"event_type":"PRODUCT_RECEIVED","event_id":"e2e-s4-1","product_id":"SKU-004","zone_id":"ZONE-A","quantity":100,"timestamp_ms":1700000000000}'
sleep 1
send_event '{"event_type":"PRODUCT_SHIPPED","event_id":"e2e-s4-2","product_id":"SKU-004","zone_id":"ZONE-A","quantity":20,"timestamp_ms":1700000300000}'
sleep 1
wait_for_qty SKU-004 ZONE-A available_quantity 80 && ok "SKU-004 available=80" || bad "SKU-004 after ship"
send_event '{"event_type":"PRODUCT_RECEIVED","event_id":"e2e-s4-3","product_id":"SKU-004","zone_id":"ZONE-A","quantity":50,"timestamp_ms":1700000120000}'
sleep 2
wait_for_qty SKU-004 ZONE-A available_quantity 80 && ok "stale event ignored, available still 80" || bad "stale event applied"

# Scenario 5: DLQ
log "Scenario 5: DLQ"
send_event '{"event_type":"PRODUCT_SHIPPED","event_id":"e2e-s5-invalid","product_id":"SKU-005","zone_id":"ZONE-A","quantity":-5}'
sleep 3
dlq_count=$(docker-compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic warehouse-events-dlq \
  --from-beginning \
  --timeout-ms 5000 2>/dev/null | grep -c "e2e-s5-invalid" || true)
if [ "$dlq_count" -ge 1 ]; then
  ok "invalid event sent to DLQ"
else
  bad "DLQ message not found"
fi
send_event '{"event_type":"PRODUCT_RECEIVED","event_id":"e2e-s5-valid","product_id":"SKU-005","zone_id":"ZONE-A","quantity":10}'
wait_for_qty SKU-005 ZONE-A available_quantity 10 && ok "valid event after invalid processed" || bad "valid after invalid"

# Scenario 8: schema evolution
log "Scenario 8: schema evolution"
send_event '{"event_type":"PRODUCT_RECEIVED","event_id":"e2e-s8-v1","product_id":"SKU-008-V1","zone_id":"ZONE-A","quantity":11}'
send_event '{"event_type":"PRODUCT_RECEIVED","event_id":"e2e-s8-v2","product_id":"SKU-008-V2","zone_id":"ZONE-A","quantity":12,"supplier_id":"SUP-001"}'
sleep 3
v1_supplier=$(cql "CONSISTENCY ONE; SELECT supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-008-V1' AND zone_id = 'ZONE-A';" | tail -n 3 | head -n 1 | tr -d ' ')
v2_supplier=$(cql "CONSISTENCY ONE; SELECT supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-008-V2' AND zone_id = 'ZONE-A';" | tail -n 3 | head -n 1 | tr -d ' ')
if [ "$v1_supplier" = "null" ] && [ "$v2_supplier" = "SUP-001" ]; then
  ok "schema evolution supplier_id handled"
else
  bad "schema evolution failed v1=$v1_supplier v2=$v2_supplier"
fi

# Metrics / health
log "Scenario 7: metrics and health"
health_code=$(curl -s -o /dev/null -w "%{http_code}" "$CONSUMER_URL/health")
metrics_body=$(curl -sf "$CONSUMER_URL/metrics")
if [ "$health_code" = "200" ] && echo "$metrics_body" | grep -q "events_processed_total"; then
  ok "health and metrics endpoints"
else
  bad "health/metrics endpoints"
fi

log "Results: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  exit 1
fi
