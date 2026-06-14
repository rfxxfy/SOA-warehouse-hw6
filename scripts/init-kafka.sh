#!/bin/bash
set -euo pipefail

KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:29092}"
SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://schema-registry:8081}"

echo "Waiting for Schema Registry..."
for i in $(seq 1 60); do
  if curl -sf "${SCHEMA_REGISTRY_URL}/" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

echo "Creating Kafka topics..."
kafka-topics --bootstrap-server "${KAFKA_BOOTSTRAP}" \
  --create --if-not-exists --topic warehouse-events --partitions 3 --replication-factor 1

kafka-topics --bootstrap-server "${KAFKA_BOOTSTRAP}" \
  --create --if-not-exists --topic warehouse-events-dlq --partitions 1 --replication-factor 1

register_schema() {
  local schema_file="$1"
  python3 - <<PY
import json
import urllib.request

with open("${schema_file}") as f:
    schema = json.load(f)

payload = json.dumps({"schema": json.dumps(schema)}).encode("utf-8")
req = urllib.request.Request(
    "${SCHEMA_REGISTRY_URL}/subjects/warehouse-events-value/versions",
    data=payload,
    headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
    method="POST",
)
with urllib.request.urlopen(req) as resp:
    print(resp.read().decode())
PY
}

echo "Registering Avro schema V1..."
register_schema /schemas/warehouse_event_v1.avsc

echo "Setting BACKWARD compatibility..."
curl -sf -X PUT \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "BACKWARD"}' \
  "${SCHEMA_REGISTRY_URL}/config/warehouse-events-value"

echo "Registering Avro schema V2..."
register_schema /schemas/warehouse_event_v2.avsc

echo "Kafka and Schema Registry initialization completed"
