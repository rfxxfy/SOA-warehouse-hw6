#!/bin/bash
set -euo pipefail

HOST="${CASSANDRA_HOST:-cassandra-1}"
MAX_ATTEMPTS=60

echo "Waiting for Cassandra at ${HOST}..."
for i in $(seq 1 $MAX_ATTEMPTS); do
  if cqlsh "${HOST}" -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; then
    echo "Cassandra is ready"
    break
  fi
  if [ "$i" -eq "$MAX_ATTEMPTS" ]; then
    echo "Cassandra did not become ready in time"
    exit 1
  fi
  sleep 5
done

echo "Applying migrations..."
for migration in /migrations/*.cql; do
  echo "Running ${migration}"
  cqlsh "${HOST}" -f "${migration}"
done

echo "Cassandra migrations completed"
