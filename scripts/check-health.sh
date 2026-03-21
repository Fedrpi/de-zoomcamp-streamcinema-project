#!/usr/bin/env bash
set -euo pipefail

PASS=0
FAIL=0
TOTAL=0

check() {
  local name="$1"
  local cmd="$2"
  TOTAL=$((TOTAL + 1))
  if eval "$cmd" > /dev/null 2>&1; then
    echo "  PASS: $name"
    PASS=$((PASS + 1))
  else
    echo "  FAIL: $name"
    FAIL=$((FAIL + 1))
  fi
}

echo "=== StreamCinema Health Check ==="
echo ""

# Check all services are healthy via docker compose ps
check "All services running" \
  "docker compose ps --format json 2>/dev/null | python3 -c \"
import sys, json
lines = [l.strip() for l in sys.stdin if l.strip()]
svcs = [json.loads(l) for l in lines]
bad = [s.get('Name','?') for s in svcs if s.get('Health','') not in ('healthy','')]
exit(len(bad))
\""

# MinIO console reachable
check "MinIO console (localhost:9001)" \
  "curl -sf http://localhost:9001/minio/login"

# Iceberg REST catalog responds
check "Iceberg REST catalog (localhost:8181)" \
  "curl -sf http://localhost:8181/v1/config"

# Airflow web UI reachable
check "Airflow web UI (localhost:8080)" \
  "curl -sf http://localhost:8080/health"

# Kafka broker reachable (via docker exec)
check "Kafka broker" \
  "docker compose exec -T kafka kafka-topics.sh --list --bootstrap-server localhost:9092"

# Debezium Connect API reachable
check "Debezium Connect (localhost:8083)" \
  "curl -sf http://localhost:8083/connectors"

echo ""
echo "=== Results: $PASS/$TOTAL passed, $FAIL failed ==="

if [ "$FAIL" -gt 0 ]; then
  exit 1
fi
