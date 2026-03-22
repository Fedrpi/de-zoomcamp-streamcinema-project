#!/usr/bin/env bash
set -euo pipefail

DEBEZIUM_URL="${DEBEZIUM_URL:-http://localhost:8083}"
POSTGRES_HOST="${POSTGRES_HOST:-localhost}"
POSTGRES_PORT="${POSTGRES_PORT:-5432}"
POSTGRES_USER="${POSTGRES_USER:-postgres}"
POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-changeme}"
POSTGRES_DB="${POSTGRES_DB:-streamcinema}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
CONNECTOR_DIR="$(dirname "$SCRIPT_DIR")/connectors"

register_connector() {
  local name="$1"
  local config_file="$2"

  echo "Registering connector: $name"
  HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" \
    -X POST \
    -H "Content-Type: application/json" \
    -H "Accept: application/json" \
    --data @"$config_file" \
    "$DEBEZIUM_URL/connectors")

  if [ "$HTTP_CODE" = "409" ]; then
    echo "ERROR: Connector '$name' already exists (HTTP 409)."
    echo "       Run 'make reset' to start fresh, or delete manually."
    exit 1
  fi

  if [ "$HTTP_CODE" != "201" ]; then
    echo "ERROR: Failed to register '$name' (HTTP $HTTP_CODE)"
    exit 1
  fi

  echo "Registered $name (HTTP 201)"
}

poll_status() {
  local name="$1"
  local attempts=0
  local max_attempts=20

  while [ $attempts -lt $max_attempts ]; do
    STATUS=$(curl -s "$DEBEZIUM_URL/connectors/$name/status" 2>/dev/null || echo "{}")
    STATE=$(echo "$STATUS" | python3 -c "
import sys, json
data = json.load(sys.stdin)
print(data.get('connector', {}).get('state', 'UNKNOWN'))
" 2>/dev/null || echo "UNKNOWN")

    if [ "$STATE" = "RUNNING" ]; then
      echo "Connector $name: RUNNING"
      return 0
    elif [ "$STATE" = "FAILED" ]; then
      echo "Connector $name status: FAILED. Run 'make logs SERVICE=debezium' to investigate."
      return 1
    fi

    attempts=$((attempts + 1))
    sleep 3
  done

  echo "Connector $name status: TIMEOUT (never reached RUNNING after 60s)"
  return 1
}

ensure_pg_publication() {
  echo "Ensuring Postgres publication exists..."
  PGPASSWORD="$POSTGRES_PASSWORD" psql \
    -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" \
    -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
    -c "DO \$\$ BEGIN
          IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'debezium_publication') THEN
            CREATE PUBLICATION debezium_publication FOR TABLE users, subscriptions, payments;
          END IF;
        END \$\$;"

  # Verify
  COUNT=$(PGPASSWORD="$POSTGRES_PASSWORD" psql \
    -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" \
    -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
    -tAc "SELECT count(*) FROM pg_publication WHERE pubname = 'debezium_publication';" 2>/dev/null || echo "0")

  if [ "$COUNT" != "1" ]; then
    echo "ERROR: Failed to create debezium_publication in Postgres"
    exit 1
  fi
  echo "Publication debezium_publication: OK"
}

FILTER="${1:-}"

# Ensure Postgres publication exists before registering Debezium connector
# (skipped when re-registering mongo-connector only)
if [ -z "$FILTER" ] || [ "$FILTER" = "postgres-connector" ]; then
  ensure_pg_publication
fi

# Register connectors (all, or the one specified by $FILTER)
FAILED=0
if [ -z "$FILTER" ] || [ "$FILTER" = "postgres-connector" ]; then
  register_connector "postgres-connector" "$CONNECTOR_DIR/postgres-connector.json"
fi
if [ -z "$FILTER" ] || [ "$FILTER" = "mongo-connector" ]; then
  register_connector "mongo-connector" "$CONNECTOR_DIR/mongo-connector.json"
fi

echo ""
echo "Polling connector status..."

if [ -z "$FILTER" ] || [ "$FILTER" = "postgres-connector" ]; then
  poll_status "postgres-connector" || FAILED=1
fi
if [ -z "$FILTER" ] || [ "$FILTER" = "mongo-connector" ]; then
  poll_status "mongo-connector" || FAILED=1
fi

if [ "$FAILED" = "0" ]; then
  echo ""
  echo "All connectors RUNNING."
fi

exit $FAILED
