#!/usr/bin/env bash
# Bronze layer smoke test -- runs PySpark queries against all 6 Bronze Iceberg tables
set -euo pipefail

COMPOSE="docker compose"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "Running Bronze smoke test via Spark..."
$COMPOSE run --rm --no-deps -T \
  -v "$SCRIPT_DIR/test-bronze.py:/opt/spark/work-dir/test-bronze.py:ro" \
  spark-streaming \
  /opt/entrypoint.sh driver \
  local:///opt/spark/work-dir/test-bronze.py
