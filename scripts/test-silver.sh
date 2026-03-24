#!/usr/bin/env bash
set -euo pipefail

# Idempotency smoke test for Silver dimension models.
# Runs dbt run twice and compares dim table row counts.
# If row counts increase on 2nd run (without new source data), SCD2 merge is broken.

COMPOSE="docker compose"
DBT_CMD="dbt run --profiles-dir /opt/dbt --project-dir /opt/dbt --select silver"
BEELINE_CMD="beeline -u jdbc:hive2://localhost:10000 --outputformat=csv2 --silent=true"

echo "=== Silver Idempotency Test ==="

echo "[1/4] Running dbt (first pass)..."
$COMPOSE exec -T spark-thrift $DBT_CMD

echo "[2/4] Capturing row counts after 1st run..."
count_dim_users_1=$($COMPOSE exec -T spark-thrift $BEELINE_CMD -e "SELECT COUNT(*) FROM rest.silver.dim_users" | tail -1)
count_dim_films_1=$($COMPOSE exec -T spark-thrift $BEELINE_CMD -e "SELECT COUNT(*) FROM rest.silver.dim_films" | tail -1)
count_dim_subs_1=$($COMPOSE exec -T spark-thrift $BEELINE_CMD -e "SELECT COUNT(*) FROM rest.silver.dim_subscriptions" | tail -1)

echo "  dim_users:         $count_dim_users_1"
echo "  dim_films:         $count_dim_films_1"
echo "  dim_subscriptions: $count_dim_subs_1"

echo "[3/4] Running dbt (second pass — no new source data)..."
$COMPOSE exec -T spark-thrift $DBT_CMD

echo "[4/4] Capturing row counts after 2nd run..."
count_dim_users_2=$($COMPOSE exec -T spark-thrift $BEELINE_CMD -e "SELECT COUNT(*) FROM rest.silver.dim_users" | tail -1)
count_dim_films_2=$($COMPOSE exec -T spark-thrift $BEELINE_CMD -e "SELECT COUNT(*) FROM rest.silver.dim_films" | tail -1)
count_dim_subs_2=$($COMPOSE exec -T spark-thrift $BEELINE_CMD -e "SELECT COUNT(*) FROM rest.silver.dim_subscriptions" | tail -1)

echo "  dim_users:         $count_dim_users_2"
echo "  dim_films:         $count_dim_films_2"
echo "  dim_subscriptions: $count_dim_subs_2"

PASS=true
for table in users films subs; do
    eval before=\$count_dim_${table}_1
    eval after=\$count_dim_${table}_2
    if [ "$before" != "$after" ]; then
        echo "FAIL: dim_${table} row count changed ($before -> $after)"
        PASS=false
    fi
done

if $PASS; then
    echo "PASS: All dimension row counts unchanged after 2nd run."
    exit 0
else
    echo "FAIL: Dimension row counts changed — idempotency broken."
    exit 1
fi
