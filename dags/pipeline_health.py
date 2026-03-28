"""Pipeline health monitoring: Debezium + Bronze freshness + Spark Streaming.

Per ORCH-02: every 30 minutes, checks Kafka consumer lag (via spark-streaming
container health), Bronze table freshness (_ingested_at within last hour),
and Debezium connector status (REST API).

Per D-05: BashOperator + curl/docker exec pattern.
Per D-06: On failure, task marked failed (visible in Airflow UI).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_THRIFT = "streaming_project-spark-thrift-1"
BEELINE = "/opt/spark/bin/beeline -u 'jdbc:hive2://localhost:10000' -n spark -p ''"

default_args = {
    "owner": "streamcinema",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="pipeline_health",
    default_args=default_args,
    description="Pipeline health: Debezium, Bronze freshness, Spark Streaming",
    schedule="*/30 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["health", "monitoring"],
) as dag:

    check_debezium = BashOperator(
        task_id="check_debezium",
        bash_command="""
set -e
echo "Checking Debezium connector status..."
for CONNECTOR in postgres-connector mongo-connector; do
    STATUS=$(curl -sf "http://debezium:8083/connectors/$CONNECTOR/status" \
      | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['connector']['state'])")
    echo "  $CONNECTOR: $STATUS"
    if [ "$STATUS" != "RUNNING" ]; then
        echo "FAIL: $CONNECTOR is $STATUS (expected RUNNING)"
        exit 1
    fi
done
echo "All Debezium connectors healthy."
""",
    )

    check_bronze_freshness = BashOperator(
        task_id="check_bronze_freshness",
        bash_command=f"""
set -e
echo "Checking Bronze table freshness..."
# Check a representative Bronze table (_ingested_at within last hour)
# Per ORCH-02: task fails if no new data in last hour
RESULT=$(docker exec {SPARK_THRIFT} {BEELINE} \
  -e "SELECT CASE WHEN MAX(_ingested_at) > (NOW() - INTERVAL 1 HOUR) THEN 'fresh' ELSE 'stale' END AS status FROM rest.bronze.users_raw;" \
  2>/dev/null | grep -oE 'fresh|stale' | head -1)
echo "  Bronze freshness: $RESULT"
if [ "$RESULT" != "fresh" ]; then
    echo "FAIL: Bronze tables stale (no new data in last hour)"
    exit 1
fi
echo "Bronze tables are fresh."
""",
    )

    check_spark_streaming = BashOperator(
        task_id="check_spark_streaming",
        bash_command="""
set -e
echo "Checking spark-streaming container health..."
# Spark Structured Streaming uses checkpoint-based offsets, not Kafka consumer groups.
# Container health is the best proxy for consumer lag (per 06-RESEARCH.md).
STATUS=$(docker inspect --format '{% raw %}{{.State.Health.Status}}{% endraw %}' streaming_project-spark-streaming-1 2>/dev/null || echo "not_found")
echo "  spark-streaming: $STATUS"
if [ "$STATUS" != "healthy" ]; then
    echo "FAIL: spark-streaming is $STATUS (expected healthy)"
    exit 1
fi
echo "Spark Streaming container is healthy."
""",
    )

    # All three checks run in parallel (no dependencies between them)
    [check_debezium, check_bronze_freshness, check_spark_streaming]
