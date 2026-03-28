"""Iceberg table maintenance: expire snapshots, rewrite files, remove orphans.

Per ORCH-03: daily 02:00 UTC (after dbt completes).
Per D-07: Spark SQL CALL procedures via beeline (not spark-sql — Derby lock conflict).
Per D-08: One task per operation, loop over tables inside bash.
Per D-09: expire_snapshots retain_last=3, rewrite_data_files 128 MB, remove_orphan_files weekly Sunday.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_THRIFT = "streaming_project-spark-thrift-1"
BEELINE_CMD = (
    "docker exec {container} /opt/spark/bin/beeline "
    "-u 'jdbc:hive2://localhost:10000' -n spark -p ''"
).format(container=SPARK_THRIFT)

# All tables for expire_snapshots
ALL_TABLES = [
    "rest.bronze.users_raw",
    "rest.bronze.subscriptions_raw",
    "rest.bronze.payments_raw",
    "rest.bronze.films_raw",
    "rest.bronze.view_events_raw",
    "rest.bronze.rating_events_raw",
    "rest.silver.dim_films",
    "rest.silver.dim_subscriptions",
    "rest.silver.dim_users",
    "rest.silver.fact_payments",
    "rest.silver.fact_ratings",
    "rest.silver.fact_views",
    "rest.gold.fact_ratings_enriched",
    "rest.gold.fact_film_views",
    "rest.gold.mart_film_metrics",
    "rest.gold.mart_regional_popularity",
    "rest.gold.mart_viewing_trends",
]

# Bronze tables only for rewrite_data_files (daily compaction)
BRONZE_TABLES = [t for t in ALL_TABLES if ".bronze." in t]

default_args = {
    "owner": "streamcinema",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="iceberg_maintenance",
    default_args=default_args,
    description="Daily Iceberg maintenance: expire snapshots, rewrite files, remove orphans",
    schedule="0 2 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["iceberg", "maintenance"],
) as dag:

    # Build bash commands with table loops
    _expire_cmds = []
    for table in ALL_TABLES:
        _expire_cmds.append(
            f'echo "Expiring snapshots: {table}" && '
            f'{BEELINE_CMD} -e "CALL rest.system.expire_snapshots(table => \'{table}\', older_than => TIMESTAMP \'${{NOW_TS}}\', retain_last => 3);" 2>/dev/null'
        )
    expire_snapshots_all = BashOperator(
        task_id="expire_snapshots_all",
        bash_command="set -e\nNOW_TS=$(date -u +'%Y-%m-%d %H:%M:%S')\n" + " && \\\n".join(_expire_cmds),
    )

    _rewrite_cmds = []
    for table in BRONZE_TABLES:
        _rewrite_cmds.append(
            f'echo "Rewriting data files: {table}" && '
            f"{BEELINE_CMD} -e \"CALL rest.system.rewrite_data_files(table => '{table}', options => map('target-file-size-bytes', '134217728'));\" 2>/dev/null"
        )
    rewrite_bronze_files = BashOperator(
        task_id="rewrite_bronze_files",
        bash_command="set -e\n" + " && \\\n".join(_rewrite_cmds),
    )

    # Weekly gate: only runs on Sundays (D-09, bash date check)
    # Option A for s3:// scheme bug (apache/iceberg#12765): catch error, log warning, exit 0
    _orphan_cmds = []
    for table in ALL_TABLES:
        _orphan_cmds.append(
            f'echo "Removing orphan files: {table}" && '
            f'({BEELINE_CMD} -e "CALL rest.system.remove_orphan_files(table => \'{table}\');" 2>/dev/null || '
            f'echo "WARNING: remove_orphan_files failed for {table} (known s3:// scheme bug — apache/iceberg#12765). Skipping.")'
        )
    remove_orphan_files = BashOperator(
        task_id="remove_orphan_files",
        bash_command="""
set -e
# Only run on Sundays (0=Sunday in date +%w) per D-09
DOW=$(date +%w)
if [ "$DOW" != "0" ]; then
    echo "Skipping remove_orphan_files (not Sunday, DOW=$DOW)"
    exit 0
fi
echo "Running weekly orphan file cleanup..."
""" + "\n".join(_orphan_cmds),
    )

    expire_snapshots_all >> rewrite_bronze_files >> remove_orphan_files
