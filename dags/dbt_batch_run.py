"""Daily dbt batch run: Silver -> Gold -> test.

Reuses the Phase 5 execution pattern: docker exec into spark-thrift container
where dbt + dbt-spark are installed with /opt/dbt bind-mount.

Per ORCH-01: daily 00:00 UTC, retries=2, retry_delay=5min.
Per D-02: Each layer is a separate Airflow task with its own status/logs/retry.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_THRIFT = "streaming_project-spark-thrift-1"
DBT_FLAGS = "--project-dir /opt/dbt --profiles-dir /opt/dbt"

default_args = {
    "owner": "streamcinema",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dbt_batch_run",
    default_args=default_args,
    description="Daily dbt Silver -> Gold -> test run",
    schedule="0 0 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["dbt", "batch"],
) as dag:
    dbt_run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=f"docker exec {SPARK_THRIFT} dbt run {DBT_FLAGS} --select silver.*",
    )
    dbt_run_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=f"docker exec {SPARK_THRIFT} dbt run {DBT_FLAGS} --select gold.*",
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"docker exec {SPARK_THRIFT} dbt test {DBT_FLAGS}",
    )
    dbt_run_silver >> dbt_run_gold >> dbt_test
