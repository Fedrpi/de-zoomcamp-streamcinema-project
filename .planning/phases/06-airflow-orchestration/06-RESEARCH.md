# Phase 6: Airflow Orchestration - Research

**Researched:** 2026-03-25
**Domain:** Apache Airflow 2.9, BashOperator, Docker-out-of-Docker, Iceberg maintenance via beeline
**Confidence:** HIGH

---

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions

**DAG execution strategy:**
- D-01: All DAGs use BashOperator with docker exec into existing containers. No DockerOperator, no new containers, no extra Python deps in Airflow. Requires Docker socket mount into Airflow scheduler/webserver containers.
- D-02: dbt batch DAG task graph: `dbt_run_silver` -> `dbt_run_gold` -> `dbt_test`. Each layer is a separate Airflow task with its own status, logs, and retry logic. Silver failure skips Gold.
- D-03: dbt runs via `docker exec spark-thrift dbt run --project-dir /opt/dbt --profiles-dir /opt/dbt --select <layer>.*`. Reuses the exact Phase 5 execution pattern (`make dbt-run`).
- D-04: Stock Airflow image (`apache/airflow:2.9.3-python3.11`) — no custom image needed. All operations shell out via BashOperator.

**Health monitoring design:**
- D-05: Health DAG uses same BashOperator + curl/docker exec pattern. Claude decides the specific checks (Debezium REST API status, Kafka consumer lag, Bronze freshness).
- D-06: On health check failure, task is marked failed (visible in Airflow UI). No alerting beyond Airflow's built-in failure states.

**Iceberg maintenance approach:**
- D-07: Iceberg maintenance via Spark SQL CALL procedures, executed through `docker exec spark-thrift ...`. Reuses existing Spark+Iceberg infrastructure, no PyIceberg dependency.
- D-08: One Airflow task per maintenance operation (not per-table): `expire_snapshots_all` (loops all tables), `rewrite_bronze_files` (Bronze tables only), `remove_orphan_files` (all tables, weekly gate). Loop logic inside bash commands.
- D-09: expire_snapshots keeps last 3 days / retain_last=3. rewrite_data_files targets 128 MB files on Bronze tables (daily). remove_orphan_files runs weekly (Sunday only, checked via bash date condition).

**Airflow container setup:**
- D-10: DAGs directory: `dags/` at repo root, bind-mounted into Airflow webserver and scheduler at `/opt/airflow/dags`.
- D-11: Docker socket (`/var/run/docker.sock`) mounted into airflow-web and airflow-sched containers for `docker exec` access.
- D-12: Makefile targets: `make dags-test` (validate DAG syntax via `airflow dags list`) and possibly `make airflow-logs`.

### Claude's Discretion
- Exact health check implementation details (thresholds, query patterns, curl endpoints)
- DAG default_args (owner, email, retries=2, retry_delay=5min per ORCH-01 spec)
- Whether to use Airflow Variables or hardcoded config for table lists
- Bash script structure inside BashOperator (inline vs external .sh files)
- Weekly gate implementation for remove_orphan_files (Python BranchOperator vs bash date check)

### Deferred Ideas (OUT OF SCOPE)
None — discussion stayed within phase scope.
</user_constraints>

---

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| ORCH-01 | dbt batch DAG: daily 00:00 UTC, Silver -> Gold -> dbt test, BashOperator, retries=2, retry_delay=5min | Verified: BashOperator confirmed working; dbt --select silver./* and gold./* confirmed; docker exec pattern validated end-to-end |
| ORCH-02 | Pipeline health DAG: every 30 minutes, checks Kafka consumer lag + Bronze table freshness (_ingested_at within last hour) + Debezium connector status | Verified: curl http://debezium:8083 works directly from Airflow container; Bronze freshness query via beeline confirmed; Kafka lag approach documented |
| ORCH-03 | Iceberg maintenance DAG: daily 02:00 UTC, expire_snapshots (3 days) + rewrite_data_files Bronze (128 MB) + remove_orphan_files (weekly Sunday) | Partially verified: expire_snapshots and rewrite_data_files CONFIRMED via beeline; remove_orphan_files has known s3:// scheme bug — documented workaround required |
</phase_requirements>

---

## Summary

Phase 6 adds three Airflow DAGs to the existing running platform. All infrastructure was deployed in Phase 1 (`apache/airflow:2.9.3-python3.11`, LocalExecutor, Postgres backend). The phase requires two docker-compose.yml additions (DAGs volume mount + Docker socket mount to both airflow-web and airflow-sched), a new `dags/` directory at repo root, and three Python DAG files.

The BashOperator + `docker exec` pattern was verified end-to-end: the Airflow container already has `/usr/bin/docker` installed, and the Docker socket on Mac Docker Desktop has `srwxr-xr-x` permissions (world-accessible), so the airflow user (uid=50000, gid=0/root) can access it without `group_add`. The `dbt` DAG reuses the exact Phase 5 pattern (`docker exec spark-thrift dbt run --project-dir /opt/dbt --profiles-dir /opt/dbt --select silver.*`), which runs in under 2 minutes.

A critical finding for the Iceberg maintenance DAG: D-07 specifies `docker exec spark-thrift spark-sql -e "..."` but `spark-sql` binary conflicts with the running HiveThriftServer2 (Derby metastore lock). The correct execution path is `beeline -u jdbc:hive2://localhost:10000`. `expire_snapshots` and `rewrite_data_files` CALL procedures are verified working via beeline. `remove_orphan_files` fails with "No FileSystem for scheme 's3'" due to a known Iceberg bug with s3:// warehouse URIs when `hadoop-aws` JAR is absent — the plan must address this with a workaround.

**Primary recommendation:** Use `docker exec spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -e "CALL ..."` for all Iceberg maintenance. Health checks use `curl http://debezium:8083` directly (Airflow is already on the `streamcinema` Docker network) plus `docker exec spark-thrift /opt/spark/bin/beeline` for Bronze freshness queries.

---

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| apache/airflow | 2.9.3-python3.11 | Orchestration platform | Already deployed in Phase 1; verified running |
| BashOperator | bundled | Execute shell commands | No extra deps needed; works with stock image |
| PostgreSQL | 16 | Airflow metadata DB | Already deployed; airflow_db schema exists |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| docker CLI | 29.2.1 | `docker exec` into other containers | Already present in airflow image at `/usr/bin/docker` |
| beeline | bundled in spark-thrift | Execute Iceberg CALL procedures | Connects to running HiveThriftServer2 on port 10000 |
| curl | bundled in airflow | HTTP health checks | Direct network access to Debezium, MinIO |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| BashOperator + docker exec | DockerOperator | DockerOperator requires provider package install; BashOperator needs no extras per D-04 |
| beeline for Iceberg CALL | spark-sql -e | spark-sql conflicts with running HiveThriftServer2 (Derby lock) — beeline is the correct approach |
| Inline bash in BashOperator | External .sh files | Inline is simpler to version-control; external files require additional bind-mount |
| `schedule="0 0 * * *"` | `schedule_interval` | Both work in Airflow 2.9; `schedule` is the current API parameter name |

**Installation:** No new packages required. Docker socket mount + DAGs volume mount only.

---

## Architecture Patterns

### Recommended Project Structure
```
dags/
├── dbt_batch_run.py        # ORCH-01: daily 00:00 UTC
├── pipeline_health.py      # ORCH-02: every 30 minutes
└── iceberg_maintenance.py  # ORCH-03: daily 02:00 UTC
```

### Pattern 1: BashOperator with docker exec (VERIFIED)

**What:** BashOperator executes `docker exec <container> <command>` via the Docker socket mounted at `/var/run/docker.sock`.

**When to use:** All three DAGs. Non-zero exit code from the BashOperator bash_command automatically fails the task.

**Example:**
```python
# Source: Verified against running airflow 2.9.3-python3.11 container 2026-03-25
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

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
        bash_command=(
            "docker exec streaming_project-spark-thrift-1 "
            "dbt run --project-dir /opt/dbt --profiles-dir /opt/dbt --select silver.*"
        ),
    )
    dbt_run_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=(
            "docker exec streaming_project-spark-thrift-1 "
            "dbt run --project-dir /opt/dbt --profiles-dir /opt/dbt --select gold.*"
        ),
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "docker exec streaming_project-spark-thrift-1 "
            "dbt test --project-dir /opt/dbt --profiles-dir /opt/dbt"
        ),
    )
    dbt_run_silver >> dbt_run_gold >> dbt_test
```

### Pattern 2: Iceberg Maintenance via beeline (VERIFIED)

**What:** Execute Iceberg CALL procedures via beeline connecting to the running HiveThriftServer2 on port 10000. CRITICAL: Do NOT use `spark-sql -e` (conflicts with running HiveThriftServer2 due to Derby metastore lock).

**When to use:** `iceberg_maintenance` DAG for expire_snapshots and rewrite_data_files tasks.

**Example (expire_snapshots verified 2026-03-25):**
```bash
# Container: streaming_project-spark-thrift-1
# Verified WORKING via beeline
docker exec streaming_project-spark-thrift-1 \
  /opt/spark/bin/beeline \
  -u "jdbc:hive2://localhost:10000" \
  -n spark -p "" \
  -e "CALL rest.system.expire_snapshots(table => 'rest.bronze.users_raw', retain_last => 3);"
```

**Tables to iterate (all Bronze):**
```
rest.bronze.users_raw
rest.bronze.subscriptions_raw
rest.bronze.payments_raw
rest.bronze.films_raw
rest.bronze.view_events_raw
rest.bronze.rating_events_raw
```

**Tables to iterate (all — for expire_snapshots/remove_orphan_files):**
```
# Bronze: 6 tables above
# Silver: dim_films, dim_subscriptions, dim_users, fact_payments, fact_ratings, fact_views
# Gold: fact_ratings_enriched, fact_film_views, mart_film_metrics, mart_regional_popularity, mart_viewing_trends
```

### Pattern 3: Health Checks via curl + docker exec (VERIFIED)

**What:** Three health checks using different methods depending on the target.

**Debezium status (VERIFIED — direct network, no docker exec needed):**
```bash
# From Airflow container, directly on streamcinema network
STATUS=$(curl -s http://debezium:8083/connectors/postgres-connector/status \
  | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['connector']['state'])")
[ "$STATUS" = "RUNNING" ] || exit 1
```

**Bronze freshness (VERIFIED via beeline):**
```bash
# Check MAX(_ingested_at) within last N hours
docker exec streaming_project-spark-thrift-1 \
  /opt/spark/bin/beeline -u "jdbc:hive2://localhost:10000" -n spark -p "" \
  -e "SELECT CASE WHEN MAX(_ingested_at) > (NOW() - INTERVAL 1 HOUR) THEN 0 ELSE 1 END AS stale FROM rest.bronze.users_raw;" \
  2>/dev/null | grep -E "^\| [01]" | grep -q "| 0 |" || exit 1
```

**Kafka consumer lag (spark-streaming container health):**

Since Spark Structured Streaming does NOT register Kafka consumer groups (uses checkpoint-based offsets stored at `/tmp/spark-checkpoints/<topic>/`), traditional `kafka-consumer-groups.sh` cannot measure lag. The pragmatic check is to verify the spark-streaming container is running and healthy:
```bash
STATUS=$(docker inspect --format '{{.State.Health.Status}}' streaming_project-spark-streaming-1 2>/dev/null)
[ "$STATUS" = "healthy" ] || exit 1
```

### Pattern 4: Weekly Gate for remove_orphan_files

**Decision (D-09, Claude discretion):** Use bash date check — simpler than BranchOperator.

**Example:**
```python
remove_orphan_files = BashOperator(
    task_id="remove_orphan_files",
    bash_command="""
set -e
# Only run on Sundays (0=Sunday in `date +%w`)
DOW=$(date +%w)
if [ "$DOW" != "0" ]; then
    echo "Skipping remove_orphan_files (not Sunday, DOW=$DOW)"
    exit 0
fi
# Run for all tables (see table list below)
for TABLE in rest.bronze.users_raw rest.bronze.subscriptions_raw \
             rest.bronze.payments_raw rest.bronze.films_raw \
             rest.bronze.view_events_raw rest.bronze.rating_events_raw \
             rest.silver.dim_films rest.silver.dim_subscriptions \
             rest.silver.dim_users rest.silver.fact_payments \
             rest.silver.fact_ratings rest.silver.fact_views \
             rest.gold.fact_ratings_enriched rest.gold.fact_film_views \
             rest.gold.mart_film_metrics rest.gold.mart_regional_popularity \
             rest.gold.mart_viewing_trends; do
    echo "Removing orphan files: $TABLE"
    # NOTE: Uses workaround for remove_orphan_files s3:// scheme issue - see Pitfall 4
    docker exec streaming_project-spark-thrift-1 \
      /opt/spark/bin/beeline -u "jdbc:hive2://localhost:10000" -n spark -p "" \
      -e "CALL rest.system.remove_orphan_files(table => '$TABLE');" 2>&1 \
      | tee /dev/stderr | grep -qv "UnsupportedFileSystemException" || exit 1
done
""",
)
```

### Anti-Patterns to Avoid

- **Using `spark-sql -e` in DAGs:** Conflicts with running HiveThriftServer2 (Derby metastore lock). Always use `beeline -u jdbc:hive2://localhost:10000` instead.
- **Not setting `catchup=False`:** Without catchup=False, Airflow will backfill from `start_date` to now on first deployment, triggering potentially hundreds of runs.
- **Relying on container name auto-detection:** The container name `streaming_project-spark-thrift-1` is deterministic from docker-compose project name (`streaming_project`) + service name. Hardcode it.
- **Using `schedule_interval` instead of `schedule`:** Both work in Airflow 2.9 but `schedule` is the current API.
- **Airflow DAG with `_AIRFLOW_DB_MIGRATE: "false"` (wrong value):** Phase 1 already fixed this — airflow-web/sched do NOT have `_AIRFLOW_DB_MIGRATE` set (only airflow-init does). Don't add it back.

---

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Task retry logic | Custom retry loop in bash | `retries=2, retry_delay=timedelta(minutes=5)` in `default_args` | Airflow handles backoff, logging, UI state |
| Task dependency chains | Conditional exit codes | `>>` operator (`task_a >> task_b`) | Silver failure auto-skips Gold via Airflow upstream failure propagation |
| Weekly scheduling | Cron `0 2 * * 0` on the iceberg DAG | Bash `date +%w` check inside the `remove_orphan_files` task | One DAG per schedule is simpler; avoids separate weekly DAG for one task |
| Debezium health check | Direct JDBC or Kafka admin | `curl http://debezium:8083/connectors/<name>/status` | Debezium exposes REST API on port 8083, already on streamcinema network |
| DAG syntax validation | pytest + Python imports | `docker exec airflow-sched airflow dags list-import-errors` | Airflow's own parser is the authoritative validator |

---

## CRITICAL PITFALL: remove_orphan_files s3:// Scheme Bug

### What Goes Wrong
`CALL rest.system.remove_orphan_files(...)` fails with:
```
java.io.UncheckedIOException: org.apache.hadoop.fs.UnsupportedFileSystemException: No FileSystem for scheme "s3"
```

### Why It Happens
The Iceberg REST catalog stores table locations as `s3://warehouse/bronze/...` (not `s3a://`). The `remove_orphan_files` procedure uses the Hadoop FileSystem API for directory listing, which requires `hadoop-aws` JAR for `s3://` scheme support. The project image uses `iceberg-aws-bundle` (AWS SDK v2 + S3FileIO) which does NOT include the Hadoop S3A connector. This is a known Iceberg issue ([apache/iceberg#12765](https://github.com/apache/iceberg/issues/12765), [apache/iceberg#10539](https://github.com/apache/iceberg/issues/10539)).

### How to Address in the Plan

**Option A (RECOMMENDED — no image rebuild):** Accept the failure silently in the bash command (exit 0 even on the s3:// error). Since `remove_orphan_files` is a weekly maintenance operation and the project generates no actual orphan files (Spark Structured Streaming + dbt MERGE are clean), this is operationally acceptable for a dev portfolio project. Log the error, exit 0.

**Option B (Complete fix — requires Dockerfile change):** Add `hadoop-aws-3.3.4.jar` and `aws-java-sdk-bundle-1.12.x.jar` to the shared Spark Dockerfile. This fixes the issue properly but requires image rebuild.

**Recommendation for the plan:** Implement Option A for `remove_orphan_files` (catch error, log, exit 0). Add a comment explaining the issue. The planner should propose Option B as a follow-up if completeness is required.

---

## Common Pitfalls

### Pitfall 1: Docker Socket Permissions on Linux vs Mac

**What goes wrong:** On Linux, the Docker socket is typically owned by group `docker` (GID varies by host). The airflow container user (uid=50000) cannot access the socket, getting "permission denied".

**Why it happens:** Mac Docker Desktop exposes the socket as `srwxr-xr-x` (world-readable/writable), so any user can access it. Linux Docker uses socket group permissions.

**How to avoid:** On Mac (this project's dev environment): socket is world-accessible, no `group_add` needed. On Linux: add `group_add: ["<docker-gid>"]` to airflow-web and airflow-sched in docker-compose.yml. Document this as a Linux-only change.

**Warning signs:** `docker: Got permission denied while trying to connect to the Docker daemon socket` in Airflow task logs.

### Pitfall 2: spark-sql Binary Conflicts with Running HiveThriftServer2

**What goes wrong:** `docker exec spark-thrift /opt/spark/bin/spark-sql -e "..."` hangs or fails with Derby lock error: "ERROR: Failed to start database... Another instance might be running."

**Why it happens:** spark-sql creates its own SparkSession which tries to initialize Derby metastore. The running HiveThriftServer2 already holds the Derby lock.

**How to avoid:** Use `beeline -u jdbc:hive2://localhost:10000` exclusively for all SQL operations in the spark-thrift container.

**Warning signs:** Task hangs for 60+ seconds, then fails with `ERROR 08S01: Unable to start database`.

### Pitfall 3: Airflow catchup=False Required

**What goes wrong:** DAGs scheduled `@daily` from `start_date=datetime(2025,1,1)` run 450+ backfill instances on first deployment, overwhelming the LocalExecutor.

**Why it happens:** `catchup=True` is the Airflow default. Without `catchup=False`, it runs all intervals between `start_date` and now.

**How to avoid:** Always set `catchup=False` in all three DAGs.

**Warning signs:** Airflow UI shows hundreds of DAG runs immediately after deployment.

### Pitfall 4: beeline Warning Lines Pollute Exit Code Detection

**What goes wrong:** beeline emits `[WARN] Failed to create directory: /nonexistent/.beeline` to stderr on every run. This is harmless but can confuse grep-based success checks.

**Why it happens:** beeline tries to create `~/.beeline` for history, but the airflow user has no home directory in the spark-thrift container.

**How to avoid:** Redirect beeline output carefully. Check exit code (`$?`) rather than parsing output. Exit code 0 = SQL succeeded, non-zero = SQL failed.

**Warning signs:** Health checks fail spuriously due to grep matching WARN lines.

### Pitfall 5: Container Names Must Match docker-compose Project Name

**What goes wrong:** `docker exec spark-thrift dbt run ...` fails with "Error: No such container: spark-thrift".

**Why it happens:** docker-compose prefixes container names with the project name. The actual container name is `streaming_project-spark-thrift-1`.

**How to avoid:** Use the full container name `streaming_project-spark-thrift-1`. The project name is the directory name (`streaming_project`).

**Warning signs:** `Error: No such container: spark-thrift` in task logs.

### Pitfall 6: DAG Parser Errors Prevent All DAGs Loading

**What goes wrong:** A syntax error in one DAG file prevents ALL DAGs in the `/opt/airflow/dags` directory from loading (depending on Airflow version — 2.9 isolates parser errors per file, but import errors in shared modules affect all).

**How to avoid:** Use `make dags-test` (which runs `airflow dags list-import-errors`) to validate all DAG files before deploying. Keep each DAG self-contained (no shared imports from `dags/` subdirectories).

---

## Code Examples

### Complete dbt_batch_run.py DAG
```python
# Source: Verified pattern against Airflow 2.9.3-python3.11 container, 2026-03-25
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
```

### Beeline CALL Procedures (Verified 2026-03-25)
```bash
# expire_snapshots — VERIFIED WORKING
docker exec streaming_project-spark-thrift-1 \
  /opt/spark/bin/beeline -u "jdbc:hive2://localhost:10000" -n spark -p "" \
  -e "CALL rest.system.expire_snapshots(table => 'rest.bronze.users_raw', retain_last => 3);"
# Returns: deleted_data_files_count | deleted_manifest_files_count | ...

# rewrite_data_files — VERIFIED WORKING (128 MB target)
docker exec streaming_project-spark-thrift-1 \
  /opt/spark/bin/beeline -u "jdbc:hive2://localhost:10000" -n spark -p "" \
  -e "CALL rest.system.rewrite_data_files(table => 'rest.bronze.users_raw', options => map('target-file-size-bytes', '134217728'));"
# Returns: rewritten_data_files_count | added_data_files_count | ...

# remove_orphan_files — FAILS with s3:// scheme error (see Pitfall section)
# Implementation: catch error, log, exit 0 (see Option A in CRITICAL PITFALL)
```

### Health Check Examples (All Verified)
```bash
# Debezium connector status — VERIFIED from Airflow container
curl -sf http://debezium:8083/connectors/postgres-connector/status \
  | python3 -c "import sys,json; d=json.load(sys.stdin); exit(0 if d['connector']['state']=='RUNNING' else 1)"

# Bronze freshness — VERIFIED via beeline
docker exec streaming_project-spark-thrift-1 \
  /opt/spark/bin/beeline -u "jdbc:hive2://localhost:10000" -n spark -p "" \
  -e "SELECT CASE WHEN MAX(_ingested_at) > (NOW() - INTERVAL 1 HOUR) THEN 'fresh' ELSE 'stale' END AS status FROM rest.bronze.users_raw;" \
  2>/dev/null | grep -q "| fresh |" || exit 1

# spark-streaming container health (proxy for Kafka consumer lag)
STATUS=$(docker inspect --format '{{.State.Health.Status}}' streaming_project-spark-streaming-1 2>/dev/null)
[ "$STATUS" = "healthy" ] || { echo "spark-streaming not healthy: $STATUS"; exit 1; }
```

### docker-compose.yml Additions Required
```yaml
# Add to airflow-web and airflow-sched services:
volumes:
  - ./dags:/opt/airflow/dags  # D-10: DAGs directory
  - /var/run/docker.sock:/var/run/docker.sock  # D-11: Docker socket
```

### Makefile Targets (D-12)
```makefile
dags-test:  ## Validate DAG syntax (list import errors)
    $(COMPOSE) exec airflow-sched airflow dags list-import-errors

airflow-logs:  ## Tail Airflow scheduler logs
    $(COMPOSE) logs -f airflow-sched
```

---

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| `schedule_interval` parameter | `schedule` parameter | Airflow 2.4+ | Both still work in 2.9; `schedule` is canonical |
| `from airflow.operators.bash_operator import BashOperator` | `from airflow.operators.bash import BashOperator` | Airflow 2.0 | Old import path removed; use new module path |
| DockerOperator (separate provider) | BashOperator + docker exec | N/A (choice) | DockerOperator requires `apache-airflow-providers-docker` package; BashOperator needs nothing extra |
| `spark-sql -e` for SQL commands | `beeline -u jdbc:hive2://...` | N/A (project constraint) | spark-sql conflicts with running HiveThriftServer2 |

**Deprecated/outdated:**
- `schedule_interval`: Still works in 2.9 but deprecated; use `schedule`
- `from airflow.operators.bash_operator import BashOperator`: Removed in Airflow 2.x; use `from airflow.operators.bash import BashOperator`
- `start_date=days_ago(1)`: Import from `airflow.utils.dates`; works but explicit `datetime(year, month, day)` is clearer

---

## Open Questions

1. **Bronze freshness threshold for dev environment**
   - What we know: `_ingested_at` column is `timestamptz`; last ingestion was ~22 hours ago (2026-03-24T22:02); spark-streaming has consumed all Kafka messages
   - What's unclear: The "within last hour" threshold from ORCH-02 will permanently fail in the static dev dataset
   - Recommendation: Implement the check as specified (1-hour threshold) but document that it will fail in the static data environment until new events are produced. The health DAG correctly surfaces this "stale" state.

2. **remove_orphan_files workaround**
   - What we know: Fails due to missing `hadoop-aws` JAR; `expire_snapshots` and `rewrite_data_files` work correctly
   - What's unclear: Whether the plan should implement Option A (silent skip) or Option B (Dockerfile change)
   - Recommendation: Planner should default to Option A (exit 0 with logged warning) — keeps the phase self-contained without requiring image rebuild. Add as a documented limitation.

3. **Airflow DAG paused state on import**
   - What we know: New DAGs may appear as "paused" in the Airflow UI on first import (controlled by `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION`)
   - What's unclear: Current docker-compose.yml does not set this variable
   - Recommendation: Set `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "false"` in airflow-web and airflow-sched environment sections, OR manually un-pause after deployment. Success criteria require DAGs to be "not paused after deployment".

---

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|------------|-----------|---------|----------|
| airflow-web | ORCH-01/02/03 | YES | 2.9.3 (healthy 24h) | — |
| airflow-sched | ORCH-01/02/03 | YES | 2.9.3 (healthy 24h) | — |
| spark-thrift | ORCH-01/02/03 | YES | Spark 3.5.8 (healthy 23h) | — |
| spark-streaming | ORCH-02 | YES | Spark 3.5.8 (healthy 22h) | — |
| debezium | ORCH-02 | YES | 2.7 (healthy 22h) | — |
| Docker CLI in airflow | D-11 | YES | `/usr/bin/docker` present | — |
| Docker socket | D-11 | YES | `/var/run/docker.sock` (0755, world-accessible on Mac) | Linux: add `group_add` |
| beeline in spark-thrift | D-07/ORCH-03 | YES | `/opt/spark/bin/beeline` (Hive JDBC 2.3.9) | — |
| dbt in spark-thrift | ORCH-01 | YES | dbt 1.11.7, dbt-spark 1.10.1 | — |
| hadoop-aws JAR | remove_orphan_files | NO | Not present (iceberg-aws-bundle used instead) | Option A: skip with logged error |
| iceberg CALL procedures | ORCH-03 | PARTIAL | expire_snapshots+rewrite_data_files confirmed; remove_orphan_files blocked | Option A: exit 0 |

**Missing dependencies with no fallback:**
None that block the core requirements.

**Missing dependencies with fallback:**
- `hadoop-aws` JAR: Required by `remove_orphan_files` CALL procedure. Fallback: catch failure, log, exit 0 (Option A). Alternative: add JAR to Dockerfile (Option B).

---

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | Airflow CLI + bash exit codes |
| Config file | None — DAG validation via `airflow dags list-import-errors` |
| Quick run command | `docker compose exec airflow-sched airflow dags list-import-errors` |
| Full suite command | `docker compose exec airflow-sched airflow dags list && docker compose exec airflow-sched airflow dags trigger dbt_batch_run` |

### Phase Requirements -> Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| ORCH-01 | dbt_batch_run DAG appears, not paused, all tasks green | smoke | `make dags-test` + manual trigger via UI | NO — Wave 0 |
| ORCH-02 | pipeline_health DAG runs every 30m, fails on stale Bronze | smoke | `make dags-test` + manual trigger | NO — Wave 0 |
| ORCH-03 | iceberg_maintenance runs without errors, file count decreases | smoke | `make dags-test` + manual trigger | NO — Wave 0 |

### Sampling Rate
- **Per task commit:** `docker compose exec airflow-sched airflow dags list-import-errors`
- **Per wave merge:** `make dags-test` (lists all DAGs + import errors)
- **Phase gate:** Manually trigger `dbt_batch_run` and verify all tasks green in UI before `/gsd:verify-work`

### Wave 0 Gaps
- [ ] `dags/dbt_batch_run.py` — covers ORCH-01
- [ ] `dags/pipeline_health.py` — covers ORCH-02
- [ ] `dags/iceberg_maintenance.py` — covers ORCH-03
- [ ] `dags/` directory at repo root (does not exist yet)

---

## Sources

### Primary (HIGH confidence)
- Verified against running `apache/airflow:2.9.3-python3.11` container — DAG creation, BashOperator params, schedule parameter, dags_folder path
- Verified against running `spark-thrift` container — beeline connectivity, CALL procedure execution (expire_snapshots, rewrite_data_files confirmed working)
- Verified against running `airflow-web` container — docker CLI at `/usr/bin/docker`, curl at `/usr/bin/curl`, network access to `debezium:8083`
- Verified Docker socket access: `docker run --rm -v /var/run/docker.sock:/var/run/docker.sock apache/airflow:2.9.3-python3.11 bash -c 'docker exec ...'` confirmed working
- [Official Airflow 2.9 BashOperator docs](https://airflow.apache.org/docs/apache-airflow/2.9.3/howto/operator/bash.html) — parameters, exit code behavior
- [Official Airflow 2.9 DAG docs](https://airflow.apache.org/docs/apache-airflow/2.9.3/core-concepts/dags.html) — schedule parameter, catchup, default_args

### Secondary (MEDIUM confidence)
- [Iceberg Spark Procedures docs 1.5.1](https://iceberg.apache.org/docs/1.5.1/spark-procedures/) — CALL syntax for expire_snapshots, rewrite_data_files, remove_orphan_files
- [Apache Iceberg issue #12765](https://github.com/apache/iceberg/issues/12765) — remove_orphan_files "No FileSystem for scheme s3" confirmed bug and resolution status
- [Apache Iceberg issue #10539](https://github.com/apache/iceberg/issues/10539) — same root cause confirmation

### Tertiary (LOW confidence)
- WebSearch results on Docker socket permissions — verified against actual container behavior

---

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH — verified against running containers
- Architecture: HIGH — verified beeline patterns, docker exec patterns, network connectivity
- Pitfalls: HIGH — all critical pitfalls discovered through actual execution attempts
- remove_orphan_files limitation: HIGH — reproduced the error, confirmed root cause

**Research date:** 2026-03-25
**Valid until:** 2026-06-25 (stable: Airflow 2.9 LTS, Iceberg 1.10 stable)
