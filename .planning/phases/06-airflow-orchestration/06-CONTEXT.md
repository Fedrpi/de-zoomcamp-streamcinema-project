# Phase 6: Airflow Orchestration - Context

**Gathered:** 2026-03-25
**Status:** Ready for planning

<domain>
## Phase Boundary

Three Airflow DAGs run on schedule — daily dbt batch run, 30-minute pipeline health check, and daily Iceberg maintenance — with retry logic and visible failure states in the Airflow UI. Airflow services already exist in docker-compose.yml (Phase 1); this phase adds DAG files, volume mounts, and any docker-compose changes needed to make them operational.

Out of scope: Streamlit dashboard (Phase 7), documentation (Phase 8), new infrastructure services.

</domain>

<decisions>
## Implementation Decisions

### DAG execution strategy
- **D-01:** All DAGs use `BashOperator` with `docker exec` into existing containers. No DockerOperator, no new containers, no extra Python deps in Airflow. Requires Docker socket mount into Airflow scheduler/webserver containers.
- **D-02:** dbt batch DAG task graph: `dbt_run_silver` → `dbt_run_gold` → `dbt_test`. Each layer is a separate Airflow task with its own status, logs, and retry logic. Silver failure skips Gold.
- **D-03:** dbt runs via `docker exec spark-thrift dbt run --project-dir /opt/dbt --profiles-dir /opt/dbt --select <layer>.*`. Reuses the exact Phase 5 execution pattern (`make dbt-run`).
- **D-04:** Stock Airflow image (`apache/airflow:2.9.3-python3.11`) — no custom image needed. All operations shell out via BashOperator.

### Health monitoring design
- **D-05:** Health DAG uses same BashOperator + curl/docker exec pattern. Claude decides the specific checks (Debezium REST API status, Kafka consumer lag, Bronze freshness).
- **D-06:** On health check failure, task is marked failed (visible in Airflow UI). No alerting beyond Airflow's built-in failure states.

### Iceberg maintenance approach
- **D-07:** Iceberg maintenance via Spark SQL `CALL` procedures, executed through `docker exec spark-thrift spark-sql -e "..."`. Reuses existing Spark+Iceberg infrastructure, no PyIceberg dependency.
- **D-08:** One Airflow task per maintenance operation (not per-table): `expire_snapshots_all` (loops all tables), `rewrite_bronze_files` (Bronze tables only), `remove_orphan_files` (all tables, weekly gate). Loop logic inside bash commands.
- **D-09:** expire_snapshots keeps last 3 days / retain_last=3. rewrite_data_files targets 128 MB files on Bronze tables (daily). remove_orphan_files runs weekly (Sunday only, checked via bash date condition).

### Airflow container setup
- **D-10:** DAGs directory: `dags/` at repo root, bind-mounted into Airflow webserver and scheduler at `/opt/airflow/dags`.
- **D-11:** Docker socket (`/var/run/docker.sock`) mounted into airflow-web and airflow-sched containers for `docker exec` access.
- **D-12:** Makefile targets: `make dags-test` (validate DAG syntax via `airflow dags list`) and possibly `make airflow-logs`.

### Claude's Discretion
- Exact health check implementation details (thresholds, query patterns, curl endpoints)
- DAG default_args (owner, email, retries=2, retry_delay=5min per ORCH-01 spec)
- Whether to use Airflow Variables or hardcoded config for table lists
- Bash script structure inside BashOperator (inline vs external .sh files)
- Weekly gate implementation for remove_orphan_files (Python BranchOperator vs bash date check)

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Orchestration requirements
- `.planning/REQUIREMENTS.md` §ORCH-01 — dbt batch DAG schedule, task ordering, retry config
- `.planning/REQUIREMENTS.md` §ORCH-02 — Health monitoring DAG schedule, checks (Kafka lag, Bronze freshness, Debezium status)
- `.planning/REQUIREMENTS.md` §ORCH-03 — Iceberg maintenance DAG schedule, operations, retention policies

### Prior phase decisions
- `.planning/phases/05-dbt-transformations/05-CONTEXT.md` §D-17,D-19 — dbt profiles.yml location, bind-mount path `/opt/dbt`, spark-thrift host
- `.planning/phases/01-infrastructure-foundation/01-CONTEXT.md` — Airflow service definitions, Postgres backend, LocalExecutor

### Existing infrastructure
- `docker-compose.yml` — Airflow service definitions (lines 320-387), spark-thrift service, network config
- `dbt/profiles.yml` — Connection config reused by docker exec dbt commands
- `.env` — `AIRFLOW_DB_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `docker-compose.yml` airflow-init/web/sched services: fully defined with health checks, Postgres backend, LocalExecutor. Only need volume mounts added.
- `dbt/profiles.yml`: connection config at `host: spark-thrift:10000` — works from any container on the `streamcinema` Docker network.
- `Makefile`: existing `dbt-run` and `dbt-test` targets show the exact docker exec pattern to replicate in DAGs.

### Established Patterns
- `docker exec spark-thrift` for dbt commands (Phase 5) — DAGs reuse this exact invocation pattern.
- BashOperator is the simplest Airflow operator — no provider packages needed, stock image sufficient.
- All services on `streamcinema` Docker network — Airflow can reach Debezium (port 8083), Kafka, MinIO via service names.

### Integration Points
- `docker-compose.yml`: Add `volumes` for DAGs directory and Docker socket to airflow-web and airflow-sched.
- `dags/` directory: New directory at repo root, bind-mounted to `/opt/airflow/dags`.
- `Makefile`: Add convenience targets for DAG validation and Airflow log access.

</code_context>

<specifics>
## Specific Ideas

No specific requirements — open to standard approaches.

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope.

</deferred>

---

*Phase: 06-airflow-orchestration*
*Context gathered: 2026-03-25*
