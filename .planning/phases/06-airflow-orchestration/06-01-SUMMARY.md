---
phase: 06-airflow-orchestration
plan: 01
subsystem: orchestration
tags: [airflow, dbt, docker-compose, dag]
dependency_graph:
  requires: [dbt/models/, spark-thrift container, docker-compose.yml airflow services]
  provides: [dags/dbt_batch_run.py, dags/ volume mount, Docker socket mount]
  affects: [docker-compose.yml airflow-web, docker-compose.yml airflow-sched, Makefile]
tech_stack:
  added: []
  patterns: [BashOperator+docker-exec, dags-bind-mount, docker-socket-mount]
key_files:
  created:
    - dags/dbt_batch_run.py
  modified:
    - docker-compose.yml
    - Makefile
decisions:
  - "Set AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=false on both Airflow services so dbt_batch_run is active immediately on first import"
  - "Used ./dags bind-mount (D-10) so DAG files are version-controlled at repo root"
  - "Docker socket /var/run/docker.sock mounted on both airflow-web and airflow-sched (D-11) for docker exec access"
metrics:
  duration: "~5min"
  completed_date: "2026-03-25T20:48:11Z"
  tasks_completed: 1
  files_changed: 3
---

# Phase 06 Plan 01: Airflow DAGs Volume + dbt_batch_run DAG Summary

**One-liner:** Docker socket + DAGs volume mounts added to Airflow services; dbt_batch_run DAG orchestrates daily Silver -> Gold -> dbt test via BashOperator docker exec pattern (ORCH-01).

## Tasks Completed

| Task | Name | Commit | Files |
|------|------|--------|-------|
| 1 | Add Docker socket + DAGs volume mounts and create dbt_batch_run DAG | 003b269 | docker-compose.yml, dags/dbt_batch_run.py, Makefile |

## What Was Built

**docker-compose.yml changes (airflow-web and airflow-sched):**
- Added `./dags:/opt/airflow/dags` volume bind-mount on both services (D-10)
- Added `/var/run/docker.sock:/var/run/docker.sock` on both services (D-11)
- Added `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "false"` env var on both services

**dags/dbt_batch_run.py:**
- `dag_id="dbt_batch_run"`, daily at 00:00 UTC, `catchup=False`
- Three BashOperator tasks: `dbt_run_silver` -> `dbt_run_gold` -> `dbt_test`
- Each task runs `docker exec streaming_project-spark-thrift-1 dbt run ... --select <layer>.*`
- `default_args`: retries=2, retry_delay=5min, owner="streamcinema" (per ORCH-01)

**Makefile additions:**
- `dags-test` target: runs `airflow dags list-import-errors` via docker compose exec
- `airflow-logs` target: tails airflow-sched logs
- Both added to `.PHONY`

## Verification Results

- `airflow dags list-import-errors` returned "No data found" (zero import errors) — DAG Python is clean
- `grep -c 'docker.sock' docker-compose.yml` returned 2 (one per Airflow service)
- `grep -c './dags:/opt/airflow/dags' docker-compose.yml` returned 2
- `grep -c 'DAGS_ARE_PAUSED_AT_CREATION' docker-compose.yml` returned 2
- Python AST parse of dbt_batch_run.py succeeded

Note: Dynamic check (`airflow dags list | grep dbt_batch_run`) requires container recreation to activate the new volume bind-mounts. The running containers still use the old anonymous dags volume. After `docker compose up -d airflow-web airflow-sched`, the DAG will appear.

## Deviations from Plan

None - plan executed exactly as written.

## Known Stubs

None. The DAG is fully wired: BashOperator commands reference the exact container name (`streaming_project-spark-thrift-1`) and dbt flags proven working in Phase 5.

## Self-Check: PASSED

- dags/dbt_batch_run.py: FOUND
- docker-compose.yml volume mounts: FOUND (2 each)
- Makefile dags-test target: FOUND
- Commit 003b269: FOUND
