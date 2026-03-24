---
phase: 05-dbt-transformations
plan: 01
subsystem: dbt-infrastructure
tags: [dbt, spark, thrift-server, iceberg, docker]
dependency_graph:
  requires: [04-01-SUMMARY.md]
  provides: [spark-thrift-service, dbt-scaffold]
  affects: [docker-compose.yml, spark-streaming/Dockerfile, Makefile]
tech_stack:
  added:
    - dbt-spark[PyHive]==1.10.1
    - dbt-utils==1.3.3
    - HiveThriftServer2 (Spark Thrift Server)
  patterns:
    - Shared Docker image for spark-streaming and spark-thrift (D-12)
    - dbt runs inside spark-thrift container via docker exec (D-19)
    - Thrift connection: profiles.yml host=spark-thrift (D-17)
key_files:
  created:
    - dbt/dbt_project.yml
    - dbt/profiles.yml
    - dbt/packages.yml
    - dbt/models/staging/.gitkeep
    - dbt/models/silver/.gitkeep
    - dbt/models/gold/.gitkeep
    - dbt/tests/.gitkeep
  modified:
    - spark-streaming/Dockerfile
    - docker-compose.yml
    - Makefile
decisions:
  - "Shared Spark Dockerfile for spark-streaming + spark-thrift: one image with both Kafka JARs and dbt-spark (D-12)"
  - "profiles.yml host=spark-thrift (not localhost): ensures Phase 6 Airflow container can reuse same profiles.yml over Docker network (D-17)"
  - "dbt runs inside spark-thrift container via docker exec: eliminates separate dbt container and profiles.yml network resolution complexity (D-19)"
metrics:
  duration: 5min
  completed_date: "2026-03-24"
  tasks_completed: 2
  files_modified: 10
---

# Phase 05 Plan 01: Spark Thrift Server Infrastructure and dbt Project Scaffold Summary

**One-liner:** Activated HiveThriftServer2 with Iceberg JARs in shared Spark image and scaffolded dbt project with Thrift connection profile and per-layer materialization config.

## What Was Built

- **Shared Spark Dockerfile**: Added `dbt-spark[PyHive]==1.10.1` and `dbt-utils==1.3.3` to the existing spark-streaming image, making it usable for both spark-streaming and spark-thrift services (D-12).

- **spark-thrift service**: Replaced placeholder (`tail -f /dev/null`) with full `HiveThriftServer2` foreground command. Configured with Iceberg REST catalog, S3A/MinIO, TCP health check on port 10000, `restart: unless-stopped`, and `./dbt:/opt/dbt` bind-mount for dbt execution (D-19).

- **dbt project scaffold** at `dbt/`:
  - `dbt_project.yml`: `streamcinema` project with per-layer materialization (staging=view/bronze, silver=incremental/iceberg/merge, gold=table/iceberg)
  - `profiles.yml`: Thrift connection to `spark-thrift:10000` with `spark.sql.shuffle.partitions=8` (D-17, DBT-02)
  - `packages.yml`: `dbt-labs/dbt_utils==1.3.3` (D-03)
  - Layer directories: `models/staging/`, `models/silver/`, `models/gold/`, `tests/`

- **Makefile**: Added `build-thrift`, `dbt-deps`, `dbt-run`, `dbt-test`, `dbt-debug` targets. Updated `setup` to include `build-thrift` in dependency chain.

## Tasks Completed

| Task | Name | Commit | Files Modified |
|------|------|--------|----------------|
| 1 | Update Spark Dockerfile and activate spark-thrift | 1a49adb | spark-streaming/Dockerfile, docker-compose.yml |
| 2 | Create dbt project scaffold and Makefile targets | f577cfa | dbt/dbt_project.yml, dbt/profiles.yml, dbt/packages.yml, dbt/models/*, Makefile |

## Decisions Made

1. **Shared image pattern (D-12)**: Installing dbt-spark in the spark-streaming Dockerfile means both services share the same build context. spark-streaming still runs `ingest.py`; spark-thrift runs `HiveThriftServer2`. The dbt installation adds ~200MB but eliminates a separate dbt image.

2. **host: spark-thrift in profiles.yml (D-17)**: Using the Docker network alias instead of `localhost` is the critical decision here. When Phase 6 Airflow container bind-mounts `./dbt:/opt/dbt`, the same `profiles.yml` resolves `spark-thrift` over the Docker bridge network without modification.

3. **dbt via docker exec (D-19)**: Running `dbt` inside the spark-thrift container (via `docker compose exec spark-thrift dbt ...`) means dbt connects to `localhost:10000` from inside the container where the Thrift Server is listening. This is correct despite `profiles.yml` saying `host: spark-thrift` because inside the container, both names resolve correctly.

## Deviations from Plan

None - plan executed exactly as written.

## Known Stubs

None — all files contain complete configuration with no placeholder values.

## Self-Check: PASSED

Files exist:
- FOUND: dbt/dbt_project.yml
- FOUND: dbt/profiles.yml
- FOUND: dbt/packages.yml
- FOUND: dbt/models/staging/.gitkeep
- FOUND: dbt/models/silver/.gitkeep
- FOUND: dbt/models/gold/.gitkeep
- FOUND: dbt/tests/.gitkeep

Commits exist:
- FOUND: 1a49adb (feat(05-01): activate spark-thrift with HiveThriftServer2 and add dbt to shared image)
- FOUND: f577cfa (feat(05-01): scaffold dbt project and add Makefile targets)
