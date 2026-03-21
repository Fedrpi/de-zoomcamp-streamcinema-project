---
phase: 01-infrastructure-foundation
plan: 01
subsystem: infra
tags: [docker-compose, kafka, postgres, mongodb, minio, iceberg, debezium, spark, airflow, streamlit]

# Dependency graph
requires: []
provides:
  - docker-compose.yml with all 14 StreamCinema services, health checks, and startup ordering
  - .env / .env.example credential files for all services
  - postgres/init/01-init.sql creating airflow_db, iceberg_catalog databases and debezium replication user
  - .gitignore protecting secrets and volumes
  - streamcinema bridge network as shared hostname namespace
affects:
  - 01-02-infrastructure-foundation (Makefile depends on compose file)
  - 02-data-generation (requires all services running)
  - 03-cdc-pipeline (requires debezium, kafka, postgres, mongodb)
  - 04-streaming (requires kafka, iceberg-rest, spark-streaming)
  - 05-spark-thrift (requires iceberg-rest)
  - 06-dbt-transformations (requires iceberg-rest, spark-thrift)
  - 07-dashboard (requires streamlit)

# Tech tracking
tech-stack:
  added:
    - apache/kafka:3.7.2 (KRaft combined mode — replaces sunset bitnami/kafka)
    - postgres:16 (OLTP + Airflow metadata + Iceberg JDBC catalog host)
    - mongo:7.0 (film catalog in replica set mode)
    - minio/minio:RELEASE.2025-09-07T16-13-09Z (S3-compatible object storage)
    - minio/mc:RELEASE.2025-08-13T08-35-41Z (MinIO Client for init + health check)
    - tabulario/iceberg-rest:1.6.0 (Iceberg REST catalog, JDBC-backed)
    - debezium/connect:2.7.3.Final (CDC connector for Postgres WAL + MongoDB change streams)
    - apache/spark:3.5.8-java17-python3 (Spark base for streaming and thrift server)
    - apache/airflow:2.9.3-python3.11 (orchestration)
    - python:3.11-slim (Streamlit dashboard base)
  patterns:
    - Init container pattern: minio-init, mongo-init, airflow-init exit cleanly with restart: "no"
    - depends_on with condition: service_healthy for readiness ordering
    - depends_on with condition: service_completed_successfully for init containers
    - wal_level=logical via postgres command: (avoids restart requirement of ALTER SYSTEM)
    - JDBC-backed Iceberg catalog (CATALOG_CATALOG__IMPL explicit — default is in-memory)
    - MinIO health check via mc ready local (curl removed from ubi-micro base image)
    - Named streamcinema bridge network for all services (stable hostnames)

key-files:
  created:
    - docker-compose.yml
    - .env
    - .env.example
    - .gitignore
    - postgres/init/01-init.sql
  modified: []

key-decisions:
  - "Used apache/kafka:3.7.2 (official Apache image) instead of bitnami/kafka — bitnami sunset Aug 2025, zero Docker Hub tags available"
  - "Iceberg REST catalog JDBC-backed from day one via CATALOG_CATALOG__IMPL env var — in-memory default loses state on restart"
  - "MinIO health check uses mc ready local — curl removed from minio/minio ubi-micro base image"
  - "wal_level=logical via postgres command: flag — avoids ALTER SYSTEM restart requirement"
  - "spark-thrift and spark-streaming use tail -f /dev/null placeholder — actual config in Phase 4/5"

patterns-established:
  - "Pattern: Init containers use restart: no and service_completed_successfully condition"
  - "Pattern: All services on named streamcinema bridge network"
  - "Pattern: Image tags documented with inline comments including verification date (D-04)"
  - "Pattern: .env gitignored, .env.example committed as template"

requirements-completed: [INFRA-01]

# Metrics
duration: 3min
completed: 2026-03-21
---

# Phase 01 Plan 01: Infrastructure Foundation — Docker Compose Summary

**14-service Docker Compose stack with KRaft Kafka, JDBC-backed Iceberg REST catalog, MongoDB replica set, MinIO warehouse, and Airflow with LocalExecutor — all services health-checked with deterministic startup ordering**

## Performance

- **Duration:** 3 min
- **Started:** 2026-03-21T19:41:43Z
- **Completed:** 2026-03-21T19:44:15Z
- **Tasks:** 2 of 2
- **Files modified:** 5

## Accomplishments

- Created docker-compose.yml with all 14 services (15 image definitions including data-generator stub), health checks, and startup ordering enforced via depends_on conditions
- Established JDBC-backed Iceberg REST catalog backed by postgres, MinIO warehouse initialized via init container, Kafka in KRaft combined mode without Zookeeper
- Created all supporting files: .env / .env.example credentials, .gitignore, postgres/init/01-init.sql creating 3 databases (streamcinema, airflow_db, iceberg_catalog) and debezium replication user

## Task Commits

Each task was committed atomically:

1. **Task 1: Create environment files and Postgres init SQL** - `0495471` (chore)
2. **Task 2: Create docker-compose.yml with all 14 services** - `c2e8326` (feat)

**Plan metadata:** (pending — final commit)

## Files Created/Modified

- `docker-compose.yml` - 14 services with health checks, startup ordering, streamcinema network
- `.env` - All service credentials (gitignored)
- `.env.example` - Template safe for git with same keys
- `.gitignore` - Protects .env, data/, Python, IDE, OS patterns
- `postgres/init/01-init.sql` - Creates airflow_db, iceberg_catalog, debezium replication user

## Decisions Made

- **apache/kafka:3.7.2 over bitnami/kafka**: bitnami/kafka sunset by Broadcom in Aug 2025; zero Docker Hub tags available. Official Apache image required; env var names differ (no KAFKA_CFG_ prefix).
- **JDBC-backed Iceberg catalog**: Set CATALOG_CATALOG__IMPL explicitly — tabulario/iceberg-rest defaults to in-memory HadoopCatalog which loses state on restart.
- **mc ready local for MinIO health**: MinIO switched to ubi-micro base image removing curl. mc (MinIO Client) is bundled and `mc ready local` is the documented replacement.
- **wal_level=logical via command: flag**: Applied directly at postgres startup; avoids the ALTER SYSTEM restart cycle.
- **Placeholder commands for spark/streamlit**: Phase 1 scope is infrastructure only. Actual Spark Structured Streaming job (Phase 4), Thrift Server config (Phase 5), and Streamlit app (Phase 7) replace the tail -f /dev/null placeholders.

## Deviations from Plan

None — plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None — no external service configuration required beyond copying .env.example to .env (values already set for local dev).

## Next Phase Readiness

- docker-compose.yml validated by `docker compose config` (exits 0)
- All 14 service definitions present with correct image tags per Research D-01/D-02
- Ready for Phase 1 Plan 02: Makefile with 9 targets and `make setup` orchestration
- After Plan 02: `make setup` will bring all services to healthy state for Phase 2 data generation

## Self-Check: PASSED

All files verified present. Both task commits verified in git log.

- FOUND: docker-compose.yml
- FOUND: .env, .env.example, .gitignore, postgres/init/01-init.sql
- FOUND: 01-01-SUMMARY.md
- FOUND: commit 0495471 (Task 1)
- FOUND: commit c2e8326 (Task 2)

---
*Phase: 01-infrastructure-foundation*
*Completed: 2026-03-21*
