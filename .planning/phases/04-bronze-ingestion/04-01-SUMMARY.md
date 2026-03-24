---
phase: 04-bronze-ingestion
plan: 01
subsystem: infra
tags: [pyspark, spark-structured-streaming, iceberg, kafka, minio, s3a, docker]

# Dependency graph
requires:
  - phase: 03-cdc-pipeline
    provides: "6 Kafka topics (4 CDC + 2 direct events) with known schemas and topic names"
  - phase: 01-infrastructure-foundation
    provides: "Iceberg REST catalog at iceberg-rest:8181, MinIO at minio:9000, Kafka at kafka:9092"
provides:
  - "spark-streaming/Dockerfile: custom Spark 3.5.8 image with iceberg-spark-runtime-3.5_2.12-1.10.1 fat JAR pre-baked"
  - "spark-streaming/ingest.py: PySpark Structured Streaming app with 6 queries writing to Bronze Iceberg tables"
  - "6 Bronze Iceberg tables under rest.bronze namespace (users_raw, subscriptions_raw, payments_raw, films_raw, view_events_raw, rating_events_raw)"
  - "docker-compose.yml spark-streaming service: real build context + spark-submit command replacing placeholder"
  - "Makefile build-streaming target wired into setup"
affects:
  - 05-silver-transformations
  - 06-airflow-orchestration

# Tech tracking
tech-stack:
  added:
    - "iceberg-spark-runtime-3.5_2.12:1.10.1 (fat JAR, pre-baked in Docker image)"
    - "spark-sql-kafka-0-10_2.12:3.5.8 (resolved via --packages at runtime for transitive deps)"
    - "PySpark Structured Streaming with format('iceberg') + toTable() sink"
  patterns:
    - "Single PySpark script with 6 concurrent streaming queries managed by awaitAnyTermination()"
    - "Explicit StructType schemas (never inferred) for all 6 Kafka topics"
    - "CDC envelope schema: op/ts_ms/source/before/after with per-topic STRUCT subtypes"
    - "Iceberg Bronze tables: PARTITIONED BY (days(_ingested_at)), Snappy compression, fanout enabled"
    - "S3A checkpoints per topic at s3a://warehouse/checkpoints/{topic}/"
    - "MinIO credentials injected via docker-compose environment block from .env"

key-files:
  created:
    - "spark-streaming/Dockerfile"
    - "spark-streaming/ingest.py"
  modified:
    - "docker-compose.yml"
    - "Makefile"

key-decisions:
  - "Iceberg JAR pre-baked into Docker image (fat JAR, wget at build time); Kafka JAR resolved via --packages for transitive deps (kafka-clients, spark-token-provider)"
  - "spark.streams.awaitAnyTermination() for concurrent multi-query management (not individual awaitTermination() calls)"
  - "startingOffsets=earliest ensures full history is captured on fresh start; S3A checkpoints resume on restart"
  - "fanout.enabled=true in TBLPROPERTIES to avoid sort requirements on streaming writes"

patterns-established:
  - "Pattern: PySpark Streaming + Iceberg toTable() with REST catalog named 'rest' (catalog prefix: rest.bronze.<table>)"
  - "Pattern: CDC topics store op/ts_ms/source/before/after as STRUCT columns (before/after typed per source table schema)"
  - "Pattern: Direct event topics (view_events, rating_events) store flat fields with no CDC envelope"
  - "Pattern: 4 metadata columns on every Bronze row: _kafka_offset BIGINT, _kafka_partition INT, _ingested_at TIMESTAMP, _source_topic STRING"

requirements-completed: [LAKE-01, LAKE-02]

# Metrics
duration: 15min
completed: 2026-03-22
---

# Phase 4 Plan 01: Bronze Ingestion Summary

**PySpark Structured Streaming app reading 6 Kafka topics into 6 Iceberg Bronze tables on MinIO via REST catalog, with explicit CDC envelope schemas, 30-second micro-batch trigger, and S3A-backed checkpoints**

## Performance

- **Duration:** ~15 min
- **Started:** 2026-03-22
- **Completed:** 2026-03-22
- **Tasks:** 2
- **Files modified:** 4

## Accomplishments

- Custom Spark Docker image with Iceberg fat JAR pre-baked; Kafka connector resolved at runtime via `--packages` for correct transitive dependency handling
- `ingest.py` with explicit StructType schemas for 4 CDC topics (users/subscriptions/payments/films with nested before/after structs) and 2 flat direct event topics
- 6 Bronze Iceberg tables created idempotently under `rest.bronze` with Snappy compression, day-partitioned on `_ingested_at`, fanout enabled for streaming writes
- docker-compose spark-streaming service replaced from Phase 1 placeholder to real build context + spark-submit command with MinIO credentials
- Makefile `build-streaming` target added and wired into `setup` dependency chain

## Task Commits

Each task was committed atomically:

1. **Task 1: Create spark-streaming Dockerfile and ingest.py** - `c7345f3` (feat)
2. **Task 2: Update docker-compose.yml and Makefile for spark-streaming build** - `8944db9` (feat)

## Files Created/Modified

- `spark-streaming/Dockerfile` - FROM apache/spark:3.5.8-java17-python3, wget Iceberg fat JAR, COPY ingest.py
- `spark-streaming/ingest.py` - SparkSession config, 8 StructType schemas, 6 CREATE TABLE IF NOT EXISTS DDL, create_stream() helper, 6 queries + awaitAnyTermination()
- `docker-compose.yml` - spark-streaming service: build context, spark-submit command, MinIO env, restart: unless-stopped
- `Makefile` - build-streaming target, setup dependency updated

## Decisions Made

- **Kafka JAR via `--packages` not pre-baked:** `spark-sql-kafka-0-10_2.12` is a thin JAR requiring transitive deps (kafka-clients, spark-token-provider). Using `--packages` lets Maven resolve all transitives cleanly. Only the Iceberg fat JAR is pre-baked.
- **`awaitAnyTermination()` on StreamingQueryManager:** The correct pattern for 6 concurrent queries — individual `awaitTermination()` calls would block sequentially and prevent query 2-6 from starting.
- **`startingOffsets=earliest`:** Ensures a fresh start reads all Kafka history. S3A checkpoints ensure resumption skips already-processed offsets.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required. All credentials flow from `.env` through docker-compose environment block.

## Next Phase Readiness

- spark-streaming directory and Docker image definition complete; run `make build-streaming` to build the image
- Bronze Iceberg tables will be created idempotently on first startup
- Phase 5 (Silver transformations via dbt) can read from `rest.bronze.*_raw` tables once spark-streaming is running and data has been seeded
- No blockers for Phase 5

---
*Phase: 04-bronze-ingestion*
*Completed: 2026-03-22*

## Self-Check: PASSED

- FOUND: spark-streaming/Dockerfile
- FOUND: spark-streaming/ingest.py
- FOUND: .planning/phases/04-bronze-ingestion/04-01-SUMMARY.md
- FOUND: commit c7345f3 (Task 1)
- FOUND: commit 8944db9 (Task 2)
- FOUND: commit 39abd01 (plan metadata)
