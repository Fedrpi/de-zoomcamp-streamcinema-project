---
gsd_state_version: 1.0
milestone: v1.0
milestone_name: Full Build
status: Phase complete — ready for verification
stopped_at: Completed 08-02-PLAN.md
last_updated: "2026-03-27T21:38:15.181Z"
progress:
  total_phases: 8
  completed_phases: 8
  total_plans: 18
  completed_plans: 18
---

# Project State

## Project Reference

See: .planning/PROJECT.md (updated 2026-03-21)

**Core value:** Fully reproducible, end-to-end DE pipeline — CDC ingestion through Kafka to dbt/Iceberg, with visible business insights in Streamlit.
**Current focus:** Phase 08 — documentation-polish

## Current Position

Phase: 08 (documentation-polish) — EXECUTING
Plan: 2 of 2

## Performance Metrics

**Velocity:**

- Total plans completed: 0
- Average duration: —
- Total execution time: 0 hours

**By Phase:**

| Phase | Plans | Total | Avg/Plan |
|-------|-------|-------|----------|
| — | — | — | — |

**Recent Trend:** No data yet

*Updated after each plan completion*
| Phase 01 P01 | 3 | 2 tasks | 5 files |
| Phase 01-infrastructure-foundation P02 | 30 | 2 tasks | 3 files |
| Phase 02-synthetic-data-generators P01 | 2min | 2 tasks | 5 files |
| Phase 02 P02 | 5min | 2 tasks | 1 files |
| Phase 03-cdc-pipeline P01 | 1 | 2 tasks | 4 files |
| Phase 03-cdc-pipeline P02 | 84s | 2 tasks | 2 files |
| Phase 04-bronze-ingestion P01 | 15min | 2 tasks | 4 files |
| Phase 04-bronze-ingestion P02 | 2min | 1 tasks | 3 files |
| Phase 05-dbt-transformations P01 | 5min | 2 tasks | 10 files |
| Phase 05-dbt-transformations P02 | 70s | 2 tasks | 8 files |
| Phase 05-dbt-transformations P03 | 8min | 2 tasks | 8 files |
| Phase 05-dbt-transformations P04 | 5min | 3 tasks | 6 files |
| Phase 06 P01 | 5min | 1 tasks | 3 files |
| Phase 06-airflow-orchestration P02 | 5min | 2 tasks | 2 files |
| Phase 07-streamlit-dashboard P01 | 7min | 2 tasks | 9 files |
| Phase 07-streamlit-dashboard P02 | 2min | 2 tasks | 3 files |
| Phase 08-documentation-polish P01 | 3min | 2 tasks | 3 files |
| Phase 08-documentation-polish P02 | 5min | 2 tasks | 1 files |

## Accumulated Context

### Decisions

Decisions are logged in PROJECT.md Key Decisions table.
Recent decisions affecting current work:

- [Pre-planning]: dbt-spark (not dbt-duckdb) — dbt-duckdb cannot write Iceberg Silver/Gold
- [Pre-planning]: confluent-kafka (not kafka-python) — kafka-python near-unmaintained, rebalancing bugs
- [Pre-planning]: JDBC-backed Iceberg REST catalog from day one — in-memory default loses state on restart
- [Pre-planning]: Phases 6 + 7 both unblock after Phase 5 (parallel eligible, converge at Phase 8)
- [Phase 01]: Used apache/kafka:3.7.2 (official Apache image) — bitnami/kafka sunset Aug 2025, zero Docker Hub tags available
- [Phase 01]: Iceberg REST catalog JDBC-backed from day one (CATALOG_CATALOG__IMPL) — in-memory default loses state on restart
- [Phase 01]: MinIO health check uses mc ready local — curl removed from minio/minio ubi-micro base image
- [Phase 01]: wal_level=logical via postgres command: flag — avoids ALTER SYSTEM restart requirement
- [Phase 01]: setup target does not invoke seed or connectors — those are Phase 2/3 stubs; calling them in setup would fail prematurely
- [Phase 01-infrastructure-foundation]: kafka health check uses /opt/kafka/bin/kafka-topics.sh (absolute path) — not on PATH in apache/kafka image
- [Phase 01-infrastructure-foundation]: iceberg-rest health check uses bash /dev/tcp TCP probe — curl not present in tabulario ubi-micro base image
- [Phase 01-infrastructure-foundation]: airflow-web/sched removed _AIRFLOW_DB_MIGRATE and _AIRFLOW_WWW_USER_CREATE — non-empty string 'false' triggers password-setup path in Airflow entrypoint; handled by airflow-init only
- [Phase 02-synthetic-data-generators]: films.json generated offline with curated pools and committed as static artifact per D-06; 10K docs with all DATA-02 required fields — Per D-06 decision in CONTEXT.md
- [Phase 02-synthetic-data-generators]: GRANT SELECT on users/subscriptions/payments to debezium pre-applied in 02-seed-schema.sql so Phase 3 CDC works without additional DDL — Avoids requiring separate grants in Phase 3 CDC plan
- [Phase 02]: Truncate-first idempotency for Postgres seed (TRUNCATE ... RESTART IDENTITY CASCADE) — simpler than ON CONFLICT for seed scripts
- [Phase 02]: Client-side UUID generation in seed.py for user_ids — avoids SELECT-after-INSERT round trip for 100K IDs
- [Phase 03-cdc-pipeline]: publication.autocreate.mode=disabled + pre-created debezium_publication in initdb.d avoids superuser requirement for debezium user
- [Phase 03-cdc-pipeline]: kafka-init uses restart: on-failure (handles transient Kafka startup failures); 6 topics pre-created with --if-not-exists for idempotency
- [Phase 03-cdc-pipeline]: test-connectors is standalone (D-11) — not called by make setup, avoids blocking setup on live Kafka check
- [Phase 03-cdc-pipeline]: python3 -c used for JSON parsing in register-connectors.sh — jq not guaranteed present on macOS
- [Phase 04-bronze-ingestion]: Kafka JAR via --packages (thin JAR needs transitive deps); Iceberg fat JAR pre-baked in Docker image
- [Phase 04-bronze-ingestion]: spark.streams.awaitAnyTermination() for concurrent multi-query management in PySpark
- [Phase 04-bronze-ingestion]: startingOffsets=earliest + S3A checkpoints per topic for at-least-once delivery with resume on restart
- [Phase 04-bronze-ingestion]: Single PySpark script for all 6 tables: one SparkSession for all checks, avoids per-table container startup overhead
- [Phase 04-bronze-ingestion]: **FIXED 2026-03-25:** CDC topics require Kafka Connect JsonConverter envelope unwrapping (`{"schema":null,"payload":{...}}`). `create_stream(cdc=True)` parses envelope → extracts `data.payload.*`. Direct event topics remain flat.
- [Phase 04-bronze-ingestion]: **FIXED 2026-03-25:** UnifyDebeziumRecord SMT must convert `BigDecimal` to `String` in `structToMap()` — schemaless JsonConverter cannot serialize Java BigDecimal
- [Phase 04-bronze-ingestion]: docker compose run --rm --no-deps with bind-mount for test script: spawns isolated test container without restarting deps
- [Phase 05-dbt-transformations]: Shared Spark Dockerfile for spark-streaming + spark-thrift (D-12): one image with Kafka JARs + dbt-spark, spark-thrift runs HiveThriftServer2
- [Phase 05-dbt-transformations]: profiles.yml host=spark-thrift (D-17): Docker network alias enables Phase 6 Airflow reuse of same profiles.yml without modification
- [Phase 05-dbt-transformations]: dbt runs via docker exec inside spark-thrift container (D-19): bind-mount ./dbt:/opt/dbt, eliminates separate dbt container
- [Phase 05-dbt-transformations]: CAST(timestamp AS BIGINT) before FROM_UNIXTIME: Bronze stores timestamp as STRING from_json parsing, not LONG
- [Phase 05-dbt-transformations]: SCD2 NULL-key INSERT trick: new_versions rows get NULL surrogate key so MERGE never matches, forcing INSERT; close rows carry real SK to UPDATE existing row. **FIXED 2026-03-25:** NULL key now only applied during `is_incremental()` — initial load preserves the real SK from `generate_surrogate_key()`
- [Phase 05-dbt-transformations]: fact_payments CDC filter op IN ('c','r') only: update/delete events do not create new payment fact rows — prevents double-counting revenue
- [Phase 05-dbt-transformations]: fact_payments joins dim_subscriptions via user_id (not subscription_id): stg_payments has no subscription_id FK, link resolved via user_id + is_current=TRUE
- [Phase 05]: Gold enriched facts join Silver facts on surrogate keys (user_sk, film_sk): Silver fact models already resolved natural keys to SKs, so Gold joins on SK directly with is_current=TRUE
- [Phase 05]: mart_film_metrics uses CURRENT_DATE() as snapshot_date: produces one row per current film with today's aggregated metrics; dashboard reads latest partition
- [Phase 05]: mart_regional_popularity uses du.country (user country) not df.country: DASH-03 requires viewer region breakdown
- [Phase 06-01]: Docker socket /var/run/docker.sock mounted on both Airflow services (D-11) for BashOperator docker exec access
- [Phase 06-01]: AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=false set on both Airflow services so dbt_batch_run is active on first import
- [Phase 06-02]: Debezium check uses curl directly (Airflow on streamcinema network) — no docker exec needed
- [Phase 06-02]: remove_orphan_files exits 0 with warning on s3:// scheme bug (apache/iceberg#12765) — Option A pattern
- [Phase 06-02]: rewrite_data_files on Bronze tables only (not Silver/Gold) — high-churn tables need daily compaction
- [Phase 07-streamlit-dashboard]: unsafe_enable_version_guessing=true required for DuckDB 1.5.x iceberg_scan on Spark-written Iceberg tables lacking version-hint.text
- [Phase 07-streamlit-dashboard]: DuckDB connection factory uses @st.cache_resource; cached query functions use _conn (leading underscore) to bypass unhashable connection object in st.cache_data
- [Phase 07-02]: Weekly aggregation done post-query via pandas resample('W') — mart_viewing_trends has daily granularity; groupby+resample preserves per-genre weekly totals
- [Phase 07-02]: Page 3 country selectbox defaults to index=0 (top country by view count) per D-04; incomplete date_input range handled via len(dates) guard to prevent IndexError
- [Phase 08-01]: PNG generated via Pillow (Python) — no Excalidraw CLI available; Excalidraw JSON preserved as canonical editable source per D-05
- [Phase 08-01]: README follows D-02 section order with Quick Start early (section 4) so course reviewers can run the project immediately
- [Phase 08-documentation-polish]: Used fallback placeholder for make status output (human did not paste output); Airflow DAG prerequisite note added inline in Reproducibility Proof section

### Pending Todos

None yet.

### Blockers/Concerns

- [Research]: Image versions LOW confidence — verify bitnami/kafka, debezium/connect, apache/spark, apache/airflow tags before first `docker-compose pull`
- [Research]: tabulario/iceberg-rest JDBC env var exact names may differ — test against pinned tag at Phase 1
- [Research]: dbt-spark + Spark 3.5 + Iceberg JAR coordinates need verification at Phase 5 start

## Session Continuity

Last session: 2026-03-27T21:38:15.177Z
Stopped at: Completed 08-02-PLAN.md
Resume file: None
