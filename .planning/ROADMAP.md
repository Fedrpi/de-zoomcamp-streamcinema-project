# Roadmap: StreamCinema DE Platform

## Overview

The v1.0 Full Build delivers a complete, reproducible, end-to-end data engineering platform built on the modern DE stack. Starting from an empty repo, eight sequential phases assemble infrastructure, synthetic data, CDC capture, a Bronze-Silver-Gold Iceberg lakehouse, dbt transformations, Airflow orchestration, and a Streamlit dashboard — each phase unblocking the next until a single `make setup` command starts the entire pipeline and a working dashboard is visible at localhost:8501.

## Milestone: v1.0 Full Build

**Goal:** Build the complete StreamCinema DE platform from first `docker-compose.yml` line to working business dashboard.
**Requirements covered:** 21 active requirements (INFRA-01/02, DATA-01/02/03, CDC-01/02/03/04, LAKE-01/02/03/04, DBT-01/02, ORCH-01/02/03, DASH-01/02/03, DOCS-01/02)
**Deferred:** OPT-01 (ClickHouse) — optional, out of v1.0 scope

---

## Phases

**Phase Numbering:**
- Integer phases (1–8): Planned v1.0 milestone work
- Decimal phases (N.1, N.2): Urgent insertions added via `/gsd:insert-phase`

- [x] **Phase 1: Infrastructure Foundation** — docker-compose stack with all 14 services healthy (completed 2026-03-21)
- [ ] **Phase 2: Synthetic Data Generators** — realistic data seeded into Postgres, MongoDB, and Kafka
- [x] **Phase 3: CDC Pipeline** — Debezium capturing Postgres WAL + MongoDB change streams into Kafka (completed 2026-03-22)
- [ ] **Phase 4: Bronze Layer Ingestion** — Spark Structured Streaming writing all 6 Kafka topics to Iceberg Bronze on MinIO
- [ ] **Phase 5: dbt Transformations** — dimensional model (SCD Type 2 dims + facts) in Silver, star schema marts in Gold via dbt-spark
- [x] **Phase 6: Airflow Orchestration** — daily dbt DAG, health-check DAG, and Iceberg maintenance DAG running (completed 2026-03-25)
- [x] **Phase 7: Streamlit Dashboard** — three-page analytics dashboard reading from Gold layer via DuckDB (completed 2026-03-27)
- [x] **Phase 8: Documentation & Polish** — README, architecture diagram, and one-command reproducibility verified (completed 2026-03-27)

---

## Phase Dependency Diagram

```mermaid
graph LR
    P1[Phase 1\nInfrastructure] --> P2[Phase 2\nData Generators]
    P1 --> P3[Phase 3\nCDC Pipeline]
    P2 --> P3
    P3 --> P4[Phase 4\nBronze Ingestion]
    P4 --> P5[Phase 5\ndbt Transforms]
    P5 --> P6[Phase 6\nAirflow Orch]
    P5 --> P7[Phase 7\nDashboard]
    P6 --> P8[Phase 8\nDocs & Polish]
    P7 --> P8
```

Text form: 1 → 2 → 3 → 4 → 5 → 6 → 8
                                  └→ 7 → 8

Phases 6 and 7 both depend on Phase 5 and converge at Phase 8.

---

## Phase Details

### Phase 1: Infrastructure Foundation
**Goal:** All 14 docker-compose services start, pass health checks, and reach healthy state with a single `make setup` command.
**Depends on:** Nothing (first phase)
**Requirements:** INFRA-01, INFRA-02
**Complexity:** M

**Key deliverables:**
- `docker-compose.yml` with all 14 services, explicit `depends_on: condition: service_healthy` chains
- Kafka health check (`kafka-topics.sh --list`), MinIO bucket init, MongoDB replica set init, JDBC-backed Iceberg REST catalog
- `Makefile` with `up`, `down`, `reset`, `seed`, `status`, `logs`, `connectors`, `setup`, `help` targets
- `make status` output showing all services healthy after `make setup`

**Success Criteria** (what must be TRUE):
  1. `make setup` completes without manual intervention and all services show healthy in `docker ps`
  2. MinIO console is reachable at localhost:9001 with `warehouse` bucket created
  3. Iceberg REST catalog (localhost:8181) responds to health check and uses JDBC backend (state survives container restart)
  4. Airflow web UI is reachable at localhost:8080
  5. `make help` lists all available targets with descriptions

**Plans:** 2/2 plans complete

Plans:
- [x] 01-01-PLAN.md — Docker Compose stack with all 14 services, env files, Postgres init SQL
- [x] 01-02-PLAN.md — Makefile with 9 targets, health check script, end-to-end verification

---

### Phase 2: Synthetic Data Generators
**Goal:** Realistic synthetic data at ~1M event scale is seeded into all three source systems (Postgres, MongoDB, Kafka) via a single `make seed` command, with Kafka events using real IDs from Postgres and MongoDB for referential consistency.
**Depends on:** Phase 1
**Requirements:** DATA-01, DATA-02, DATA-03
**Complexity:** S

**Key deliverables:**
- Python generator writing directly into Postgres `users`, `subscriptions`, `payments` tables (CDC captures the INSERTs via WAL)
- Python generator writing directly into MongoDB `films` collection (~10,000 documents; CDC captures via change streams)
- Python generator reading `user_id` pool from Postgres + `film_id` pool from MongoDB, then producing ~1M consistent events to `view_events` and `rating_events` Kafka topics
- Execution order enforced: DATA-01 → DATA-02 → DATA-03 (event generator depends on populated source DBs)
- All generators packaged as profile-gated `data-generator` docker-compose service (`--profile seed`)

**Success Criteria** (what must be TRUE):
  1. `make seed` completes and Postgres contains rows in all three tables (users, subscriptions, payments)
  2. MongoDB `films` collection contains ~10,000 documents with all required metadata fields
  3. Kafka topics `view_events` and `rating_events` contain messages verifiable via `kafka-console-consumer`
  4. All `user_id` values in Kafka events exist in Postgres `users`; all `film_id` values exist in MongoDB `films`
  5. Running `make seed` twice does not produce duplicate primary keys (idempotent or truncate-first)

**Plans:** 2 plans

Plans:
- [x] 02-01-PLAN.md — Postgres seed schema DDL, generators/ directory (Dockerfile, requirements.txt, films.json), docker-compose data-generator service config
- [x] 02-02-PLAN.md — seed.py implementation (three-stage generator), build and verify make seed end-to-end

---

### Phase 3: CDC Pipeline
**Goal:** Debezium captures all Postgres table changes and MongoDB film catalog changes and delivers them to pre-created Kafka topics in a unified message format consumable by a single Spark handler.
**Depends on:** Phase 1, Phase 2
**Requirements:** CDC-01, CDC-02, CDC-03, CDC-04
**Complexity:** M

**Key deliverables:**
- 6 Kafka topics pre-created with explicit partition counts (no auto-create)
- Debezium PostgreSQL connector with `pgoutput`, custom `UnifyDebeziumRecord` SMT, schema disabled
- Debezium MongoDB connector with `change_streams_update_full`, same SMT applied
- `UnifyDebeziumRecord` custom Kafka Connect SMT (`smt/`) — unified `{op, ts_ms, source, before, after}` format for both sources
- `make build-smt` — builds SMT JAR via Docker Maven (no local Maven required)
- `make connectors` — creates Postgres publication idempotently, then registers both connectors
- `make recreate-connectors [NAME=<connector>]` — delete + re-register one or all connectors

**Success Criteria** (what must be TRUE):
  1. Debezium connector status endpoint returns `RUNNING` for both connectors after `make connectors`
  2. Messages on all CDC topics match the unified format: top-level `op`, `ts_ms`, `source`; nested `before`/`after`
  3. Inserting a row into Postgres `users` produces `{"op":"c", "source":"users", "before":null, "after":{...}}` within seconds
  4. Updating a MongoDB film document produces `{"op":"u", "source":"films", "before":{...}, "after":{...}}`
  5. All 6 Kafka topics exist with the correct partition counts
  6. `make build-smt && make recreate-connectors` on a clean state produces correct messages without manual steps

**Plans:** 2/2 plans complete

Plans:
- [x] 03-01-PLAN.md — kafka-init service, Postgres publication SQL, Debezium connector JSON configs
- [x] 03-02-PLAN.md — register-connectors.sh script, Makefile connectors + test-connectors targets

---

### Phase 4: Bronze Layer Ingestion
**Goal:** Spark Structured Streaming continuously reads all 6 Kafka topics and durably writes raw messages into Iceberg Bronze tables on MinIO, with at-least-once delivery via Spark checkpointing.
**Depends on:** Phase 3
**Requirements:** LAKE-01, LAKE-02
**Complexity:** M

**Key deliverables:**
- 6 Bronze Iceberg tables with explicit Spark schemas (never inferred from JSON), partitioned by `_ingested_at` day
- Spark Structured Streaming application (`spark-streaming` service): one streaming query per topic, `processingTime("30 seconds")` trigger, `append` output mode
- Checkpoint locations at `s3a://warehouse/checkpoints/<topic>/` — enables resume after restart with no data loss
- Metadata columns on every Bronze row: `_kafka_offset`, `_kafka_partition`, `_ingested_at`, `_source_topic`
- CDC message schema: `op`, `ts_ms`, `source` (top-level) + `before`/`after` (nested structs per CDC-04 contract)
- All Bronze tables registered in JDBC-backed Iceberg REST catalog (state persists across restarts)

**Success Criteria** (what must be TRUE):
  1. After `make setup` + `make seed`, all 6 Bronze tables contain rows queryable via Spark SQL / Trino
  2. Bronze table rows include all 4 metadata columns with correct values
  3. Restarting the `spark-streaming` container resumes from Spark checkpoint (no data loss, minimal duplicates)
  4. DELETE events from CDC appear as rows with `op='d'`, `before={...}`, `after=null` in Bronze (raw CDC envelope — no `__deleted` column)

**Plans:** 1/2 plans executed

Plans:
- [x] 04-01-PLAN.md — Spark Structured Streaming Dockerfile, ingest.py (6 schemas + 6 queries), docker-compose + Makefile updates
- [x] 04-02-PLAN.md — Bronze smoke test script (test-bronze.sh/py) and Makefile test-bronze target

---

### Phase 5: dbt Transformations
**Goal:** dbt models apply dimensional modeling to transform Bronze raw data into a Silver dimensional model (dim_* SCD Type 2 + fact_*) and Gold star schema marts, with idempotent incremental strategies.
**Depends on:** Phase 4
**Requirements:** LAKE-03, LAKE-04, DBT-01, DBT-02
**Complexity:** L

**Key deliverables:**
- `profiles.yml` connecting dbt-spark to Spark Thrift Server with Iceberg catalog and `spark.sql.shuffle.partitions=8`
- **Staging layer** (`stg_*`): thin views on Bronze — type-cast, rename, filter `__op='d'` rows
- **Silver dimensions** (SCD Type 2): `dim_users`, `dim_films`, `dim_subscriptions` with `valid_from`, `valid_to`, `is_current`; `merge` incremental strategy, Iceberg format-version 2
- **Silver facts** (append-only): `fact_views`, `fact_ratings`, `fact_payments` with surrogate FK lookups to current dimension rows; `append` incremental strategy, partitioned by event date
- **Gold marts**: `mart_film_metrics`, `mart_viewing_trends`, `mart_regional_popularity` as daily-partitioned `table` materializations
- `dbt test` passing with not-null and unique constraints on Silver dimensions

**Success Criteria** (what must be TRUE):
  1. `dbt run --select staging.*` produces stg_* views without errors
  2. `dbt run --select silver.*` populates all 6 Silver tables; dim tables include `valid_from`, `valid_to`, `is_current` columns
  3. `dbt run --select gold.*` populates all 3 mart tables with data
  4. Running `dbt run` twice is idempotent — dimension row counts do not double; fact tables deduplicate correctly
  5. `dbt test` passes all not-null and unique constraints on Silver dimension primary/surrogate keys
  6. Silver facts reference dimension surrogate keys (FK relationship verifiable via dbt relationship tests)

**Plans:** 3/4 plans executed

Plans:
- [x] 05-01-PLAN.md — Shared Spark Docker image (Iceberg + dbt), spark-thrift service activation, dbt project scaffold, Makefile targets
- [x] 05-02-PLAN.md — 6 staging models (CDC + direct event) with sources.yml declaring Bronze tables
- [x] 05-03-PLAN.md — 3 SCD Type 2 dimension models + 3 append-only fact models + Silver schema.yml tests
- [ ] 05-04-PLAN.md — 3 Gold mart models (film metrics, viewing trends, regional popularity) + Gold schema.yml

---

### Phase 6: Airflow Orchestration
**Goal:** Three Airflow DAGs run on schedule — daily dbt batch run, 30-minute pipeline health check, and daily Iceberg maintenance — with retry logic and visible failure states in the Airflow UI.
**Depends on:** Phase 5
**Requirements:** ORCH-01, ORCH-02, ORCH-03
**Complexity:** M

**Key deliverables:**
- `dbt_batch_run` DAG: daily 00:00 UTC, Silver run → Gold run → dbt test, BashOperator with absolute dbt path, 2 retries
- `pipeline_health` DAG: every 30 minutes, checks Kafka consumer lag + Bronze table freshness + Debezium connector status
- `iceberg_maintenance` DAG: daily 02:00 UTC, expire snapshots + rewrite data files (Bronze) + remove orphan files (Sundays)
- dbt project bind-mounted into Airflow container at `/opt/airflow/dbt`

**Success Criteria** (what must be TRUE):
  1. All three DAGs appear in the Airflow UI and are not paused after deployment
  2. Manually triggering `dbt_batch_run` completes all tasks green (Silver → Gold → test)
  3. `pipeline_health` DAG marks tasks failed when Bronze tables have no new data in the last hour
  4. `iceberg_maintenance` DAG runs without errors and Bronze table file count decreases after compaction

**Plans:** 2/2 plans complete

Plans:
- [x] 06-01-PLAN.md — Docker socket + DAGs volume mounts, dbt_batch_run DAG, Makefile targets
- [x] 06-02-PLAN.md — pipeline_health DAG + iceberg_maintenance DAG

---

### Phase 7: Streamlit Dashboard
**Goal:** A three-page Streamlit dashboard at localhost:8501 displays live film ratings, viewing trends, and regional popularity by reading directly from Gold Iceberg tables via DuckDB.
**Depends on:** Phase 5
**Requirements:** DASH-01, DASH-02, DASH-03
**Complexity:** S

**Key deliverables:**
- Page 1: Top N films by average rating + ratings distribution histogram (source: `gold.mart_film_metrics`)
- Page 2: Daily/weekly view volume chart + most-watched films + device breakdown (source: `gold.mart_viewing_trends`)
- Page 3: Top films per country/region map or bar chart + regional view volume (source: `gold.mart_regional_popularity`)
- DuckDB iceberg extension configured with MinIO path-style S3 access (no Iceberg catalog required for reads)

**Success Criteria** (what must be TRUE):
  1. Dashboard loads at localhost:8501 without errors after `make setup`
  2. All three pages display charts populated with data (not empty states)
  3. Film ratings page shows a sortable top-N table and a 1-5 stars histogram
  4. Regional page shows per-country breakdown with more than one country represented

**Plans:** 2/2 plans complete

Plans:
- [x] 07-01-PLAN.md — Dashboard foundation: Dockerfile, docker-compose service, DuckDB utils, query helpers, smoke tests
- [x] 07-02-PLAN.md — Three Streamlit pages: Film Ratings, Viewing Trends, Regional Popularity with Plotly charts

---

### Phase 8: Documentation & Polish
**Goal:** The project is fully reproducible from a fresh clone — one command starts everything — and meets all DataTalks.Club course evaluation criteria with a complete README and architecture diagram.
**Depends on:** Phase 6, Phase 7
**Requirements:** DOCS-01, DOCS-02
**Complexity:** S

**Key deliverables:**
- `README.md` with one-command startup, prerequisites, service list with ports, UI endpoint URLs, reset/seed instructions
- Architecture data flow diagram (Mermaid embedded in README or PNG): sources → Debezium → Kafka → Spark Streaming → Bronze → dbt (dim/fact) → Silver → Gold marts → Streamlit
- `make setup` verified on a clean state (volumes removed) from repository clone
- `make status` screenshot or output showing all services healthy (for course submission)

**Success Criteria** (what must be TRUE):
  1. Cloning the repo and running `make setup` on a machine with Docker Desktop starts the full stack without any manual steps
  2. README documents all prerequisites (Docker Desktop version, RAM, ports) and all UI endpoints
  3. Architecture diagram shows every declared technology component with data flow direction
  4. `make status` shows all 14 services healthy (verifiable by course reviewer)

**Plans:** 2/2 plans complete

Plans:
- [x] 08-01-PLAN.md — README.md with all sections (intro, data, tech, quick start, services, architecture, how it works, project structure, commands) + Excalidraw architecture diagram with PNG export
- [x] 08-02-PLAN.md — Reproducibility verification (human checkpoint: make setup from clean state) + make status output in README

---

## Coverage Verification

All 20 active v1.0 requirements are mapped to exactly one phase. OPT-01 is deferred (not active scope).

| Requirement | Phase | Phase Name |
|-------------|-------|------------|
| INFRA-01 | 1 | Infrastructure Foundation |
| INFRA-02 | 1 | Infrastructure Foundation |
| DATA-01 | 2 | Synthetic Data Generators |
| DATA-02 | 2 | Synthetic Data Generators |
| DATA-03 | 2 | Synthetic Data Generators |
| CDC-01 | 3 | CDC Pipeline |
| CDC-02 | 3 | CDC Pipeline |
| CDC-03 | 3 | CDC Pipeline |
| LAKE-01 | 4 | Bronze Layer Ingestion |
| LAKE-02 | 4 | Bronze Layer Ingestion |
| LAKE-03 | 5 | dbt Transformations |
| LAKE-04 | 5 | dbt Transformations |
| DBT-01 | 5 | dbt Transformations |
| DBT-02 | 5 | dbt Transformations |
| ORCH-01 | 6 | Airflow Orchestration |
| ORCH-02 | 6 | Airflow Orchestration |
| ORCH-03 | 6 | Airflow Orchestration |
| DASH-01 | 7 | Streamlit Dashboard |
| DASH-02 | 7 | Streamlit Dashboard |
| DASH-03 | 7 | Streamlit Dashboard |
| DOCS-01 | 8 | Documentation & Polish |
| DOCS-02 | 8 | Documentation & Polish |

**Coverage: 20/20 active requirements mapped. 0 orphaned. OPT-01 deferred to post-v1.0.**

---

## Progress

**Execution Order:** 1 → 2 → 3 → 4 → 5 → 6 → 7 → 8
(Phases 6 and 7 both unblock after Phase 5; converge at Phase 8)

| Phase | Plans Complete | Status | Completed |
|-------|----------------|--------|-----------|
| 1. Infrastructure Foundation | 2/2 | Complete   | 2026-03-21 |
| 2. Synthetic Data Generators | 0/2 | Planned | - |
| 3. CDC Pipeline | 2/2 | Complete   | 2026-03-22 |
| 4. Bronze Layer Ingestion | 1/2 | In Progress|  |
| 5. dbt Transformations | 3/4 | In Progress|  |
| 6. Airflow Orchestration | 2/2 | Complete   | 2026-03-25 |
| 7. Streamlit Dashboard | 2/2 | Complete   | 2026-03-27 |
| 8. Documentation & Polish | 2/2 | Complete    | 2026-03-27 |
