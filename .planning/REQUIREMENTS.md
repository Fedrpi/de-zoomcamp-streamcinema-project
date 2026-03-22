# Requirements: StreamCinema DE Platform v1.0

**Milestone:** v1.0 Full Build
**Status:** Updated 2026-03-22 (CDC-04 added, CDC-01/02/INFRA-02 revised)
**Total:** 23 requirements (21 active + 1 optional + 1 future)

---

## INFRA — Infrastructure

### INFRA-01: Single-command startup
Platform starts with `docker-compose up -d` (or `make setup`). All 14 services reach healthy state without manual intervention.

**Services included:**
| Service | Image | Purpose |
|---------|-------|---------|
| kafka | `bitnami/kafka:3.7` | Message broker (KRaft, no Zookeeper) |
| postgres | `postgres:16` | OLTP source + Airflow DB + Iceberg catalog DB |
| mongodb | `mongo:7.0` | Film catalog source |
| minio | `minio/minio` | Local S3 |
| minio-init | `minio/mc` | Bucket creation (exits after init) |
| mongo-init | `mongo:7.0` | `rs.initiate()` (exits after init) |
| debezium | `debezium/connect:2.7` | CDC Postgres+Mongo→Kafka |
| iceberg-rest | `tabulario/iceberg-rest` | Iceberg REST catalog (JDBC-backed via Postgres) |
| spark-thrift | `apache/spark:3.5` | Query engine for dbt-spark |
| airflow-init | `apache/airflow:2.9-python3.11` | Airflow DB init (exits after init) |
| airflow-web | `apache/airflow:2.9-python3.11` | Web UI (port 8080) |
| airflow-sched | `apache/airflow:2.9-python3.11` | Scheduler (LocalExecutor) |
| spark-streaming | custom `apache/spark:3.5` | Spark Structured Streaming: Kafka→Iceberg Bronze |
| streamlit | custom `python:3.11-slim` | Dashboard (port 8501) |

**Startup ordering enforced via `condition: service_healthy`:**
minio → minio-init → iceberg-rest
postgres → airflow-init → airflow-web, airflow-sched
postgres → iceberg-rest
mongodb → mongo-init → debezium
kafka → debezium
kafka + iceberg-rest → spark-streaming

**Acceptance:** `make status` shows all services healthy after `make setup`.

**Phase:** 1 (Infrastructure Foundation)

---

### INFRA-02: Makefile convenience targets
```
make up                   # docker-compose up -d
make down                 # docker-compose down
make reset                # docker-compose down -v && make up  (destroys volumes)
make seed                 # run data generator (docker-compose --profile seed up data-generator)
make status               # docker-compose ps
make logs                 # docker-compose logs -f (optionally: make logs SERVICE=kafka)
make connectors           # register Debezium connectors via REST API
make recreate-connectors  # delete + re-register all connectors (NAME=<name> for one)
make build-smt            # build UnifyDebeziumRecord SMT JAR via Docker Maven
make setup                # build-smt + up + wait + connectors (full first-time setup)
make help                 # self-documenting target list
```

**Phase:** 1 (Infrastructure Foundation)

---

## DATA — Synthetic Data Generation

### DATA-01: PostgreSQL data generator
Python script **writes directly into PostgreSQL** (not files) — Debezium captures the INSERTs via WAL:
- `users` (id, email, name, country, created_at) — ~100K rows
- `subscriptions` (id, user_id, tier, start_date, end_date, status) — ~150K rows
- `payments` (id, user_id, amount, currency, paid_at, status) — ~250K rows

Runs as docker-compose `data-generator` service with `profiles: ["seed"]`. Must complete before DATA-03 (provides `user_id` pool).

**Phase:** 2 (Synthetic Data Generators)

---

### DATA-02: MongoDB film catalog generator
Python script **writes directly into MongoDB** `films` collection — Debezium captures the inserts via change streams:
- Fields: title, genre, director, cast (array), country, year, duration_min, rating, description
- ~10,000 films (realistic catalog for a streaming service)

Must complete before DATA-03 (provides `film_id` pool).

**Phase:** 2 (Synthetic Data Generators)

---

### DATA-03: Kafka event stream generator
Python script produces events to Kafka topics using **real IDs from Postgres and MongoDB** to ensure referential consistency:
- Reads `user_id` pool from PostgreSQL `users` table
- Reads `film_id` pool from MongoDB `films` collection
- Produces to `view_events`: user_id, film_id, timestamp, progress_pct, device
- Produces to `rating_events`: user_id, film_id, stars (1-5), timestamp
- Scale: ~600K view events + ~400K rating events (~1M total)

**Dependency:** Runs after DATA-01 and DATA-02 (requires populated Postgres + MongoDB).

**Phase:** 2 (Synthetic Data Generators)

---

## CDC — Change Data Capture

### CDC-01: PostgreSQL CDC connector
Debezium captures PostgreSQL WAL changes and publishes to Kafka.

**Config requirements:**
- Plugin: `pgoutput` (native, no extra install)
- SMT: `UnifyDebeziumRecord` (custom — see CDC-04; replaces `ExtractNewRecordState`)
- Topics: `dbserver1.public.users`, `dbserver1.public.subscriptions`, `dbserver1.public.payments`
- Snapshot mode: `initial` (full snapshot on first connect, then streaming WAL)
- Schema in messages: disabled (`value.converter.schemas.enable: false`)
- Publication: `debezium_publication` pre-created idempotently by `register-connectors.sh`

**Postgres prerequisites:** `wal_level=logical`, dedicated `debezium` user with REPLICATION LOGIN.

**Phase:** 3 (CDC Pipeline)

---

### CDC-02: MongoDB CDC connector
Debezium captures MongoDB change stream events and publishes to Kafka.

**Config requirements:**
- `capture.mode: change_streams_update_full` (full document in `after` on updates)
- SMT: `UnifyDebeziumRecord` (custom — see CDC-04)
- Topic: `mongoserver1.streamcinema.films`
- Schema in messages: disabled (`value.converter.schemas.enable: false`)
- MongoDB must be in replica set mode (`--replSet rs0`, initialized before connector starts)

**Phase:** 3 (CDC Pipeline)

---

### CDC-04: Unified CDC message format
All CDC topics (Postgres and MongoDB) produce messages in an identical schemaless JSON format, enabling a single Spark handler for all sources.

**Message contract:**
```json
{
  "op":     "c" | "u" | "d" | "r",
  "ts_ms":  <epoch ms>,
  "source": "<table or collection name>",
  "before": { ...fields... } | null,
  "after":  { ...fields... } | null
}
```

**Field semantics per operation:**

| op | before | after |
|----|--------|-------|
| `c` (insert) | null | new record |
| `u` (update) | old record | new record |
| `d` (delete) | old record | null |
| `r` (snapshot) | null | record |

**Implementation:** `com.streamcinema.smt.UnifyDebeziumRecord` Kafka Connect SMT (`smt/` directory). Built via `make build-smt` (Docker Maven, no local Maven required). JAR mounted into Debezium container at `/kafka/connect/streamcinema-smt/`.

**MongoDB specifics:** `_id.$oid` renamed to `id` (string); arrays preserved as-is.

**Downstream contract:** Phase 4 Bronze ingestion reads `op`, `ts_ms`, `source` as top-level fields and deserialises `before`/`after` as nested structs. No `__deleted`, `__op`, or `__source_ts_ms` fields.

**Phase:** 3 (CDC Pipeline)

---

### CDC-03: Kafka topic pre-creation
All Kafka topics pre-created with explicit partition counts (do not rely on auto-create):

| Topic | Partitions | Purpose |
|-------|-----------|---------|
| `dbserver1.public.users` | 1 | Postgres users CDC |
| `dbserver1.public.subscriptions` | 1 | Postgres subscriptions CDC |
| `dbserver1.public.payments` | 1 | Postgres payments CDC |
| `mongoserver1.streamcinema.films` | 1 | MongoDB films CDC |
| `view_events` | 3 | Direct view event stream |
| `rating_events` | 3 | Direct rating event stream |

**Phase:** 3 (CDC Pipeline)

---

## LAKE — Datalakehouse

### LAKE-01: S3/Iceberg Bronze layer
Raw Kafka messages stored as Iceberg tables on MinIO (`s3://warehouse/bronze/`).

**Tables:**
- `bronze.users_raw`
- `bronze.subscriptions_raw`
- `bronze.payments_raw`
- `bronze.films_raw`
- `bronze.view_events_raw`
- `bronze.rating_events_raw`

**Design:**
- Explicit Iceberg schemas (never infer from JSON)
- Partitioned by `_ingested_at` day (not event timestamp)
- Metadata columns: `_kafka_offset`, `_kafka_partition`, `_ingested_at`, `_source_topic`
- Compression: Snappy

**Phase:** 4 (Bronze Layer Ingestion)

---

### LAKE-02: Kafka→Bronze via Spark Structured Streaming
Spark Structured Streaming job (`spark-streaming` service) reads all 6 Kafka topics and writes to Bronze Iceberg tables. Uses the existing Spark cluster — no separate Python consumer service.

**Design:**
- Framework: Spark Structured Streaming (Kafka source → Iceberg sink)
- Trigger: `processingTime("30 seconds")` micro-batch
- Output mode: `append`
- Checkpoint location: `s3a://warehouse/checkpoints/<topic>/` (ensures at-least-once delivery)
- Schema: explicitly defined per topic (no schema inference from JSON)
- One streaming query per topic (6 queries in one Spark application)

**Advantages over Python consumer:**
- Reuses existing Spark infrastructure (no extra service)
- Iceberg Spark integration is native and battle-tested
- Checkpointing built-in (Kafka offset management automatic)
- Scales naturally if partition count increases

**Phase:** 4 (Bronze Layer Ingestion)

---

### LAKE-03: S3/Iceberg Silver layer
Cleaned, typed, and modeled Iceberg tables (`s3://warehouse/silver/`), populated by dbt. Applies **dimensional modeling** — entities become dimensions (SCD Type 2 where applicable), events become facts.

**Dimension tables (Silver):**
- `silver.dim_users` — SCD Type 2 (tracks subscription tier changes over time)
- `silver.dim_films` — SCD Type 2 (tracks metadata changes via CDC)
- `silver.dim_subscriptions` — current state + history

**Fact tables (Silver — cleaned events):**
- `silver.fact_views` — cleaned view events, typed, deduplicated
- `silver.fact_ratings` — cleaned rating events, typed, deduplicated
- `silver.fact_payments` — cleaned payment events

**Transformations per layer:**
- Type-casting (timestamps, decimals)
- Deduplication on primary key + `_ingested_at`
- NULL handling for CDC DELETE rows (`__op = 'd'`)
- SCD Type 2: `valid_from`, `valid_to`, `is_current` columns on dimension tables

**Phase:** 5 (dbt Transformations)

---

### LAKE-04: S3/Iceberg Gold layer
Business-ready **star schema** analytics tables (`s3://warehouse/gold/`), populated by dbt. Gold layer joins Silver fact + dimension tables.

**Fact tables (Gold):**
- `gold.fact_film_views` — enriched view events (joined with dim_films, dim_users)
- `gold.fact_ratings` — enriched rating events

**Aggregate/mart tables (Gold):**
- `gold.mart_film_metrics` — per-film: view count, avg progress, unique viewers, avg rating
- `gold.mart_viewing_trends` — daily/weekly trends by genre, device
- `gold.mart_regional_popularity` — film popularity by country/region

**Phase:** 5 (dbt Transformations)

---

## DBT — Transformations

### DBT-01: Bronze→Silver — Staging + Dimensional Models
dbt models applying **dimensional modeling techniques** to raw Bronze data.

**Layer 1 — Staging (stg_*):** thin cleaning layer on top of Bronze
- Cast types, rename columns to snake_case, drop internal metadata columns
- Filter `__op = 'd'` rows (DELETEs handled separately in SCD logic)
- Materialized as `view` (no storage cost)

**Layer 2 — Dimensions (dim_*) with SCD Type 2:**
```
dim_users:         user_id, email, country | valid_from, valid_to, is_current
dim_films:         film_id, title, genre, director, country, year | valid_from, valid_to, is_current
dim_subscriptions: subscription_id, user_id, tier, status | valid_from, valid_to, is_current
```
- CDC source tracked via `__op` and `__ts_ms` from Debezium
- `merge` incremental strategy, `unique_key=['surrogate_key']`, Iceberg format-version 2
- Surrogate key: `dbt_utils.generate_surrogate_key([natural_key, valid_from])`

**Layer 3 — Facts (fact_*) as append-only:**
```
fact_views:    surrogate view event, user_sk (FK→dim_users), film_sk (FK→dim_films), event_ts, progress_pct, device
fact_ratings:  surrogate rating event, user_sk, film_sk, stars, event_ts
fact_payments: surrogate payment event, user_sk, subscription_sk, amount, currency, paid_at
```
- `append` incremental strategy, partitioned by event date
- Surrogate key lookups: join `stg_*` events to current dimension row via `is_current=true`

**Phase:** 5 (dbt Transformations)

---

### DBT-02: Silver→Gold — Star Schema Marts
dbt models joining fact + dimension tables into dashboard-ready aggregates.

**Enriched facts (Gold):**
- `gold.fact_film_views` — view events enriched with film metadata (title, genre) and user metadata (country)
- `gold.fact_ratings` — rating events enriched with film + user metadata

**Aggregate marts (Gold):**
- `gold.mart_film_metrics` — per-film: view count, avg completion, unique viewers, avg rating, latest_rating
- `gold.mart_viewing_trends` — daily view volume by genre, device breakdown (pivot)
- `gold.mart_regional_popularity` — top films per country, view share by region

Materialized as `table` with daily partitions. `spark.sql.shuffle.partitions=8` set in Spark config.

**Phase:** 5 (dbt Transformations)

---

## ORCH — Orchestration

### ORCH-01: dbt batch run DAG
Airflow DAG runs dbt transformations on a schedule.

- Schedule: daily at 00:00 UTC
- Tasks: `dbt run --select silver.*` → `dbt run --select gold.*` → `dbt test`
- Implementation: BashOperator with absolute `dbt` path
- Retries: 2, retry_delay: 5 minutes
- dbt project bind-mounted into Airflow container at `/opt/airflow/dbt`

**Phase:** 6 (Airflow Orchestration)

---

### ORCH-02: Pipeline health monitoring DAG
Airflow DAG monitors pipeline health and surfaces failures.

- Schedule: every 30 minutes
- Checks: Kafka consumer lag, Bronze table freshness (`_ingested_at` within last hour), Debezium connector status (REST API)
- On failure: task marked failed (visible in Airflow UI)

**Phase:** 6 (Airflow Orchestration)

---

### ORCH-03: Iceberg maintenance DAG
Airflow DAG runs scheduled Iceberg maintenance operations.

- Schedule: daily at 02:00 UTC (after dbt completes)
- Operations via PyIceberg 0.6+ fluent API:
  - `expire_snapshots`: all tables, keep last 3 days / retain_last=3
  - `rewrite_data_files`: Bronze tables, target 128 MB files (daily)
  - `remove_orphan_files`: all tables (weekly, Sunday only)

**Phase:** 6 (Airflow Orchestration)

---

## DASH — Dashboard

### DASH-01: Film ratings analytics
Streamlit page showing:
- Top N films by average rating (sortable)
- Ratings distribution histogram (1-5 stars)
- Data source: `gold.mart_film_metrics` via DuckDB iceberg extension

**Phase:** 7 (Streamlit Dashboard)

---

### DASH-02: Viewing trends
Streamlit page showing:
- Daily/weekly view volume chart
- Most-watched films
- Device breakdown (mobile, desktop, TV, tablet)
- Data source: `gold.mart_viewing_trends`

**Phase:** 7 (Streamlit Dashboard)

---

### DASH-03: Regional popularity
Streamlit page showing:
- Top films per country/region (map or bar chart)
- Regional view volume distribution
- Data source: `gold.mart_regional_popularity`

**Phase:** 7 (Streamlit Dashboard)

---

## DOCS — Documentation

### DOCS-01: README
README includes:
- One-command startup (`make setup` or `docker-compose up`)
- Prerequisites (Docker Desktop ≥4.x, 8 GB RAM, ports used)
- Architecture overview (brief description of each layer)
- Service list with ports
- How to access UI endpoints (Airflow :8080, MinIO :9001, Streamlit :8501)
- How to reset / seed data

**Phase:** 8 (Documentation & Polish)

---

### DOCS-02: Architecture diagram
Data flow diagram showing: PostgreSQL + MongoDB + Kafka Producers → Debezium → Kafka → Spark Structured Streaming → Iceberg Bronze → dbt (Spark, dimensional model) → Silver (dim_* + fact_*) → Gold (mart_*) → Streamlit.

Format: Mermaid (embedded in README) or PNG.

**Phase:** 8 (Documentation & Polish)

---

## OPT — Optional

### OPT-01: ClickHouse serving layer
ClickHouse as optional query layer for Gold data marts. Include if it adds clear value without blocking delivery. Deferred from v1.0 scope unless explicitly re-prioritized.

---

## Future Requirements (v2+)

- Project Nessie branching for safe dbt experimentation on Iceberg branches
- Schema Registry (Avro) for production-grade Kafka serialization
- dbt source freshness alerts
- Real-time consumer lag monitoring dashboard

---

## Traceability: Requirements → Phases

| Phase | Phase Name | Requirements |
|-------|-----------|--------------|
| 1 | Infrastructure Foundation | INFRA-01, INFRA-02 |
| 2 | Synthetic Data Generators | DATA-01, DATA-02, DATA-03 |
| 3 | CDC Pipeline | CDC-01, CDC-02, CDC-03, CDC-04 |
| 4 | Bronze Layer Ingestion | LAKE-01, LAKE-02 |
| 5 | dbt Transformations | LAKE-03, LAKE-04, DBT-01, DBT-02 |
| 6 | Airflow Orchestration | ORCH-01, ORCH-02, ORCH-03 |
| 7 | Streamlit Dashboard | DASH-01, DASH-02, DASH-03 |
| 8 | Documentation & Polish | DOCS-01, DOCS-02 |

**Coverage:** 21/21 active requirements mapped. 0 unmapped. OPT-01 deferred.
