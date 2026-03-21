# Requirements: StreamCinema DE Platform v1.0

**Milestone:** v1.0 Full Build
**Status:** Defined 2026-03-21
**Total:** 22 requirements (20 active + 1 optional + 1 future)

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
| bronze-consumer | custom `python:3.11-slim` | Kafka→Iceberg Bronze writer |
| streamlit | custom `python:3.11-slim` | Dashboard (port 8501) |

**Startup ordering enforced via `condition: service_healthy`:**
minio → minio-init → iceberg-rest
postgres → airflow-init → airflow-web, airflow-sched
postgres → iceberg-rest
mongodb → mongo-init → debezium
kafka → debezium
kafka → bronze-consumer

**Acceptance:** `make status` shows all services healthy after `make setup`.

**Phase:** 1 (Infrastructure Foundation)

---

### INFRA-02: Makefile convenience targets
```
make up          # docker-compose up -d
make down        # docker-compose down
make reset       # docker-compose down -v && make up  (destroys volumes)
make seed        # run data generator (docker-compose --profile seed up data-generator)
make status      # docker-compose ps
make logs        # docker-compose logs -f (optionally: make logs SERVICE=kafka)
make connectors  # register Debezium connectors via REST API
make setup       # up + wait + seed + connectors (full first-time setup)
make help        # self-documenting target list
```

**Phase:** 1 (Infrastructure Foundation)

---

## DATA — Synthetic Data Generation

### DATA-01: PostgreSQL data generator
Python script generates realistic data for 3 tables at ~1M event scale:
- `users` (id, email, name, country, created_at)
- `subscriptions` (id, user_id, tier, start_date, end_date, status)
- `payments` (id, user_id, amount, currency, paid_at, status)

Runs as docker-compose `data-generator` service with `profiles: ["seed"]`.

**Phase:** 2 (Synthetic Data Generators)

---

### DATA-02: MongoDB film catalog generator
Python script populates `films` collection with metadata:
- Fields: title, genre, director, cast (array), country, year, duration_min, rating, description
- ~10,000 films (realistic catalog for a streaming service)

**Phase:** 2 (Synthetic Data Generators)

---

### DATA-03: Kafka event stream generator
Python script produces events to Kafka topics:
- `view_events`: user_id, film_id, timestamp, progress_pct, device
- `rating_events`: user_id, film_id, stars (1-5), timestamp
- Scale: ~1M total events across both topics

**Phase:** 2 (Synthetic Data Generators)

---

## CDC — Change Data Capture

### CDC-01: PostgreSQL CDC connector
Debezium captures PostgreSQL WAL changes and publishes to Kafka.

**Config requirements:**
- Plugin: `pgoutput` (native, no extra install)
- SMT: `ExtractNewRecordState` (flatten envelope, add `__op`, `__ts_ms`)
- Topics: `dbserver1.public.users`, `dbserver1.public.subscriptions`, `dbserver1.public.payments`
- Snapshot mode: `initial` (full snapshot on first connect, then streaming WAL)
- DELETE handling: `rewrite` mode (preserves DELETE events with NULL fields, adds `__deleted=true`)

**Postgres prerequisites:** `wal_level=logical`, dedicated `debezium` user with REPLICATION LOGIN.

**Phase:** 3 (CDC Pipeline)

---

### CDC-02: MongoDB CDC connector
Debezium captures MongoDB change stream events and publishes to Kafka.

**Config requirements:**
- `capture.mode: change_streams_update_full` (full document in `after` on updates)
- Topic: `mongoserver1.streamcinema.films`
- MongoDB must be in replica set mode (`--replSet rs0`, initialized before connector starts)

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

### LAKE-02: Kafka→Bronze consumer
Python service (`bronze-consumer`) continuously reads all 6 Kafka topics and writes to Bronze Iceberg tables.

**Design:**
- Library: `confluent-kafka` (not kafka-python)
- Pattern: micro-batch (500 messages or 30s timeout, whichever comes first)
- Commit: manual, after successful Iceberg `table.append()` → at-least-once delivery
- One consumer process per topic (6 processes total, or 6 threads in one container)
- PyArrow as intermediary for type enforcement

**Phase:** 4 (Bronze Layer Ingestion)

---

### LAKE-03: S3/Iceberg Silver layer
Cleaned and typed Iceberg tables (`s3://warehouse/silver/`), populated by dbt.

**Tables:** `silver.users`, `silver.subscriptions`, `silver.payments`, `silver.films`, `silver.view_events`, `silver.rating_events`

**Transformations:** type-casting, deduplication, NULL handling (CDC DELETE rows), timestamp normalization.

**Phase:** 5 (dbt Transformations)

---

### LAKE-04: S3/Iceberg Gold layer
Business-ready aggregated models (`s3://warehouse/gold/`), populated by dbt.

**Tables:** `gold.film_metrics`, `gold.viewing_trends`, `gold.regional_popularity`

**Phase:** 5 (dbt Transformations)

---

## DBT — Transformations

### DBT-01: Bronze→Silver models
dbt models transforming raw Bronze data to clean Silver.

**Strategy:**
- CDC tables (users, subscriptions, payments, films): `incremental` + `merge` strategy, `unique_key` on primary key, Iceberg format-version 2
- Event tables (view_events, rating_events): `incremental` + `append` strategy, partitioned by event date
- Filter `__op = 'd'` (DELETE) rows or handle explicitly per table
- Filter incrementally on `_ingested_at > MAX(_ingested_at) FROM this`

**Phase:** 5 (dbt Transformations)

---

### DBT-02: Silver→Gold models
dbt models producing final business analytics tables.

- **`gold.film_metrics`**: per-film view count, avg progress, unique viewers, avg rating — partitioned by report date
- **`gold.viewing_trends`**: daily/weekly view counts by genre, device breakdown
- **`gold.regional_popularity`**: film popularity by country/region, top films per region

Materialized as `table` with daily partitions. `spark.sql.shuffle.partitions=8` must be set.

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
- Data source: `gold.film_metrics` via DuckDB iceberg extension

**Phase:** 7 (Streamlit Dashboard)

---

### DASH-02: Viewing trends
Streamlit page showing:
- Daily/weekly view volume chart
- Most-watched films
- Device breakdown (mobile, desktop, TV, tablet)
- Data source: `gold.viewing_trends`

**Phase:** 7 (Streamlit Dashboard)

---

### DASH-03: Regional popularity
Streamlit page showing:
- Top films per country/region (map or bar chart)
- Regional view volume distribution
- Data source: `gold.regional_popularity`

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
Data flow diagram showing: PostgreSQL + MongoDB + Kafka Producers → Debezium → Kafka → Bronze Consumer → Iceberg Bronze → dbt (Spark) → Silver → Gold → Streamlit.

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
| 3 | CDC Pipeline | CDC-01, CDC-02, CDC-03 |
| 4 | Bronze Layer Ingestion | LAKE-01, LAKE-02 |
| 5 | dbt Transformations | LAKE-03, LAKE-04, DBT-01, DBT-02 |
| 6 | Airflow Orchestration | ORCH-01, ORCH-02, ORCH-03 |
| 7 | Streamlit Dashboard | DASH-01, DASH-02, DASH-03 |
| 8 | Documentation & Polish | DOCS-01, DOCS-02 |

**Coverage:** 20/20 active requirements mapped. 0 unmapped. OPT-01 deferred.
