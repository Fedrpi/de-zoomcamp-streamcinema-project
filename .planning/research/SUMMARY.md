# Research Summary — StreamCinema DE Platform

**Project:** StreamCinema DE Platform (DataTalks.Club Zoomcamp)
**Domain:** End-to-end Data Engineering — streaming ingestion, lakehouse, orchestration, dashboard
**Researched:** 2026-03-21
**Confidence:** MEDIUM (image versions marked [VERIFY]; core patterns HIGH)

---

## Executive Summary

The StreamCinema project is a full data engineering pipeline covering CDC capture from two operational databases (PostgreSQL + MongoDB), streaming ingestion via Kafka, a three-layer Iceberg lakehouse (Bronze / Silver / Gold) on MinIO, dbt transformations via Spark, Airflow orchestration, and a Streamlit dashboard — all running in a single docker-compose stack. This is a well-understood reference architecture for course projects: the components are individually battle-tested, and the main challenge is integration ordering and service health choreography, not algorithmic complexity.

The recommended implementation strategy follows a strict bottom-up build order: get durable infrastructure running and verified before layering data flows. The most important decisions already made: **dbt-spark** (not dbt-duckdb, which cannot write Iceberg), **Spark Structured Streaming** for Bronze ingestion (reuses existing Spark cluster, no separate Python consumer), and **JDBC-backed Iceberg catalog** from day one (in-memory default loses all metadata on restart).

Synthetic data generators write **directly into PostgreSQL and MongoDB** (so Debezium CDC captures the INSERTs); the Kafka event generator reads IDs from both databases to ensure referential consistency (`user_id` from Postgres, `film_id` from MongoDB).

The dbt layer applies **dimensional modeling**: SCD Type 2 dimensions (`dim_users`, `dim_films`, `dim_subscriptions`) + append-only facts (`fact_views`, `fact_ratings`, `fact_payments`) in Silver; star schema aggregation marts in Gold (`mart_film_metrics`, `mart_viewing_trends`, `mart_regional_popularity`).

The primary risks are infrastructure ordering race conditions (MongoDB replica set init, Kafka readiness before Debezium), Spark Streaming checkpoint management, and course evaluation requirements that every declared component be demonstrably running.

---

## Key Technology Decisions

These are the non-obvious choices where the wrong option would cause significant rework.

| Decision | Chosen | Rejected | Why |
|----------|--------|----------|-----|
| dbt adapter | `dbt-spark` + Spark Thrift Server | `dbt-duckdb` | dbt-duckdb is read-only on Iceberg; cannot write Silver/Gold |
| dbt adapter | `dbt-spark` | `dbt-trino` | Trino loses Iceberg maintenance capability; valid but adds a service |
| Bronze ingestion | Spark Structured Streaming | Python micro-batch (confluent-kafka) | Reuses existing Spark cluster; native Iceberg sink; checkpointing built-in |
| Iceberg catalog | `tabulario/iceberg-rest` + JDBC backend | Hive Metastore | Hive is heavyweight; in-memory default loses state on restart |
| Iceberg catalog | REST Catalog | Nessie | Nessie branching features are unneeded; adds complexity |
| Kafka mode | KRaft (no Zookeeper) | Zookeeper mode | Kafka 3.3+ KRaft is production-stable; removes one service |
| Kafka image | `bitnami/kafka:3.7` | `confluentinc/cp-kafka` | Confluent Platform pulls in Schema Registry + ksqlDB (unused RAM) |
| CDC plugin (PG) | `pgoutput` | `wal2json` | pgoutput is native to Postgres 10+; no extra install needed |
| Streamlit reads | DuckDB iceberg extension | PyIceberg + Spark | No catalog required for reads; simpler, faster for analytics |
| Airflow executor | LocalExecutor | CeleryExecutor | No Redis/Celery overhead for single-machine dev |
| Airflow + dbt | BashOperator | KubernetesPodOperator / Cosmos | Simpler; dbt project bind-mounted into Airflow container |
| Bronze schema | Explicit Spark schema | Schema inference | Inference breaks on NULL CDC fields; explicit schema enforces types |
| Bronze partitioning | Day on `_ingested_at` | Day on event timestamp | dbt Silver filters by ingestion time; event-time partitioning scatters CDC replays |
| Silver modeling | Dimensional (SCD Type 2 dims + facts) | Flat cleaned tables | Enables proper star schema in Gold; FK integrity; course shows data modeling skills |
| Data generators | Write directly to Postgres + MongoDB | Generate files | CDC captures live DB writes; Kafka event generator reads IDs from DBs for consistency |

---

## Full Service Inventory

~14 services. Recommended Docker Desktop RAM allocation: **8–12 GB minimum**.

| Service | Image | Role | Notes |
|---------|-------|------|-------|
| `kafka` | `bitnami/kafka:3.7` | Message broker | KRaft mode; no Zookeeper |
| `postgres` | `postgres:16` | OLTP source + Airflow DB + Iceberg catalog DB | 3 databases: `streamcinema`, `airflow`, `iceberg_catalog` |
| `mongodb` | `mongo:7.0` | Film catalog source | Must start with `--replSet rs0` |
| `minio` | `minio/minio:latest` | Local S3 object storage | Ports 9000 (API), 9001 (console) |
| `minio-init` | `minio/mc` | Create S3 buckets | Runs once, exits; creates `warehouse`, `bronze`, `silver`, `gold` |
| `mongo-init` | `mongo:7.0` | Replica set init | Runs `rs.initiate()`; must complete before Debezium starts |
| `debezium` | `debezium/connect:2.7` | CDC Postgres+Mongo → Kafka | REST API on port 8083; connectors registered via `make connectors` |
| `iceberg-rest` | `tabulario/iceberg-rest:latest` | Iceberg REST catalog | JDBC backend via Postgres; port 8181 |
| `spark-thrift` | `apache/spark:3.5` | SQL engine for dbt | Requires Iceberg JAR + AWS bundle JARs on classpath |
| `airflow-init` | `apache/airflow:2.9-python3.11` | DB migration + admin user | Runs `airflow db init`, then exits |
| `airflow-web` | `apache/airflow:2.9-python3.11` | Airflow web UI | Port 8080 |
| `airflow-sched` | `apache/airflow:2.9-python3.11` | Scheduler + LocalExecutor | Executes tasks as subprocesses |
| `spark-streaming` | custom `apache/spark:3.5` | Spark Structured Streaming: Kafka → Iceberg Bronze | 6 streaming queries (one per topic); `processingTime("30 seconds")`; S3 checkpoints |
| `streamlit` | custom `python:3.11-slim` | Analytics dashboard | Reads Gold Iceberg via DuckDB iceberg extension |

**Optional (profile-gated):**

| Service | Image | Role |
|---------|-------|------|
| `data-generator` | custom `python:3.11-slim` | Seeds ~1M synthetic events; only runs with `--profile seed` |

---

## Critical Implementation Notes

The top 10 things to get right. Each has caused project failures in similar stacks.

1. **JDBC backend on iceberg-rest from day one.** Default in-memory catalog loses all table metadata on `docker-compose restart`. Configure `CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog` pointing at `postgres:5432/iceberg_catalog` before writing any data.

2. **MongoDB must be a replica set before Debezium starts.** `mongo-init` runs `rs.initiate()` and must complete (`service_completed_successfully`) before `debezium` starts. Without this, the MongoDB connector registers but captures nothing and fails silently.

3. **PostgreSQL WAL must be configured for logical replication.** Start Postgres with `postgres -c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10`. If this is missing, Debezium starts and immediately fails.

4. **Kafka healthcheck required before Debezium.** Use `kafka-topics.sh --bootstrap-server localhost:9092 --list` as the healthcheck. Debezium must `depends_on: kafka: condition: service_healthy` or it will race and crash.

5. **MinIO requires path-style access everywhere.** Set `s3.path-style-access=true` (PyIceberg), `spark.hadoop.fs.s3a.path.style.access=true` (Spark/dbt), `s3_url_style='path'` (DuckDB). Virtual-hosted style is AWS-specific and will produce cryptic 403 or NoSuchBucket errors.

6. **Iceberg format-version 2 required for dbt merge.** All incremental dbt models using `merge` strategy must set `table_properties={'format-version': '2'}`. Format v1 is append-only; MERGE will fail at runtime.

7. **Pin `apache-iceberg>=0.6.0` and pin the iceberg-rest image tag.** PyIceberg's maintenance fluent API changed significantly across 0.4→0.5→0.6. The iceberg-rest `latest` tag can break catalog metadata format on `docker-compose pull`. Pin both.

8. **Run daily Airflow compaction on Bronze tables.** 500-message micro-batches produce ~2,000 tiny (~10 KB) Parquet files per topic per day. Without `rewrite_data_files()`, dbt Silver queries slow down progressively. PyIceberg compaction runs in-process, no Spark needed.

9. **dbt must be installed in the Airflow container with absolute path.** `dbt: command not found` is the most common Airflow task failure. Install dbt in the image and call it as `/home/airflow/.local/bin/dbt run` in BashOperator. Set `retries=2` on all dbt tasks for Spark Thrift Server warm-up.

10. **CDC DELETE events produce NULL rows in Bronze.** With the ExtractNewRecordState SMT, DELETE operations set all `after.*` fields to NULL. Bronze schema must allow NULLs on all non-key columns. Silver models must explicitly handle `__op = 'd'` rows or dbt `not_null` tests will fail.

---

## Phase-by-Phase Risk Notes

| Phase | Description | Key Pitfalls | One-Line Risk |
|-------|-------------|-------------|---------------|
| 1 | Infrastructure | P19, P20, P21, P2 | Stack startup order is the hardest part; get health checks right before writing any code |
| 2 | Synthetic Data Generators | P22, P3 | Use `--profile seed` to gate generator; pre-create Kafka topics explicitly to avoid auto-create races |
| 3 | CDC (Debezium) | P1, P2, P4, P5 | WAL config + MongoDB init + DELETE NULL handling must all be solved before any downstream work |
| 4 | Bronze Ingestion | P6, P7, P8, P10 | JDBC catalog + path-style S3 + pinned PyIceberg version = three independent failure modes |
| 5 | dbt Transformations | P9, P11, P12, P13, P14 | format-version 2 and shuffle.partitions=8 must be set before first `dbt run` or output is corrupt |
| 6 | Airflow Orchestration | P15, P16, P17, P18 | LocalExecutor requires Postgres backend; dbt path in BashOperator fails silently |
| 7 | Dashboard | P10 | DuckDB path-style access must match MinIO config; no other major risks at this phase |
| 8 | Docs & Polish | P23, P24, P25 | Course evaluation: one-command startup + architecture diagram + all services demonstrably running |

---

## Implications for Roadmap

The 8-phase structure proposed in the project brief is correct and matches the dependency graph. The ordering is enforced by hard technical dependencies, not preference.

### Phase 1: Infrastructure
**Rationale:** Everything else depends on Kafka, Postgres, MongoDB, MinIO, and the Iceberg catalog being healthy. No data flow is possible without this foundation.
**Critical work:** Startup dependency chain in docker-compose with `service_healthy` conditions; Kafka health check; MinIO bucket init; MongoDB replica set; JDBC catalog backend.
**Research flag:** Standard patterns — no additional research needed. See ARCHITECTURE.md section 1.

### Phase 2: Synthetic Data Generators
**Rationale:** CDC and streaming pipelines require source data to exist. Generators must be working before Debezium or Bronze consumers can be verified.
**Critical work:** Profile-gated `data-generator` service; Postgres DDL via `docker-entrypoint-initdb.d`; Kafka topic pre-creation.
**Research flag:** Standard patterns — no additional research needed.

### Phase 3: CDC (Debezium)
**Rationale:** CDC must be proven end-to-end (events flowing into Kafka topics) before the Bronze consumer is built.
**Critical work:** PostgreSQL WAL config; pgoutput plugin; MongoDB change streams; ExtractNewRecordState SMT; DELETE NULL handling.
**Research flag:** Standard patterns — connector JSON configs are in INTEGRATION.md. Verify Debezium 2.x / Kafka 3.x compatibility.

### Phase 4: Bronze Ingestion
**Rationale:** Raw data must land in Iceberg before dbt can reference it as a source.
**Critical work:** PyIceberg schema definition (never infer); micro-batch consumer loop; partition on `_ingested_at`; JDBC catalog connection.
**Research flag:** Standard patterns — consumer code skeleton is in INTEGRATION.md.

### Phase 5: dbt Transformations
**Rationale:** Silver/Gold models require Bronze data to exist and the Spark Thrift Server to be configured.
**Critical work:** `profiles.yml` with all Spark catalog settings; format-version 2; `shuffle.partitions=8`; merge strategy for CDC tables; append strategy for event tables.
**Research flag:** May need research on dbt-spark version compatibility with Spark 3.5 + Iceberg at planning time.

### Phase 6: Airflow Orchestration
**Rationale:** Airflow wraps and schedules the dbt pipeline and Iceberg maintenance. Must come after dbt is working manually.
**Critical work:** LocalExecutor + Postgres backend; dbt BashOperator with absolute path; maintenance DAG (expire snapshots + compaction + orphan removal); retry logic.
**Research flag:** Standard patterns — see ARCHITECTURE.md section 2 and INTEGRATION.md section 4.

### Phase 7: Dashboard
**Rationale:** Streamlit reads from Gold layer; requires Gold tables to be populated by dbt.
**Critical work:** DuckDB iceberg extension with path-style S3 config; connect to MinIO directly (no catalog required for reads).
**Research flag:** Standard patterns — DuckDB snippet is in STACK.md section 12.

### Phase 8: Docs & Polish
**Rationale:** Course evaluation criteria require specific deliverables regardless of technical completeness.
**Critical work:** One-command `make setup`; architecture data flow diagram; `make status` showing all services healthy; README prerequisites section.
**Research flag:** No research needed — see PITFALLS.md P23–P25 for exact reviewer checklist.

### Phase Ordering Rationale

- Phases 1–4 are strictly ordered by technical dependency: you cannot ingest before infrastructure exists, cannot transform before ingestion exists.
- Phases 5–6 (dbt → Airflow) must be in this order because Airflow orchestrates dbt; the reverse requires testing a DAG before knowing dbt works manually.
- Phase 7 (Dashboard) is intentionally late — it is the simplest phase technically and acts as integration smoke-test for the full pipeline.
- Phase 8 (Docs) is last because it requires all other phases to be demonstrably working.

---

## Confidence Assessment

| Area | Confidence | Notes |
|------|------------|-------|
| Core Architecture | HIGH | docker-compose single-network pattern is well-established; startup ordering is deterministic |
| Debezium CDC | HIGH | Official Debezium docs; connector configs verified against known-working patterns |
| Iceberg + REST Catalog | MEDIUM | tabulario/iceberg-rest JDBC backend pattern is community-confirmed; specific env var names may drift with image updates |
| dbt-spark + Iceberg | MEDIUM | dbt-spark + Spark 3.5 + Iceberg is a supported combination, but JAR versions require verification at implementation time |
| PyIceberg maintenance API | MEDIUM | Confirmed for 0.6.x; API changed significantly from 0.5.x — must pin version |
| Image versions | LOW | All marked [VERIFY] — bitnami/kafka, debezium/connect, apache/spark tags should be confirmed against current releases |
| Airflow + dbt BashOperator | HIGH | Standard pattern; well-documented path issues and fixes |
| DuckDB Iceberg reads | MEDIUM | DuckDB iceberg extension was GA as of late 2024; verify extension name and S3 config params against current DuckDB version |

**Overall confidence:** MEDIUM — patterns are correct; specific image versions and JAR coordinates need verification at implementation start.

---

## Open Questions

Items that must be verified before or during implementation. Do not assume these are resolved.

| # | Question | Phase | How to Resolve |
|---|----------|-------|----------------|
| 1 | Is `debezium/connect:3.x` GA? Current research uses `2.7` | Phase 3 | Check hub.docker.com/r/debezium/connect at build time |
| 2 | Exact Spark 3.5 JAR coordinates for Iceberg + AWS bundle | Phase 5 | Check `apache/spark:3.5` default classpath; may need `--jars` flag or custom image |
| 3 | `tabulario/iceberg-rest` JDBC env var exact names | Phase 1 | Test against a pinned image version; `CATALOG_URI` vs `CATALOG_JDBC_URI` has changed across releases |
| 4 | Pin `tabulario/iceberg-rest` to a specific tag | Phase 1 | Check tags on Docker Hub before writing docker-compose |
| 5 | `dbt source freshness` works with dbt-spark + Iceberg via SparkSQL | Phase 5 | Run `dbt compile` against Bronze source after Phase 4 is working |
| 6 | PyIceberg 0.6.x `create_table_if_not_exists` signature | Phase 4 | Verify at implementation; API changed between minor versions |
| 7 | MongoDB ObjectId `{"$oid": "..."}` handling in Bronze consumer or dbt Silver | Phase 3–4 | Decide at Phase 3: unwrap in consumer JSON parsing or handle in dbt Silver as string |
| 8 | Airflow 2.9 vs 2.10 — which is current stable | Phase 6 | Check hub.docker.com/r/apache/airflow at build time |
| 9 | `confluent-kafka` Python version compatibility with `python:3.11-slim` | Phase 4 | Verify wheel availability; may need build tools in image |

---

## Sources

### Primary (HIGH confidence — official docs / stable patterns)
- Debezium official docs — PostgreSQL and MongoDB connector configuration, SMT documentation
- Apache Kafka documentation — KRaft mode, healthcheck patterns
- Apache Iceberg spec — format-version 2, row-level operations
- Airflow documentation — LocalExecutor, BashOperator, Postgres backend requirement

### Secondary (MEDIUM confidence — community consensus)
- `tabulario/iceberg-rest` Docker Hub + GitHub — JDBC backend configuration
- dbt-spark adapter documentation — Thrift Server connection, incremental strategies
- PyIceberg 0.6.x changelog — maintenance API (expire_snapshots, rewrite_data_files fluent builder)
- DuckDB iceberg extension documentation — S3 path-style config

### Tertiary (LOW confidence — inferred / needs verification)
- Specific image tags (`bitnami/kafka:3.7`, `debezium/connect:2.7`, `apache/spark:3.5`, `apache/airflow:2.9`) — correct at research time; verify before first `docker-compose pull`
- Spark JAR coordinates for Iceberg — must be confirmed against chosen Spark image version

---

*Research completed: 2026-03-21*
*Ready for roadmap: yes*
