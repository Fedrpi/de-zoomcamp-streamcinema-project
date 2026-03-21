# Common Pitfalls — StreamCinema DE Platform

**Researched:** 2026-03-21 | **Knowledge cutoff:** August 2025

---

## 1. Debezium Pitfalls

### P1: PostgreSQL WAL not configured for logical replication
**Symptom:** Debezium connector starts but immediately fails with "logical replication not enabled"
**Fix:** Set in `postgresql.conf` (or via docker-compose `command`):
```
wal_level = logical
max_wal_senders = 10
max_replication_slots = 10
```
Or via docker-compose:
```yaml
postgres:
  command: postgres -c wal_level=logical -c max_wal_senders=10 -c max_replication_slots=10
```

### P2: MongoDB not initialized as replica set before Debezium starts
**Symptom:** MongoDB connector registers successfully but captures no events; change streams fail silently
**Fix:** Use an init container that runs `rs.initiate()` and completes before Debezium starts. Use `depends_on: condition: service_completed_successfully` on the init container.

### P3: Kafka topic auto-create races
**Symptom:** Debezium starts before Kafka is fully ready, or topics with wrong partition counts are auto-created
**Fix:** Pre-create all expected topics with explicit partition counts in a `kafka-init` service. Set `auto.create.topics.enable=false` in Kafka to catch misconfigurations early.

### P4: DELETE events produce NULL rows in Bronze
**Symptom:** dbt Silver `NOT NULL` tests fail on CDC tables
**Fix:** With ExtractNewRecordState SMT, DELETE events set all `after.*` fields to NULL. Bronze schema must allow NULLs on all non-key columns. dbt Silver models must filter or handle `__op = 'd'` rows explicitly.

### P5: Replication slot accumulation
**Symptom:** Postgres disk fills up with WAL logs; `pg_replication_slots` shows unused slots
**Fix:** If Debezium crashes without cleanly releasing its slot, WAL accumulates indefinitely. During development, periodically run:
```sql
SELECT pg_drop_replication_slot('debezium_slot');
```
Or set `slot.drop.on.stop=true` in connector config (development only).

---

## 2. Iceberg Pitfalls

### P6: In-memory catalog loses all metadata on restart
**Symptom:** After `docker-compose restart`, all Iceberg tables are "not found"; Bronze consumer fails
**Fix:** Configure JDBC backend from day one (reuse Postgres with `iceberg_catalog` database). Never run production or demo data against the in-memory default.

### P7: Small files problem from micro-batch writes
**Symptom:** Bronze tables accumulate thousands of tiny Parquet files (~10 KB); dbt Silver queries are slow
**Fix:** Run daily `table.rewrite_data_files().target_file_size_bytes(128 * 1024 * 1024).execute()`. With 500-message batches at 1M events, each Bronze table produces ~2,000 small files before compaction.

### P8: PyIceberg API version mismatch
**Symptom:** `AttributeError` on maintenance methods or `create_table_if_not_exists`; ImportError on schema types
**Fix:** Pin `apache-iceberg>=0.6.0`. The fluent maintenance builder API and several schema types changed significantly between 0.4.x → 0.5.x → 0.6.x. Always verify against the installed version's changelog.

### P9: iceberg-rest image `latest` breaks on rebuild
**Symptom:** `docker-compose pull` updates iceberg-rest; catalog metadata format incompatible
**Fix:** Pin to a specific tag (e.g., `tabulario/iceberg-rest:0.1.0`). Never use `latest` in docker-compose for services that store metadata.

### P10: MinIO path-style access not set
**Symptom:** Iceberg writes fail with `S3Exception: Access Denied` or `NoSuchBucket` even with correct credentials
**Fix:** Set `s3.path-style-access=true` (PyIceberg), `spark.hadoop.fs.s3a.path.style.access=true` (Spark), `s3_url_style='path'` (DuckDB). MinIO requires path-style; virtual-hosted style is S3-specific.

---

## 3. dbt + Iceberg Pitfalls

### P11: `unique_key` merge fails on Iceberg format-version 1
**Symptom:** `dbt run` fails on incremental merge with "MERGE not supported"
**Fix:** Set `table_properties={'format-version': '2'}` in all incremental model configs. Iceberg v2 is required for row-level operations (MERGE, DELETE). v1 is append-only.

### P12: `spark.sql.shuffle.partitions` default (200) creates 200 tiny files
**Symptom:** Gold aggregation models produce 200 Parquet files of ~100 KB each
**Fix:** Set `spark.sql.shuffle.partitions=8` in Spark config or dbt `server_side_parameters`. For 1M events, 8 partitions is appropriate.

### P13: dbt source freshness broken on Bronze
**Symptom:** `dbt source freshness` reports all Bronze sources as stale
**Fix:** Use `_ingested_at` as `loaded_at_field` in `sources.yml`. Ensure the column exists with the correct name and is populated by the consumer. Verify SparkSQL can query the column via `dbt compile`.

### P14: dbt tests fail on CDC tables with NULLs
**Symptom:** `not_null` tests fail on `email`, `subscription_tier` etc. in Silver
**Fix:** Either filter out DELETE records in Silver models (`WHERE __op != 'd'`), or use `accepted_values` and `not_null` tests only on truly required fields (primary keys).

---

## 4. Airflow Pitfalls

### P15: SQLite backend breaks LocalExecutor concurrency
**Symptom:** DAG tasks queue but don't execute; scheduler logs show database lock errors
**Fix:** Use Postgres as Airflow backend even for local dev. Add `airflow` database to the existing Postgres container.

### P16: dbt BashOperator path issues
**Symptom:** `dbt: command not found` in Airflow task logs
**Fix:** dbt must be installed in the Airflow container image (add to `requirements.txt` mounted at startup, or build a custom image). The `PATH` in BashOperator may not include the Python virtualenv bin. Use absolute path: `/home/airflow/.local/bin/dbt run`.

### P17: Airflow connection strings in plain env vars
**Symptom:** Credentials visible in `docker inspect` or compose logs
**Fix:** For a course project, env vars are acceptable but set them in a `.env` file (gitignored). Use Airflow Connections UI or `airflow connections add` CLI for production patterns.

### P18: Missing retry logic on dbt tasks
**Symptom:** Transient Spark Thrift Server timeout fails the entire DAG permanently
**Fix:** Set `retries=2, retry_delay=timedelta(minutes=5)` on dbt BashOperator tasks. Spark Thrift Server may need warm-up time after a restart.

---

## 5. docker-compose Resource Pitfalls

### P19: Insufficient memory for the full stack
**Symptom:** Services OOM-killed; Kafka or Spark crash silently
**Expected baseline RAM:**

| Service | Baseline RAM |
|---------|-------------|
| kafka (KRaft) | ~500 MB |
| debezium connect | ~600 MB |
| spark-thrift-server | ~2 GB |
| airflow-scheduler | ~500 MB |
| airflow-webserver | ~300 MB |
| postgres | ~200 MB |
| mongodb | ~200 MB |
| minio | ~100 MB |
| iceberg-rest | ~200 MB |
| bronze-consumer | ~100 MB |
| streamlit | ~200 MB |
| **Total** | **~5 GB+** |

**Fix:** Allocate at least 8 GB to Docker Desktop. Set explicit memory limits in docker-compose to avoid one service starving others.

### P20: Debezium starts before Kafka health check passes
**Symptom:** Debezium container starts, immediately exits with "bootstrap failed"
**Fix:** Add Kafka healthcheck:
```yaml
kafka:
  healthcheck:
    test: ["CMD-SHELL", "kafka-topics.sh --bootstrap-server localhost:9092 --list || exit 1"]
    interval: 10s
    timeout: 10s
    retries: 10
    start_period: 30s
```
And make Debezium `depends_on: kafka: condition: service_healthy`.

### P21: MinIO bucket doesn't exist when services try to write
**Symptom:** Iceberg write fails with `NoSuchBucketException`
**Fix:** Run a `minio-init` service using `minio/mc` to create buckets before other services start:
```yaml
minio-init:
  image: minio/mc
  depends_on:
    minio:
      condition: service_healthy
  entrypoint: >
    /bin/sh -c "mc alias set local http://minio:9000 minioadmin minioadmin &&
    mc mb --ignore-existing local/warehouse &&
    mc mb --ignore-existing local/bronze &&
    mc mb --ignore-existing local/silver &&
    mc mb --ignore-existing local/gold"
  restart: "no"
```

### P22: Volume data persists between resets
**Symptom:** `docker-compose down && docker-compose up` reuses stale Kafka offsets or Debezium state
**Fix:** Use `docker-compose down -v` for a full reset (deletes named volumes). Document this in the Makefile `reset` target.

---

## 6. Course Evaluation Pitfalls

### P23: README missing one-command startup instructions
**Symptom:** Reviewer cannot start the project; fails reproducibility requirement
**Fix:** README must include verbatim `make setup` or `docker-compose up -d` as the first instruction. Include prerequisites (Docker Desktop version, RAM, port list).

### P24: Architecture diagram not present or too generic
**Symptom:** Reviewer penalizes for missing diagram
**Fix:** Include a data flow diagram showing: Sources → Debezium → Kafka → Bronze Consumer → Iceberg → dbt → Gold → Streamlit. Mermaid or draw.io are acceptable; even ASCII art is better than nothing.

### P25: Not all declared technologies are visible and running
**Symptom:** Partial score — reviewer can't verify a component works
**Fix:** Every component named in the README must be demonstrably running after `make setup`. Include a `make status` target that shows all services healthy. Consider a smoke-test script that verifies end-to-end data flow.

---

## Phase-Specific Warning Map

| Phase | Key Pitfalls |
|-------|-------------|
| 1 — Infrastructure | P19 (RAM), P20 (Kafka health), P21 (MinIO init), P2 (MongoDB replica set) |
| 2 — Synthetic Data | P22 (volume reset), P3 (topic pre-create) |
| 3 — CDC | P1 (WAL config), P2 (MongoDB init), P4 (DELETE NULLs), P5 (replication slots) |
| 4 — Bronze Ingestion | P6 (catalog persistence), P7 (small files), P8 (PyIceberg version), P10 (MinIO path-style) |
| 5 — dbt Transformations | P9 (image pinning), P11 (format-version 2), P12 (shuffle partitions), P13 (source freshness), P14 (NULL tests) |
| 6 — Airflow | P15 (SQLite), P16 (dbt path), P17 (credentials), P18 (retries) |
| 7 — Dashboard | P10 (DuckDB path-style) |
| 8 — Docs & Polish | P23 (README), P24 (diagram), P25 (all tech visible) |
