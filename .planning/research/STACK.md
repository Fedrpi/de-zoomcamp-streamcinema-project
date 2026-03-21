# Technology Stack — StreamCinema DE Platform

**Researched:** 2026-03-21 | **Knowledge cutoff:** August 2025 | **Confidence:** MEDIUM (versions marked [VERIFY])

---

## 1. Apache Kafka + KRaft Mode

**Image:** `bitnami/kafka:3.7` [VERIFY latest 3.x tag]

**Decision: KRaft mode (no Zookeeper).** Kafka 3.3+ made KRaft production-stable. Removes one service from docker-compose.

**Why Bitnami:** follows upstream version tags, well-documented for local dev, runs non-root. Confluent Platform adds Schema Registry + ksqlDB (unused here, extra RAM).

---

## 2. Debezium Connect

**Image:** `debezium/connect:2.7` [VERIFY — check if 3.x is GA]

Bundles Kafka Connect runtime + all connectors. No separate plugin installation needed.

- Postgres: `pgoutput` plugin (native, no extra install, replaces `wal2json`)
- MongoDB: change streams API, requires replica set mode

---

## 3. PostgreSQL

**Image:** `postgres:16`

Requires `wal_level=logical`, `max_wal_senders=10`, `max_replication_slots=10`.

---

## 4. MongoDB

**Image:** `mongo:7.0`

Must start with `--replSet rs0`. Requires `rs.initiate()` via init container or healthcheck script before Debezium starts.

---

## 5. MinIO

**Image:** `minio/minio:latest` (date-based RELEASE tags)

Path-style access required (`s3.path-style-access=true`). S3 API on port 9000, console on 9001.

---

## 6. Iceberg REST Catalog

**Image:** `tabulario/iceberg-rest:latest` [VERIFY tag]

**Decision: REST Catalog** over Nessie (unneeded branching) or Hive Metastore (heavyweight).

Default uses in-memory backend — add JDBC backend (reuse Postgres, separate DB `iceberg_catalog`) for persistence across restarts.

---

## 7. dbt Adapter

**Decision: `dbt-spark` + Spark Thrift Server**

| Adapter | Iceberg Writes | Maintenance CALL | Verdict |
|---------|----------------|-----------------|---------|
| `dbt-spark` | Full | YES (via Spark) | RECOMMENDED |
| `dbt-trino` | Full | NO | Valid, loses maintenance |
| `dbt-duckdb` | Read-only | NO | Not ready for writes |

**Version:** `dbt-core>=1.8`, `dbt-spark>=1.8` [VERIFY]

---

## 8. Apache Spark (Thrift Server)

**Image:** `apache/spark:3.5` [VERIFY]

Query engine for dbt-spark. Requires Iceberg JAR + AWS bundle JARs. Set `spark.sql.shuffle.partitions=8` (avoids 200 tiny output files at default).

---

## 9. Apache Airflow

**Image:** `apache/airflow:2.9-python3.11` [VERIFY vs 2.10]

**Use LocalExecutor** (no Redis/Celery) for local dev. Packages: `apache-airflow-providers-apache-spark`, `apache-iceberg`.

---

## 10. Streamlit

Custom image:
```dockerfile
FROM python:3.11-slim
RUN pip install streamlit duckdb pyiceberg pandas
```
Version: `streamlit>=1.35` [VERIFY]

---

## 11. Python Kafka Client (Event Generator only)

Bronze ingestion now uses **Spark Structured Streaming** (not a Python consumer). `confluent-kafka` is used only in the synthetic event generator (DATA-03) to produce events to `view_events` and `rating_events` topics.

**Decision: `confluent-kafka`** over `kafka-python` (minimal maintenance since 2023, rebalancing issues). `confluent-kafka` wraps `librdkafka`, actively maintained.

---

## 12. Reading Iceberg from Streamlit

**Decision: DuckDB iceberg extension**

```python
import duckdb
con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg;")
con.execute("SET s3_endpoint='minio:9000'; SET s3_use_ssl=false; SET s3_url_style='path';")
df = con.execute("SELECT * FROM iceberg_scan('s3://warehouse/gold/film_ratings/')").df()
```

No catalog required for reads. Fast, simple, ideal for Streamlit analytics.

---

## Full Service Inventory

| Service | Image | Purpose |
|---------|-------|---------|
| kafka | `bitnami/kafka:3.7` | Message broker (KRaft) |
| postgres | `postgres:16` | OLTP source + Airflow DB + Iceberg catalog DB |
| mongodb | `mongo:7.0` | Film catalog source |
| minio | `minio/minio` | Local S3 |
| minio-init | `minio/mc` | Bucket creation |
| mongo-init | `mongo:7.0` | `rs.initiate()` |
| debezium | `debezium/connect:2.7` | CDC Postgres+Mongo→Kafka |
| iceberg-rest | `tabulario/iceberg-rest` | Iceberg REST catalog |
| spark-thrift | `apache/spark:3.5` | Query engine for dbt-spark |
| airflow-init | `apache/airflow:2.9-python3.11` | DB init |
| airflow-web | `apache/airflow:2.9-python3.11` | Web UI |
| airflow-sched | `apache/airflow:2.9-python3.11` | Scheduler |
| streamlit | custom `python:3.11-slim` | Dashboard |
| spark-streaming | custom `apache/spark:3.5` | Spark Structured Streaming: Kafka→Iceberg Bronze |

**~14 services.** Recommended RAM: 8–12 GB.
