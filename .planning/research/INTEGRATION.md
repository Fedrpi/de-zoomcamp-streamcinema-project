# Integration Patterns — StreamCinema DE Platform

**Researched:** 2026-03-21 | **Knowledge cutoff:** August 2025 | **Confidence:** MEDIUM

---

## 1. Kafka → Iceberg Bronze Ingestion

### Decision: Python micro-batch consumer (confluent-kafka + PyIceberg 0.6+)

Flink and Spark Streaming are overkill for a batch-first project. The correct approach: buffer messages and flush to Iceberg in micro-batches.

```python
# consumer/bronze_writer.py (pattern)
from confluent_kafka import Consumer
from pyiceberg.catalog import load_catalog
import pyarrow as pa, json

BATCH_SIZE = 500
BATCH_TIMEOUT_SEC = 30

catalog = load_catalog("rest", **{
    "uri": "http://iceberg-rest:8181",
    "s3.endpoint": "http://minio:9000",
    "s3.access-key-id": "minioadmin",
    "s3.secret-access-key": "minioadmin",
})
table = catalog.load_table("bronze.view_events_raw")
consumer = Consumer({
    "bootstrap.servers": "kafka:9092",
    "group.id": "bronze-consumer-view-events",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe(["view_events"])

buffer = []
while True:
    msg = consumer.poll(timeout=1.0)
    if msg is None:
        if buffer:
            table.append(pa.Table.from_pylist(buffer, schema=table.schema().as_arrow()))
            consumer.commit()
            buffer = []
        continue
    if not msg.error():
        buffer.append(json.loads(msg.value()))
    if len(buffer) >= BATCH_SIZE:
        table.append(pa.Table.from_pylist(buffer, schema=table.schema().as_arrow()))
        consumer.commit()
        buffer = []
```

**Key decisions:**
- Manual commit after successful Iceberg write → at-least-once delivery
- `table.append()` is atomic: writes Parquet then commits new snapshot
- PyArrow as intermediary enforces types at ingest time
- Batch 500 msgs / 30s: ~2,000 flushes per topic at 1M events; compaction later collapses them

### Explicit Bronze Schema (always define, never infer)

```python
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, LongType, TimestampType, FloatType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import DayTransform

schema = Schema(
    NestedField(1,  "event_id",         StringType(),    required=True),
    NestedField(2,  "user_id",          LongType(),      required=True),
    NestedField(3,  "film_id",          LongType(),      required=True),
    NestedField(4,  "event_ts",         TimestampType(), required=True),
    NestedField(5,  "progress_pct",     FloatType(),     required=False),
    NestedField(6,  "device",           StringType(),    required=False),
    NestedField(7,  "_kafka_offset",    LongType(),      required=False),
    NestedField(8,  "_kafka_partition", LongType(),      required=False),
    NestedField(9,  "_ingested_at",     TimestampType(), required=False),
    NestedField(10, "_source_topic",    StringType(),    required=False),
)

partition_spec = PartitionSpec(
    PartitionField(source_id=9, field_id=1000, transform=DayTransform(), name="ingest_day")
)

table = catalog.create_table_if_not_exists(
    "bronze.view_events_raw",
    schema=schema,
    partition_spec=partition_spec,
    properties={"write.parquet.compression-codec": "snappy"},
)
```

### Partitioning: Day on `_ingested_at` (not event timestamp)

dbt Silver jobs filter Bronze by ingestion time ("everything since last run"). Event-time partitioning would scatter CDC replays into historical partitions.

---

## 2. Debezium Message Format

### JSON Envelope (plain JSON, schemas.enable=false)

```json
{
  "before": null,
  "after": { "id": 42, "email": "alice@example.com", "subscription_tier": "premium" },
  "source": { "connector": "postgresql", "table": "users", "ts_ms": 1700000000123 },
  "op": "c",
  "ts_ms": 1700000000456
}
```

`op`: `c`=INSERT, `u`=UPDATE, `d`=DELETE, `r`=READ (snapshot)

### Use ExtractNewRecordState (Unwrap) SMT

Flattens envelope so `after.*` fields become top-level:

```json
{ "id": 42, "email": "alice@example.com", "subscription_tier": "premium", "__op": "c", "__ts_ms": 1700000000456 }
```

**No Schema Registry** — plain JSON sufficient for a local course project. Avro/Protobuf adds a container and serialization complexity for no benefit with controlled synthetic data.

### Kafka Connect Config: PostgreSQL CDC

```json
{
  "name": "postgres-cdc-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "debezium",
    "database.dbname": "streamcinema",
    "database.server.name": "dbserver1",
    "table.include.list": "public.users,public.subscriptions,public.payments",
    "plugin.name": "pgoutput",
    "slot.name": "debezium_slot",
    "publication.name": "debezium_pub",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "snapshot.mode": "initial",
    "decimal.handling.mode": "double",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.add.fields": "op,ts_ms,source.table",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "transforms.unwrap.drop.tombstones": "false"
  }
}
```

PostgreSQL prerequisites: `wal_level=logical`, `max_replication_slots>=4`.

```sql
CREATE USER debezium WITH REPLICATION LOGIN PASSWORD 'debezium';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
```

### Kafka Connect Config: MongoDB CDC

```json
{
  "name": "mongodb-cdc-connector",
  "config": {
    "connector.class": "io.debezium.connector.mongodb.MongoDbConnector",
    "mongodb.hosts": "rs0/mongodb:27017",
    "mongodb.name": "mongoserver1",
    "collection.include.list": "streamcinema.films",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "snapshot.mode": "initial",
    "capture.mode": "change_streams_update_full"
  }
}
```

`capture.mode: change_streams_update_full` — ensures `after` contains full document on updates. MongoDB `_id` ObjectIds serialized as `{"$oid": "..."}` — handle in consumer or dbt Silver.

---

## 3. dbt with Iceberg

### dbt profiles.yml for Spark Thrift Server + MinIO

```yaml
streamcinema:
  target: dev
  outputs:
    dev:
      type: spark
      method: thrift
      host: spark-thrift-server
      port: 10000
      user: spark
      schema: silver
      connect_retries: 5
      connect_timeout: 60
      server_side_parameters:
        spark.sql.catalog.iceberg: org.apache.iceberg.spark.SparkCatalog
        spark.sql.catalog.iceberg.type: rest
        spark.sql.catalog.iceberg.uri: http://iceberg-rest:8181
        spark.sql.catalog.iceberg.warehouse: s3a://warehouse/
        spark.sql.catalog.iceberg.s3.endpoint: http://minio:9000
        spark.sql.catalog.iceberg.s3.path-style-access: "true"
        spark.hadoop.fs.s3a.endpoint: http://minio:9000
        spark.hadoop.fs.s3a.access.key: minioadmin
        spark.hadoop.fs.s3a.secret.key: minioadmin
        spark.hadoop.fs.s3a.path.style.access: "true"
        spark.hadoop.fs.s3a.impl: org.apache.hadoop.fs.s3a.S3AFileSystem
        spark.sql.shuffle.partitions: "8"
```

### dbt Incremental Strategies

**CDC source tables → Silver: `merge` strategy**

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='user_id',
    file_format='iceberg',
    table_properties={'format-version': '2'}
) }}
SELECT id AS user_id, email, subscription_tier, __op AS cdc_op, _ingested_at
FROM {{ source('bronze', 'users_raw') }}
{% if is_incremental() %}
WHERE _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
{% endif %}
```

**Event tables → Silver: `append` strategy**

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='append',
    file_format='iceberg',
    partition_by=[{'field': 'event_date', 'data_type': 'date'}]
) }}
SELECT event_id, user_id, film_id, CAST(event_ts/1000 AS TIMESTAMP) AS event_ts,
       DATE(CAST(event_ts/1000 AS TIMESTAMP)) AS event_date, progress_pct, device
FROM {{ source('bronze', 'view_events_raw') }}
{% if is_incremental() %}
WHERE _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
{% endif %}
```

**Gold aggregations: `table` materialization** with daily partition.

---

## 4. Iceberg Maintenance via Airflow

### PyIceberg Maintenance API (0.6.x)

```python
from pyiceberg.catalog import load_catalog
from datetime import datetime, timedelta

catalog = load_catalog("rest", uri="http://iceberg-rest:8181", ...)
table = catalog.load_table("bronze.view_events_raw")

# Expire old snapshots
table.expire_snapshots() \
    .expire_older_than(datetime.now() - timedelta(days=3)) \
    .retain_last(3) \
    .execute()

# Compact small Parquet files (critical for Bronze micro-batch tables)
table.rewrite_data_files() \
    .target_file_size_bytes(128 * 1024 * 1024) \
    .execute()

# Remove orphaned files
table.remove_orphan_files().execute()
```

PyIceberg maintenance runs in-process — no Spark cluster needed. At 1M events, single-process compaction takes seconds per table.

### Recommended Schedule

| Operation | Schedule | Rationale |
|-----------|----------|-----------|
| `expire_snapshots` | Daily (02:00) | ~2,000 snapshots/day per Bronze table from micro-batches |
| `rewrite_data_files` | Daily (02:00) | 500-msg batches → ~2,000 tiny ~10 KB Parquet files per topic |
| `remove_orphan_files` | Weekly (Sunday) | Only needed for crashed writes; infrequent at 1M scale |

---

## 5. Iceberg Catalog for docker-compose

### Decision: `tabulario/iceberg-rest` + JDBC backend (Postgres)

```yaml
iceberg-rest:
  image: tabulario/iceberg-rest:latest
  ports:
    - "8181:8181"
  environment:
    - CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog
    - CATALOG_URI=jdbc:postgresql://postgres:5432/iceberg_catalog
    - CATALOG_JDBC_USER=iceberg
    - CATALOG_JDBC_PASSWORD=iceberg
    - CATALOG_WAREHOUSE=s3://warehouse/
    - CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO
    - CATALOG_S3_ENDPOINT=http://minio:9000
    - CATALOG_S3_PATH__STYLE__ACCESS=true
    - AWS_ACCESS_KEY_ID=minioadmin
    - AWS_SECRET_ACCESS_KEY=minioadmin
    - AWS_REGION=us-east-1
  depends_on:
    - minio
    - postgres
```

Reuse the existing Postgres container with a second database `iceberg_catalog`. Default in-memory backend loses all metadata on container restart — JDBC is required from day one.

---

## Open Questions for Implementation

1. **PyIceberg version**: Pin `apache-iceberg>=0.6.0`. Maintenance fluent builder API changed significantly between 0.4.x, 0.5.x, and 0.6.x.
2. **Debezium + Kafka version compatibility**: Debezium 2.x requires Kafka 3.x. Confirm image versions match.
3. **MongoDB rs.initiate() ordering**: Must complete before Debezium Connect starts. Use `depends_on: condition: service_healthy`.
4. **ExtractNewRecordState DELETE handling**: DELETE sets all `after.*` to NULL — Bronze schema must allow NULLs on non-key fields; dbt Silver must handle NULL rows.
5. **iceberg-rest image tag**: Pin to a specific version (not `latest`) for reproducibility.
6. **dbt source freshness**: Verify `dbt source freshness` works with dbt-spark + Iceberg Bronze via SparkSQL.
