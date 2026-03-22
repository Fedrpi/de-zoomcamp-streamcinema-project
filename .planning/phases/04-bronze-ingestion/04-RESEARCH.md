# Phase 4: Bronze Layer Ingestion - Research

**Researched:** 2026-03-22
**Domain:** PySpark Structured Streaming, Apache Iceberg, Kafka source, MinIO (S3A), Docker custom image
**Confidence:** HIGH

---

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- **D-01:** CDC topics store full CDC envelope as-is: `op`, `ts_ms`, `source` as top-level; `before`/`after` as nested `STRUCT` columns per CDC-04 contract. Sub-schemas explicitly defined per topic from Phase 2 table definitions.
- **D-02:** Direct Kafka topics (`view_events`, `rating_events`) store all fields flat at top level — no CDC envelope, no wrapping.
- **D-03:** Schemas always defined explicitly in code (never inferred from JSON). `from_json()` with hardcoded `StructType` schema per topic.
- **D-04:** All 6 Bronze tables include 4 metadata columns: `_kafka_offset` (LONG), `_kafka_partition` (INT), `_ingested_at` (TIMESTAMP, written at ingest time), `_source_topic` (STRING).
- **D-05:** Compression: Snappy (Iceberg/Parquet default for this stack).
- **D-06:** Partitioned by `_ingested_at` day — not event timestamp.
- **D-07:** Single PySpark script (`spark-streaming/ingest.py`) — one streaming query per topic (6 queries), all launched in the same Spark application using `query.awaitTermination()` on all queries.
- **D-08:** Custom Docker image built from `apache/spark:3.5.8-java17-python3` base. Dockerfile adds Kafka connector JAR and Iceberg Spark runtime JAR at build time (`RUN wget` or `ADD`). Entrypoint: `spark-submit ingest.py`.
- **D-09:** `make build-streaming` target builds the custom image. `spark-streaming` service in docker-compose updated to use the custom image with a real `command:`.
- **D-10:** `startingOffsets: earliest` — on fresh start (no checkpoint), reads all historical Kafka messages.
- **D-11:** Trigger: `processingTime("30 seconds")` micro-batch.
- **D-12:** Output mode: `append`.
- **D-13:** Checkpoint location: `s3a://warehouse/checkpoints/<topic>/` per topic.
- **D-14:** All 6 Bronze tables registered under namespace `bronze`. Names: `bronze.users_raw`, `bronze.subscriptions_raw`, `bronze.payments_raw`, `bronze.films_raw`, `bronze.view_events_raw`, `bronze.rating_events_raw`.
- **D-15:** Tables created via `spark.sql("CREATE TABLE IF NOT EXISTS ...")` on first run — idempotent.
- **D-16:** DELETE events (`op='d'`) stored as-is in Bronze — `op='d'`, `after=null`, `before={...}`. No derived `__deleted` column at Bronze.

### Claude's Discretion
- Exact JAR versions for kafka-sql and iceberg-spark-runtime (verify at plan time against Spark 3.5)
- Whether `awaitAnyTermination()` or individual `awaitTermination()` calls are used
- MinIO S3A connection config (endpoint, path-style access, credentials) — follows established pattern from Phase 1 iceberg-rest config
- Exact `make build-streaming` target name

### Deferred Ideas (OUT OF SCOPE)
None — discussion stayed within phase scope.
</user_constraints>

---

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| LAKE-01 | S3/Iceberg Bronze layer: 6 named tables, explicit schemas, partitioned by `_ingested_at` day, 4 metadata columns, Snappy compression | Iceberg Spark integration with `CREATE TABLE IF NOT EXISTS`, `PARTITIONED BY (days(_ingested_at))`, and explicit StructType schemas |
| LAKE-02 | Kafka→Bronze via Spark Structured Streaming: `processingTime("30 seconds")` trigger, `append` mode, `s3a://warehouse/checkpoints/<topic>/` checkpoint, one query per topic | Official Spark 3.5 Kafka integration guide + Iceberg streaming write API |
</phase_requirements>

---

## Summary

Phase 4 builds a PySpark Structured Streaming application that continuously reads 6 Kafka topics and writes raw messages into Apache Iceberg Bronze tables on MinIO. The architecture is well-established: Spark 3.5 + `spark-sql-kafka-0-10_2.12` reads raw Kafka binary values, `from_json()` with explicit `StructType` schemas deserializes them, and `writeStream.format("iceberg").toTable()` commits micro-batches to Iceberg via the REST catalog. All state survives restarts via S3A-backed Spark checkpoints.

The custom Docker image pre-bakes two JARs — `spark-sql-kafka-0-10_2.12:3.5.8` and `iceberg-spark-runtime-3.5_2.12:1.10.1` — into `$SPARK_HOME/jars/` at build time using `RUN wget`. This avoids Maven resolution on every container start. The `spark-streaming` service in docker-compose replaces its current placeholder `command: ["tail", "-f", "/dev/null"]` with a real `build: context:` and `command: ["/opt/entrypoint.sh", "driver", "local:///opt/spark/work-dir/ingest.py"]` (or equivalent `spark-submit`).

For multiple concurrent streaming queries in a single SparkSession, `spark.streams.awaitAnyTermination()` is the correct pattern — it blocks until any query terminates (on exception or stop signal), at which point the application should exit. Individual `query.awaitTermination()` on each query would not achieve concurrent execution.

**Primary recommendation:** Pre-bake both JARs into the Docker image via `RUN wget` to `$SPARK_HOME/jars/`. Use `spark.streams.awaitAnyTermination()` to manage all 6 concurrent queries. Use `.toTable("rest.bronze.users_raw")` for Iceberg sink — the REST catalog name registered in the SparkSession config.

---

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| `apache/spark` | `3.5.8-java17-python3` | Spark base image | Already established in docker-compose; Python 3 included |
| `spark-sql-kafka-0-10_2.12` | `3.5.8` | Kafka source for Structured Streaming | Must match Spark version exactly; official Spark Kafka connector |
| `iceberg-spark-runtime-3.5_2.12` | `1.10.1` | Iceberg table format support in Spark | Single fat JAR that bundles all Iceberg dependencies for Spark 3.5; released 2025-12-16 |
| `org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions` | (via JAR) | Iceberg SQL extensions (CREATE TABLE IF NOT EXISTS, ALTER, etc.) | Required for DDL operations on Iceberg tables from Spark |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| `tabulario/iceberg-rest:1.6.0` | existing | Iceberg REST catalog | Already running; Spark connects via `spark.sql.catalog.<name>.type=rest` |
| `hadoop-aws` / `aws-java-sdk-bundle` | bundled in iceberg-spark-runtime | S3A filesystem (MinIO access) | Bundled inside `iceberg-spark-runtime-3.5_2.12`; no separate JAR needed |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Pre-baked JARs (wget) | `--packages` at spark-submit | `--packages` downloads from Maven on every start (slow, requires internet in container); pre-baked image is faster and hermetic |
| `spark.streams.awaitAnyTermination()` | Individual `query.awaitTermination()` in threads | Multiple `awaitTermination()` calls block — you'd need threads; `awaitAnyTermination()` handles all queries natively in the SparkSession |
| `.toTable("rest.bronze.users_raw")` | `.option("path", ...)` + `.format("iceberg")` | `.toTable()` is the canonical Iceberg streaming write API; path-based is valid but toTable uses catalog registration |

**Installation (Dockerfile wget lines):**
```bash
RUN wget -q https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.8/spark-sql-kafka-0-10_2.12-3.5.8.jar \
    -O /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.8.jar && \
    wget -q https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.1/iceberg-spark-runtime-3.5_2.12-1.10.1.jar \
    -O /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.10.1.jar
```

**Version verification (confirmed against Maven Central 2026-03-22):**
- `iceberg-spark-runtime-3.5_2.12`: latest is **1.10.1** (released 2025-12-16) — confirmed via repo1.maven.org
- `spark-sql-kafka-0-10_2.12`: latest 3.5.x is **3.5.8** (matches the base image) — confirmed via central.sonatype.com

---

## Architecture Patterns

### Recommended Project Structure
```
spark-streaming/
├── Dockerfile           # FROM apache/spark:3.5.8-java17-python3 + wget JARs
└── ingest.py            # Single PySpark script: 6 streaming queries
```

### Pattern 1: SparkSession Configuration for Iceberg REST Catalog + S3A
**What:** SparkSession built with Iceberg extension + REST catalog pointing at `http://iceberg-rest:8181`, S3A credentials for MinIO.
**When to use:** Application startup — before any DDL or streaming queries.

```python
# Source: Apache Iceberg docs (spark-configuration) + MinIO blog + Phase 1 iceberg-rest env pattern
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("StreamCinema-Bronze-Ingest")
    # Iceberg SQL extensions (required for CREATE TABLE IF NOT EXISTS DDL)
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    # Register REST catalog as "rest"
    .config("spark.sql.catalog.rest",
            "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.rest.type", "rest")
    .config("spark.sql.catalog.rest.uri", "http://iceberg-rest:8181")
    # S3A / MinIO config (mirrors iceberg-rest service env in docker-compose)
    .config("spark.sql.catalog.rest.s3.endpoint", "http://minio:9000")
    .config("spark.sql.catalog.rest.s3.path-style-access", "true")
    .config("spark.sql.catalog.rest.warehouse", "s3a://warehouse/")
    # Hadoop S3A settings for checkpoint writes and data files
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    # Use real env vars at runtime (MINIO_ROOT_USER / MINIO_ROOT_PASSWORD)
    .getOrCreate()
)
```

**Note:** MinIO credentials come from environment variables at runtime — inject via docker-compose `environment:` block, same as the existing `spark-thrift` service pattern.

### Pattern 2: One Streaming Query Per Topic (Kafka → Iceberg)
**What:** Read raw Kafka value bytes, cast to string, parse JSON with explicit schema, add metadata columns, write to Iceberg table.
**When to use:** All 6 topics follow this pattern; CDC topics include `before`/`after` nested structs, direct event topics are flat.

```python
# Source: Spark 3.5.7 Structured Streaming Kafka docs + Iceberg streaming write docs
from pyspark.sql.functions import from_json, col, current_timestamp, lit
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType

# Example: CDC topic (users)
users_before_after_schema = StructType([
    StructField("id", StringType()),
    StructField("email", StringType()),
    StructField("name", StringType()),
    StructField("country", StringType()),
    StructField("created_at", StringType()),
])
users_cdc_schema = StructType([
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
    StructField("source", StringType()),
    StructField("before", users_before_after_schema),
    StructField("after", users_before_after_schema),
])

raw_kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "dbserver1.public.users")
    .option("startingOffsets", "earliest")
    .load()
)

parsed_df = (
    raw_kafka_df
    .select(
        from_json(col("value").cast("string"), users_cdc_schema).alias("data"),
        col("offset").alias("_kafka_offset"),
        col("partition").alias("_kafka_partition"),
        current_timestamp().alias("_ingested_at"),
        col("topic").alias("_source_topic"),
    )
    .select("data.*", "_kafka_offset", "_kafka_partition", "_ingested_at", "_source_topic")
)

query = (
    parsed_df.writeStream
    .format("iceberg")
    .outputMode("append")
    .trigger(processingTime="30 seconds")
    .option("checkpointLocation", "s3a://warehouse/checkpoints/dbserver1.public.users/")
    .toTable("rest.bronze.users_raw")
)
```

### Pattern 3: Concurrent Query Management (awaitAnyTermination)
**What:** Start all 6 queries, then block until any terminates.
**When to use:** After all 6 `writeStream...start()` calls. This is the idiomatic multi-query pattern in PySpark.

```python
# Source: PySpark 3.4+ StreamingQueryManager docs
# Start all 6 queries (q1..q6 = results of .start())
spark.streams.awaitAnyTermination()
# If any query terminates with exception, it propagates here
```

**Note:** `awaitAnyTermination()` is called on `spark.streams` (the `StreamingQueryManager`), NOT on individual queries.

### Pattern 4: CREATE TABLE IF NOT EXISTS (Idempotent Bronze DDL)
**What:** Create Iceberg Bronze tables once at startup, safe to re-run on restart.
**When to use:** Before starting any streaming queries, after SparkSession creation.

```python
# Source: Apache Iceberg Spark SQL docs
spark.sql("""
    CREATE TABLE IF NOT EXISTS rest.bronze.users_raw (
        op          STRING,
        ts_ms       BIGINT,
        source      STRING,
        before      STRUCT<id:STRING, email:STRING, name:STRING, country:STRING, created_at:STRING>,
        after       STRUCT<id:STRING, email:STRING, name:STRING, country:STRING, created_at:STRING>,
        _kafka_offset    BIGINT,
        _kafka_partition INT,
        _ingested_at     TIMESTAMP,
        _source_topic    STRING
    )
    USING iceberg
    PARTITIONED BY (days(_ingested_at))
    TBLPROPERTIES (
        'write.parquet.compression-codec' = 'snappy'
    )
""")
```

**Note for direct event topics (flat schema):**
```python
spark.sql("""
    CREATE TABLE IF NOT EXISTS rest.bronze.view_events_raw (
        user_id          STRING,
        film_id          STRING,
        timestamp        STRING,
        progress_pct     DOUBLE,
        device           STRING,
        _kafka_offset    BIGINT,
        _kafka_partition INT,
        _ingested_at     TIMESTAMP,
        _source_topic    STRING
    )
    USING iceberg
    PARTITIONED BY (days(_ingested_at))
    TBLPROPERTIES ('write.parquet.compression-codec' = 'snappy')
""")
```

### Pattern 5: Custom Docker Image (Dockerfile)
**What:** Extend `apache/spark:3.5.8-java17-python3`, add JARs, set entrypoint.
**When to use:** Phase 4 replaces the placeholder `spark-streaming` service.

```dockerfile
FROM apache/spark:3.5.8-java17-python3

# SPARK_HOME = /opt/spark (verified from apache/spark-docker Dockerfile)
# USER spark (UID 185)

USER root
RUN wget -q \
    "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.8/spark-sql-kafka-0-10_2.12-3.5.8.jar" \
    -O /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.8.jar && \
    wget -q \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.1/iceberg-spark-runtime-3.5_2.12-1.10.1.jar" \
    -O /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.10.1.jar

COPY ingest.py /opt/spark/work-dir/ingest.py
USER spark
```

**docker-compose update for `spark-streaming`:**
```yaml
spark-streaming:
  build:
    context: ./spark-streaming
  depends_on:
    kafka:
      condition: service_healthy
    iceberg-rest:
      condition: service_healthy
  command: ["/opt/entrypoint.sh", "driver", "local:///opt/spark/work-dir/ingest.py"]
  environment:
    MINIO_ROOT_USER: ${MINIO_ROOT_USER}
    MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
  restart: unless-stopped
  networks:
    - streamcinema
```

### Anti-Patterns to Avoid
- **Schema inference from JSON:** Never use `spark.read.json(kafkaValueDF)` or infer schema — schemas must be hardcoded `StructType` objects. Inferred schemas silently drop columns or mistype numerics.
- **Using `--packages` at runtime:** Downloading JARs from Maven Central inside container on every start is slow and requires internet. Pre-bake into the Docker image.
- **Calling `query.awaitTermination()` sequentially:** This blocks on the first query and the remaining 5 queries never start. Use `spark.streams.awaitAnyTermination()`.
- **Wrong S3A bucket URI format:** Checkpoint and table paths must use `s3a://` scheme (not `s3://`). The Iceberg REST catalog uses `s3://` in its internal warehouse config — those are separate; Spark S3A client needs `s3a://`.
- **Missing `s3a.path.style.access`:** MinIO requires path-style access. Omitting this causes 400/403 errors.
- **Not creating the `bronze` namespace:** Before `CREATE TABLE IF NOT EXISTS rest.bronze.users_raw`, the namespace `rest.bronze` must exist. Use `spark.sql("CREATE NAMESPACE IF NOT EXISTS rest.bronze")`.

---

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Kafka offset tracking / at-least-once delivery | Custom offset commit logic | Spark checkpointing (`checkpointLocation`) | Spark checkpoints commit offsets atomically with Iceberg table writes; custom offset management is error-prone under failures |
| Parquet file format on S3 | Custom parquet writer | Iceberg via `format("iceberg")` | Iceberg manages file layout, partitioning, metadata, and schema evolution automatically |
| JSON deserialization with null handling | Custom JSON parser | `from_json(col("value").cast("string"), schema)` | `from_json()` returns NULL for missing fields and gracefully handles malformed JSON without crashing the stream |
| Multiple topic consumer coordination | Thread management | SparkSession multi-query (`spark.streams.awaitAnyTermination()`) | Spark handles executor resource sharing, fault isolation per query, and unified lifecycle |
| S3 filesystem access | Boto3 / s3fs | `hadoop-aws` S3AFileSystem (bundled in iceberg-spark-runtime JAR) | S3A is the standard Hadoop/Spark integration layer; already bundled, no extra dependency |

**Key insight:** The Iceberg Spark streaming integration handles the hardest parts — atomic commits, checkpoint coordination, and Parquet file management. The application code is purely schema definition + routing.

---

## Common Pitfalls

### Pitfall 1: Missing `bronze` Namespace
**What goes wrong:** `CREATE TABLE IF NOT EXISTS rest.bronze.users_raw` fails with "Namespace does not exist" on first run.
**Why it happens:** Iceberg REST catalog doesn't auto-create namespaces.
**How to avoid:** Run `spark.sql("CREATE NAMESPACE IF NOT EXISTS rest.bronze")` before any `CREATE TABLE IF NOT EXISTS` calls in `ingest.py`.
**Warning signs:** `NotFoundException: Namespace does not exist: bronze` at startup.

### Pitfall 2: `s3a://` vs `s3://` URI Confusion
**What goes wrong:** Spark cannot read/write checkpoint or table data even though MinIO is running.
**Why it happens:** The Iceberg REST catalog internal config uses `s3://warehouse/` — this is the catalog server's reference. Spark's own S3A filesystem requires `s3a://` URIs. Mixing them causes `NoSuchFileException` or `UnknownHostException`.
**How to avoid:** Checkpoint locations and `spark.hadoop.fs.s3a.*` always use `s3a://`. The REST catalog URI config (`spark.sql.catalog.rest.warehouse`) can use `s3a://warehouse/` for Spark-side access.
**Warning signs:** `java.io.IOException: No FileSystem for scheme "s3"` in Spark logs.

### Pitfall 3: Kafka `startingOffsets` Ignored After Checkpoint Exists
**What goes wrong:** After first run with `startingOffsets: earliest`, restarting the service re-reads all Kafka messages, causing duplicates.
**Why it happens:** Actually the OPPOSITE — once a checkpoint exists, Spark ignores `startingOffsets` and resumes from the checkpoint. This is correct behavior (at-least-once).
**How to avoid:** This is by design. The setting only applies on fresh start (no checkpoint). Document this in comments.
**Warning signs:** If seeing duplicates after restart, it means the checkpoint was not preserved (volume mapping issue).

### Pitfall 4: Iceberg Streaming Writes to Partitioned Tables and `fanout-enabled`
**What goes wrong:** Streaming writes to a partitioned Iceberg table fail with "Fanout writes require fanout-enabled option" or data gets written to wrong partitions.
**Why it happens:** When streaming batches are not sorted by partition value, Iceberg's default writer requires the `fanout-enabled` property for partitioned tables.
**How to avoid:** Set `TBLPROPERTIES ('write.spark.fanout.enabled'='true')` in the CREATE TABLE statement for partitioned Bronze tables, OR ensure data is sorted by partition key before write.
**Warning signs:** `SparkException: Rows in the data should be ordered by partition` in Spark logs during streaming write.

### Pitfall 5: Docker `build:` context path vs image
**What goes wrong:** docker-compose cannot find the Dockerfile because the `build: context:` path doesn't contain one.
**Why it happens:** The `spark-streaming/` directory doesn't exist yet; Dockerfile and `ingest.py` must be created there.
**How to avoid:** Create `spark-streaming/Dockerfile` and `spark-streaming/ingest.py` before running `make build-streaming`.
**Warning signs:** `ERROR: failed to solve: failed to read dockerfile`.

### Pitfall 6: Spark USER Permission on SPARK_HOME/jars
**What goes wrong:** `RUN wget ... -O /opt/spark/jars/...` fails because the `spark` user (UID 185) lacks write permission on `/opt/spark/jars/`.
**Why it happens:** The base image runs as user `spark` after setup. JARs must be added as `root`.
**How to avoid:** In the Dockerfile, switch to `USER root` before `RUN wget`, then switch back to `USER spark` at end.
**Warning signs:** `Permission denied` during `docker build` for the wget step.

### Pitfall 7: kafka-clients Transitive Dependency
**What goes wrong:** `ClassNotFoundException: org.apache.kafka.clients.consumer.ConsumerRecord` at streaming query start.
**Why it happens:** `spark-sql-kafka-0-10_2.12` requires `kafka-clients` JAR at runtime. The Kafka clients JAR is not bundled inside the spark-sql-kafka JAR — it's a transitive dependency.
**How to avoid:** When using `--packages`, Maven resolves transitive deps automatically. When using `RUN wget`, you must also download `kafka-clients-3.5.x.jar` separately, OR rely on the `spark-sql-kafka-0-10` uber-jar variant. Check if the downloaded JAR is a fat/uber-jar or a thin JAR. The Maven Central artifact for `spark-sql-kafka-0-10_2.12` is a thin JAR — you need to also include `spark-token-provider-kafka-0-10_2.12-3.5.8.jar` and `kafka-clients-3.7.x.jar`.
**Warning signs:** `ClassNotFoundException` related to Kafka classes at query start.
**Recommendation:** Use `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8` in the `spark-submit` command rather than `RUN wget` for the Kafka JAR, since Maven resolves all transitive deps. Use `RUN wget` only for the iceberg-spark-runtime (which IS a fat JAR). Alternatively, add `--conf spark.jars.packages=...` in spark-submit.

---

## Code Examples

Verified patterns from official sources:

### Full Kafka ReadStream (Spark 3.5.7 Docs)
```python
# Source: https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html
raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "dbserver1.public.users")
    .option("startingOffsets", "earliest")
    .load()
)
# Kafka source schema: key(binary), value(binary), topic(string),
# partition(int), offset(long), timestamp(timestamp), timestampType(int)
```

### Iceberg WriteStream (append mode, 30s trigger, checkpoint)
```python
# Source: Apache Iceberg structured-streaming docs + confirmed ecosystem pattern
query = (
    parsed_df.writeStream
    .format("iceberg")
    .outputMode("append")
    .trigger(processingTime="30 seconds")
    .option("checkpointLocation", "s3a://warehouse/checkpoints/dbserver1.public.users/")
    .toTable("rest.bronze.users_raw")
)
```

### Multiple Query Management
```python
# Source: PySpark StreamingQueryManager docs
# Start all queries first, THEN block
q1 = users_df.writeStream...start()     # Note: NOT .toTable() here — use .start() implicitly
q2 = subscriptions_df.writeStream...start()
# ... (6 total)
spark.streams.awaitAnyTermination()     # Blocks until any query stops
```

**Important:** `.toTable("rest.bronze.users_raw")` is equivalent to calling `.start()` for `toTable` — it returns a `StreamingQuery` object. The `awaitAnyTermination()` pattern still applies.

### Namespace + Table Creation (DDL before streaming)
```python
# Source: Apache Iceberg Spark SQL docs
spark.sql("CREATE NAMESPACE IF NOT EXISTS rest.bronze")

spark.sql("""
    CREATE TABLE IF NOT EXISTS rest.bronze.users_raw (
        op STRING, ts_ms BIGINT, source STRING,
        before STRUCT<id:STRING,email:STRING,name:STRING,country:STRING,created_at:STRING>,
        after  STRUCT<id:STRING,email:STRING,name:STRING,country:STRING,created_at:STRING>,
        _kafka_offset BIGINT, _kafka_partition INT,
        _ingested_at TIMESTAMP, _source_topic STRING
    ) USING iceberg
    PARTITIONED BY (days(_ingested_at))
    TBLPROPERTIES (
        'write.parquet.compression-codec' = 'snappy',
        'write.spark.fanout.enabled' = 'true'
    )
""")
```

---

## Source Topic and Schema Reference

### 6 Topics and Their Kafka Names (CDC-03)
| Topic | Kafka Name | Type | Partitions |
|-------|-----------|------|-----------|
| users CDC | `dbserver1.public.users` | CDC envelope | 1 |
| subscriptions CDC | `dbserver1.public.subscriptions` | CDC envelope | 1 |
| payments CDC | `dbserver1.public.payments` | CDC envelope | 1 |
| films CDC | `mongoserver1.streamcinema.films` | CDC envelope | 1 |
| view events | `view_events` | Flat direct | 3 |
| rating events | `rating_events` | Flat direct | 3 |

### CDC Envelope Schema (per CDC-04 contract)
All CDC topics produce:
```
op: "c"|"u"|"d"|"r"  (STRING)
ts_ms: epoch ms       (BIGINT)
source: table name    (STRING)
before: {...}|null    (STRUCT — nullable)
after: {...}|null     (STRUCT — nullable)
```

### Before/After Sub-schemas (from DATA-01, DATA-02)
| Table | Fields in before/after |
|-------|------------------------|
| users | id, email, name, country, created_at |
| subscriptions | id, user_id, tier, start_date, end_date, status |
| payments | id, user_id, amount, currency, paid_at, status |
| films | id (from `_id.$oid`), title, genre, director, cast(array), country, year, duration_min, rating, description |

### Direct Event Schemas (from DATA-03)
| Table | Fields |
|-------|--------|
| view_events | user_id, film_id, timestamp, progress_pct, device |
| rating_events | user_id, film_id, stars, timestamp |

**Note on films `cast` field:** MongoDB `cast` is an array of strings. In PySpark StructType this is `ArrayType(StringType())`. The `before`/`after` struct for films includes `cast ARRAY<STRING>`.

**Note on DELETE events (D-16):** `op='d'` rows have `after=null` — this is fine because `after` is nullable in the struct schema. Bronze stores them as-is. No special handling required at ingestion time.

---

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| `writeStream.option("path", ...)` | `writeStream.toTable("catalog.ns.table")` | Iceberg 0.14+ | `toTable()` is the recommended API; path-based still works but catalog-managed tables are the pattern |
| DStreams (Spark Streaming) | Structured Streaming | Spark 2.x | DStreams deprecated; Structured Streaming is the only supported API in Spark 3.x |
| bitnami/kafka | apache/kafka | Phase 1 discovery | bitnami/kafka sunset Aug 2025; project already uses apache/kafka:3.7.2 |
| `awaitTermination()` per query | `spark.streams.awaitAnyTermination()` | Spark 2.1+ | Manager-level method; handles multiple concurrent queries correctly |

**Deprecated/outdated:**
- `bitnami/kafka`: No tags available (as discovered in Phase 1). Project uses apache/kafka:3.7.2.
- `spark-streaming` (DStreams): Removed in Spark 3.4+. Only Structured Streaming applies.
- `iceberg-spark-extensions` as separate JAR: Bundled into `iceberg-spark-runtime` fat JAR since Iceberg 1.x. Only one JAR needed.

---

## Open Questions

1. **kafka-clients transitive dependency resolution**
   - What we know: `spark-sql-kafka-0-10_2.12` is a thin JAR that requires `kafka-clients` and `spark-token-provider-kafka-0-10` at runtime
   - What's unclear: Whether `apache/spark:3.5.8-java17-python3` base image already ships `kafka-clients` (some Spark builds include common connectors)
   - Recommendation: Use `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8` flag in the `spark-submit` entrypoint command rather than `RUN wget` for the Kafka JAR. This resolves all transitive dependencies automatically via Maven. The Iceberg JAR is a fat JAR and can be pre-baked via `RUN wget`.

2. **`ingest.py` entry point invocation**
   - What we know: `apache/spark` base image entrypoint is `/opt/entrypoint.sh`; `spark-submit` is the standard way to run a PySpark application
   - What's unclear: Exact `command:` syntax in docker-compose for `spark-submit` with `--packages` flag
   - Recommendation: `command: ["/opt/entrypoint.sh", "driver", "local:///opt/spark/work-dir/ingest.py"]` OR override with a shell script that calls `spark-submit --packages ... /opt/spark/work-dir/ingest.py`. The `driver` argument to entrypoint.sh invokes spark-submit in local mode (appropriate for a single-node Docker deployment).

3. **films `cast` array field type from MongoDB CDC**
   - What we know: `UnifyDebeziumRecord` SMT (Phase 3) preserves arrays as-is; MongoDB arrays come through Debezium as JSON arrays
   - What's unclear: Whether Debezium/SMT serializes MongoDB arrays as JSON arrays in the CDC envelope that `from_json()` can parse as `ArrayType(StringType())`
   - Recommendation: Use `ArrayType(StringType())` in the PySpark schema and test during implementation with a sample CDC message.

---

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | None detected in repo — manual smoke tests via Makefile |
| Config file | None |
| Quick run command | `make test-bronze` (to be created) |
| Full suite command | `make test-bronze` |

### Phase Requirements → Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| LAKE-01 | 6 Bronze tables queryable after setup+seed | smoke | `make test-bronze` — Spark SQL query each table, check row count > 0 | ❌ Wave 0 |
| LAKE-01 | Metadata columns present with correct values | smoke | Check `_kafka_offset`, `_kafka_partition`, `_ingested_at`, `_source_topic` non-null | ❌ Wave 0 |
| LAKE-02 | Restart resumes from checkpoint (no data loss) | manual | Stop + restart `spark-streaming` service, verify row count unchanged or grows | Manual only — requires timing |
| LAKE-02 | DELETE events appear as `op='d'` rows with `after=null` | smoke | `SELECT COUNT(*) FROM rest.bronze.users_raw WHERE op='d'` via Spark SQL | ❌ Wave 0 |

### Sampling Rate
- **Per task commit:** Visual check of `docker compose logs spark-streaming` for errors
- **Per wave merge:** `make test-bronze` (all 6 tables, row counts, metadata columns)
- **Phase gate:** All 6 tables have rows, metadata columns correct, no Spark exceptions in logs

### Wave 0 Gaps
- [ ] `scripts/test-bronze.sh` — smoke test: query all 6 Bronze tables via Spark SQL, check row count > 0 and metadata columns non-null
- [ ] `make test-bronze` target in Makefile

---

## Sources

### Primary (HIGH confidence)
- [Spark 3.5.7 Structured Streaming Kafka Integration Guide](https://spark.apache.org/docs//3.5.7/structured-streaming-kafka-integration.html) — Kafka source DataFrame schema, subscribe options, startingOffsets, Python examples
- [Maven Central: iceberg-spark-runtime-3.5_2.12](https://central.sonatype.com/artifact/org.apache.iceberg/iceberg-spark-runtime-3.5_2.12/versions) — version 1.10.1 confirmed, released 2025-12-16
- [Maven Central: spark-sql-kafka-0-10_2.12](https://central.sonatype.com/artifact/org.apache.spark/spark-sql-kafka-0-10_2.12/versions) — version 3.5.8 confirmed (matches base image)
- [apache/spark-docker Dockerfile (3.5.1)](https://github.com/apache/spark-docker/blob/master/3.5.1/scala2.12-java17-ubuntu/Dockerfile) — SPARK_HOME=/opt/spark, USER spark, ENTRYPOINT /opt/entrypoint.sh
- [PySpark StreamingQueryManager.awaitAnyTermination docs](https://spark.apache.org/docs/latest/api/python/reference/pyspark.ss/api/pyspark.sql.streaming.StreamingQueryManager.awaitAnyTermination.html) — correct pattern for multiple concurrent queries

### Secondary (MEDIUM confidence)
- [Apache Iceberg Spark Configuration docs](https://apache.github.io/iceberg/docs/latest/spark-configuration/) — REST catalog config properties: type=rest, uri, SparkCatalog class
- [MinIO Spark Iceberg Blog](https://min.io/blog/manage-iceberg-tables-with-spark) — S3A hadoop configuration pattern (fs.s3a.endpoint, path.style.access)
- [Iceberg Structured Streaming docs (1.7.2)](https://iceberg.apache.org/docs/1.7.2/spark-structured-streaming/) — writeStream.format("iceberg").toTable() pattern confirmed

### Tertiary (LOW confidence)
- WebSearch-sourced claim that `spark-sql-kafka-0-10_2.12` is a thin JAR requiring separate `kafka-clients` — needs validation at implementation time by inspecting the JAR manifest

---

## Metadata

**Confidence breakdown:**
- Standard stack (JAR versions): HIGH — verified directly against Maven Central registry on 2026-03-22
- Architecture (SparkSession config, writeStream pattern): HIGH — verified against official Spark 3.5.x docs and Iceberg docs
- Pitfalls (namespace, s3a scheme, fanout): MEDIUM — sourced from Iceberg GitHub issues and official docs; fanout specifically from issue tracker
- Transitive Kafka JAR dependency: LOW — needs hands-on validation; recommendation is to use `--packages` flag to avoid the issue entirely

**Research date:** 2026-03-22
**Valid until:** 2026-04-22 (30 days — JAR versions stable, Iceberg 1.x API stable)
