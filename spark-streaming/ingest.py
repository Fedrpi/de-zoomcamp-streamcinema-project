"""
StreamCinema Bronze Ingestion — PySpark Structured Streaming
Reads 6 Kafka topics and writes raw messages into Iceberg Bronze tables on MinIO.
Topics: 4 CDC (users, subscriptions, payments, films) + 2 direct events (view_events, rating_events)
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DoubleType,
    ArrayType,
)

# ──────────────────────────────────────────────
# SparkSession — Iceberg REST catalog + S3A/MinIO
# ──────────────────────────────────────────────

minio_user = os.environ.get("MINIO_ROOT_USER", "minioadmin")
minio_password = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin123")

spark = (
    SparkSession.builder
    .appName("StreamCinema-Bronze-Ingest")
    # Iceberg SQL extensions (required for CREATE TABLE IF NOT EXISTS DDL)
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    # Register REST catalog as "rest"
    .config("spark.sql.catalog.rest", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.rest.type", "rest")
    .config("spark.sql.catalog.rest.uri", "http://iceberg-rest:8181")
    .config("spark.sql.catalog.rest.s3.endpoint", "http://minio:9000")
    .config("spark.sql.catalog.rest.s3.path-style-access", "true")
    .config("spark.sql.catalog.rest.warehouse", "s3a://warehouse/")
    # Hadoop S3A settings for checkpoint writes and data files
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", minio_user)
    .config("spark.hadoop.fs.s3a.secret.key", minio_password)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    # In Docker local mode the executor tries to connect back to the driver
    # using the container hostname (unresolvable). Force loopback instead.
    .config("spark.driver.host", "localhost")
    .config("spark.driver.bindAddress", "0.0.0.0")
    # Iceberg S3FileIO (AWS SDK v2) — point to MinIO instead of real AWS
    .config("spark.sql.catalog.rest.s3.endpoint", "http://minio:9000")
    .config("spark.sql.catalog.rest.s3.path-style-access", "true")
    .config("spark.sql.catalog.rest.s3.access-key-id", minio_user)
    .config("spark.sql.catalog.rest.s3.secret-access-key", minio_password)
    .config("spark.sql.catalog.rest.s3.region", "us-east-1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ──────────────────────────────────────────────
# Schema definitions — explicit StructType per topic (per D-03)
# ──────────────────────────────────────────────

# Postgres CDC record schemas (before/after fields)
users_record_schema = StructType([
    StructField("id", StringType()),
    StructField("email", StringType()),
    StructField("name", StringType()),
    StructField("country", StringType()),
    StructField("created_at", StringType()),
])

subscriptions_record_schema = StructType([
    StructField("id", StringType()),
    StructField("user_id", StringType()),
    StructField("tier", StringType()),
    StructField("start_date", StringType()),
    StructField("end_date", StringType()),
    StructField("status", StringType()),
])

payments_record_schema = StructType([
    StructField("id", StringType()),
    StructField("user_id", StringType()),
    StructField("amount", StringType()),
    StructField("currency", StringType()),
    StructField("paid_at", StringType()),
    StructField("status", StringType()),
])

films_record_schema = StructType([
    StructField("id", StringType()),
    StructField("title", StringType()),
    StructField("genre", StringType()),
    StructField("director", StringType()),
    StructField("cast", ArrayType(StringType())),
    StructField("country", StringType()),
    StructField("year", IntegerType()),
    StructField("duration_min", IntegerType()),
    StructField("rating", DoubleType()),
    StructField("description", StringType()),
])

# CDC envelope schemas (op/ts_ms/source/before/after per CDC-04 UnifyDebeziumRecord contract)
users_cdc_schema = StructType([
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
    StructField("source", StringType()),
    StructField("before", users_record_schema),
    StructField("after", users_record_schema),
])

subscriptions_cdc_schema = StructType([
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
    StructField("source", StringType()),
    StructField("before", subscriptions_record_schema),
    StructField("after", subscriptions_record_schema),
])

payments_cdc_schema = StructType([
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
    StructField("source", StringType()),
    StructField("before", payments_record_schema),
    StructField("after", payments_record_schema),
])

films_cdc_schema = StructType([
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
    StructField("source", StringType()),
    StructField("before", films_record_schema),
    StructField("after", films_record_schema),
])


def _kafka_connect_envelope(payload_schema):
    """Wrap a CDC schema in the Kafka Connect JsonConverter envelope (schema + payload)."""
    return StructType([
        StructField("schema", StringType()),
        StructField("payload", payload_schema),
    ])

# Direct event schemas (flat, no CDC envelope per D-02)
view_events_schema = StructType([
    StructField("user_id", StringType()),
    StructField("film_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("progress_pct", DoubleType()),
    StructField("device", StringType()),
])

rating_events_schema = StructType([
    StructField("user_id", StringType()),
    StructField("film_id", StringType()),
    StructField("stars", IntegerType()),
    StructField("timestamp", StringType()),
])

# ──────────────────────────────────────────────
# Bronze namespace + table DDL (idempotent, per D-14, D-15)
# ──────────────────────────────────────────────

def create_bronze_tables():
    spark.sql("CREATE NAMESPACE IF NOT EXISTS rest.bronze")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS rest.bronze.users_raw (
            op STRING,
            ts_ms BIGINT,
            source STRING,
            before STRUCT<id:STRING, email:STRING, name:STRING, country:STRING, created_at:STRING>,
            after STRUCT<id:STRING, email:STRING, name:STRING, country:STRING, created_at:STRING>,
            _kafka_offset BIGINT,
            _kafka_partition INT,
            _ingested_at TIMESTAMP,
            _source_topic STRING
        )
        USING iceberg
        PARTITIONED BY (days(_ingested_at))
        TBLPROPERTIES (
            'write.parquet.compression-codec' = 'snappy',
            'write.spark.fanout.enabled' = 'true'
        )
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS rest.bronze.subscriptions_raw (
            op STRING,
            ts_ms BIGINT,
            source STRING,
            before STRUCT<id:STRING, user_id:STRING, tier:STRING, start_date:STRING, end_date:STRING, status:STRING>,
            after STRUCT<id:STRING, user_id:STRING, tier:STRING, start_date:STRING, end_date:STRING, status:STRING>,
            _kafka_offset BIGINT,
            _kafka_partition INT,
            _ingested_at TIMESTAMP,
            _source_topic STRING
        )
        USING iceberg
        PARTITIONED BY (days(_ingested_at))
        TBLPROPERTIES (
            'write.parquet.compression-codec' = 'snappy',
            'write.spark.fanout.enabled' = 'true'
        )
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS rest.bronze.payments_raw (
            op STRING,
            ts_ms BIGINT,
            source STRING,
            before STRUCT<id:STRING, user_id:STRING, amount:STRING, currency:STRING, paid_at:STRING, status:STRING>,
            after STRUCT<id:STRING, user_id:STRING, amount:STRING, currency:STRING, paid_at:STRING, status:STRING>,
            _kafka_offset BIGINT,
            _kafka_partition INT,
            _ingested_at TIMESTAMP,
            _source_topic STRING
        )
        USING iceberg
        PARTITIONED BY (days(_ingested_at))
        TBLPROPERTIES (
            'write.parquet.compression-codec' = 'snappy',
            'write.spark.fanout.enabled' = 'true'
        )
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS rest.bronze.films_raw (
            op STRING,
            ts_ms BIGINT,
            source STRING,
            before STRUCT<id:STRING, title:STRING, genre:STRING, director:STRING, cast:ARRAY<STRING>, country:STRING, year:INT, duration_min:INT, rating:DOUBLE, description:STRING>,
            after STRUCT<id:STRING, title:STRING, genre:STRING, director:STRING, cast:ARRAY<STRING>, country:STRING, year:INT, duration_min:INT, rating:DOUBLE, description:STRING>,
            _kafka_offset BIGINT,
            _kafka_partition INT,
            _ingested_at TIMESTAMP,
            _source_topic STRING
        )
        USING iceberg
        PARTITIONED BY (days(_ingested_at))
        TBLPROPERTIES (
            'write.parquet.compression-codec' = 'snappy',
            'write.spark.fanout.enabled' = 'true'
        )
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS rest.bronze.view_events_raw (
            user_id STRING,
            film_id STRING,
            timestamp STRING,
            progress_pct DOUBLE,
            device STRING,
            _kafka_offset BIGINT,
            _kafka_partition INT,
            _ingested_at TIMESTAMP,
            _source_topic STRING
        )
        USING iceberg
        PARTITIONED BY (days(_ingested_at))
        TBLPROPERTIES (
            'write.parquet.compression-codec' = 'snappy',
            'write.spark.fanout.enabled' = 'true'
        )
    """)

    spark.sql("""
        CREATE TABLE IF NOT EXISTS rest.bronze.rating_events_raw (
            user_id STRING,
            film_id STRING,
            stars INT,
            timestamp STRING,
            _kafka_offset BIGINT,
            _kafka_partition INT,
            _ingested_at TIMESTAMP,
            _source_topic STRING
        )
        USING iceberg
        PARTITIONED BY (days(_ingested_at))
        TBLPROPERTIES (
            'write.parquet.compression-codec' = 'snappy',
            'write.spark.fanout.enabled' = 'true'
        )
    """)


# ──────────────────────────────────────────────
# Streaming helper — one Kafka topic → one Iceberg table
# ──────────────────────────────────────────────

def create_stream(topic, schema, table_name, cdc=False):
    """
    Read from a Kafka topic, parse JSON with explicit schema, add metadata columns,
    and write to an Iceberg Bronze table via the REST catalog.

    For CDC topics (cdc=True), unwraps the Kafka Connect JsonConverter envelope
    ({"schema": null, "payload": {...}}) before extracting fields.

    Returns the StreamingQuery object.
    """
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    if cdc:
        envelope_schema = _kafka_connect_envelope(schema)
        parsed_df = (
            raw_df
            .select(
                from_json(col("value").cast("string"), envelope_schema).alias("data"),
                col("offset").alias("_kafka_offset"),
                col("partition").alias("_kafka_partition"),
                current_timestamp().alias("_ingested_at"),
                col("topic").alias("_source_topic"),
            )
            .select(
                "data.payload.*",
                "_kafka_offset", "_kafka_partition", "_ingested_at", "_source_topic",
            )
        )
    else:
        parsed_df = (
            raw_df
            .select(
                from_json(col("value").cast("string"), schema).alias("data"),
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
        .option("checkpointLocation", f"/tmp/spark-checkpoints/{topic}/")
        .toTable(f"rest.bronze.{table_name}")
    )

    return query


# ──────────────────────────────────────────────
# Main execution block
# ──────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 60)
    print("StreamCinema Bronze Ingestion — starting up")
    print("=" * 60)

    # Create bronze namespace and all 6 tables (idempotent)
    print("Creating Bronze namespace and tables...")
    create_bronze_tables()
    print("Bronze tables ready.")

    # Start 6 streaming queries: CDC topics (4) + direct event topics (2)
    print("Starting streaming queries...")

    q_users = create_stream(
        topic="dbserver1.public.users",
        schema=users_cdc_schema,
        table_name="users_raw",
        cdc=True,
    )
    print("  [1/6] users_raw query started")

    q_subscriptions = create_stream(
        topic="dbserver1.public.subscriptions",
        schema=subscriptions_cdc_schema,
        table_name="subscriptions_raw",
        cdc=True,
    )
    print("  [2/6] subscriptions_raw query started")

    q_payments = create_stream(
        topic="dbserver1.public.payments",
        schema=payments_cdc_schema,
        table_name="payments_raw",
        cdc=True,
    )
    print("  [3/6] payments_raw query started")

    q_films = create_stream(
        topic="mongoserver1.streamcinema.films",
        schema=films_cdc_schema,
        table_name="films_raw",
        cdc=True,
    )
    print("  [4/6] films_raw query started")

    q_view_events = create_stream(
        topic="view_events",
        schema=view_events_schema,
        table_name="view_events_raw",
    )
    print("  [5/6] view_events_raw query started")

    q_rating_events = create_stream(
        topic="rating_events",
        schema=rating_events_schema,
        table_name="rating_events_raw",
    )
    print("  [6/6] rating_events_raw query started")

    print("All 6 streaming queries running. Awaiting termination...")
    spark.streams.awaitAnyTermination()
