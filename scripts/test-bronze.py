"""Bronze layer smoke test -- verifies all 6 tables have rows and metadata columns."""
import sys

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("bronze-smoke-test")
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    .config("spark.sql.catalog.rest", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.rest.type", "rest")
    .config("spark.sql.catalog.rest.uri", "http://iceberg-rest:8181")
    .config("spark.sql.catalog.rest.s3.endpoint", "http://minio:9000")
    .config("spark.sql.catalog.rest.s3.path-style-access", "true")
    .config("spark.sql.catalog.rest.warehouse", "s3a://warehouse/")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

TABLES = [
    "rest.bronze.users_raw",
    "rest.bronze.subscriptions_raw",
    "rest.bronze.payments_raw",
    "rest.bronze.films_raw",
    "rest.bronze.view_events_raw",
    "rest.bronze.rating_events_raw",
]
METADATA_COLS = ["_kafka_offset", "_kafka_partition", "_ingested_at", "_source_topic"]

failed = 0
print("\n=== Bronze Layer Smoke Test ===\n")

for table in TABLES:
    short = table.split(".")[-1]
    try:
        df = spark.table(table)
        count = df.count()
        if count == 0:
            print(f"  {short}: FAIL (0 rows)")
            failed += 1
            continue

        # Check metadata columns exist and have non-null values
        cols = df.columns
        missing_meta = [c for c in METADATA_COLS if c not in cols]
        if missing_meta:
            print(f"  {short}: FAIL (missing metadata columns: {missing_meta})")
            failed += 1
            continue

        # Check at least one row has non-null metadata
        meta_check = df.select(METADATA_COLS).na.drop("all").count()
        if meta_check == 0:
            print(f"  {short}: FAIL (all metadata columns null)")
            failed += 1
            continue

        print(f"  {short}: PASS ({count} rows)")
    except Exception as e:
        print(f"  {short}: FAIL ({e})")
        failed += 1

print("")
if failed > 0:
    print(f"FAILED: {failed} table(s) did not pass")
    spark.stop()
    sys.exit(1)
else:
    print("All 6 Bronze tables verified.")
    spark.stop()
    sys.exit(0)
