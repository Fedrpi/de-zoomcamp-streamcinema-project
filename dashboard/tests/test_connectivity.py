import os
import duckdb
import pytest


def get_test_connection():
    conn = duckdb.connect()
    conn.execute("INSTALL httpfs; LOAD httpfs;")
    conn.execute("INSTALL iceberg; LOAD iceberg;")
    conn.execute("SET s3_region='us-east-1';")
    conn.execute("SET s3_url_style='path';")
    conn.execute("SET s3_use_ssl=false;")
    conn.execute("SET s3_endpoint='minio:9000';")
    conn.execute(f"SET s3_access_key_id='{os.environ['MINIO_ROOT_USER']}';")
    conn.execute(f"SET s3_secret_access_key='{os.environ['MINIO_ROOT_PASSWORD']}';")
    # DuckDB 1.5.x requires this for Iceberg tables without version-hint.text
    conn.execute("SET unsafe_enable_version_guessing=true;")
    return conn


def test_film_metrics():
    conn = get_test_connection()
    df = conn.execute(
        "SELECT COUNT(*) as cnt FROM iceberg_scan('s3://warehouse/gold/mart_film_metrics', allow_moved_paths=true)"
    ).df()
    assert df["cnt"][0] > 0, "mart_film_metrics is empty"


def test_viewing_trends():
    conn = get_test_connection()
    df = conn.execute(
        "SELECT COUNT(*) as cnt FROM iceberg_scan('s3://warehouse/gold/mart_viewing_trends', allow_moved_paths=true)"
    ).df()
    assert df["cnt"][0] > 0, "mart_viewing_trends is empty"


def test_regional_popularity():
    conn = get_test_connection()
    df = conn.execute(
        "SELECT COUNT(*) as cnt FROM iceberg_scan('s3://warehouse/gold/mart_regional_popularity', allow_moved_paths=true)"
    ).df()
    assert df["cnt"][0] > 0, "mart_regional_popularity is empty"
