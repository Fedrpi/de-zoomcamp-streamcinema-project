import os
import duckdb
import streamlit as st


@st.cache_resource(ttl=3600)
def get_connection():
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
