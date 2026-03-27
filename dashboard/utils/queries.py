import sys
import pandas as pd
import streamlit as st

FILM_METRICS_PATH = "s3://warehouse/gold/mart_film_metrics"
VIEWING_TRENDS_PATH = "s3://warehouse/gold/mart_viewing_trends"
REGIONAL_POPULARITY_PATH = "s3://warehouse/gold/mart_regional_popularity"


@st.cache_data(ttl=3600)
def get_genre_list(_conn):
    """Return sorted list of distinct genre strings from mart_film_metrics (latest snapshot)."""
    sql = f"""
        SELECT DISTINCT genre
        FROM iceberg_scan('{FILM_METRICS_PATH}', allow_moved_paths=true)
        WHERE snapshot_date = (
            SELECT MAX(snapshot_date)
            FROM iceberg_scan('{FILM_METRICS_PATH}', allow_moved_paths=true)
        )
        ORDER BY genre
    """
    try:
        df = _conn.execute(sql).df()
        return df["genre"].dropna().tolist()
    except Exception as e:
        print(f"get_genre_list error: {e}", file=sys.stderr)
        return []


@st.cache_data(ttl=3600)
def get_date_range(_conn):
    """Return (min_date, max_date) tuple from mart_viewing_trends."""
    sql = f"""
        SELECT MIN(view_date), MAX(view_date)
        FROM iceberg_scan('{VIEWING_TRENDS_PATH}', allow_moved_paths=true)
    """
    try:
        df = _conn.execute(sql).df()
        row = df.iloc[0]
        return (row[0], row[1])
    except Exception as e:
        print(f"get_date_range error: {e}", file=sys.stderr)
        return (None, None)


def get_film_metrics(conn, top_n: int, genres: list, start_date=None, end_date=None):
    """Return top N films by avg_rating from mart_film_metrics (latest snapshot)."""
    genre_clause = ""
    if genres:
        genre_list = ", ".join(f"'{g}'" for g in genres)
        genre_clause = f"AND genre IN ({genre_list})"

    sql = f"""
        SELECT title, genre, avg_rating, rating_count, view_count, unique_viewers
        FROM iceberg_scan('{FILM_METRICS_PATH}', allow_moved_paths=true)
        WHERE snapshot_date = (
            SELECT MAX(snapshot_date)
            FROM iceberg_scan('{FILM_METRICS_PATH}', allow_moved_paths=true)
        )
        {genre_clause}
        ORDER BY avg_rating DESC NULLS LAST
        LIMIT {top_n}
    """
    try:
        return conn.execute(sql).df()
    except Exception as e:
        print(f"get_film_metrics error: {e}", file=sys.stderr)
        return pd.DataFrame()


def get_rating_distribution(conn, genres: list):
    """Return avg_rating values for histogram (latest snapshot, filtered by genres)."""
    genre_clause = ""
    if genres:
        genre_list = ", ".join(f"'{g}'" for g in genres)
        genre_clause = f"AND genre IN ({genre_list})"

    sql = f"""
        SELECT avg_rating
        FROM iceberg_scan('{FILM_METRICS_PATH}', allow_moved_paths=true)
        WHERE snapshot_date = (
            SELECT MAX(snapshot_date)
            FROM iceberg_scan('{FILM_METRICS_PATH}', allow_moved_paths=true)
        )
        AND avg_rating IS NOT NULL
        {genre_clause}
    """
    try:
        return conn.execute(sql).df()
    except Exception as e:
        print(f"get_rating_distribution error: {e}", file=sys.stderr)
        return pd.DataFrame()


def get_viewing_trends(conn, genres: list, start_date, end_date):
    """Return daily view volume by genre from mart_viewing_trends."""
    genre_clause = ""
    if genres:
        genre_list = ", ".join(f"'{g}'" for g in genres)
        genre_clause = f"AND genre IN ({genre_list})"

    sql = f"""
        SELECT
            view_date,
            genre,
            SUM(view_count)       AS view_count,
            SUM(unique_viewers)   AS unique_viewers,
            SUM(films_watched)    AS films_watched
        FROM iceberg_scan('{VIEWING_TRENDS_PATH}', allow_moved_paths=true)
        WHERE view_date BETWEEN '{start_date}' AND '{end_date}'
        {genre_clause}
        GROUP BY view_date, genre
        ORDER BY view_date
    """
    try:
        return conn.execute(sql).df()
    except Exception as e:
        print(f"get_viewing_trends error: {e}", file=sys.stderr)
        return pd.DataFrame()


def get_most_watched(conn, genres: list, start_date, end_date, limit=10):
    """Return top films by view count from mart_regional_popularity."""
    genre_clause = ""
    if genres:
        genre_list = ", ".join(f"'{g}'" for g in genres)
        genre_clause = f"AND genre IN ({genre_list})"

    sql = f"""
        SELECT title, genre, SUM(view_count) AS view_count
        FROM iceberg_scan('{REGIONAL_POPULARITY_PATH}', allow_moved_paths=true)
        WHERE view_date BETWEEN '{start_date}' AND '{end_date}'
        {genre_clause}
        GROUP BY title, genre
        ORDER BY view_count DESC
        LIMIT {limit}
    """
    try:
        return conn.execute(sql).df()
    except Exception as e:
        print(f"get_most_watched error: {e}", file=sys.stderr)
        return pd.DataFrame()


def get_device_breakdown(conn, genres: list, start_date, end_date):
    """Return view count by device from mart_viewing_trends."""
    genre_clause = ""
    if genres:
        genre_list = ", ".join(f"'{g}'" for g in genres)
        genre_clause = f"AND genre IN ({genre_list})"

    sql = f"""
        SELECT device, SUM(view_count) AS view_count
        FROM iceberg_scan('{VIEWING_TRENDS_PATH}', allow_moved_paths=true)
        WHERE view_date BETWEEN '{start_date}' AND '{end_date}'
        {genre_clause}
        GROUP BY device
        ORDER BY view_count DESC
    """
    try:
        return conn.execute(sql).df()
    except Exception as e:
        print(f"get_device_breakdown error: {e}", file=sys.stderr)
        return pd.DataFrame()


def get_country_views(conn, top_n: int, genres: list, start_date, end_date):
    """Return top N countries by total view count from mart_regional_popularity."""
    genre_clause = ""
    if genres:
        genre_list = ", ".join(f"'{g}'" for g in genres)
        genre_clause = f"AND genre IN ({genre_list})"

    sql = f"""
        SELECT
            user_country,
            SUM(view_count)     AS view_count,
            SUM(unique_viewers) AS unique_viewers
        FROM iceberg_scan('{REGIONAL_POPULARITY_PATH}', allow_moved_paths=true)
        WHERE view_date BETWEEN '{start_date}' AND '{end_date}'
        {genre_clause}
        GROUP BY user_country
        ORDER BY view_count DESC
        LIMIT {top_n}
    """
    try:
        return conn.execute(sql).df()
    except Exception as e:
        print(f"get_country_views error: {e}", file=sys.stderr)
        return pd.DataFrame()


def get_country_films(conn, country: str, genres: list, start_date, end_date, limit=10):
    """Return top films for a specific country from mart_regional_popularity."""
    genre_clause = ""
    if genres:
        genre_list = ", ".join(f"'{g}'" for g in genres)
        genre_clause = f"AND genre IN ({genre_list})"

    sql = f"""
        SELECT
            title,
            genre,
            SUM(view_count)   AS view_count,
            AVG(avg_rating)   AS avg_rating
        FROM iceberg_scan('{REGIONAL_POPULARITY_PATH}', allow_moved_paths=true)
        WHERE user_country = '{country}'
        AND view_date BETWEEN '{start_date}' AND '{end_date}'
        {genre_clause}
        GROUP BY title, genre
        ORDER BY view_count DESC
        LIMIT {limit}
    """
    try:
        return conn.execute(sql).df()
    except Exception as e:
        print(f"get_country_films error: {e}", file=sys.stderr)
        return pd.DataFrame()
