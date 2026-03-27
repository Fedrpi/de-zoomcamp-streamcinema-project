---
phase: 07-streamlit-dashboard
plan: 01
subsystem: ui
tags: [streamlit, duckdb, iceberg, minio, plotly, pandas, docker]

# Dependency graph
requires:
  - phase: 05-dbt-transformations
    provides: Gold mart Iceberg tables (mart_film_metrics, mart_viewing_trends, mart_regional_popularity) on MinIO s3://warehouse/gold/
  - phase: 01-infrastructure-foundation
    provides: MinIO service on docker network minio:9000

provides:
  - Streamlit container built from dashboard/Dockerfile, running at localhost:8501
  - DuckDB connection factory (get_connection) with MinIO S3 config and iceberg extension
  - 9 query helper functions for all 3 Gold marts with iceberg_scan
  - 3 smoke tests confirming DuckDB-to-MinIO iceberg_scan connectivity
  - docker-compose streamlit service with build context, healthcheck, env vars

affects:
  - 07-02: plan 02 (page implementations) imports from utils/queries.py

# Tech tracking
tech-stack:
  added:
    - streamlit==1.55.0
    - duckdb==1.5.1 (with httpfs + iceberg extensions)
    - plotly==6.6.0
    - pandas
    - pytest
  patterns:
    - DuckDB iceberg_scan with allow_moved_paths=true for Iceberg tables on MinIO
    - SET unsafe_enable_version_guessing=true required when Iceberg tables lack version-hint.text
    - @st.cache_resource(ttl=3600) for DuckDB connection (one per Streamlit session)
    - @st.cache_data(ttl=3600) for genre list and date range (shared across sessions)
    - Empty DataFrame returned on query error (graceful degradation)
    - Genre IN clause: f"'{g}'" join with commas — no parameterized queries in DuckDB execute()

key-files:
  created:
    - dashboard/Dockerfile
    - dashboard/app.py
    - dashboard/utils/__init__.py
    - dashboard/utils/db.py
    - dashboard/utils/queries.py
    - dashboard/tests/__init__.py
    - dashboard/tests/test_connectivity.py
    - dashboard/pages/.gitkeep
  modified:
    - docker-compose.yml

key-decisions:
  - "unsafe_enable_version_guessing=true required: DuckDB 1.5.x cannot find version-hint.text for Iceberg tables written by Spark without it; cleaner than hardcoding metadata JSON paths"
  - "DuckDB connection factory uses @st.cache_resource (one connection per Streamlit server process, not per user session)"
  - "get_genre_list and get_date_range use _conn (leading underscore) to bypass st.cache_data unhashable connection object"

patterns-established:
  - "Pattern 1: iceberg_scan path constants at module top (FILM_METRICS_PATH, VIEWING_TRENDS_PATH, REGIONAL_POPULARITY_PATH)"
  - "Pattern 2: All queries filter mart_film_metrics to latest snapshot_date via subquery"
  - "Pattern 3: All query functions return pd.DataFrame() on exception, print to stderr"

requirements-completed: [DASH-01, DASH-02, DASH-03]

# Metrics
duration: 7min
completed: 2026-03-27
---

# Phase 07 Plan 01: Streamlit Dashboard Foundation Summary

**Streamlit container at localhost:8501 with DuckDB iceberg_scan connectivity to all 3 Gold Iceberg marts on MinIO, 9 query helpers, and 3 passing smoke tests**

## Performance

- **Duration:** 7 min
- **Started:** 2026-03-27T20:28:55Z
- **Completed:** 2026-03-27T20:36:00Z
- **Tasks:** 2
- **Files modified:** 9

## Accomplishments

- Built `dashboard/` directory with Dockerfile (streamlit 1.55, duckdb 1.5.1, plotly 6.6, curl), app.py entry point, and utils/tests packages
- Implemented 9 SQL query helpers covering all 3 Gold mart schemas — film metrics, viewing trends, device breakdown, regional popularity, genre/date range filters
- Updated docker-compose streamlit service from stub (tail -f) to production build with healthcheck, env vars, volume mount, and minio depends_on
- All 3 DuckDB iceberg_scan smoke tests pass inside the container confirming MinIO Iceberg reads

## Task Commits

1. **Task 1: Create dashboard directory with Dockerfile, app.py, utils, and tests** - `cc77b0d` (feat)
2. **Task 2: Update docker-compose streamlit service and verify container** - `a8b55a3` (feat)

## Files Created/Modified

- `dashboard/Dockerfile` - python:3.11-slim with streamlit, duckdb, plotly, curl, pytest
- `dashboard/app.py` - Streamlit entry point with st.set_page_config, landing page content
- `dashboard/utils/db.py` - DuckDB connection factory with MinIO S3 + iceberg config, @st.cache_resource
- `dashboard/utils/queries.py` - 9 query functions: get_film_metrics, get_rating_distribution, get_viewing_trends, get_most_watched, get_device_breakdown, get_country_views, get_country_films, get_genre_list, get_date_range
- `dashboard/tests/test_connectivity.py` - smoke tests for all 3 Gold mart iceberg_scan reads
- `dashboard/pages/.gitkeep` - empty pages directory for Plan 02
- `docker-compose.yml` - streamlit service replaced from stub to build context with healthcheck

## Decisions Made

- `SET unsafe_enable_version_guessing=true` added to DuckDB connection — DuckDB 1.5.x requires this when Iceberg tables were written by Spark without generating `version-hint.text`. This is cleaner than hardcoding specific metadata JSON paths.
- `_conn` parameter naming for cached functions — `st.cache_data` cannot hash DuckDB connection objects; leading underscore tells Streamlit to exclude it from the cache key.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Added SET unsafe_enable_version_guessing=true to fix iceberg_scan 404**
- **Found during:** Task 2 (smoke tests inside container)
- **Issue:** DuckDB 1.5.x raises `Failed to read iceberg table. No version was provided and no version-hint could be found` — Spark-written Iceberg tables on MinIO lack `version-hint.text`, which DuckDB requires by default
- **Fix:** Added `conn.execute("SET unsafe_enable_version_guessing=true;")` to both `utils/db.py` and `tests/test_connectivity.py`
- **Files modified:** dashboard/utils/db.py, dashboard/tests/test_connectivity.py
- **Verification:** All 3 smoke tests pass (mart_film_metrics=10000 rows, mart_viewing_trends, mart_regional_popularity)
- **Committed in:** a8b55a3 (Task 2 commit)

---

**Total deviations:** 1 auto-fixed (Rule 1 — bug)
**Impact on plan:** Required fix for iceberg_scan to work. The plan's Open Question 1 anticipated this scenario. Using the setting is cleaner than hardcoding metadata paths.

## Issues Encountered

- DuckDB iceberg_scan without `version-hint.text` fails silently with "No version was provided" — resolved via `unsafe_enable_version_guessing=true` setting.

## Known Stubs

None — all query functions connect to live Gold mart data on MinIO.

## Next Phase Readiness

- Container running healthy at localhost:8501
- All 9 query functions available for Plan 02 page implementations
- `dashboard/pages/` directory ready for page files
- No blockers for Plan 02

## Self-Check: PASSED

All created files verified present. Both task commits (cc77b0d, a8b55a3) confirmed in git log.

---
*Phase: 07-streamlit-dashboard*
*Completed: 2026-03-27*
