---
phase: 05-dbt-transformations
plan: 04
subsystem: dbt-gold
tags: [dbt, gold, iceberg, mart, enriched-facts, dimensional-modeling, spark, table-materialization]

dependency_graph:
  requires:
    - phase: 05-03
      provides: dim_users, dim_films, dim_subscriptions, fact_views, fact_ratings, fact_payments Silver models
    - phase: 05-01
      provides: dbt project setup, Gold materialization config (table, iceberg, schema:gold)
  provides:
    - Gold enriched fact tables: fact_film_views, fact_ratings (denormalized with dim attributes)
    - Gold mart tables: mart_film_metrics, mart_viewing_trends, mart_regional_popularity
    - Gold schema.yml with documentation and tests for all 5 models
  affects: [06-airflow-orchestration, 07-streamlit-dashboard]

tech-stack:
  added: []
  patterns:
    - "Gold enriched facts: table materialization + LEFT JOIN Silver dims with is_current=TRUE for denormalization"
    - "Gold mart aggregation: LEFT JOIN dims with is_current=TRUE + GROUP BY for dashboard-ready metrics"
    - "Snapshot partitioning: mart_film_metrics uses CURRENT_DATE() as snapshot_date partition; marts use event_date as view_date"
    - "All Gold models use table (not incremental) materialization — full rebuild each run"

key-files:
  created:
    - dbt/models/gold/fact_film_views.sql
    - dbt/models/gold/fact_ratings.sql
    - dbt/models/gold/mart_film_metrics.sql
    - dbt/models/gold/mart_viewing_trends.sql
    - dbt/models/gold/mart_regional_popularity.sql
    - dbt/models/gold/schema.yml
  modified: []

key-decisions:
  - "Gold enriched facts join Silver facts on surrogate keys (user_sk, film_sk): Silver fact models already resolved natural keys to SKs, so Gold joins on SK directly"
  - "mart_film_metrics uses CURRENT_DATE() as snapshot_date: produces one row per current film partitioned by today's date, dashboard reads latest partition"
  - "mart_regional_popularity uses du.country (user's country) not df.country (film's country): DASH-03 requires regional breakdown by viewer region, not film origin"
  - "All dim joins in Gold include is_current=TRUE: ensures denormalization uses latest dimension attributes only"

requirements-completed: [LAKE-04, DBT-02]

duration: 5min
completed: "2026-03-24"
---

# Phase 05 Plan 04: Gold Layer Models Summary

**Five Gold dbt models: 2 enriched fact tables denormalizing Silver facts with dimension attributes (table materialization, Iceberg, daily partitioned) and 3 aggregate marts providing dashboard-ready film metrics, viewing trends, and regional popularity.**

## Performance

- **Duration:** ~5 min
- **Started:** 2026-03-24T20:47:23Z
- **Completed:** 2026-03-24T20:52:00Z
- **Tasks:** 3
- **Files modified:** 6

## Accomplishments

- 2 Gold enriched fact tables: `fact_film_views` (view events + film/user attributes) and `fact_ratings` (rating events + film/user attributes), both with table materialization, Iceberg format, event_date partitioning, and is_current=TRUE guards on all dim joins
- 3 Gold mart models: `mart_film_metrics` (per-film view_count, avg_completion_pct, unique_viewers, avg_rating, rating_count; partitioned by snapshot_date), `mart_viewing_trends` (daily genre/device breakdown; partitioned by view_date), `mart_regional_popularity` (per-country film rankings with view_count, unique_viewers, avg_rating; partitioned by view_date)
- All 5 Gold models use `materialized = 'table'` and `file_format = 'iceberg'` per Gold layer config
- Gold schema.yml with descriptions and not-null tests on key columns + unique tests on enriched fact SKs

## Task Commits

Each task was committed atomically:

1. **Task 1: Create 2 Gold enriched fact tables** - `1796d17` (feat)
2. **Task 2: Create 3 Gold mart models** - `1e7ce9e` (feat)
3. **Task 3: Create Gold schema.yml** - `32fa086` (feat)

**Plan metadata:** _(docs commit follows)_

## Files Created/Modified

- `dbt/models/gold/fact_film_views.sql` - Enriched view events: view_sk, event_ts, event_date, progress_pct, device + user_id/user_sk/user_name/user_email/user_country + film_id/film_sk/title/genre/director/film_country/release_year/duration_min/catalog_rating
- `dbt/models/gold/fact_ratings.sql` - Enriched rating events: rating_sk, stars, event_ts, event_date + user_id/user_sk/user_name/user_country + film_id/film_sk/title/genre/director/film_country/release_year
- `dbt/models/gold/mart_film_metrics.sql` - Per-film aggregates: film_sk/film_id/title/genre/director/film_country/release_year/duration_min/catalog_rating + view_count/avg_completion_pct/unique_viewers/avg_rating/rating_count/latest_rating_ts + snapshot_date
- `dbt/models/gold/mart_viewing_trends.sql` - Daily genre/device breakdown: view_date, genre, device, view_count, unique_viewers, avg_completion_pct, films_watched
- `dbt/models/gold/mart_regional_popularity.sql` - Regional film rankings: view_date, user_country, film_id, title, genre, view_count, unique_viewers, avg_completion_pct, avg_rating
- `dbt/models/gold/schema.yml` - not_null + unique on fact SKs; not_null on mart key columns; descriptions for all 5 Gold models

## Decisions Made

1. **Gold enriched facts join on surrogate keys**: Silver fact_views and fact_ratings already carry user_sk and film_sk (resolved from natural keys in Silver fact models). Gold enriched facts join on these SKs directly with `is_current=TRUE` guard to pull latest dimension attributes.

2. **mart_film_metrics snapshot_date pattern**: Uses `CURRENT_DATE()` as `snapshot_date` — produces one row per current film (WHERE f.is_current=TRUE) with today's aggregated metrics. Dashboard queries the latest snapshot_date partition.

3. **mart_regional_popularity uses user country**: DASH-03 requirement is "top films per country" meaning viewer region. `du.country` (user's country from dim_users) is the correct dimension, not `df.country` (film origin country).

4. **All Gold models are table materialization**: Gold layer is dashboard-serving; full rebuild each run ensures consistency. No incremental complexity needed at Gold layer.

## Deviations from Plan

None — plan executed exactly as written. All SQL matches plan specifications. Column names confirmed against Silver model sources before writing.

## Known Stubs

None — all 5 Gold models are fully wired to Silver sources via `ref()`. Joins use surrogate keys from Silver fact tables. All dimension joins include `is_current=TRUE` guards. The models are complete and ready for Phase 6 Airflow orchestration and Phase 7 Streamlit dashboard.

## Issues Encountered

None.

## Next Phase Readiness

- Gold layer is complete and ready for Phase 6 (Airflow orchestration)
- mart_film_metrics provides DASH-01 data: per-film avg_rating, view_count, rating_count
- mart_viewing_trends provides DASH-02 data: daily view volume, device breakdown, genre breakdown
- mart_regional_popularity provides DASH-03 data: top films per country, regional view counts
- All Gold models use `file_format = 'iceberg'` — compatible with Spark Thrift Server queries from Airflow and Streamlit

---
*Phase: 05-dbt-transformations*
*Completed: 2026-03-24*

## Self-Check: PASSED

Files exist:
- FOUND: dbt/models/gold/fact_film_views.sql
- FOUND: dbt/models/gold/fact_ratings.sql
- FOUND: dbt/models/gold/mart_film_metrics.sql
- FOUND: dbt/models/gold/mart_viewing_trends.sql
- FOUND: dbt/models/gold/mart_regional_popularity.sql
- FOUND: dbt/models/gold/schema.yml

Commits exist:
- FOUND: 1796d17 (feat(05-04): create 2 Gold enriched fact tables)
- FOUND: 1e7ce9e (feat(05-04): create 3 Gold mart models for dashboard)
- FOUND: 32fa086 (feat(05-04): create Gold schema.yml with documentation and tests)
