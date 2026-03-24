---
phase: 05-dbt-transformations
plan: 03
subsystem: dbt-silver
tags: [dbt, silver, iceberg, scd2, dimensional-modeling, spark, merge, append]

dependency_graph:
  requires:
    - phase: 05-02
      provides: stg_users, stg_films, stg_subscriptions, stg_view_events, stg_rating_events, stg_payments staging models
    - phase: 05-01
      provides: dbt project setup, dbt_utils package, Spark/Iceberg infrastructure
  provides:
    - Silver dimensional layer: 3 SCD Type 2 dimension tables (dim_users, dim_films, dim_subscriptions)
    - Silver fact layer: 3 append-only fact tables (fact_views, fact_ratings, fact_payments)
    - Silver schema.yml with not-null, unique, and relationship tests for all 6 models
    - scripts/test-silver.sh idempotency smoke test
  affects: [05-04, gold-layer, airflow-orchestration]

tech-stack:
  added: []
  patterns:
    - "SCD Type 2 with Iceberg MERGE: NULL-key INSERT trick — new version rows get NULL surrogate key so MERGE ON (target.sk = source.sk) never matches, forcing INSERT. Close rows carry real SK to UPDATE existing row."
    - "Incremental watermark: _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }}) gates both CTOs"
    - "is_incremental() guard on close-rows JOIN: {{ this }} reference only safe when table exists; first run produces only new_versions"
    - "Append-only facts with partition_by event_date and LEFT JOIN to dim_* WHERE is_current=TRUE for surrogate key lookup"
    - "CDC filter op IN ('c', 'r') on fact_payments: update/delete CDC events do not produce payment fact rows"

key-files:
  created:
    - dbt/models/silver/dim_users.sql
    - dbt/models/silver/dim_films.sql
    - dbt/models/silver/dim_subscriptions.sql
    - dbt/models/silver/fact_views.sql
    - dbt/models/silver/fact_ratings.sql
    - dbt/models/silver/fact_payments.sql
    - dbt/models/silver/schema.yml
    - scripts/test-silver.sh
  modified: []

key-decisions:
  - "SCD2 NULL-key INSERT trick: new_versions rows get NULL surrogate key so MERGE never matches them, forcing INSERT; close rows carry real SK to UPDATE (set is_current=false, valid_to=close_ts)"
  - "is_incremental() guard wraps close-rows JOIN on {{ this }}: first full-load run has no existing table, so close-rows CTE only executes on incremental runs"
  - "fact_payments CDC filter op IN ('c','r'): payment updates and deletes (e.g., chargebacks) do NOT create new fact rows — avoids double-counting revenue"
  - "fact_payments joins dim_subscriptions on user_id (not subscription_id): payments table has no direct subscription_id FK, so payment-to-subscription link is via shared user_id + is_current=true"

patterns-established:
  - "Silver SCD2 pattern: config(merge, unique_key=sk, iceberg, format-version=2) + to_close/new_versions/merge_source CTEs + is_incremental() guard"
  - "Silver fact pattern: config(append, iceberg, partition_by=event_date) + events CTE with watermark + enriched CTE joining dims via is_current=true"

requirements-completed: [LAKE-03, DBT-01]

duration: 8min
completed: "2026-03-24"
---

# Phase 05 Plan 03: Silver Layer Models Summary

**Six Silver dbt models implementing SCD Type 2 dimensions (MERGE/Iceberg) and append-only facts with surrogate key lookups, plus schema tests and idempotency smoke test.**

## Performance

- **Duration:** ~8 min
- **Started:** 2026-03-24T20:42:00Z
- **Completed:** 2026-03-24T20:50:00Z
- **Tasks:** 2
- **Files modified:** 8

## Accomplishments

- 3 SCD Type 2 dimension models (dim_users, dim_films, dim_subscriptions) using Iceberg MERGE incremental strategy with format-version 2, surrogate keys via dbt_utils.generate_surrogate_key, valid_from/valid_to/is_current columns, and the NULL-key INSERT trick for safe MERGE
- 3 append-only fact models (fact_views, fact_ratings, fact_payments) partitioned by event_date/payment_date, joining to current dimension rows via is_current=TRUE to resolve surrogate keys; fact_payments filtered to CDC op IN ('c','r') only
- schema.yml declaring 20 not-null tests, 6 unique tests, and 6 relationship tests across all 6 Silver models
- scripts/test-silver.sh idempotency smoke test that runs dbt run twice and fails if any dimension row counts change on the 2nd run

## Task Commits

Each task was committed atomically:

1. **Task 1: Create 3 SCD Type 2 dimension models** - `b2a7067` (feat)
2. **Task 2: Create 3 fact models, Silver schema.yml, and idempotency smoke test** - `1517b16` (feat)

**Plan metadata:** _(docs commit follows)_

## Files Created/Modified

- `dbt/models/silver/dim_users.sql` - SCD2 user dimension: merge strategy, user_sk surrogate key, valid_from/valid_to/is_current
- `dbt/models/silver/dim_films.sql` - SCD2 film dimension: film_sk, includes cast_members/genre/release_year/duration_min/rating
- `dbt/models/silver/dim_subscriptions.sql` - SCD2 subscription dimension: subscription_sk, tier/start_date/end_date/status
- `dbt/models/silver/fact_views.sql` - Append facts: view_sk, event_date partition, joins dim_users+dim_films via is_current=true
- `dbt/models/silver/fact_ratings.sql` - Append facts: rating_sk, event_date partition, joins dim_users+dim_films via is_current=true
- `dbt/models/silver/fact_payments.sql` - Append facts: payment_sk, payment_date partition, CDC-filtered op IN ('c','r'), joins dim_users+dim_subscriptions
- `dbt/models/silver/schema.yml` - not_null/unique on all 6 SKs, relationship tests on all FK columns
- `scripts/test-silver.sh` - Idempotency smoke test: 2x dbt run + dim row count comparison

## Decisions Made

1. **NULL-key INSERT trick for SCD2**: new_versions CTE produces NULL surrogate key so MERGE ON (target.sk = source.sk) never matches, forcing INSERT. This is the correct Iceberg/dbt-spark SCD2 pattern — dbt-spark does not support `delete+insert` strategy.

2. **is_incremental() guard on close-rows JOIN**: The close-rows portion of merge_source references `{{ this }}` (the existing table). On first full run the table does not exist yet, so this JOIN must be conditional. Wrapped in `{% if is_incremental() %}` block per research Pattern 5.

3. **fact_payments CDC filter**: op IN ('c', 'r') only. A payment update (op='u') e.g. status change from 'pending' to 'completed' should not create a second payment fact row, as that would double-count revenue.

4. **fact_payments joins dim_subscriptions via user_id**: The stg_payments model exposes user_id but not subscription_id. The payment-to-subscription surrogate key link is resolved by joining dim_subscriptions on user_id + is_current=TRUE.

## Deviations from Plan

None — plan executed exactly as written. All patterns followed from Research Pattern 5 (SCD2 MERGE) and Pattern 6 (append facts).

## Known Stubs

None — all 6 Silver models are fully wired to staging sources. Surrogate keys are generated via dbt_utils.generate_surrogate_key. Dimension joins use is_current=TRUE. The idempotency test is complete.

## Issues Encountered

None.

## Next Phase Readiness

- Silver layer is complete and ready for Gold mart models (Plan 04)
- dim_users, dim_films, dim_subscriptions available as dimension lookups for Gold aggregations
- fact_views and fact_ratings available for film metrics and viewing trends aggregations
- fact_payments available for revenue aggregations
- Idempotency test script ready to validate Silver correctness after full data load

---
*Phase: 05-dbt-transformations*
*Completed: 2026-03-24*

## Self-Check: PASSED

Files exist:
- FOUND: dbt/models/silver/dim_users.sql
- FOUND: dbt/models/silver/dim_films.sql
- FOUND: dbt/models/silver/dim_subscriptions.sql
- FOUND: dbt/models/silver/fact_views.sql
- FOUND: dbt/models/silver/fact_ratings.sql
- FOUND: dbt/models/silver/fact_payments.sql
- FOUND: dbt/models/silver/schema.yml
- FOUND: scripts/test-silver.sh

Commits exist:
- FOUND: b2a7067 (feat(05-03): create 3 SCD Type 2 dimension models with MERGE incremental strategy)
- FOUND: 1517b16 (feat(05-03): create 3 append-only fact models, Silver schema.yml, and idempotency test)
