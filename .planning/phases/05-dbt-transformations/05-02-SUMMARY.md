---
phase: 05-dbt-transformations
plan: 02
subsystem: dbt-staging
tags: [dbt, staging, iceberg, bronze, cdc, spark]
dependency_graph:
  requires: [05-01-SUMMARY.md, 04-01-SUMMARY.md]
  provides: [dbt-staging-layer]
  affects: [dbt/models/staging/]
tech_stack:
  added: []
  patterns:
    - CDC before/after struct flattening via CASE on op field
    - Epoch ms STRING to TIMESTAMP via FROM_UNIXTIME(CAST(timestamp AS BIGINT)/1000)
    - dbt source() macro for Bronze Iceberg table references
key_files:
  created:
    - dbt/models/staging/sources.yml
    - dbt/models/staging/schema.yml
    - dbt/models/staging/stg_users.sql
    - dbt/models/staging/stg_subscriptions.sql
    - dbt/models/staging/stg_payments.sql
    - dbt/models/staging/stg_films.sql
    - dbt/models/staging/stg_view_events.sql
    - dbt/models/staging/stg_rating_events.sql
  modified: []
decisions:
  - "CAST(timestamp AS BIGINT) before FROM_UNIXTIME: Bronze stores timestamp as STRING (from_json parse), not LONG — requires explicit BIGINT cast before division and epoch conversion"
  - "CAST(amount AS DOUBLE) in stg_payments: Bronze payments.amount stored as STRING, explicit DOUBLE cast applied at staging layer"
metrics:
  duration: 70s
  completed_date: "2026-03-24"
  tasks_completed: 2
  files_modified: 8
---

# Phase 05 Plan 02: dbt Staging Layer Summary

**One-liner:** Six dbt staging views flattening CDC before/after structs and casting epoch timestamps, plus sources.yml and schema.yml with not_null tests on all key columns.

## What Was Built

- **sources.yml**: Declares the Bronze Iceberg catalog (`database: rest`, `schema: bronze`) and all 6 raw tables as dbt sources, enabling the `{{ source('bronze', 'table_raw') }}` macro pattern across all staging models.

- **schema.yml**: not_null data quality tests on primary/natural keys and essential columns for all 6 staging models — catches Bronze data quality issues before they propagate to Silver.

- **4 CDC staging models** (stg_users, stg_subscriptions, stg_payments, stg_films): Each uses a CASE on the `op` field to extract fields from `after.*` for insert/update/read operations and from `before.*` for delete operations. All pass through `op`, `ts_ms`, and `_ingested_at` for downstream Silver incremental logic. Reserved SQL words renamed: `cast` → `cast_members`, `year` → `release_year`.

- **2 direct event staging models** (stg_view_events, stg_rating_events): Thin views with no CDC envelope processing. Cast epoch milliseconds stored as STRING in Bronze to TIMESTAMP via `CAST(FROM_UNIXTIME(CAST(timestamp AS BIGINT) / 1000) AS TIMESTAMP)`. Keep `_ingested_at` as incremental watermark for downstream fact models.

## Tasks Completed

| Task | Name | Commit | Files Modified |
|------|------|--------|----------------|
| 1 | Create sources.yml, schema.yml, and 4 CDC staging models | 28f13d8 | sources.yml, schema.yml, stg_users.sql, stg_subscriptions.sql, stg_payments.sql, stg_films.sql |
| 2 | Create 2 direct event staging models | d9b598a | stg_view_events.sql, stg_rating_events.sql |

## Decisions Made

1. **CAST(timestamp AS BIGINT) deviation from plan**: The plan specified `FROM_UNIXTIME(timestamp / 1000)` treating timestamp as LONG. However, `ingest.py` defines the Bronze schema with `StructField("timestamp", StringType())` — all fields are parsed via `from_json` as strings. The correct form is `CAST(FROM_UNIXTIME(CAST(timestamp AS BIGINT) / 1000) AS TIMESTAMP)` to first convert STRING to BIGINT before the epoch arithmetic.

2. **CAST(amount AS DOUBLE) in stg_payments**: Similarly, Bronze `payments_raw.amount` is stored as STRING (from `StringType()` in the schema definition). Applied explicit DOUBLE cast at the staging layer to ensure downstream Silver models receive correct numeric type.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Timestamp and amount type handling for STRING Bronze storage**
- **Found during:** Task 1 and Task 2 review of ingest.py
- **Issue:** Plan specified `FROM_UNIXTIME(timestamp / 1000)` and `after.amount` directly, but Bronze tables store all fields as STRING type via `from_json` with `StringType()` schemas. Direct arithmetic on STRING would fail at query time.
- **Fix:** Added `CAST(timestamp AS BIGINT)` before epoch division in event staging models; added `CAST(after.amount AS DOUBLE)` in stg_payments.
- **Files modified:** stg_view_events.sql, stg_rating_events.sql, stg_payments.sql
- **Commit:** 28f13d8, d9b598a

## Known Stubs

None — all staging models are complete with correct source references, column extractions, and type casts.

## Self-Check: PASSED

Files exist:
- FOUND: dbt/models/staging/sources.yml
- FOUND: dbt/models/staging/schema.yml
- FOUND: dbt/models/staging/stg_users.sql
- FOUND: dbt/models/staging/stg_subscriptions.sql
- FOUND: dbt/models/staging/stg_payments.sql
- FOUND: dbt/models/staging/stg_films.sql
- FOUND: dbt/models/staging/stg_view_events.sql
- FOUND: dbt/models/staging/stg_rating_events.sql

Commits exist:
- FOUND: 28f13d8 (feat(05-02): create sources.yml, schema.yml, and 4 CDC staging models)
- FOUND: d9b598a (feat(05-02): create 2 direct event staging models with timestamp casting)
