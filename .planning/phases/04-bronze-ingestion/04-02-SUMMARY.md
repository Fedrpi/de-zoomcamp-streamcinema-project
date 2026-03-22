---
phase: 04-bronze-ingestion
plan: "02"
subsystem: testing
tags: [pyspark, iceberg, spark, bronze, smoke-test, makefile]

# Dependency graph
requires:
  - phase: 04-01
    provides: "spark-streaming ingest.py with 6 Bronze Iceberg tables and metadata columns"
provides:
  - "scripts/test-bronze.py: PySpark smoke test verifying all 6 Bronze tables have rows and metadata columns"
  - "scripts/test-bronze.sh: bash wrapper launching PySpark test in spark-streaming container"
  - "make test-bronze target for automated Bronze layer verification"
affects: [phase-05-dbt, phase-08-integration]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "docker compose run --rm --no-deps -T with -v bind-mount for one-off PySpark test scripts"
    - "PySpark smoke test pattern: SparkSession + catalog config inline, sys.exit on failure"

key-files:
  created:
    - scripts/test-bronze.py
    - scripts/test-bronze.sh
  modified:
    - Makefile

key-decisions:
  - "Single PySpark script (not one docker run per table) — creates one SparkSession for all 6 table checks; avoids per-table container startup overhead"
  - "docker compose run --rm --no-deps with bind-mount — spawns isolated test container without restarting deps; -v mounts test script at runtime"

patterns-established:
  - "Bronze test pattern: for each table check count > 0, then check metadata cols exist, then check at least one non-null metadata row"
  - "Shell wrapper + Python script split — test-bronze.sh handles docker orchestration; test-bronze.py handles all logic"

requirements-completed: [LAKE-01, LAKE-02]

# Metrics
duration: 2min
completed: "2026-03-22"
---

# Phase 4 Plan 02: Bronze Smoke Test Summary

**Automated PySpark smoke test verifying all 6 Bronze Iceberg tables have rows and correct metadata columns, invokable via `make test-bronze`**

## Performance

- **Duration:** 2 min
- **Started:** 2026-03-22T19:57:01Z
- **Completed:** 2026-03-22T19:59:00Z
- **Tasks:** 1
- **Files modified:** 3

## Accomplishments
- PySpark script queries all 6 Bronze tables (users_raw, subscriptions_raw, payments_raw, films_raw, view_events_raw, rating_events_raw) in a single SparkSession
- Validates row count > 0 and all 4 metadata columns (`_kafka_offset`, `_kafka_partition`, `_ingested_at`, `_source_topic`) present and non-null per table
- Exits with non-zero code if any table fails; prints PASS/FAIL per table to stdout
- Bash wrapper using `docker compose run --rm --no-deps -T` with bind-mount injects test script into the spark-streaming container at runtime
- Makefile `test-bronze` target + `.PHONY` registration

## Task Commits

Each task was committed atomically:

1. **Task 1: Create Bronze smoke test script and Makefile target** - `3edb59d` (feat)

**Plan metadata:** (docs commit to follow)

## Files Created/Modified
- `scripts/test-bronze.py` - PySpark smoke test: connects to Iceberg REST catalog, checks all 6 Bronze tables for row counts and metadata column presence/non-null
- `scripts/test-bronze.sh` - Bash wrapper: runs test-bronze.py via `docker compose run --rm` with bind-mount
- `Makefile` - Added `test-bronze` target and `.PHONY` entry

## Decisions Made
- Single PySpark script for all 6 tables: creates one SparkSession for all checks, avoids per-table container startup overhead
- docker compose run --rm --no-deps with bind-mount: spawns isolated test container without restarting deps; test script mounted at runtime (no image rebuild needed)

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- Bronze layer has automated smoke test; `make test-bronze` can be called after `make setup` + `make seed` + `make connectors` to verify data flow end-to-end
- Phase 04 complete — Bronze ingestion infrastructure (ingest.py + Docker image + smoke test) ready for Phase 05 dbt transformations

---
*Phase: 04-bronze-ingestion*
*Completed: 2026-03-22*
