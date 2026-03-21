---
phase: 02-synthetic-data-generators
plan: 01
subsystem: database
tags: [postgres, mongodb, kafka, docker, python, faker, psycopg2, pymongo, confluent-kafka]

# Dependency graph
requires:
  - phase: 01-infrastructure-foundation
    provides: docker-compose.yml with postgres/mongodb/kafka services and health checks, postgres/init/01-init.sql with streamcinema DB and debezium user

provides:
  - postgres/init/02-seed-schema.sql with users/subscriptions/payments DDL in streamcinema DB
  - generators/ directory with Dockerfile, requirements.txt, films.json (10K film catalog)
  - docker-compose.yml data-generator service with build context, depends_on, and environment vars

affects:
  - 02-synthetic-data-generators (plan 02 — seed.py implementation depends on this infrastructure)
  - 03-cdc-pipeline (debezium GRANT SELECT already applied to users/subscriptions/payments tables)

# Tech tracking
tech-stack:
  added:
    - psycopg2-binary==2.9.11 (Postgres Python driver)
    - pymongo==4.16.0 (MongoDB Python driver)
    - confluent-kafka==2.13.2 (Kafka producer — librdkafka-backed)
    - Faker==40.11.0 (synthetic data generation)
  patterns:
    - Postgres DDL in numbered init scripts (alphabetical execution order via docker-entrypoint-initdb.d)
    - \connect directive to target correct database in multi-DB Postgres container
    - Profile-gated docker-compose service with depends_on condition:service_healthy
    - generators/ directory layout with Dockerfile, requirements.txt, films.json as static artifact

key-files:
  created:
    - postgres/init/02-seed-schema.sql
    - generators/Dockerfile
    - generators/requirements.txt
    - generators/films.json
  modified:
    - docker-compose.yml (data-generator service: stub → buildable service)

key-decisions:
  - "films.json generated offline with curated genre/director/country pools and committed as static artifact per D-06; 10,000 documents with all DATA-02 required fields"
  - "GRANT SELECT on users/subscriptions/payments to debezium applied in 02-seed-schema.sql so Phase 3 CDC works without additional DDL"
  - "data-generator depends_on postgres/mongodb/kafka with condition:service_healthy — no retry loops needed in seed.py per D-03"

patterns-established:
  - "Pattern: Postgres init scripts numbered 01-, 02- for predictable alphabetical execution order"
  - "Pattern: generators/ directory is self-contained build context — Dockerfile, requirements, and data artifact co-located"
  - "Pattern: MONGO_URI always includes ?replicaSet=rs0 to support change streams for Phase 3 CDC"

requirements-completed: [DATA-01, DATA-02, DATA-03]

# Metrics
duration: 2min
completed: 2026-03-22
---

# Phase 2 Plan 1: Synthetic Data Infrastructure Summary

**Postgres seed DDL (3 tables with FK constraints and debezium grants), generators/ directory with Dockerfile and pinned requirements.txt, and 10,000-film catalog in films.json with docker-compose data-generator service fully wired to build from ./generators with health-gated depends_on**

## Performance

- **Duration:** 2 min
- **Started:** 2026-03-21T21:34:33Z
- **Completed:** 2026-03-21T21:36:58Z
- **Tasks:** 2
- **Files modified:** 5

## Accomplishments

- Created `postgres/init/02-seed-schema.sql` with `CREATE TABLE IF NOT EXISTS` DDL for users, subscriptions, payments in the streamcinema DB — FK constraints, idempotent, and debezium `GRANT SELECT` pre-applied for Phase 3 CDC
- Created `generators/` directory with Dockerfile (FROM python:3.11-slim), requirements.txt (4 pinned dependencies), and films.json (10,000 film documents with all DATA-02 required fields: title, genre, director, cast, country, year, duration_min, rating, description)
- Updated docker-compose.yml `data-generator` service from stub (`image: python:3.11-slim`, `command: echo "..."`) to buildable service (`build: ./generators`) with `depends_on` condition:service_healthy for postgres, mongodb, kafka, and full environment block for all three connections

## Task Commits

Each task was committed atomically:

1. **Task 1: Create Postgres seed schema and generators directory with Dockerfile, requirements.txt, films.json** - `3d24335` (feat)
2. **Task 2: Update docker-compose.yml data-generator service from stub to buildable service** - `0434cf2` (feat)

**Plan metadata:** (docs commit — see below)

## Files Created/Modified

- `postgres/init/02-seed-schema.sql` - CREATE TABLE DDL for users/subscriptions/payments in streamcinema DB; includes `\connect streamcinema`, FK constraints, debezium GRANT SELECT
- `generators/Dockerfile` - FROM python:3.11-slim; copies requirements.txt, seed.py, films.json; CMD python seed.py
- `generators/requirements.txt` - Pinned: psycopg2-binary==2.9.11, pymongo==4.16.0, confluent-kafka==2.13.2, Faker==40.11.0
- `generators/films.json` - 10,000 film catalog documents generated offline; all DATA-02 fields present
- `docker-compose.yml` - data-generator service updated: build: ./generators, depends_on with condition:service_healthy, environment with POSTGRES_HOST/PORT/DB/USER/PASSWORD/MONGO_URI/KAFKA_BOOTSTRAP_SERVERS

## Decisions Made

- Used `\connect streamcinema` explicitly in 02-seed-schema.sql to prevent tables landing in wrong DB after 01-init.sql shifts connection context to airflow_db/iceberg_catalog
- Applied `GRANT SELECT ON users, subscriptions, payments TO debezium` in the DDL file — avoids requiring separate DDL in Phase 3
- Generated films.json offline with a Python helper script (deleted after generation) using curated pools for genre (15), country (15 weighted), names (70+ first/last), and description templates
- MONGO_URI includes `?replicaSet=rs0` from the start to ensure Phase 3 CDC change streams work without URI changes

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

- All infrastructure for Plan 02 is ready: Postgres schema defined, generators/ directory has all non-code artifacts, docker-compose.yml data-generator builds from ./generators
- Plan 02 can focus entirely on writing seed.py against the known schema and working Docker build context
- `docker compose config` validates successfully — no compose file issues

---
*Phase: 02-synthetic-data-generators*
*Completed: 2026-03-22*

## Self-Check: PASSED

- FOUND: postgres/init/02-seed-schema.sql
- FOUND: generators/Dockerfile
- FOUND: generators/requirements.txt
- FOUND: generators/films.json
- FOUND: .planning/phases/02-synthetic-data-generators/02-01-SUMMARY.md
- FOUND: Task 1 commit 3d24335 (feat(02-01): add Postgres seed schema and generators directory)
- FOUND: Task 2 commit 0434cf2 (feat(02-01): update data-generator service from stub to buildable service)
- FOUND: Metadata commit b26922f (docs(02-01): complete synthetic-data-infrastructure plan)
