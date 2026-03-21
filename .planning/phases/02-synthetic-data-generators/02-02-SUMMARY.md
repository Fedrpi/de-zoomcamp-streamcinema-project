---
phase: 02-synthetic-data-generators
plan: "02"
subsystem: data-generation
tags: [python, psycopg2, pymongo, confluent-kafka, faker, postgres, mongodb, kafka, seed]

# Dependency graph
requires:
  - phase: 02-01
    provides: "generators/Dockerfile, generators/requirements.txt, generators/films.json, postgres/init/02-seed-schema.sql, docker-compose data-generator service"
provides:
  - "generators/seed.py — three-stage sequential data generator"
  - "100K users, 150K subscriptions, 250K payments in Postgres streamcinema DB"
  - "10K film documents in MongoDB streamcinema.films collection"
  - "600K view_events + 400K rating_events in Kafka topics"
  - "Idempotent seed (truncate-first Postgres, drop-and-recreate MongoDB)"
affects:
  - phase-03-cdc  # Debezium CDC needs populated Postgres + MongoDB
  - phase-04-bronze  # Kafka topics need messages for Bronze ingestion

# Tech tracking
tech-stack:
  added:
    - "psycopg2-binary 2.9.11 — bulk Postgres inserts via execute_values"
    - "pymongo 4.16.0 — MongoDB insert_many with batch loading"
    - "confluent-kafka 2.13.2 — high-throughput Kafka producer"
    - "Faker 40.11.0 — synthetic names, emails, dates, countries"
  patterns:
    - "Three-stage sequential generator with in-memory ID pass-through"
    - "Truncate-first idempotency for Postgres (TRUNCATE ... RESTART IDENTITY CASCADE)"
    - "Drop-and-recreate idempotency for MongoDB (collection.drop() before insert_many)"
    - "Batch generation and insert in chunks of 5000 (Postgres) / 1000 (MongoDB) to avoid memory bloat"
    - "confluent-kafka flush() before container exit to prevent message loss"

key-files:
  created:
    - generators/seed.py
  modified: []

key-decisions:
  - "Truncate-first idempotency chosen over ON CONFLICT — simpler, faster for a seed script, satisfies no-duplicate constraint"
  - "Client-side UUID generation in Python for user_ids — avoids SELECT-after-INSERT round trip for 100K IDs"
  - "producer.poll(0) every 10K messages during Kafka produce loop — drains delivery callbacks without blocking"
  - "Postgres tables applied manually via psql -f since 02-seed-schema.sql was added after initial make up — tables are correct on fresh docker volumes"

patterns-established:
  - "ID pass-through pattern: seed_postgres() returns user_ids list; seed_mongodb() returns film_ids list; seed_kafka() consumes both — no DB re-queries for FK consistency"
  - "Batch-first generation: generate BATCH_SIZE rows, insert immediately, discard batch, repeat — never accumulate all rows in memory"

requirements-completed: [DATA-01, DATA-02, DATA-03]

# Metrics
duration: 5min
completed: "2026-03-22"
---

# Phase 2 Plan 02: Seed Script — Summary

**Three-stage Python seed script producing 100K users/150K subscriptions/250K payments in Postgres, 10K films in MongoDB, and 1M Kafka events (600K view_events + 400K rating_events) with in-memory ID pass-through for referential consistency**

## Performance

- **Duration:** 5 min
- **Started:** 2026-03-21T21:39:33Z
- **Completed:** 2026-03-21T21:45:13Z
- **Tasks:** 2
- **Files modified:** 1 (generators/seed.py created)

## Accomplishments

- Implemented `generators/seed.py` with three sequential generator functions matching all acceptance criteria: `seed_postgres()`, `seed_mongodb()`, `seed_kafka(user_ids, film_ids)`
- `make seed` builds Docker image and runs all three stages in 43 seconds total (31s Postgres, 0.2s MongoDB, 12s Kafka)
- Verified idempotency: second `make seed` run produces identical row counts (100K/150K/250K/10K), not doubled
- Kafka topics `view_events` and `rating_events` contain correctly structured JSON messages with real user_id and film_id values

## Task Commits

Each task was committed atomically:

1. **Task 1: Implement seed.py with three sequential generators** - `19a6ba3` (feat)
2. **Task 2: Build and run make seed, verify all three data targets** - execution only, no file changes (verification via docker commands)

**Plan metadata:** (docs commit — see below)

## Files Created/Modified

- `generators/seed.py` — Three-stage sequential data generator: seed_postgres() + seed_mongodb() + seed_kafka()

## Decisions Made

- **Truncate-first idempotency** for Postgres (`TRUNCATE payments, subscriptions, users RESTART IDENTITY CASCADE`) — simpler and faster than ON CONFLICT for a seed script
- **Drop-and-recreate idempotency** for MongoDB (`films_col.drop()` before insert_many) — safe no-op if collection absent
- **Client-side UUID generation** (`str(uuid.uuid4())`) for user PKs — avoids a SELECT-after-INSERT round trip for 100K IDs; same UUID goes into INSERT and into the user_ids list for FK references
- **Manual schema apply** needed during this execution: `02-seed-schema.sql` was added after initial `make up`, so Postgres tables were absent. Applied via `psql -f`. Fresh `make up` will apply automatically from `docker-entrypoint-initdb.d/`

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Manually applied 02-seed-schema.sql before running make seed**
- **Found during:** Task 2 (Step 1 — verify Postgres tables)
- **Issue:** Postgres users/subscriptions/payments tables were absent — `02-seed-schema.sql` added in Plan 01 but initial `make up` predated it; init scripts only run on fresh volume
- **Fix:** Ran `docker exec psql -f /docker-entrypoint-initdb.d/02-seed-schema.sql` — the plan's Step 2 already prescribed this exact remediation path
- **Files modified:** None — DB state change only
- **Verification:** `\dt` showed 3 tables; seed ran successfully
- **Committed in:** N/A (DB state, not code)

---

**Total deviations:** 1 auto-handled (Rule 3 - blocking, prescribed remediation path in plan)
**Impact on plan:** No code changes needed. This is a first-time-setup concern only; fresh docker volumes will auto-apply `02-seed-schema.sql` via `docker-entrypoint-initdb.d/`.

## Issues Encountered

None beyond the schema-not-yet-applied situation covered above.

## Verification Results

| Check | Result |
|-------|--------|
| `make seed` exit code | 0 |
| Postgres users | 100,000 rows |
| Postgres subscriptions | 150,000 rows |
| Postgres payments | 250,000 rows |
| MongoDB films | 10,000 documents |
| Kafka view_events | Messages present (3 samples verified) |
| Kafka rating_events | Messages present (3 samples verified) |
| Second make seed — users | 100,000 (unchanged, idempotent) |
| Second make seed — subscriptions | 150,000 (unchanged, idempotent) |
| Second make seed — payments | 250,000 (unchanged, idempotent) |
| Second make seed — films | 10,000 (unchanged, idempotent) |

## Next Phase Readiness

- Phase 3 (CDC) can proceed: Postgres `users/subscriptions/payments` tables are populated and WAL-ready (`wal_level=logical`); MongoDB `films` collection is populated with replica set active (`rs0`)
- Debezium CDC connectors will capture the seeded data via initial snapshots
- Kafka `view_events` and `rating_events` topics have messages ready for Bronze ingestion (Phase 4)
- Note: `make seed` should be run before registering Debezium connectors so the initial snapshot captures the seeded rows

---
*Phase: 02-synthetic-data-generators*
*Completed: 2026-03-22*

## Self-Check: PASSED

- FOUND: generators/seed.py
- FOUND: .planning/phases/02-synthetic-data-generators/02-02-SUMMARY.md
- FOUND: Task 1 commit 19a6ba3 (feat(02-02): implement seed.py with three sequential generators)
