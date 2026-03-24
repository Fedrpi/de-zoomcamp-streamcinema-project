---
phase: 03-cdc-pipeline
plan: 01
subsystem: infra
tags: [kafka, debezium, postgres, mongodb, cdc, docker-compose]

# Dependency graph
requires:
  - phase: 02-synthetic-data-generators
    provides: postgres tables (users, subscriptions, payments) with debezium GRANT SELECT; mongo rs0 replica set initialized
  - phase: 01-infrastructure-foundation
    provides: kafka service (apache/kafka:3.7.2 with absolute path healthcheck), debezium service definition, postgres wal_level=logical
provides:
  - kafka-init service in docker-compose.yml pre-creating all 6 Kafka topics on startup
  - postgres/init/03-debezium-publication.sql creating debezium_publication for 3 CDC tables
  - connectors/postgres-connector.json with full CDC-01 Debezium Postgres config
  - connectors/mongo-connector.json with full CDC-02 Debezium MongoDB config
affects: [03-02-connector-registration, phase-04-bronze-ingestion]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - kafka-init init container pattern (same image as kafka, restart: on-failure, --if-not-exists for idempotency)
    - postgres publication pre-created by superuser in initdb.d (avoids superuser requirement on debezium user)
    - Debezium ExtractNewRecordState SMT (flatten envelope, rewrite DELETEs with __deleted=true)

key-files:
  created:
    - docker-compose.yml (kafka-init service added)
    - postgres/init/03-debezium-publication.sql
    - connectors/postgres-connector.json
    - connectors/mongo-connector.json
  modified:
    - docker-compose.yml

key-decisions:
  - "publication.autocreate.mode=disabled + pre-created publication in initdb.d avoids superuser requirement for debezium user"
  - "database.password hardcoded as debezium_secret for local dev (matches 01-init.sql value)"
  - "kafka-init uses restart: on-failure (consistent with airflow-init pattern, handles transient Kafka startup)"

patterns-established:
  - "Pattern: Connector JSON files stored in connectors/ directory at project root for Plan 02 REST API registration"
  - "Pattern: publication.name=debezium_publication must match between 03-debezium-publication.sql and postgres-connector.json"

requirements-completed: [CDC-01, CDC-02, CDC-03]

# Metrics
duration: 1min
completed: 2026-03-22
---

# Phase 3 Plan 1: CDC Infrastructure Configs Summary

**kafka-init topic pre-creation service, Postgres debezium_publication SQL, and Debezium connector JSON configs for Postgres (pgoutput+ExtractNewRecordState) and MongoDB (change_streams_update_full)**

## Performance

- **Duration:** 1 min
- **Started:** 2026-03-22T09:08:39Z
- **Completed:** 2026-03-22T09:10:00Z
- **Tasks:** 2
- **Files modified:** 4

## Accomplishments

- Added kafka-init init container to docker-compose.yml pre-creating all 6 Kafka topics with correct partition counts (1 for CDC topics, 3 for event topics)
- Created postgres/init/03-debezium-publication.sql that runs as superuser at DB init time, creating debezium_publication covering users, subscriptions, payments
- Created connectors/postgres-connector.json with all CDC-01 required properties: pgoutput plugin, pre-created publication, ExtractNewRecordState SMT with delete rewrite mode
- Created connectors/mongo-connector.json with all CDC-02 required properties: change_streams_update_full, initial snapshot, rs0 replica set connection

## Task Commits

Each task was committed atomically:

1. **Task 1: Add kafka-init service and Postgres publication SQL** - `5921c7c` (feat)
2. **Task 2: Create Debezium connector JSON config files** - `28fbba4` (feat)

**Plan metadata:** (docs commit — pending)

## Files Created/Modified

- `docker-compose.yml` - Added kafka-init service block with 6 topic creation commands
- `postgres/init/03-debezium-publication.sql` - Superuser-owned publication for WAL-based CDC
- `connectors/postgres-connector.json` - Postgres Debezium connector with pgoutput, ExtractNewRecordState, initial snapshot
- `connectors/mongo-connector.json` - MongoDB Debezium connector with change_streams_update_full, initial snapshot

## Decisions Made

- `publication.autocreate.mode=disabled` combined with pre-created publication in initdb.d avoids requiring the debezium user to be superuser (Research Pitfall 1)
- `database.password=debezium_secret` hardcoded for local dev — matches the value in 01-init.sql; no env var indirection needed for local-only deployment
- `restart: on-failure` for kafka-init (consistent with airflow-init pattern, safer than `restart: "no"` for transient Kafka startup failures)

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

- All CDC infrastructure configs are ready for Plan 02 connector registration via Debezium REST API
- kafka-init will run automatically on `docker-compose up` before Debezium starts, pre-creating all 6 topics
- Postgres publication will be created during `docker-compose up` initdb.d processing (first-time start only)
- Plan 02 can use `curl -X POST http://localhost:8083/connectors -H 'Content-Type: application/json' -d @connectors/postgres-connector.json` and equivalent for mongo

---
*Phase: 03-cdc-pipeline*
*Completed: 2026-03-22*

## Self-Check: PASSED

- FOUND: docker-compose.yml
- FOUND: postgres/init/03-debezium-publication.sql
- FOUND: connectors/postgres-connector.json
- FOUND: connectors/mongo-connector.json
- FOUND: .planning/phases/03-cdc-pipeline/03-01-SUMMARY.md
- FOUND: commit 5921c7c (Task 1)
- FOUND: commit 28fbba4 (Task 2)
