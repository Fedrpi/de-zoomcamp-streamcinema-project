# Phase 2: Synthetic Data Generators - Context

**Gathered:** 2026-03-22
**Status:** Ready for planning

<domain>
## Phase Boundary

Python-based data generators that seed ~1M synthetic events into all three source systems:
- PostgreSQL: ~100K users, ~150K subscriptions, ~250K payments (written directly; CDC captures via WAL)
- MongoDB: ~10K films (written directly; CDC captures via change streams)
- Kafka: ~600K view_events + ~400K rating_events (produced directly using real IDs from Postgres + MongoDB)

All three generators are packaged as a single docker-compose `data-generator` service (profile `seed`) and invoked via `make seed`. Execution order is enforced: Postgres → MongoDB → Kafka.

</domain>

<decisions>
## Implementation Decisions

### Script Structure
- **D-01:** Single `seed.py` script runs all three generators sequentially in one process: Postgres first, then MongoDB, then Kafka. Enforces the dependency chain naturally (DATA-01 → DATA-02 → DATA-03).
- **D-02:** Postgres tables (`users`, `subscriptions`, `payments`) are created by the Postgres init SQL (added to `postgres/init/`), NOT by `seed.py`. The generator only inserts data — schema ownership stays with infra.
- **D-03:** The `data-generator` service uses `depends_on` with `condition: service_healthy` for Postgres, MongoDB, and Kafka. No retry loops needed in application code — compose health checks (already defined in Phase 1) ensure services are ready before the generator starts.

### Data Realism
- **D-04:** Random seed (not fixed) — different data on each `make seed` run. Realistic variety, no fixed seed constant.
- **D-05:** Use `Faker` for users (names, emails, countries), subscriptions (tiers, date ranges, statuses), payments (amounts, currencies, statuses), and Kafka events (device types, progress percentages, timestamps).
- **D-06:** MongoDB film catalog (~10,000 documents) loaded from an embedded seed dataset file (`generators/films.json`) bundled in the repo — not Faker-generated. Provides a realistic, stable film catalog with proper titles, directors, cast, genres, countries, years, durations.

### Docker Packaging
- **D-07:** A `Dockerfile` in `generators/` copies `seed.py`, `requirements.txt`, and `films.json` into `python:3.11-slim`. The `data-generator` service in `docker-compose.yml` builds from this Dockerfile. No bind-mounts needed.
- **D-08:** Directory layout at repo root:
  ```
  generators/
    Dockerfile
    requirements.txt
    seed.py
    films.json
  ```

### Claude's Discretion
- Idempotency strategy: whether `seed.py` truncates existing data before inserting (truncate-first) or relies on empty tables. Must satisfy success criterion: running `make seed` twice must not produce duplicate primary keys.
- Batch insert sizes (bulk INSERT vs row-by-row) for performance
- Exact Kafka producer config (acks, batch size, linger_ms)
- Progress/logging verbosity during seed execution
- How `films.json` was generated (can be pre-authored or generated once with a separate script)

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Requirements
- `.planning/REQUIREMENTS.md` §DATA-01 — PostgreSQL generator spec: table names, row counts, column definitions for users/subscriptions/payments
- `.planning/REQUIREMENTS.md` §DATA-02 — MongoDB generator spec: films collection fields, ~10K document count
- `.planning/REQUIREMENTS.md` §DATA-03 — Kafka event generator spec: topic names, event schemas (view_events, rating_events), scale (~1M total), referential consistency requirement
- `.planning/REQUIREMENTS.md` §INFRA-01 — Service names, network, and health check details for Postgres (`postgres`), MongoDB (`mongodb`), Kafka (`kafka`) — needed for connection strings and depends_on config

### Project context
- `.planning/PROJECT.md` — Tech stack constraints (confluent-kafka confirmed in STATE.md decisions), reproducibility requirement

### Phase 1 outputs (integration points)
- `docker-compose.yml` — Existing `data-generator` stub service to replace/extend; network name (`streamcinema`); confirmed service names for `depends_on`
- `postgres/init/` — Location to add `CREATE TABLE` DDL for users, subscriptions, payments tables

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `docker-compose.yml`: Stub `data-generator` service already defined with `profiles: ["seed"]`, `image: python:3.11-slim`, `networks: [streamcinema]` — replace `image` with `build: ./generators` and add `depends_on`
- `postgres/init/`: Init SQL already runs at container start — add new `.sql` file here for users/subscriptions/payments DDL

### Established Patterns
- Init containers (`minio-init`, `mongo-init`, `airflow-init`) use same pinned tag as parent — follow same pattern for `data-generator` base image pinning
- Services connect via service name as hostname on `streamcinema` bridge network (e.g., `postgres:5432`, `mongodb:27017`, `kafka:9092`)
- STATE.md decision: use `confluent-kafka` not `kafka-python` (kafka-python near-unmaintained)

### Integration Points
- `data-generator` needs Postgres credentials matching those set in `docker-compose.yml` env (user: `postgres`, db: defaults from Phase 1 compose)
- MongoDB connection must use replica set URI since `mongo-init` runs `rs.initiate()` — URI format: `mongodb://mongodb:27017/?replicaSet=rs0`
- Kafka bootstrap server: `kafka:9092` (internal listener, same network)

</code_context>

<specifics>
## Specific Ideas

- `films.json` is an embedded file in `generators/` — content can be pre-authored or generated once offline. The point is it's committed to the repo so the film catalog is stable across environments.
- Execution order is enforced by single `seed.py` structure — Postgres block completes, returns user_id list; MongoDB block completes, returns film_id list; Kafka block uses both lists to produce referentially consistent events.

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope.

</deferred>

---

*Phase: 02-synthetic-data-generators*
*Context gathered: 2026-03-22*
