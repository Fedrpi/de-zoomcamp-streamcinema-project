# Phase 2: Synthetic Data Generators - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-03-22
**Phase:** 02-synthetic-data-generators
**Areas discussed:** Script structure, Data realism & Faker config, Docker packaging

---

## Script Structure

| Option | Description | Selected |
|--------|-------------|----------|
| Single seed.py | One script runs all three generators sequentially: postgres → mongo → kafka | ✓ |
| Three separate scripts + entrypoint.sh | Each generator standalone, shell entrypoint runs in order | |
| Three scripts + Python orchestrator | Each generator a module, main.py orchestrates with in-memory ID passing | |

**User's choice:** Single seed.py (Recommended)
**Notes:** Enforces dependency chain naturally, one Dockerfile entry point.

---

| Option | Description | Selected |
|--------|-------------|----------|
| Generator creates tables (CREATE TABLE IF NOT EXISTS) | seed.py handles DDL + DML | |
| Tables created by Postgres init SQL | Add DDL to postgres/init/*.sql; seed.py only INSERTs | ✓ |
| Separate migration step in Makefile | make migrate creates tables, make seed fills data | |

**User's choice:** Tables created by Postgres init SQL (Recommended)
**Notes:** Clean separation — infra owns schema, generator owns data.

---

| Option | Description | Selected |
|--------|-------------|----------|
| Retry loop in seed.py with exponential backoff | Application-level wait for dependencies | |
| docker-compose depends_on with condition: service_healthy | Compose handles readiness, generator starts only when services are healthy | ✓ |

**User's choice:** docker-compose depends_on with condition: service_healthy
**Notes:** Relies on health checks already defined in Phase 1.

---

## Data Realism & Faker Config

| Option | Description | Selected |
|--------|-------------|----------|
| Fixed seed | Faker and random both seeded with a constant — reproducible datasets | |
| Random seed | Different data every run | ✓ |

**User's choice:** Random seed
**Notes:** More realistic variety; different data per run is acceptable.

---

| Option | Description | Selected |
|--------|-------------|----------|
| Realistic with Faker | Use Faker for names, emails, countries, film titles, realistic values | ✓ |
| Minimal realism — UUIDs + randoms | UUIDs for IDs, random strings, simple randoms | |

**User's choice:** Realistic with Faker (Recommended)

---

| Option | Description | Selected |
|--------|-------------|----------|
| Faker-generated films | Generate plausible film titles, directors, cast using Faker | |
| Embedded seed dataset | Bundle a JSON/CSV of ~10K realistic film records in the repo | ✓ |

**User's choice:** Embedded seed dataset
**Notes:** Stable, realistic film catalog committed to repo as generators/films.json.

---

## Docker Packaging

| Option | Description | Selected |
|--------|-------------|----------|
| Dockerfile with COPY | Dockerfile in generators/ copies seed.py + requirements.txt; compose builds it | ✓ |
| Bind-mount from repo | docker-compose mounts ./generators:/app; no Dockerfile | |

**User's choice:** Dockerfile with COPY (Recommended)
**Notes:** Self-contained, no host mounts needed.

---

| Option | Description | Selected |
|--------|-------------|----------|
| generators/ at repo root | Consistent with postgres/ and scripts/ structure | ✓ |
| src/generators/ or data/generators/ | Nested under src or data prefix | |

**User's choice:** generators/ at repo root (Recommended)

---

## Claude's Discretion

- Idempotency strategy (truncate-first vs check-empty vs upsert) — not discussed, Claude decides
- Batch insert sizes and Kafka producer config
- Progress/logging verbosity
- How films.json was originally generated

## Deferred Ideas

None.
