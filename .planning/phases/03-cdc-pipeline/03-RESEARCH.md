# Phase 3: CDC Pipeline - Research

**Researched:** 2026-03-22
**Domain:** Debezium 2.7, Kafka Connect REST API, Kafka topic init containers
**Confidence:** HIGH

---

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions

- **D-01:** `snapshot.mode=initial` for Postgres connector — snapshots all existing rows on first start, then streams WAL. Seeded data lands in Bronze via CDC with no separate backfill.
- **D-02:** Running `make connectors` before `make seed` is acceptable — snapshot on empty DB, then seed INSERTs arrive as WAL events.
- **D-03:** If `make connectors` called twice, REST API returns 409 — script exits with clear error rather than silently deleting and recreating.
- **D-04:** MongoDB `films` connector: initial snapshot captures all ~10K films, then change streams track new inserts/updates.
- **D-05:** All 6 Kafka topics pre-created by `kafka-init` init container in docker-compose. Uses `kafka-topics.sh --create --if-not-exists` with explicit partition counts. Auto-create remains enabled.
- **D-06:** `kafka-init` uses `--if-not-exists` — idempotent, safe to restart. Topic creation at `docker-compose up` time.
- **D-07:** `make connectors` outputs only final connector status — pauses briefly, polls `/connectors/{name}/status` until RUNNING or timeout. Prints `RUNNING` or `FAILED` per connector.
- **D-08:** On FAILED: print `Connector {name} status: FAILED. Run 'make logs SERVICE=debezium' to investigate.`
- **D-09:** Exit code is non-zero if any connector fails to reach RUNNING.
- **D-10:** `make test-connectors` target: inserts one test row into Postgres `users`, one doc into MongoDB `films`, waits ~10s, checks messages on `dbserver1.public.users` and `mongoserver1.streamcinema.films` via `kafka-console-consumer --max-messages 1 --timeout-ms 10000`. Prints PASS/FAIL per topic.
- **D-11:** `make test-connectors` is standalone — not called by `make setup`.

### Claude's Discretion

- Connector JSON config file structure (separate files per connector in `connectors/` dir, or inline in shell script)
- Exact poll interval and timeout for RUNNING status check in `make connectors`
- Test row content for `make test-connectors` (can be obviously synthetic, e.g., email `cdc-smoke-test@test.local`)
- Cleanup of smoke test rows after `make test-connectors`

### Deferred Ideas (OUT OF SCOPE)

None — discussion stayed within phase scope.
</user_constraints>

---

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| CDC-01 | Postgres CDC connector: pgoutput, ExtractNewRecordState SMT, rewrite DELETE mode, snapshot.mode=initial, topics dbserver1.public.{users,subscriptions,payments} | Connector JSON config pattern documented; SMT class name and options verified |
| CDC-02 | MongoDB CDC connector: change_streams_update_full, topic mongoserver1.streamcinema.films, replica set required | Connector JSON config pattern documented; connection string format verified |
| CDC-03 | All 6 Kafka topics pre-created with explicit partition counts via init container | kafka-topics.sh --if-not-exists pattern documented; init container pattern follows project convention |
</phase_requirements>

---

## Summary

Phase 3 has three concrete deliverables: (1) a `kafka-init` service in docker-compose that pre-creates all 6 Kafka topics, (2) two Debezium connector JSON configs registered via `make connectors`, and (3) a `make test-connectors` smoke test target. All infrastructure prerequisites are already in place from Phase 1 and 2 — wal_level=logical is set, the debezium Postgres user exists with REPLICATION and SELECT grants, and the MongoDB replica set is initialized.

The most important configuration detail is the publication privilege issue: the `debezium` user is not a superuser. With `publication.autocreate.mode=all_tables` (default), Debezium tries to create a FOR ALL TABLES publication, which requires superuser. The correct fix is to use `publication.autocreate.mode=filtered` — this creates a publication scoped to `table.include.list` only, which works for non-superuser owners of those tables. However, the debezium user does not own the tables — the `streamcinema` (or POSTGRES_USER) user does. The cleanest solution for a dev environment is to pre-create the publication manually in an init SQL or connector script, or to use a superuser step. The recommended approach for this project is to add a `CREATE PUBLICATION` step in the Postgres init SQL run as the superuser, then set `publication.autocreate.mode=disabled` in the connector config and point `publication.name` to that pre-created publication.

The `make connectors` script runs from the host and calls `http://localhost:8083`. JSON parsing must use `python3 -c` (matching the Makefile's existing patterns — `jq` is not guaranteed on the host macOS machine).

**Primary recommendation:** Use separate JSON files in a `connectors/` directory. Pre-create the Postgres publication in a new Postgres init SQL file. Use `publication.autocreate.mode=disabled` and `publication.name=debezium_publication` in the connector config. Use `python3 -c` for JSON status parsing in the shell script.

---

## Standard Stack

### Core
| Component | Version | Purpose | Why Standard |
|-----------|---------|---------|--------------|
| debezium/connect | 2.7.3.Final | Kafka Connect with Debezium connectors | Already in docker-compose, project decision |
| apache/kafka | 3.7.2 | Kafka broker + CLI tools | Already in docker-compose; kafka-topics.sh for init |
| Debezium PostgreSQL Connector | bundled in 2.7.3.Final | Postgres WAL CDC via pgoutput | Native PostgreSQL logical decoding, no extra libs |
| Debezium MongoDB Connector | bundled in 2.7.3.Final | MongoDB change streams CDC | Bundled in debezium/connect image |
| ExtractNewRecordState SMT | bundled in debezium/connect | Flatten Debezium envelope, handle DELETEs | Official Debezium SMT, no extra install |

### No Additional Packages
All required components are bundled in `debezium/connect:2.7.3.Final`. No additional JAR downloads are needed.

---

## Architecture Patterns

### Recommended Project Structure
```
connectors/
├── postgres-connector.json    # Postgres CDC connector config
└── mongo-connector.json       # MongoDB CDC connector config
postgres/
└── init/
    ├── 01-init.sql            # existing — users, grants
    ├── 02-seed-schema.sql     # existing — tables + debezium grants
    └── 03-debezium-publication.sql  # NEW — CREATE PUBLICATION
scripts/
└── register-connectors.sh     # Called by make connectors
Makefile                       # Add connectors + test-connectors targets
docker-compose.yml             # Add kafka-init service
```

### Pattern 1: kafka-init Service (Topic Pre-creation)

**What:** An init container that runs `kafka-topics.sh --create --if-not-exists` for each required topic.

**When to use:** All projects requiring explicit partition counts on CDC topics.

**Implementation follows the project's established init container convention:**
- Image: `apache/kafka:3.7.2` (same as parent kafka service — D-03 pattern)
- Depends on kafka with `condition: service_healthy`
- `restart: on-failure` (not "no", because it exits 0 after creation)
- Absolute path `/opt/kafka/bin/kafka-topics.sh` (established in Phase 1)

```yaml
# Source: project Phase 1 decision — kafka binary at absolute path
kafka-init:
  image: apache/kafka:3.7.2
  depends_on:
    kafka:
      condition: service_healthy
  entrypoint: >
    /bin/sh -c "
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic dbserver1.public.users --partitions 1 --replication-factor 1 &&
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic dbserver1.public.subscriptions --partitions 1 --replication-factor 1 &&
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic dbserver1.public.payments --partitions 1 --replication-factor 1 &&
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic mongoserver1.streamcinema.films --partitions 1 --replication-factor 1 &&
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic view_events --partitions 3 --replication-factor 1 &&
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic rating_events --partitions 3 --replication-factor 1 &&
    echo 'kafka-init: all 6 topics created'
    "
  restart: on-failure
  networks:
    - streamcinema
```

**Important:** `kafka-init` does NOT need a `healthcheck` (it exits). Downstream services (debezium) that need topics ready should depend on `kafka-init` with `condition: service_completed_successfully`. However, the Debezium service in docker-compose only depends on `kafka` (service_healthy) and `postgres`/`mongo-init` — this is fine because topics are pre-created by `kafka-init` before the connector is registered via `make connectors` (manual step after `docker-compose up`). If Debezium auto-created topics (via auto-create), that would conflict; since auto-create is still enabled but we register connectors manually, topics are guaranteed to exist by the time `make connectors` runs.

### Pattern 2: Postgres Connector JSON Config

**What:** REST API POST body for the Debezium Postgres connector.

**Key decisions:**
- `publication.autocreate.mode=disabled` — publication pre-created by Postgres init SQL
- `publication.name=debezium_publication` — matches the pre-created publication name
- `transforms=unwrap` with `ExtractNewRecordState` — flattens envelope
- `delete.handling.mode=rewrite` — preserves DELETEs with `__deleted=true`
- `add.fields=op,source.ts_ms` — adds `__op` and `__source_ts_ms` metadata

```json
{
  "name": "postgres-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "debezium_secret",
    "database.dbname": "streamcinema",
    "topic.prefix": "dbserver1",
    "plugin.name": "pgoutput",
    "publication.name": "debezium_publication",
    "publication.autocreate.mode": "disabled",
    "slot.name": "debezium_slot",
    "snapshot.mode": "initial",
    "table.include.list": "public.users,public.subscriptions,public.payments",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "transforms.unwrap.add.fields": "op,source.ts_ms"
  }
}
```

**Note on password:** The connector config contains the database password in plain text. This is normal for local dev environments — the password is `debezium_secret` as set in 01-init.sql. For the Makefile script, inject via environment variable or read from `.env`.

### Pattern 3: MongoDB Connector JSON Config

**What:** REST API POST body for the Debezium MongoDB connector.

**Key decisions:**
- `mongodb.connection.string` with `replicaSet=rs0` — required for change streams
- `capture.mode=change_streams_update_full` — includes full document in `after` for updates
- `snapshot.mode=initial` — captures all ~10K existing films on first start

```json
{
  "name": "mongo-connector",
  "config": {
    "connector.class": "io.debezium.connector.mongodb.MongoDbConnector",
    "tasks.max": "1",
    "mongodb.connection.string": "mongodb://mongodb:27017/?replicaSet=rs0",
    "topic.prefix": "mongoserver1",
    "capture.mode": "change_streams_update_full",
    "snapshot.mode": "initial",
    "database.include.list": "streamcinema",
    "collection.include.list": "streamcinema.films"
  }
}
```

### Pattern 4: make connectors Script (python3 JSON parsing)

**What:** Shell script that registers connectors, polls for RUNNING status, and reports.

**Why python3:** `jq` is not guaranteed on macOS host. Project already uses `python3 -c` for JSON parsing in `Makefile` and `check-health.sh`.

**409 handling per D-03:** Check HTTP response code. If 409, print error and exit non-zero (do not silently swallow or auto-delete).

```bash
#!/usr/bin/env bash
set -euo pipefail

DEBEZIUM_URL="${DEBEZIUM_URL:-http://localhost:8083}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
CONNECTOR_DIR="$(dirname "$SCRIPT_DIR")/connectors"

register_connector() {
  local name="$1"
  local config_file="$2"

  echo "Registering connector: $name"
  HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" \
    -X POST \
    -H "Content-Type: application/json" \
    -H "Accept: application/json" \
    --data @"$config_file" \
    "$DEBEZIUM_URL/connectors")

  if [ "$HTTP_CODE" = "409" ]; then
    echo "ERROR: Connector '$name' already exists (HTTP 409)."
    echo "       Run 'make reset' to start fresh, or delete manually."
    exit 1
  fi

  if [ "$HTTP_CODE" != "201" ]; then
    echo "ERROR: Failed to register '$name' (HTTP $HTTP_CODE)"
    exit 1
  fi
}

poll_status() {
  local name="$1"
  local attempts=0
  local max_attempts=20  # 20 * 3s = 60s timeout

  while [ $attempts -lt $max_attempts ]; do
    STATUS=$(curl -s "$DEBEZIUM_URL/connectors/$name/status")
    STATE=$(echo "$STATUS" | python3 -c "
import sys, json
data = json.load(sys.stdin)
print(data.get('connector', {}).get('state', 'UNKNOWN'))
" 2>/dev/null || echo "UNKNOWN")

    if [ "$STATE" = "RUNNING" ]; then
      echo "Connector $name: RUNNING"
      return 0
    elif [ "$STATE" = "FAILED" ]; then
      echo "Connector $name status: FAILED. Run 'make logs SERVICE=debezium' to investigate."
      return 1
    fi

    attempts=$((attempts + 1))
    sleep 3
  done

  echo "Connector $name status: TIMEOUT (never reached RUNNING)"
  return 1
}

register_connector "postgres-connector" "$CONNECTOR_DIR/postgres-connector.json"
register_connector "mongo-connector" "$CONNECTOR_DIR/mongo-connector.json"

FAILED=0
poll_status "postgres-connector" || FAILED=1
poll_status "mongo-connector" || FAILED=1

exit $FAILED
```

### Pattern 5: Postgres Publication Pre-creation (03-debezium-publication.sql)

**What:** Postgres init SQL that pre-creates the logical replication publication.

**Why necessary:** The `debezium` user has REPLICATION LOGIN but does not own the tables (tables are owned by `streamcinema`/POSTGRES_USER). Debezium cannot auto-create FOR ALL TABLES publications without superuser. Running as superuser in init SQL avoids this entirely.

```sql
-- 03-debezium-publication.sql
-- Pre-create logical replication publication for Debezium (runs as superuser during init)
\connect streamcinema

CREATE PUBLICATION debezium_publication FOR TABLE users, subscriptions, payments;
```

This runs as the POSTGRES_USER superuser during `docker-entrypoint-initdb.d` processing, which has the CREATE PUBLICATION privilege for any tables in the database.

### Anti-Patterns to Avoid

- **Using `publication.autocreate.mode=all_tables` with non-superuser:** Fails with "must be superuser to create FOR ALL TABLES publication". The debezium user is not a superuser.
- **Using `publication.autocreate.mode=filtered` without table ownership:** The debezium user does not own the tables, so "filtered" mode also fails — filtered mode still requires the user to own the tables or have sufficient CREATE privilege.
- **Relying on `--if-not-exists` in kafka-topics.sh to handle all idempotency:** It handles topic existence but does not update partition counts on existing topics. If partition counts need changing, a `make reset` (volumes wipe) is required.
- **Hardcoding connector password in Makefile:** Pass via environment variable or read from `.env` file in the script.
- **Using `jq` in the host shell script:** Not guaranteed on macOS. Use `python3 -c` consistently with project patterns.
- **Calling `make test-connectors` in `make setup`:** Per D-11, it is standalone only.

---

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Postgres WAL parsing | Custom WAL reader | Debezium pgoutput connector | WAL format is undocumented, slot management is complex |
| MongoDB change event parsing | Custom change stream consumer | Debezium MongoDB connector | Pre-image/post-image semantics, resume tokens, error handling |
| Envelope flattening | Custom Kafka streams job | ExtractNewRecordState SMT | 1 config line; handles all op types including delete rewrite |
| Kafka offset tracking for CDC | Manual offset storage | Debezium built-in offset storage (Kafka topic) | Debezium uses `_debezium_offsets` topic automatically |
| Topic creation idempotency | Exit code checking | `--if-not-exists` flag | Built-in flag, returns 0 if topic exists |

---

## Common Pitfalls

### Pitfall 1: Publication Privilege Failure
**What goes wrong:** `make connectors` succeeds (HTTP 201) but connector goes to FAILED immediately. Debezium logs show "ERROR: must be superuser to create FOR ALL TABLES publication".
**Why it happens:** `publication.autocreate.mode` defaults to `all_tables`. The debezium user is not superuser.
**How to avoid:** Use `publication.autocreate.mode=disabled` and pre-create publication in `03-debezium-publication.sql` init file (runs as superuser during `docker-entrypoint-initdb.d`).
**Warning signs:** Connector registers (HTTP 201) but status goes straight to FAILED within a few seconds.

### Pitfall 2: Topic Name Mismatch
**What goes wrong:** CDC events appear on auto-created topics with wrong names, breaking downstream consumers.
**Why it happens:** Debezium derives topic name from `topic.prefix + "." + schema + "." + table`. If `topic.prefix` is wrong (e.g., `dbserver` instead of `dbserver1`), events go to the wrong topic.
**How to avoid:** Verify `topic.prefix` matches the topic names in CDC-03. For Postgres: `topic.prefix=dbserver1` → `dbserver1.public.users`. For MongoDB: `topic.prefix=mongoserver1` → `mongoserver1.streamcinema.films`.
**Warning signs:** Topics `dbserver1.public.users` remain empty after connector starts.

### Pitfall 3: MongoDB Replica Set Not Ready
**What goes wrong:** MongoDB connector starts but enters FAILED with connection error.
**Why it happens:** `mongo-init` service completes `rs.initiate()` but the replica set election takes a few seconds. Debezium starts before the primary is elected.
**How to avoid:** Debezium already depends on `mongo-init: service_completed_successfully`. Mongo-init takes a few seconds to run `rs.initiate()` — typically enough delay. If issues arise, verify health check in mongodb service (it only pings, does not check replica set state).
**Warning signs:** MongoDB connector FAILED with "No primary found" or similar.

### Pitfall 4: Replication Slot Accumulation
**What goes wrong:** After `make reset`, a new connector start fails because the old replication slot `debezium_slot` still exists on the Postgres instance.
**Why it happens:** `make reset` runs `docker-compose down -v` — volumes are destroyed, but if `docker-compose down -v` also rebuilds the container, the Postgres data is wiped anyway. Since volumes are wiped, this is not an issue with the current `make reset` definition. But if someone does `docker-compose down` (without -v) and then removes only the debezium container, the slot persists in Postgres.
**How to avoid:** The `slot.name=debezium_slot` config means Debezium will reuse the slot if it exists (resume from last offset). Only a problem if the slot exists but offsets topic is gone. `make reset` handles this correctly (wipes volumes).
**Warning signs:** Connector registration fails with "replication slot already exists" (unlikely with current setup).

### Pitfall 5: kafka-init Entrypoint Script Fails Silently
**What goes wrong:** Topics appear to be created but partition counts are wrong (defaulted by auto-create instead).
**Why it happens:** If `kafka-init` exits non-zero but `restart: on-failure` retries succeed, the actual `--if-not-exists` creation might see a race with auto-created topics.
**How to avoid:** Keep auto-create enabled (as per D-05 — the `kafka-init` just ensures correct partition counts). The init container creates topics before any connector is registered, so auto-create won't fire first.
**Warning signs:** Check topic list with `docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092 --describe`.

### Pitfall 6: `make test-connectors` Leaving Synthetic Data
**What goes wrong:** Synthetic test rows in Postgres `users` table affect seeded user_id pool for downstream work.
**Why it happens:** Test inserts are not cleaned up automatically.
**How to avoid:** Claude's discretion per decisions — delete the smoke test row by email `cdc-smoke-test@test.local` at the end of the test target, after the Kafka check completes.

---

## Code Examples

Verified patterns from official sources:

### Registering a connector via REST API
```bash
# Source: https://debezium.io/documentation/reference/2.7/tutorial.html
curl -i -X POST \
  -H "Accept:application/json" \
  -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  --data @connectors/postgres-connector.json
```

### Checking connector status
```bash
# Source: Debezium REST API — connector status format confirmed
curl -s http://localhost:8083/connectors/postgres-connector/status | python3 -c "
import sys, json
data = json.load(sys.stdin)
print(data.get('connector', {}).get('state', 'UNKNOWN'))
"
```

### Status JSON response structure
```json
{
  "name": "postgres-connector",
  "connector": {
    "state": "RUNNING",
    "worker_id": "debezium:8083"
  },
  "tasks": [
    {
      "id": 0,
      "state": "RUNNING",
      "worker_id": "debezium:8083"
    }
  ],
  "type": "source"
}
```

### kafka-topics.sh --if-not-exists (verified: supported since Kafka 2.2+)
```bash
# Source: KIP-593 (Apache Kafka wiki) — confirmed in Kafka 3.7
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create --if-not-exists \
  --topic dbserver1.public.users \
  --partitions 1 \
  --replication-factor 1
```

### Postgres publication pre-creation SQL
```sql
-- Source: PostgreSQL docs — CREATE PUBLICATION requires CREATE privilege on database
-- When run as superuser (during initdb), works for any table
\connect streamcinema
CREATE PUBLICATION debezium_publication FOR TABLE users, subscriptions, payments;
```

### make test-connectors pattern
```bash
# Postgres insert + Kafka consumer check
PGPASSWORD=... docker compose exec -T postgres \
  psql -U streamcinema -d streamcinema -c \
  "INSERT INTO users (id, email, name, country) VALUES (gen_random_uuid(), 'cdc-smoke-test@test.local', 'CDC Smoke Test', 'US');"

# Kafka consumer check (exits after 1 message or 10s timeout)
docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic dbserver1.public.users \
  --max-messages 1 \
  --timeout-ms 10000
```

---

## Runtime State Inventory

> Not a rename/refactor/migration phase — this section is omitted per instructions.

---

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | None (no test framework in this project — infrastructure validation via Makefile targets) |
| Config file | None |
| Quick run command | `make test-connectors` |
| Full suite command | `bash scripts/check-health.sh` |

### Phase Requirements → Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| CDC-03 | 6 topics exist with correct partition counts | smoke | `docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092` | ❌ Wave 0 |
| CDC-01 | Postgres connector reaches RUNNING state | smoke | `make connectors` (polls status) | ❌ Wave 0 |
| CDC-02 | MongoDB connector reaches RUNNING state | smoke | `make connectors` (polls status) | ❌ Wave 0 |
| CDC-01+02 | CDC events appear on topics after data change | e2e | `make test-connectors` | ❌ Wave 0 |

### Sampling Rate
- **Per task commit:** `bash scripts/check-health.sh`
- **Per wave merge:** `make connectors && make test-connectors`
- **Phase gate:** Both connectors RUNNING + `make test-connectors` fully PASS before `/gsd:verify-work`

### Wave 0 Gaps
- [ ] `connectors/postgres-connector.json` — CDC-01 config
- [ ] `connectors/mongo-connector.json` — CDC-02 config
- [ ] `postgres/init/03-debezium-publication.sql` — prereq for CDC-01
- [ ] `scripts/register-connectors.sh` — replaces Makefile stub
- [ ] `kafka-init` service in `docker-compose.yml` — CDC-03

---

## Open Questions

1. **Does `debezium_publication` name need to match any Debezium connector default?**
   - What we know: `publication.name` defaults to `dbz_publication` in Debezium
   - What's unclear: Whether the pre-created publication name must exactly match the connector config property
   - Recommendation: Explicitly set `publication.name=debezium_publication` in the connector JSON config to avoid relying on the default. The name in the SQL and JSON must match.

2. **Should kafka-init use `restart: on-failure` or `restart: "no"`?**
   - What we know: Other init containers (`minio-init`, `mongo-init`) use `restart: "no"`. But if kafka is slow to start, the init might fail before kafka is healthy.
   - What's unclear: Whether `depends_on: condition: service_healthy` is sufficient to prevent premature execution
   - Recommendation: Use `restart: on-failure` (consistent with `airflow-init`) since `depends_on: service_healthy` should prevent the failure scenario, but on-failure provides safety if there is a transient issue.

3. **Environment variable for database password in connector JSON?**
   - What we know: The connector JSON file will contain `debezium_secret` as the plaintext password. This matches `01-init.sql`.
   - What's unclear: Whether to read from `.env` in the registration script or hardcode in connector JSON
   - Recommendation: Hardcode in JSON for simplicity in local dev (password is `debezium_secret` per init SQL, not a secret in this context). Document clearly with a comment.

---

## Sources

### Primary (HIGH confidence)
- [https://debezium.io/documentation/reference/2.7/connectors/postgresql.html](https://debezium.io/documentation/reference/2.7/connectors/postgresql.html) — PostgreSQL connector properties, pgoutput, snapshot modes, publication modes
- [https://debezium.io/documentation/reference/2.7/connectors/mongodb.html](https://debezium.io/documentation/reference/2.7/connectors/mongodb.html) — MongoDB connector properties, capture.mode, connection.string
- [https://debezium.io/documentation/reference/2.7/transformations/event-flattening.html](https://debezium.io/documentation/reference/2.7/transformations/event-flattening.html) — ExtractNewRecordState SMT class name, delete.handling.mode=rewrite, add.fields
- Project docker-compose.yml — existing service configuration, verified 2026-03-21
- Project postgres/init/01-init.sql — debezium user privileges confirmed
- Apache Kafka KIP-593 — `--if-not-exists` flag confirmed for Kafka 2.2+

### Secondary (MEDIUM confidence)
- WebSearch: Debezium REST API status JSON structure (`.connector.state`, `.tasks[].state`) — consistent across multiple official examples and community sources
- WebSearch: `publication.autocreate.mode=filtered` non-superuser behavior — confirmed in Debezium issue DBZ-2774 and Aiven docs
- WebSearch: Debezium connector 409 response on duplicate registration — confirmed via Kafka Connect REST API documentation

### Tertiary (LOW confidence)
- WebSearch: `jq` availability in debezium/connect 2.7 image — not confirmed; mitigation is to use `python3 -c` from host (already validated as available in project)

---

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH — all components already in docker-compose, versions pinned and verified
- Architecture: HIGH — Debezium REST API and connector JSON format verified against official docs
- Pitfalls: HIGH — publication privilege pitfall is the most likely failure mode; documented from official source (DBZ-2774)
- SMT config: HIGH — class name and options verified from official transformation docs

**Research date:** 2026-03-22
**Valid until:** 2026-04-22 (Debezium 2.7.x is stable; connector API is stable)
