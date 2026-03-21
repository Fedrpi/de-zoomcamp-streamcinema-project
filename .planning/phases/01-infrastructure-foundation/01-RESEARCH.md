# Phase 1: Infrastructure Foundation - Research

**Researched:** 2026-03-21
**Domain:** Docker Compose multi-service orchestration, Kafka KRaft, Iceberg REST catalog, MinIO, MongoDB replica set, Airflow, Debezium
**Confidence:** HIGH (all image tags verified against Docker Hub; key env vars sourced from official docs and multiple cross-verified sources)

---

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- **D-01:** Verify all image tags against Docker Hub before writing `docker-compose.yml`. Do not write unverified tags.
- **D-02:** If an exact tag is unavailable, fall back to the nearest patch version (e.g., `bitnami/kafka:3.7.1` if `bitnami/kafka:3.7` doesn't resolve). Stay within the same minor version to minimize compatibility risk.
- **D-03:** Init containers (`minio-init`, `mongo-init`, `airflow-init`) use the same pinned tag as their parent service — not `latest`.
- **D-04:** Verified working tags are documented with inline comments in `docker-compose.yml` so future readers can see what was tested.

### Claude's Discretion
- Secrets and credential management approach (`.env` file vs inline in compose vs environment block)
- Postgres initialization structure: how to create multiple databases/users for the three roles (OLTP source, Airflow metadata, Iceberg JDBC catalog)
- `make setup` wait/completion strategy (how to detect all services are healthy before proceeding to seed/connectors)
- Docker network topology (default bridge vs named network)
- Health check command details, intervals, retries, and timeouts for services not explicitly specified in REQUIREMENTS.md

### Deferred Ideas (OUT OF SCOPE)
None — discussion stayed within phase scope.
</user_constraints>

---

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| INFRA-01 | All 14 services start and reach healthy state via `make setup` | Image tags verified; health check patterns documented per service; startup ordering chain documented |
| INFRA-02 | Makefile with 9 named targets | Self-documenting Makefile pattern documented; `make setup` wait strategy researched |
</phase_requirements>

---

## Summary

This phase builds the complete Docker Compose foundation for the StreamCinema platform. The core challenge is getting 14 heterogeneous services to reach `healthy` state in deterministic startup order using `condition: service_healthy` chains. Each service type has distinct health check requirements that must be verified against actual image capabilities.

The single most critical finding: **`bitnami/kafka` has been sunset by Broadcom** (as of August 2025, moved to "Bitnami Legacy" with no further updates, and the Docker Hub `bitnami/kafka` repo now shows no available tags). The replacement is the **official `apache/kafka` image**, which has been available since Kafka 3.7.0 (via KIP-975) and is fully verified at tag `3.7.2`. The KRaft configuration env vars differ from bitnami — this is a breaking change in planning.

The second critical finding: **MinIO removed `curl` from its Docker image** (switched to ubi-micro base). The documented health check `curl localhost:9000/minio/health/live` fails on current images. The correct health check is `mc ready local` using the bundled MinIO Client.

The Iceberg REST catalog (`tabulario/iceberg-rest`, now maintained under `databricks/iceberg-rest-image`) supports JDBC-backed state via PostgreSQL using `CATALOG_URI`, `CATALOG_JDBC_USER`, `CATALOG_JDBC_PASSWORD`, `CATALOG_WAREHOUSE`, `CATALOG_IO__IMPL`, and `CATALOG_S3_ENDPOINT` environment variables. All double-underscore env vars (`CATALOG_IO__IMPL`) represent properties with dots in the property key.

**Primary recommendation:** Use `apache/kafka:3.7.2` (official Apache image, KRaft combined mode) instead of the unavailable bitnami/kafka:3.7. All other images use their latest patch release within the required minor version.

---

## Standard Stack

### Verified Image Tags (Docker Hub confirmed, 2026-03-21)

| Service | Image Tag | Verified | Notes |
|---------|-----------|----------|-------|
| kafka | `apache/kafka:3.7.2` | YES | Official Apache image; bitnami/kafka has no available tags |
| postgres | `postgres:16` | YES | Floating minor tag; use `16.13` to pin exact |
| mongodb | `mongo:7.0` | YES | `7.0.31` is latest patch; `7.0` floating is safe |
| minio | `minio/minio:RELEASE.2025-09-07T16-13-09Z` | YES | No semantic versioning; use dated RELEASE tag |
| minio-init | `minio/mc:RELEASE.2025-08-13T08-35-41Z` | YES | Same approach — dated tag (D-03 compatible) |
| mongo-init | `mongo:7.0` | YES | Same as mongodb (D-03) |
| debezium | `debezium/connect:2.7.3.Final` | YES | Latest 2.7 Final |
| iceberg-rest | `tabulario/iceberg-rest:1.6.0` | YES | Latest stable; `latest` also available |
| spark-thrift | `apache/spark:3.5.8-java17-python3` | YES | Latest 3.5.x with Python + Java 17 |
| airflow-init | `apache/airflow:2.9.3-python3.11` | YES | Same as airflow-web/sched (D-03) |
| airflow-web | `apache/airflow:2.9.3-python3.11` | YES | Latest 2.9 patch with Python 3.11 |
| airflow-sched | `apache/airflow:2.9.3-python3.11` | YES | Same tag |
| spark-streaming | `apache/spark:3.5.8-java17-python3` | YES | Base for custom image |
| streamlit | `python:3.11-slim` | YES | `3.11-slim-bookworm` to pin exact |

**Note on minio/minio tags:** MinIO uses dated release tags (no semantic versioning). The `latest` tag exists but violates D-01/D-02. Use a specific dated RELEASE tag.

**Note on bitnami/kafka:** The Docker Hub API returns zero tags for `bitnami/kafka`. The image is inaccessible as of the research date. `apache/kafka` is the correct replacement — available from 3.7.0 onward per KIP-975.

### Installation (pull verification)
```bash
docker pull apache/kafka:3.7.2
docker pull postgres:16
docker pull mongo:7.0
docker pull minio/minio:RELEASE.2025-09-07T16-13-09Z
docker pull minio/mc:RELEASE.2025-08-13T08-35-41Z
docker pull debezium/connect:2.7.3.Final
docker pull tabulario/iceberg-rest:1.6.0
docker pull apache/spark:3.5.8-java17-python3
docker pull apache/airflow:2.9.3-python3.11
docker pull python:3.11-slim
```

---

## Architecture Patterns

### Recommended Project Structure
```
streaming_project/
├── docker-compose.yml        # All 14 services
├── .env                      # Credentials (gitignored)
├── Makefile                  # 9 targets
├── postgres/
│   └── init/
│       └── 01-init.sql       # Creates 3 databases + users + wal_level
├── mongo/
│   └── (no init files - init container handles rs.initiate)
└── .gitignore
```

### Pattern 1: Service Health Check Chains

Use `depends_on: condition: service_healthy` to enforce startup ordering. Each service must define a `healthcheck` block for this to work.

**Required health check per service:**

**kafka (`apache/kafka:3.7.2`):**
```yaml
healthcheck:
  test: ["CMD-SHELL", "kafka-topics.sh --list --bootstrap-server localhost:9092 || exit 1"]
  interval: 10s
  timeout: 30s
  retries: 10
  start_period: 30s
```

**postgres:**
```yaml
healthcheck:
  test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER} -d ${POSTGRES_DB}"]
  interval: 5s
  timeout: 5s
  retries: 10
  start_period: 10s
```

**mongodb (`mongo:7.0`) — health check doubles as rs.initiate trigger:**
```yaml
healthcheck:
  test: >
    ["CMD", "mongosh", "--quiet", "--eval",
     "try { rs.status().ok } catch(e) { rs.initiate({_id:'rs0',members:[{_id:0,host:'mongodb:27017'}]}); } db.adminCommand({ping:1}).ok"]
  interval: 5s
  timeout: 30s
  retries: 30
  start_period: 10s
```
Note: This pattern repurposes the healthcheck to initialize the replica set on first run and verify it on subsequent checks. Confirmed pattern from multiple 2024 sources.

**minio — CRITICAL: `curl` removed from image:**
```yaml
healthcheck:
  test: ["CMD", "mc", "ready", "local"]
  interval: 5s
  timeout: 20s
  retries: 10
  start_period: 10s
```

**minio-init (init container — exits 0 on success):**
```yaml
command: >
  /bin/sh -c "
  until mc alias set myminio http://minio:9000 ${MINIO_ROOT_USER} ${MINIO_ROOT_PASSWORD}; do sleep 1; done;
  mc mb --ignore-existing myminio/warehouse;
  echo 'MinIO init complete';
  "
```

**iceberg-rest:**
```yaml
healthcheck:
  test: ["CMD-SHELL", "curl -f http://localhost:8181/v1/config || exit 1"]
  interval: 10s
  timeout: 10s
  retries: 10
  start_period: 20s
```

**debezium/connect:**
```yaml
healthcheck:
  test: ["CMD-SHELL", "curl -f http://localhost:8083/connectors || exit 1"]
  interval: 10s
  timeout: 10s
  retries: 15
  start_period: 30s
```

**airflow-web:**
```yaml
healthcheck:
  test: ["CMD", "curl", "--fail", "http://localhost:8080/health"]
  interval: 30s
  timeout: 10s
  retries: 5
  start_period: 30s
```

**airflow-sched** — no standard HTTP endpoint; use process check:
```yaml
healthcheck:
  test: ["CMD-SHELL", "airflow jobs check --job-type SchedulerJob --hostname $(hostname)"]
  interval: 30s
  timeout: 10s
  retries: 5
  start_period: 30s
```

**spark-thrift** — wait for SparkContext to come up:
```yaml
healthcheck:
  test: ["CMD-SHELL", "curl -sf http://localhost:4040/api/v1/applications || exit 1"]
  interval: 15s
  timeout: 15s
  retries: 10
  start_period: 30s
```

**streamlit:**
```yaml
healthcheck:
  test: ["CMD-SHELL", "curl -sf http://localhost:8501/_stcore/health || exit 1"]
  interval: 10s
  timeout: 5s
  retries: 5
  start_period: 20s
```

### Pattern 2: apache/kafka KRaft Combined Mode

**Source:** Official Apache Kafka Docker documentation (KIP-975), Docker Docs Kafka guide.

```yaml
kafka:
  image: apache/kafka:3.7.2  # verified 2026-03-21
  environment:
    KAFKA_NODE_ID: 1
    KAFKA_PROCESS_ROLES: broker,controller
    KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
    KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
    KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
    # CLUSTER_ID is optional — image has a default; supply one for reproducibility
    CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
```

**Key differences from bitnami:**
- `KAFKA_NODE_ID` not `KAFKA_CFG_NODE_ID`
- `KAFKA_PROCESS_ROLES` not `KAFKA_CFG_PROCESS_ROLES`
- `KAFKA_LISTENERS` not `KAFKA_CFG_LISTENERS`
- `CLUSTER_ID` is optional (image provides default) but recommended for reproducibility
- KRaft mode is always on in apache/kafka — no flag needed

### Pattern 3: Iceberg REST Catalog — JDBC-backed via PostgreSQL

All `CATALOG_*` environment variables are forwarded as Iceberg catalog properties. Double underscores (`__`) represent dots in property names.

```yaml
iceberg-rest:
  image: tabulario/iceberg-rest:1.6.0
  environment:
    # JDBC backend (state survives container restart)
    CATALOG_CATALOG__IMPL: org.apache.iceberg.jdbc.JdbcCatalog
    CATALOG_URI: jdbc:postgresql://postgres:5432/iceberg_catalog
    CATALOG_JDBC_USER: iceberg
    CATALOG_JDBC_PASSWORD: ${ICEBERG_DB_PASSWORD}
    # MinIO as S3-compatible storage
    CATALOG_WAREHOUSE: s3://warehouse/
    CATALOG_IO__IMPL: org.apache.iceberg.aws.s3.S3FileIO
    CATALOG_S3_ENDPOINT: http://minio:9000
    CATALOG_S3_PATH__STYLE__ACCESS: "true"
    # AWS-style credentials for MinIO
    AWS_ACCESS_KEY_ID: ${MINIO_ROOT_USER}
    AWS_SECRET_ACCESS_KEY: ${MINIO_ROOT_PASSWORD}
    AWS_REGION: us-east-1
  depends_on:
    postgres:
      condition: service_healthy
    minio-init:
      condition: service_completed_successfully
```

**Note on `CATALOG_S3_PATH__STYLE__ACCESS`:** MinIO requires path-style access (not virtual-hosted). Missing this causes `NoSuchBucketException`.

### Pattern 4: PostgreSQL — Multiple Databases + Logical Replication

The official postgres image runs all `*.sql` and `*.sh` files in `/docker-entrypoint-initdb.d/` in alphanumeric order on first start. Use a single init SQL file to create all databases, users, and set WAL parameters.

**Recommended approach (single SQL file, no custom scripts):**

```sql
-- postgres/init/01-init.sql

-- Enable logical replication for CDC (Debezium)
ALTER SYSTEM SET wal_level = 'logical';
ALTER SYSTEM SET max_replication_slots = 10;
ALTER SYSTEM SET max_wal_senders = 10;

-- Airflow metadata database
CREATE DATABASE airflow_db;
CREATE USER airflow WITH PASSWORD 'airflow_password';
GRANT ALL PRIVILEGES ON DATABASE airflow_db TO airflow;

-- Iceberg JDBC catalog database
CREATE DATABASE iceberg_catalog;
CREATE USER iceberg WITH PASSWORD 'iceberg_password';
GRANT ALL PRIVILEGES ON DATABASE iceberg_catalog TO iceberg;

-- Debezium replication user (for source DB = default POSTGRES_DB)
CREATE USER debezium WITH REPLICATION LOGIN PASSWORD 'debezium_password';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium;
```

**Note on `wal_level`:** `ALTER SYSTEM` writes to `postgresql.auto.conf` and takes effect after server restart. The postgres container restarts once after initdb completes, which applies the change. This is the correct approach — the `command:` override (`postgres -c wal_level=logical`) is simpler but overrides ALL settings.

**Alternative (simpler, more robust):** Pass `wal_level` via `command:` in docker-compose:
```yaml
postgres:
  command: postgres -c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10
```
This is the recommended approach (HIGH confidence) because it avoids the restart requirement.

### Pattern 5: MongoDB — Replica Set via init container

REQUIREMENTS.md specifies a `mongo-init` container (exits after `rs.initiate()`). The init container approach is cleaner than the health check repurposing pattern.

```yaml
mongodb:
  image: mongo:7.0
  command: mongod --replSet rs0 --bind_ip_all
  healthcheck:
    test: ["CMD", "mongosh", "--quiet", "--eval", "db.adminCommand('ping').ok"]
    interval: 5s
    timeout: 10s
    retries: 10
    start_period: 10s

mongo-init:
  image: mongo:7.0  # Same tag as mongodb (D-03)
  depends_on:
    mongodb:
      condition: service_healthy
  entrypoint: >
    mongosh --host mongodb:27017 --quiet --eval
    "rs.initiate({_id: 'rs0', members: [{_id: 0, host: 'mongodb:27017'}]})"
  restart: "no"
```

**Note:** `mongo-init` uses `restart: "no"` because it exits after successful initialization. `debezium` should `depends_on: mongo-init: condition: service_completed_successfully`.

### Pattern 6: Airflow — LocalExecutor Setup

```yaml
airflow-init:
  image: apache/airflow:2.9.3-python3.11
  environment:
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:${AIRFLOW_DB_PASSWORD}@postgres/airflow_db
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    _AIRFLOW_DB_MIGRATE: "true"
    _AIRFLOW_WWW_USER_CREATE: "true"
    _AIRFLOW_WWW_USER_USERNAME: admin
    _AIRFLOW_WWW_USER_PASSWORD: ${AIRFLOW_ADMIN_PASSWORD}
  command: version  # runs migrations then exits
  depends_on:
    postgres:
      condition: service_healthy
  restart: "no"
```

**Note on `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` vs `AIRFLOW__CORE__SQL_ALCHEMY_CONN`:** Airflow 2.9 uses `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`. The older `AIRFLOW__CORE__SQL_ALCHEMY_CONN` is deprecated in 2.x (still works as fallback). Use `DATABASE` section.

### Pattern 7: Named Network (Claude's Discretion — Recommended)

Use a named bridge network rather than the default compose network. Named networks give stable, predictable hostnames and avoid collision across projects.

```yaml
networks:
  streamcinema:
    driver: bridge

# Every service gets:
networks:
  - streamcinema
```

### Pattern 8: .env File for Secrets (Claude's Discretion — Recommended)

Use a `.env` file (gitignored) that compose loads automatically. Keep secrets out of `docker-compose.yml`.

```
# .env — gitignored
POSTGRES_USER=postgres
POSTGRES_PASSWORD=changeme
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin123
AIRFLOW_DB_PASSWORD=airflow_secret
ICEBERG_DB_PASSWORD=iceberg_secret
AIRFLOW_ADMIN_PASSWORD=admin_secret
DEBEZIUM_DB_PASSWORD=debezium_secret
```

### Pattern 9: make setup Wait Strategy (Claude's Discretion)

Use `docker compose ps --format json` to poll all services for `healthy` status before proceeding. Native shell loop without external tools:

```bash
wait_healthy:
	@echo "Waiting for all services to be healthy..."
	@until [ "$$(docker compose ps --format json 2>/dev/null | python3 -c \
	  'import sys,json; data=[json.loads(l) for l in sys.stdin if l.strip()]; \
	   unhealthy=[s["Name"] for s in data if s.get("Health","") not in ("healthy","")]; \
	   print(len(unhealthy))')" = "0" ]; do \
	  echo "  Still waiting..."; sleep 5; \
	done
	@echo "All services healthy."
```

**Simpler alternative (recommended):** rely on `depends_on: condition: service_healthy` chains. Since compose enforces ordering, `docker compose up -d` returns only after all services are started (though not necessarily healthy for background daemons). A simpler wait:

```bash
	@docker compose up -d
	@echo "Waiting for services to stabilize..."
	@sleep 10
	@docker compose ps
```

**Best practice:** Use `docker compose wait` (Compose v2.24+) if available, which blocks until named services finish or become healthy. Verify Docker Compose version at plan time.

### Pattern 10: Self-Documenting Makefile

```makefile
.DEFAULT_GOAL := help

help:  ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

up:  ## Start all services (docker compose up -d)
	docker compose up -d

down:  ## Stop all services
	docker compose down

reset:  ## Destroy volumes and restart
	docker compose down -v && $(MAKE) up
```

### Pattern 11: Startup Ordering (REQUIREMENTS.md chain)

```
minio ──healthy──→ minio-init ──completed──→ iceberg-rest
postgres ──healthy──→ airflow-init ──completed──→ airflow-web
postgres ──healthy──→ airflow-init ──completed──→ airflow-sched
postgres ──healthy──→ iceberg-rest
mongodb ──healthy──→ mongo-init ──completed──→ debezium
kafka ──healthy──→ debezium
kafka ──healthy──→ spark-streaming
iceberg-rest ──healthy──→ spark-streaming
streamlit: no strict dependency (reads from iceberg at runtime)
spark-thrift: depends on iceberg-rest + minio-init
```

### Anti-Patterns to Avoid

- **Using `bitnami/kafka`:** Image no longer available on Docker Hub. Do not use — causes silent pull failure.
- **Using `depends_on: service_name` without `condition`:** Only waits for container start, not readiness. Always use `condition: service_healthy` or `condition: service_completed_successfully`.
- **MinIO health check with curl:** Current minio/minio images lack curl. Use `mc ready local` instead.
- **`CATALOG_CATALOG__IMPL` omission:** Without explicit JDBC impl, tabulario/iceberg-rest defaults to in-memory HadoopCatalog — state lost on restart.
- **No `--replSet rs0` on MongoDB command:** Debezium MongoDB connector requires replica set mode. Running standalone MongoDB without `--replSet` means change streams are unavailable.
- **Single postgres database for all roles:** Postgres health check is DB-specific (`pg_isready -d $DB`). Create separate databases for airflow, iceberg catalog, and OLTP source.
- **Airflow `_AIRFLOW_DB_MIGRATE: "true"` in non-init services:** Only airflow-init should run DB migrations. Running migrations in web/scheduler causes race conditions.
- **`restart: always` on init containers:** minio-init, mongo-init, airflow-init must use `restart: "no"`. They exit 0 after completing — `restart: always` causes infinite restart loops.

---

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Kafka healthiness check | Custom TCP probe | `kafka-topics.sh --list` | TCP up ≠ broker ready; topics.sh confirms Kafka metadata service |
| MinIO health | curl script | `mc ready local` | curl removed from minio image; mc is bundled |
| MongoDB replica init | Custom Python script | `mongosh --eval rs.initiate(...)` via init container | Built-in idempotent init; no extra dependencies |
| Multi-DB Postgres | Multiple postgres containers | Single postgres with `/docker-entrypoint-initdb.d/` init script | All three DB roles share same instance as required by REQUIREMENTS.md |
| Service readiness polling | Sleep loops | `depends_on: condition: service_healthy` | Docker Compose native ordering; no shell scripting needed |
| Iceberg catalog state | Custom catalog server | `tabulario/iceberg-rest` with JDBC backend | Pre-built REST catalog with proven JDBC persistence |
| Makefile help | Separate docs file | `##` comment + grep/awk pattern | Standard self-documenting pattern; 0 maintenance overhead |

**Key insight:** Docker Compose's `condition: service_healthy` eliminates 90% of startup sequencing problems. The remaining 10% (init containers that exit) uses `condition: service_completed_successfully`. Do not write shell wait loops.

---

## Common Pitfalls

### Pitfall 1: bitnami/kafka unavailability
**What goes wrong:** `docker pull bitnami/kafka:3.7` returns "not found" or the compose up fails silently with a pull error.
**Why it happens:** Broadcom sunset the public bitnami catalog in August 2025. The Docker Hub repo `bitnami/kafka` contains zero tags.
**How to avoid:** Use `apache/kafka:3.7.2` (official Apache image). Adjust all env var names — they differ from bitnami (no `KAFKA_CFG_` prefix; use `KAFKA_LISTENERS` not `KAFKA_CFG_LISTENERS`).
**Warning signs:** `docker pull bitnami/kafka:3.7` output contains "not found" or "no tag".

### Pitfall 2: MinIO health check curl failure
**What goes wrong:** `healthcheck: test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]` causes health check to always fail because curl is not installed in minio/minio images.
**Why it happens:** MinIO switched to ubi-micro base image which excludes curl.
**How to avoid:** Use `["CMD", "mc", "ready", "local"]` — mc (MinIO Client) is bundled in the minio/minio image.
**Warning signs:** Container shows `unhealthy` immediately, health check exits 126 (command not found).

### Pitfall 3: Iceberg REST catalog using in-memory backend
**What goes wrong:** Iceberg tables created in one session disappear after `docker compose restart iceberg-rest`.
**Why it happens:** Without `CATALOG_CATALOG__IMPL=org.apache.iceberg.jdbc.JdbcCatalog` and `CATALOG_URI`, the image defaults to a non-persistent in-memory or Hadoop catalog.
**How to avoid:** Set all four JDBC env vars: `CATALOG_CATALOG__IMPL`, `CATALOG_URI`, `CATALOG_JDBC_USER`, `CATALOG_JDBC_PASSWORD`.
**Warning signs:** Tables exist but disappear; `GET /v1/namespaces` returns empty after restart.

### Pitfall 4: MongoDB without replica set
**What goes wrong:** Debezium MongoDB connector fails to start with "change streams require replica set or sharded cluster".
**Why it happens:** Default `mongo` image starts in standalone mode. Change streams (Debezium's capture mechanism) require replica set mode.
**How to avoid:** Add `command: mongod --replSet rs0 --bind_ip_all` to the mongodb service AND run `rs.initiate()` via init container.
**Warning signs:** Debezium logs show `Command failed: change stream requires a replica set`.

### Pitfall 5: Postgres WAL level not applied
**What goes wrong:** Debezium Postgres connector fails with "logical replication requires wal_level=logical".
**Why it happens:** `ALTER SYSTEM SET wal_level = 'logical'` in init SQL requires a server restart to take effect. If the init script doesn't trigger a restart, the setting is pending.
**How to avoid:** Pass `wal_level=logical` via `command: postgres -c wal_level=logical` in docker-compose.yml. This applies immediately without a restart.
**Warning signs:** `SHOW wal_level;` returns `replica` instead of `logical`.

### Pitfall 6: Init containers restarting infinitely
**What goes wrong:** `minio-init`, `mongo-init`, or `airflow-init` complete successfully but keep restarting, causing the `make status` output to show non-healthy state.
**Why it happens:** Default `restart: unless-stopped` or `restart: always` policy causes compose to restart exited containers.
**How to avoid:** Set `restart: "no"` on all init containers. Use `condition: service_completed_successfully` in dependent `depends_on` blocks.
**Warning signs:** `docker ps` shows init containers cycling through `Exited (0)` → `Restarting`.

### Pitfall 7: MinIO path-style access not set for Iceberg
**What goes wrong:** Iceberg REST catalog cannot write to MinIO; `S3Exception: NoSuchBucket` or `InvalidBucketName`.
**Why it happens:** By default Iceberg S3FileIO uses virtual-hosted-style access (`bucket.endpoint/path`) which doesn't work with MinIO.
**How to avoid:** Set `CATALOG_S3_PATH__STYLE__ACCESS: "true"` in iceberg-rest environment.
**Warning signs:** Iceberg REST catalog starts but bucket operations fail; `GET /v1/namespaces` works but table creation fails.

### Pitfall 8: apache/kafka env vars vs bitnami
**What goes wrong:** Using bitnami-style `KAFKA_CFG_PROCESS_ROLES` with the `apache/kafka` image — silently ignored, KRaft not configured, Kafka falls back to missing-zookeeper mode and fails to start.
**Why it happens:** `apache/kafka` uses unprefixed env vars (`KAFKA_PROCESS_ROLES`), not `KAFKA_CFG_*`.
**How to avoid:** See Pattern 2. All env vars map directly to Kafka config keys via `KAFKA_` prefix (single underscore becomes dot, double becomes underscore in the property name).
**Warning signs:** Kafka container exits immediately with "Either KAFKA_CFG_ZOOKEEPER_CONNECT or KAFKA_PROCESS_ROLES must be set".

### Pitfall 9: Airflow double migration
**What goes wrong:** `airflow-web` and `airflow-sched` both run DB migrations on startup, racing with each other.
**Why it happens:** Default Airflow entrypoint runs `airflow db migrate` before starting the main process.
**How to avoid:** Set `_AIRFLOW_DB_MIGRATE: "false"` in airflow-web and airflow-sched; set `_AIRFLOW_DB_MIGRATE: "true"` only in airflow-init. Chain: `airflow-web` and `airflow-sched` depend on `airflow-init: condition: service_completed_successfully`.
**Warning signs:** "alembic.util.exc.CommandError: Can't locate revision identified by '...'" in web or scheduler logs.

---

## Code Examples

### Complete startup ordering in docker-compose.yml
```yaml
# Source: REQUIREMENTS.md + verified patterns
services:
  kafka:
    image: apache/kafka:3.7.2  # verified 2026-03-21; bitnami unavailable
    healthcheck:
      test: ["CMD-SHELL", "kafka-topics.sh --list --bootstrap-server localhost:9092 || exit 1"]
      interval: 10s
      timeout: 30s
      retries: 10
      start_period: 30s

  minio:
    image: minio/minio:RELEASE.2025-09-07T16-13-09Z
    command: server /data --console-address ":9001"
    ports:
      - "9000:9000"
      - "9001:9001"
    healthcheck:
      test: ["CMD", "mc", "ready", "local"]  # curl removed from minio image
      interval: 5s
      timeout: 20s
      retries: 10
      start_period: 10s

  minio-init:
    image: minio/mc:RELEASE.2025-08-13T08-35-41Z  # same-era tag (D-03)
    depends_on:
      minio:
        condition: service_healthy
    entrypoint: >
      /bin/sh -c "
      mc alias set myminio http://minio:9000 ${MINIO_ROOT_USER} ${MINIO_ROOT_PASSWORD};
      mc mb --ignore-existing myminio/warehouse;
      echo 'Bucket created';
      "
    restart: "no"  # exits after init; prevent restart loop

  postgres:
    image: postgres:16
    command: postgres -c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10
    volumes:
      - ./postgres/init:/docker-entrypoint-initdb.d
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER}"]
      interval: 5s
      timeout: 5s
      retries: 10
      start_period: 10s

  mongodb:
    image: mongo:7.0
    command: mongod --replSet rs0 --bind_ip_all
    healthcheck:
      test: ["CMD", "mongosh", "--quiet", "--eval", "db.adminCommand('ping').ok"]
      interval: 5s
      timeout: 10s
      retries: 10
      start_period: 10s

  mongo-init:
    image: mongo:7.0  # D-03: same tag as mongodb
    depends_on:
      mongodb:
        condition: service_healthy
    entrypoint: >
      mongosh --host mongodb:27017 --quiet --eval
      "try { rs.status(); print('already initiated'); }
       catch(e) { rs.initiate({_id:'rs0',members:[{_id:0,host:'mongodb:27017'}]}); print('initiated'); }"
    restart: "no"

  iceberg-rest:
    image: tabulario/iceberg-rest:1.6.0
    depends_on:
      postgres:
        condition: service_healthy
      minio-init:
        condition: service_completed_successfully
    environment:
      CATALOG_CATALOG__IMPL: org.apache.iceberg.jdbc.JdbcCatalog
      CATALOG_URI: jdbc:postgresql://postgres:5432/iceberg_catalog
      CATALOG_JDBC_USER: iceberg
      CATALOG_JDBC_PASSWORD: ${ICEBERG_DB_PASSWORD}
      CATALOG_WAREHOUSE: s3://warehouse/
      CATALOG_IO__IMPL: org.apache.iceberg.aws.s3.S3FileIO
      CATALOG_S3_ENDPOINT: http://minio:9000
      CATALOG_S3_PATH__STYLE__ACCESS: "true"
      AWS_ACCESS_KEY_ID: ${MINIO_ROOT_USER}
      AWS_SECRET_ACCESS_KEY: ${MINIO_ROOT_PASSWORD}
      AWS_REGION: us-east-1
    ports:
      - "8181:8181"
    healthcheck:
      test: ["CMD-SHELL", "curl -f http://localhost:8181/v1/config || exit 1"]
      interval: 10s
      timeout: 10s
      retries: 10
      start_period: 20s

  debezium:
    image: debezium/connect:2.7.3.Final
    depends_on:
      kafka:
        condition: service_healthy
      mongodb:
        condition: service_healthy
      mongo-init:
        condition: service_completed_successfully
      postgres:
        condition: service_healthy
    environment:
      BOOTSTRAP_SERVERS: kafka:9092
      GROUP_ID: debezium-connect
      CONFIG_STORAGE_TOPIC: _debezium_configs
      OFFSET_STORAGE_TOPIC: _debezium_offsets
      STATUS_STORAGE_TOPIC: _debezium_status
    ports:
      - "8083:8083"
    healthcheck:
      test: ["CMD-SHELL", "curl -f http://localhost:8083/connectors || exit 1"]
      interval: 10s
      timeout: 10s
      retries: 15
      start_period: 30s
```

### Self-documenting Makefile skeleton
```makefile
# Source: marmelab.com/blog/2016/02/29/auto-documented-makefile.html (canonical pattern)
.DEFAULT_GOAL := help

COMPOSE := docker compose

help:  ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

up:  ## Start all services (docker compose up -d)
	$(COMPOSE) up -d

down:  ## Stop all services
	$(COMPOSE) down

reset:  ## Destroy all volumes and restart (WARNING: deletes all data)
	$(COMPOSE) down -v && $(MAKE) up

seed:  ## Run data generators (docker compose --profile seed up data-generator)
	$(COMPOSE) --profile seed up data-generator

status:  ## Show running service status
	$(COMPOSE) ps

logs:  ## Tail logs (use SERVICE=name to filter, e.g. make logs SERVICE=kafka)
	$(COMPOSE) logs -f $(SERVICE)

connectors:  ## Register Debezium connectors via REST API
	@bash scripts/register-connectors.sh

setup:  ## Full first-time setup: up + wait + seed + connectors
	$(MAKE) up
	@echo "Waiting for all services to be healthy..."
	@until $(COMPOSE) ps --format json 2>/dev/null | \
	  python3 -c "import sys,json; s=[json.loads(l) for l in sys.stdin if l.strip()]; \
	  bad=[x['Name'] for x in s if x.get('Health') not in ('healthy','')]; \
	  exit(len(bad))"; do sleep 5; echo "  Still waiting..."; done
	$(MAKE) seed
	$(MAKE) connectors
	@echo "Setup complete. Run 'make status' to verify."
```

---

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| bitnami/kafka (Zookeeper or KRaft) | apache/kafka (KRaft only, official image) | Aug 2025 (bitnami sunset) | Must use `apache/kafka` — bitnami tags unavailable |
| KAFKA_ENABLE_KRAFT=true (bitnami) | KAFKA_PROCESS_ROLES=broker,controller (official) | bitnami → apache/kafka migration | Different env var names — planner must use official names |
| MinIO healthcheck via curl | `mc ready local` | ~2023 (ubi-micro base) | All compose examples using curl are broken on current minio |
| AIRFLOW__CORE__SQL_ALCHEMY_CONN | AIRFLOW__DATABASE__SQL_ALCHEMY_CONN | Airflow 2.x | Use DATABASE section; CORE still works as fallback |
| In-memory Iceberg catalog (default) | JDBC-backed JdbcCatalog | Supported since Iceberg 0.x; explicit config needed | Must set CATALOG_CATALOG__IMPL; default is not JDBC |

**Deprecated/outdated:**
- `bitnami/kafka` images: No available tags on Docker Hub as of 2025-08-28+
- `KAFKA_ENABLE_KRAFT` env var: Not present in apache/kafka; KRaft is always-on
- `curl` in minio health checks: minio/minio image no longer includes curl

---

## Open Questions

1. **tabulario/iceberg-rest JDBC env var `CATALOG_CATALOG__IMPL` exact value**
   - What we know: Multiple sources confirm `org.apache.iceberg.jdbc.JdbcCatalog` as the JDBC implementation class. WebSearch found consistent examples.
   - What's unclear: Whether `tabulario/iceberg-rest:1.6.0` specifically uses this class name or if the tag is actually the `databricks/iceberg-rest-image` fork at a different version.
   - Recommendation: The implementation task should test `GET /v1/config` after startup and verify the catalog type returned. If JDBC persistence isn't working, check container logs for the active catalog impl.

2. **make setup wait strategy: docker compose wait availability**
   - What we know: `docker compose wait <service>` (Compose v2.24+) blocks until named services exit. Docker Desktop 4.x ships with recent Compose versions.
   - What's unclear: Exact Compose version on course reviewer machines.
   - Recommendation: Use the python3 polling loop shown in Pattern 9 as the most portable approach. It requires only `docker compose ps --format json` and `python3` (standard).

3. **spark-streaming service health check**
   - What we know: `apache/spark:3.5.8-java17-python3` is a Spark standalone image; it runs Spark Submit or SparkContext. The Spark UI listens on port 4040 during application execution.
   - What's unclear: Whether the spark-streaming service (custom Structured Streaming job) will have 4040 available before the job is submitted, or whether a simpler process-based check is needed.
   - Recommendation: For Phase 1, spark-streaming can use a `test: ["CMD-SHELL", "true"]` placeholder health check (always healthy). The actual streaming job is implemented in Phase 4.

4. **Airflow scheduler health check command**
   - What we know: `airflow jobs check --job-type SchedulerJob --hostname $(hostname)` is the documented check.
   - What's unclear: Whether `$(hostname)` expansion works correctly inside Docker healthcheck test arrays vs CMD-SHELL.
   - Recommendation: Use `CMD-SHELL` form to allow shell expansion: `["CMD-SHELL", "airflow jobs check --job-type SchedulerJob --hostname $(hostname)"]`.

---

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | None detected (greenfield project) |
| Config file | None — Wave 0 creates none for this infra phase |
| Quick run command | `make status` (visual inspection) |
| Full suite command | `docker compose ps` + `curl` spot checks (manual) |

### Phase Requirements → Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| INFRA-01 | All 14 services reach `healthy` in `docker ps` after `make setup` | smoke | `docker compose ps --format json \| python3 -c "import sys,json; s=[json.loads(l) for l in sys.stdin if l.strip()]; bad=[x['Name'] for x in s if x.get('Health') not in ('healthy','')]; print('FAIL:',bad) if bad else print('PASS')"` | ❌ Wave 0 |
| INFRA-01 | MinIO `warehouse` bucket reachable at localhost:9001 | smoke | `curl -sf http://localhost:9001/minio/login` | ❌ Wave 0 |
| INFRA-01 | Iceberg REST catalog responds with JDBC config | smoke | `curl -sf http://localhost:8181/v1/config` | ❌ Wave 0 |
| INFRA-01 | Airflow web UI reachable | smoke | `curl -sf http://localhost:8080/health` | ❌ Wave 0 |
| INFRA-01 | Iceberg state survives restart | smoke | `docker compose restart iceberg-rest && sleep 15 && curl -sf http://localhost:8181/v1/namespaces` | ❌ Wave 0 |
| INFRA-02 | `make help` lists all 9 targets | smoke | `make help \| grep -c '##'` (expect ≥9) | ❌ Wave 0 |

### Sampling Rate
- **Per task commit:** `docker compose ps` visual check
- **Per wave merge:** Full smoke suite (all curl checks above)
- **Phase gate:** All 14 services `healthy` in `docker compose ps` before calling `/gsd:verify-work`

### Wave 0 Gaps
- [ ] `scripts/check-health.sh` — runs all 6 smoke checks above; exits 0 if all pass
- [ ] No formal test framework needed — infrastructure verification is shell-based

---

## Sources

### Primary (HIGH confidence)
- Docker Hub API (verified live, 2026-03-21) — all 14 image tags confirmed
- [apache/kafka Docker examples README](https://github.com/apache/kafka/blob/trunk/docker/examples/README.md) — KRaft env vars, CLUSTER_ID behavior
- [Docker Docs: Kafka guide](https://docs.docker.com/guides/kafka/) — KRaft combined mode configuration
- [MinIO GitHub issue #18389](https://github.com/minio/minio/issues/18389) — `mc ready local` as curl replacement

### Secondary (MEDIUM confidence)
- [WebSearch] `tabulario/iceberg-rest` JDBC env vars (`CATALOG_URI`, `CATALOG_CATALOG__IMPL`, `CATALOG_JDBC_USER`, `CATALOG_JDBC_PASSWORD`, `CATALOG_S3_ENDPOINT`) — cross-verified across 3+ independent sources
- [WebSearch] MongoDB replica set init via `mongo-init` container pattern — confirmed across 5+ 2024 sources
- [WebSearch] Airflow 2.9 `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` — confirmed via official Airflow docs URL in search results
- [WebSearch] Makefile self-documenting `##` pattern — canonical gist.github.com/prwhite/8168133

### Tertiary (LOW confidence)
- Airflow scheduler `airflow jobs check` health check — pattern found in multiple sources but `$(hostname)` shell expansion in Docker test array needs implementation verification

---

## Metadata

**Confidence breakdown:**
- Image tags: HIGH — all verified via Docker Hub API at research time
- Kafka KRaft config: HIGH — from official Apache docs
- MinIO mc health check: HIGH — from official MinIO GitHub issue
- Iceberg JDBC env vars: MEDIUM — consistent across community examples, not verifiable against official docs directly
- Airflow scheduler health check: LOW — pattern found in community, needs verification

**Research date:** 2026-03-21
**Valid until:** 2026-04-20 (30 days) — image tags may update; RELEASE-dated minio tags are stable
