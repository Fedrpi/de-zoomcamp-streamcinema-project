# Phase 5: dbt Transformations - Research

**Researched:** 2026-03-24
**Domain:** dbt-spark + Apache Iceberg + Spark Thrift Server + dimensional modeling (SCD Type 2)
**Confidence:** HIGH

---

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions

**SCD Type 2 strategy:**
- D-01: Change detection uses CDC `op` field — `c`/`r` = insert new dimension row, `u` = close current row and insert new version, `d` = soft-delete (close current row). Only applies to CDC-sourced dimensions (dim_users, dim_films, dim_subscriptions).
- D-02: DELETE handling: soft-delete — set `valid_to = ts_ms`, `is_current = false` on the current dimension row. Row stays in history but is not joinable by facts using `is_current = true`.
- D-03: Surrogate keys via `dbt_utils.generate_surrogate_key([natural_key, valid_from])` — deterministic, idempotent on re-runs. Requires dbt-utils package.
- D-04: Direct event topics (view_events, rating_events) are always new events — they become append-only facts, never dimensions. No SCD logic applies.
- D-05: fact_payments is CDC-aware: filter staging to `op in ('c','r')` only — only actual payment inserts become fact rows. Updates/deletes on payments do not create duplicate facts.

**Staging layer design:**
- D-06: CDC staging models extract `after.*` fields for inserts/updates/snapshots (`op in c,u,r`). For deletes (`op='d'`), extract `before.*` instead. Flattens nested structs into top-level columns.
- D-07: Direct event staging (view_events, rating_events): thin views — cast timestamps from epoch ms to TIMESTAMP, rename to snake_case, drop metadata columns. Events are already flat.
- D-08: Staging materialized as `view` (no storage cost, recomputed each run) — per DBT-01 spec.
- D-09: Metadata columns: keep `_ingested_at` only (useful for incremental logic downstream). Drop `_kafka_offset`, `_kafka_partition`, `_source_topic`.
- D-10: CDC staging also passes through `op` and `ts_ms` columns — needed by dimension models for SCD Type 2 logic and soft-delete timestamps.

**Spark Thrift Server setup:**
- D-11: Custom Docker image with Iceberg JARs baked in (like spark-streaming). Faster startup, no Maven resolution at runtime.
- D-12: Shared base image with spark-streaming — one Dockerfile with all JARs (Iceberg + Kafka). Both services use it with different entrypoint commands. DRY approach avoids duplicating JAR management.
- D-13: Resource allocation: 1g driver, 1g executor — modest for ~1M row dataset. Keeps docker-compose resource-friendly on dev machines.
- D-14: Connection: thrift protocol on port 10000 (already exposed in docker-compose). Iceberg REST catalog at `http://iceberg-rest:8181`, S3A to MinIO — same config pattern as spark-streaming.

**dbt project structure:**
- D-15: dbt project at `dbt/` at repo root (alongside `spark-streaming/`, `smt/`). Contains `dbt_project.yml`, `profiles.yml`, `models/`, `tests/`.
- D-16: Model directory layout: `models/staging/`, `models/silver/`, `models/gold/` — three top-level directories matching medallion layers. dbt_project.yml configures materialization per directory (staging=view, silver=incremental, gold=table).
- D-17: `profiles.yml` inside `dbt/` directory. Connection type: `thrift`, host: `spark-thrift`, port: 10000. Schema per layer (bronze/silver/gold as Iceberg namespaces).
- D-18: Makefile targets: `make dbt-run` (executes `dbt run` via docker exec on spark-thrift) and `make dbt-test` (executes `dbt test`). Enables manual testing before Phase 6 Airflow automation.
- D-19: dbt project bind-mounted into spark-thrift container at `/opt/dbt` — same path will be reused for Airflow bind-mount in Phase 6.

### Claude's Discretion
- Exact Iceberg Spark runtime JAR version (verify against Spark 3.5 at plan time)
- dbt-spark adapter version and compatibility with Spark Thrift 3.5
- Exact `dbt_project.yml` config (project name, version, vars)
- Whether to add schema.yml files per model directory or a single one
- Gold mart SQL aggregation details (GROUP BY clauses, window functions)
- dbt test specifics beyond not-null and unique (relationship tests, custom tests)

### Deferred Ideas (OUT OF SCOPE)
None — discussion stayed within phase scope.
</user_constraints>

---

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| LAKE-03 | Silver layer: dim_users, dim_films, dim_subscriptions (SCD Type 2), fact_views, fact_ratings, fact_payments with typed columns | Confirmed: dbt-spark merge incremental with Iceberg format-version=2 supports MERGE INTO for SCD2; append strategy for facts |
| LAKE-04 | Gold layer: fact_film_views, fact_ratings (enriched), mart_film_metrics, mart_viewing_trends, mart_regional_popularity | Confirmed: dbt `table` materialization with daily partition in dbt-spark; SQL aggregations via standard Spark SQL |
| DBT-01 | Bronze→Silver: staging views + SCD Type 2 dimensions + append-only facts with surrogate keys | Confirmed: dbt_utils.generate_surrogate_key works with dbt-spark; merge strategy for dims, append for facts |
| DBT-02 | Silver→Gold: enriched facts + aggregate marts as daily-partitioned tables; spark.sql.shuffle.partitions=8 | Confirmed: table materialization + partition_by config in dbt-spark; shuffle.partitions set via spark-defaults.conf on Thrift Server |
</phase_requirements>

---

## Summary

This phase has two parallel tracks: (1) activating the spark-thrift Docker service with Iceberg JARs so dbt can connect, and (2) building the full dbt project with staging, Silver, and Gold layers. The existing `spark-streaming/Dockerfile` already has the exact Iceberg JAR versions needed, so the shared image pattern (D-12) directly reuses that artifact list.

The core technical risk is the SCD Type 2 implementation. dbt-spark with Iceberg only supports `append` and `merge` incremental strategies — not `delete+insert`. The SCD2 pattern therefore requires writing a custom MERGE INTO SQL statement inside an incremental model that both updates old rows (sets `valid_to`, `is_current=false`) and inserts new rows. This is achievable but requires care with the NULL-join trick: a source CTE that emits both an "update record" (with the natural key to match the existing row) and an "insert record" (with NULL as join key to force an INSERT rather than UPDATE).

dbt-spark 1.10.1 installs cleanly inside the `apache/spark:3.5.8-java17-python3` image (Python 3.10). The `[PyHive]` extra installs without system SASL compilation issues on this image (the old `sasl` package was replaced by `pure-sasl` in dbt-spark 1.6.2+). dbt runs via `docker exec` inside the spark-thrift container, giving it direct access to the Thrift Server on `localhost:10000`.

**Primary recommendation:** Build the shared Spark Docker image first (Task 1), then wire spark-thrift in docker-compose (Task 2), then build the dbt project layer by layer: staging → Silver dims → Silver facts → Gold marts → tests.

---

## Standard Stack

### Core

| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| dbt-spark | 1.10.1 | dbt adapter for Apache Spark via Thrift | Latest stable; verified on PyPI 2026-03-24 |
| dbt-core | 1.11.7 | dbt orchestration engine | Required by dbt-spark 1.10.1 |
| dbt-utils | 1.3.3 | generate_surrogate_key macro + test helpers | D-03 requires generate_surrogate_key |
| pyhive (via [PyHive] extra) | 0.7.0 | Python Thrift client library for Spark | Required for `method: thrift` connection |
| iceberg-spark-runtime-3.5_2.12 | 1.10.1 | Iceberg integration for Spark | Already baked in spark-streaming image |
| iceberg-aws-bundle | 1.10.1 | S3FileIO for Iceberg on MinIO | Already baked in spark-streaming image |

### Supporting

| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| thrift | latest (pip) | Thrift transport layer | Installed as pyhive transitive dep |
| pure-sasl | latest (pip) | SASL auth (replaced legacy sasl) | Installed as pyhive transitive dep; no libsasl2-dev needed |

### Alternatives Considered

| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| `method: thrift` (dbt-spark) | `method: session` (PySpark) | session requires no Thrift Server but runs in-process; thrift is the only option for a standalone server |
| manual SCD2 MERGE INTO | `dbt snapshot` | dbt snapshot doesn't run through Iceberg MERGE; MERGE INTO is required for format-version=2 ACID compliance |
| `delete+insert` strategy | `merge` strategy | delete+insert NOT supported by Iceberg in dbt-spark; only `append` and `merge` are valid |

**Installation (inside Dockerfile for spark-thrift):**
```bash
RUN pip install dbt-spark[PyHive]==1.10.1 dbt-utils==1.3.3
```

**Version verification (confirmed 2026-03-24):**
- `dbt-spark`: 1.10.1 (PyPI)
- `dbt-core`: 1.11.7 (PyPI)
- `dbt-utils`: 1.3.3 (hub.getdbt.com)

---

## Architecture Patterns

### Recommended Project Structure

```
dbt/
├── dbt_project.yml          # project name, materializations per directory
├── profiles.yml             # thrift connection to spark-thrift:10000
├── packages.yml             # dbt-labs/dbt_utils version: 1.3.3
├── models/
│   ├── staging/
│   │   ├── schema.yml       # sources + staging tests
│   │   ├── stg_users.sql
│   │   ├── stg_subscriptions.sql
│   │   ├── stg_payments.sql
│   │   ├── stg_films.sql
│   │   ├── stg_view_events.sql
│   │   └── stg_rating_events.sql
│   ├── silver/
│   │   ├── schema.yml       # not-null, unique, relationship tests
│   │   ├── dim_users.sql
│   │   ├── dim_films.sql
│   │   ├── dim_subscriptions.sql
│   │   ├── fact_views.sql
│   │   ├── fact_ratings.sql
│   │   └── fact_payments.sql
│   └── gold/
│       ├── schema.yml
│       ├── mart_film_metrics.sql
│       ├── mart_viewing_trends.sql
│       └── mart_regional_popularity.sql
└── tests/
    └── (custom generic tests if needed)
```

### Pattern 1: Spark Thrift Server startup

**What:** The `apache/spark:3.5.8-java17-python3` image ships `/opt/spark/sbin/start-thriftserver.sh`. The script forks a background Spark process and exits. For Docker containers, the process must run in the foreground. Use `spark-submit --class org.apache.spark.sql.hive.thriftserver.HiveThriftServer2` directly instead — this blocks.

**When to use:** Building the spark-thrift service entrypoint.

**Example:**
```bash
# spark-thrift startup command (passed to docker-compose command:)
/opt/entrypoint.sh driver \
  --class org.apache.spark.sql.hive.thriftserver.HiveThriftServer2 \
  --name "StreamCinema Thrift Server" \
  --master local[2] \
  --driver-memory 1g \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.rest=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.rest.type=rest \
  --conf spark.sql.catalog.rest.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.rest.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.rest.s3.path-style-access=true \
  --conf spark.sql.catalog.rest.s3.access-key-id=${MINIO_ROOT_USER} \
  --conf spark.sql.catalog.rest.s3.secret-access-key=${MINIO_ROOT_PASSWORD} \
  --conf spark.sql.catalog.rest.s3.region=us-east-1 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=${MINIO_ROOT_USER} \
  --conf spark.hadoop.fs.s3a.secret.key=${MINIO_ROOT_PASSWORD} \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.driver.host=localhost \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --hiveconf hive.server2.thrift.bind.host=0.0.0.0 \
  --hiveconf hive.server2.thrift.port=10000
```

Note: The `/opt/entrypoint.sh driver` wrapper is the apache/spark image's standard way to run a driver — it sets up classpath correctly. Pass `--class` to override the default entry class.

**ALTERNATIVE — simpler approach:** Write a custom shell script entrypoint that calls `spark-submit` directly (foreground process). This avoids the start-thriftserver.sh daemon fork issue.

### Pattern 2: profiles.yml for thrift connection

**What:** dbt connects to spark-thrift container via PyHive thrift protocol. dbt runs inside the same container (`docker exec`), so `host: localhost`.

```yaml
# dbt/profiles.yml
streamcinema:
  target: dev
  outputs:
    dev:
      type: spark
      method: thrift
      host: localhost
      port: 10000
      user: spark
      schema: silver     # default schema; overridden per model via config
      connect_retries: 5
      connect_timeout: 60
      retry_all: true
      server_side_parameters:
        "spark.sql.shuffle.partitions": "8"
```

Note: `server_side_parameters` sends SET commands before each query. This is the correct way to propagate session-level Spark configs to dbt (DBT-02 requirement for `spark.sql.shuffle.partitions=8`).

### Pattern 3: dbt_project.yml materialization config per layer

```yaml
# dbt/dbt_project.yml
name: streamcinema
version: '1.0.0'
config-version: 2

profile: streamcinema

model-paths: ["models"]
test-paths: ["tests"]

models:
  streamcinema:
    staging:
      +materialized: view
      +schema: bronze        # reads from bronze namespace
    silver:
      +materialized: incremental
      +file_format: iceberg
      +incremental_strategy: merge
      +schema: silver
    gold:
      +materialized: table
      +file_format: iceberg
      +schema: gold
```

### Pattern 4: packages.yml

```yaml
# dbt/packages.yml
packages:
  - package: dbt-labs/dbt_utils
    version: 1.3.3
```

Run `dbt deps` inside the container after bind-mount to install.

### Pattern 5: SCD Type 2 incremental model with Iceberg MERGE

**What:** dbt-spark `merge` strategy issues a Spark SQL `MERGE INTO`. For SCD2, the source CTE must produce two types of rows per changed record: (1) a row with the natural key to MATCH and UPDATE (close the current version), and (2) a row with `NULL` as the join expression to FORCE an INSERT for the new version.

**Critical constraint:** Iceberg only supports `append` and `merge` strategies in dbt-spark. `delete+insert` is not available.

**Example (dim_users):**
```sql
-- dbt/models/silver/dim_users.sql
{{
  config(
    materialized = 'incremental',
    file_format = 'iceberg',
    incremental_strategy = 'merge',
    unique_key = 'user_sk',
    tblproperties = {
      'format-version': '2',
      'write.merge.mode': 'merge-on-read'
    }
  )
}}

WITH source AS (
    SELECT * FROM {{ ref('stg_users') }}
),

-- Rows that should close existing dimension records (updates + deletes)
to_close AS (
    SELECT
        s.user_id,
        TO_TIMESTAMP(s.ts_ms / 1000) AS close_ts
    FROM source s
    WHERE s.op IN ('u', 'd')
    {% if is_incremental() %}
      -- only process new changes
      AND s._ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
    {% endif %}
),

-- New dimension rows to insert (inserts + updates produce a new version)
new_versions AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['user_id', 'ts_ms']) }} AS user_sk,
        user_id,
        email,
        name,
        country,
        CAST(created_at AS TIMESTAMP) AS created_at,
        TO_TIMESTAMP(ts_ms / 1000) AS valid_from,
        CAST(NULL AS TIMESTAMP) AS valid_to,
        TRUE AS is_current
    FROM source
    WHERE op IN ('c', 'r', 'u')
    {% if is_incremental() %}
      AND _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
    {% endif %}
),

-- MERGE source: union closed records (update existing) + new versions (insert)
-- The NULL-key trick: new_versions get NULL user_sk so they always INSERT, never UPDATE
merge_source AS (
    -- Updates to existing rows: match on user_sk, set is_current=false, valid_to=close_ts
    SELECT
        d.user_sk,           -- real key → MATCHES existing row
        d.user_id,
        d.email,
        d.name,
        d.country,
        d.created_at,
        d.valid_from,
        c.close_ts AS valid_to,
        FALSE AS is_current
    FROM {{ this }} d
    JOIN to_close c ON d.user_id = c.user_id AND d.is_current = TRUE

    UNION ALL

    -- New version rows: NULL key → always INSERTS
    SELECT
        NULL AS user_sk,     -- NULL → no match → INSERT
        user_id, email, name, country, created_at, valid_from, valid_to, is_current
    FROM new_versions
)

SELECT * FROM merge_source
```

**Note:** On first full run (`is_incremental()` is false), this seeds from all `c`/`r` records. The `unique_key='user_sk'` tells dbt-spark to MERGE ON (target.user_sk = source.user_sk) — NULL in source always misses, forcing INSERT.

### Pattern 6: Append-only fact model (fact_views)

```sql
-- dbt/models/silver/fact_views.sql
{{
  config(
    materialized = 'incremental',
    file_format = 'iceberg',
    incremental_strategy = 'append',
    partition_by = {'field': 'event_date', 'data_type': 'date'}
  )
}}

WITH events AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['user_id', 'film_id', 'event_ts']) }} AS view_sk,
        user_id,
        film_id,
        event_ts,
        DATE(event_ts) AS event_date,
        progress_pct,
        device
    FROM {{ ref('stg_view_events') }}
    {% if is_incremental() %}
    WHERE _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }})
    {% endif %}
),

-- Surrogate key lookups to current dimension rows
enriched AS (
    SELECT
        e.view_sk,
        d_users.user_sk,
        d_films.film_sk,
        e.event_ts,
        e.event_date,
        e.progress_pct,
        e.device
    FROM events e
    LEFT JOIN {{ ref('dim_users') }} d_users
        ON e.user_id = d_users.user_id AND d_users.is_current = TRUE
    LEFT JOIN {{ ref('dim_films') }} d_films
        ON e.film_id = d_films.film_id AND d_films.is_current = TRUE
)

SELECT * FROM enriched
```

### Pattern 7: Gold mart table (mart_film_metrics)

```sql
-- dbt/models/gold/mart_film_metrics.sql
{{
  config(
    materialized = 'table',
    file_format = 'iceberg',
    partition_by = {'field': 'partition_date', 'data_type': 'date'}
  )
}}

SELECT
    f.film_id,
    f.title,
    f.genre,
    f.director,
    f.country        AS film_country,
    COUNT(fv.view_sk)            AS view_count,
    AVG(fv.progress_pct)         AS avg_completion_pct,
    COUNT(DISTINCT fv.user_sk)   AS unique_viewers,
    AVG(fr.stars)                AS avg_rating,
    MAX(fr.rated_at)             AS latest_rating_ts,
    CURRENT_DATE                 AS partition_date
FROM {{ ref('dim_films') }} f
LEFT JOIN {{ ref('fact_views') }} fv  ON f.film_sk = fv.film_sk
LEFT JOIN {{ ref('fact_ratings') }} fr ON f.film_sk = fr.film_sk
WHERE f.is_current = TRUE
GROUP BY f.film_id, f.title, f.genre, f.director, f.country
```

### Anti-Patterns to Avoid

- **Using `delete+insert` strategy with Iceberg:** NOT supported in dbt-spark + Iceberg. Only `append` and `merge` work with `file_format: iceberg`.
- **Using `database:` config in dbt-spark models:** dbt-spark uses `schema` only; never use `database` config — causes errors.
- **start-thriftserver.sh in Docker CMD:** The shell script forks a daemon and exits, causing the container to stop. Use `spark-submit --class HiveThriftServer2` directly as foreground process instead.
- **Running dbt from host machine connecting to spark-thrift:10000:** Requires the Thrift port exposed on host (port 10000 is exposed in docker-compose). Works, but `docker exec` approach is simpler and avoids host IP issues.
- **Setting `spark.sql.shuffle.partitions` in spark-submit only:** dbt sessions are separate from the Thrift Server's SparkSession config. Must also set it via `server_side_parameters` in profiles.yml or as a `+pre-hook` in dbt_project.yml.
- **Missing `format-version: 2` tblproperty on dim tables:** Without format-version 2, Iceberg tables don't support row-level MERGE operations needed for SCD2. The default is format-version 1.
- **Referencing Bronze tables without catalog prefix:** Staging views must use `{{ source('bronze', 'users_raw') }}` with a sources.yml that declares the `rest` catalog and `bronze` schema — not hardcoded SQL table names.

---

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Surrogate key hashing | Custom MD5 concatenation macro | `dbt_utils.generate_surrogate_key([...])` | Handles NULL coalescing, consistent hash algo, idempotent |
| Source freshness / schema docs | Manual comments | `schema.yml` with `sources:` + `models:` blocks | Enables `dbt test`, `dbt docs`, source tracking |
| JDBC/Thrift connection retry logic | Custom retry loops | `connect_retries: 5` + `retry_all: true` in profiles.yml | Built into dbt-spark adapter |
| Incremental watermark tracking | Custom watermark table | `is_incremental()` + `(SELECT MAX(_ingested_at) FROM {{ this }})` | Standard dbt incremental pattern |
| Table creation DDL for Silver/Gold | Manual CREATE TABLE statements | dbt model materialization (dbt handles DDL) | dbt manages CREATE/ALTER, handles first-run vs incremental |

**Key insight:** In dbt, models ARE the DDL. Never pre-create Silver or Gold Iceberg tables manually — dbt's incremental materialization creates them on first run using the model SQL schema.

---

## Runtime State Inventory

> Skipped — this is a greenfield phase. No renaming or refactoring involved.

---

## Common Pitfalls

### Pitfall 1: Thrift Server starts as daemon in Docker, container exits immediately

**What goes wrong:** `/opt/spark/sbin/start-thriftserver.sh` forks a background process and exits 0. Docker container stops.
**Why it happens:** The script was designed for standalone mode (background service), not containerized foreground process.
**How to avoid:** Use `spark-submit --class org.apache.spark.sql.hive.thriftserver.HiveThriftServer2 ...` directly — this runs in the foreground. Or wrap with `tail -f /dev/null` after the background start (less clean).
**Warning signs:** Container status shows "Exited (0)" seconds after starting.

### Pitfall 2: Iceberg merge fails with "Table does not support row-level operations"

**What goes wrong:** `dbt run --select silver.*` fails with an Iceberg error about row-level operations not supported.
**Why it happens:** The Iceberg table was created as format-version 1 (default). MERGE INTO requires format-version 2.
**How to avoid:** Set `tblproperties = {'format-version': '2'}` in every Silver dim model config. This is only applied on first table creation — existing tables need `ALTER TABLE ... SET TBLPROPERTIES ('format-version'='2')`.
**Warning signs:** First `dbt run` succeeds (creates table), second run fails on the MERGE statement.

### Pitfall 3: dbt connects to wrong schema / catalog

**What goes wrong:** Models write to the default `default` Hive namespace instead of `bronze`, `silver`, `gold`.
**Why it happens:** Iceberg REST catalog is registered as `rest` in Spark, but dbt-spark uses HiveQL `USE schema` which maps to Iceberg namespaces differently.
**How to avoid:** In `dbt_project.yml`, set `+schema: silver` per layer. In SQL, always reference Bronze via `{{ source('bronze', 'table') }}` with a `sources.yml` that sets `database: rest` and `schema: bronze`. dbt-spark prepends the catalog identifier.
**Warning signs:** `dbt run` creates tables in the wrong namespace visible via `SHOW NAMESPACES IN rest`.

### Pitfall 4: `is_incremental()` filter misses rows on first run

**What goes wrong:** Silver tables are empty even though staging has data.
**Why it happens:** `is_incremental()` is `false` on first run, so the watermark filter (`WHERE _ingested_at > (SELECT MAX...)`) is not applied. But if the SELECT in the model itself accidentally filters all rows, the first run produces an empty table.
**How to avoid:** Always wrap watermark filters in `{% if is_incremental() %} ... {% endif %}`. On first run, all rows should flow through.
**Warning signs:** `dbt run` completes with 0 rows processed; table exists but is empty.

### Pitfall 5: SCD2 row count doubles on re-run

**What goes wrong:** Running `dbt run` twice inserts duplicate dimension rows.
**Why it happens:** The incremental watermark filter doesn't properly exclude already-processed Bronze records.
**How to avoid:** The `{% if is_incremental() %} WHERE _ingested_at > (SELECT MAX(_ingested_at) FROM {{ this }}) {% endif %}` pattern relies on `_ingested_at` advancing between runs. If Bronze tables are not receiving new data, the watermark stays the same and no new records are processed. Verify with `SELECT COUNT(*), MAX(_ingested_at) FROM rest.silver.dim_users`.
**Warning signs:** `dim_users` count doubles after each `dbt run`. Check that the watermark filter uses `>` not `>=`.

### Pitfall 6: pyhive missing from spark-thrift container

**What goes wrong:** `dbt debug` fails with `ModuleNotFoundError: No module named 'pyhive'`.
**Why it happens:** The shared Spark Dockerfile adds Iceberg JARs but doesn't install dbt packages. dbt must be installed in the container.
**How to avoid:** Add `RUN pip install dbt-spark[PyHive]==1.10.1` to the shared Spark Dockerfile (or a separate dbt-specific layer). Confirmed: `dbt-spark[PyHive]==1.10.1` installs cleanly in `apache/spark:3.5.8-java17-python3` (Python 3.10) without system SASL libraries — `pure-sasl` is used since dbt-spark 1.6.2.
**Warning signs:** `docker exec spark-thrift dbt debug` shows import errors.

### Pitfall 7: Bronze source struct access in staging

**What goes wrong:** Staging SQL fails with `cannot resolve 'after.id' given input columns`.
**Why it happens:** Bronze CDC tables store `before`/`after` as nested STRUCTs in Iceberg/Parquet. Accessing them requires `after.id` dot notation in Spark SQL.
**How to avoid:** In staging views, use `after.id AS id, after.email AS email, ...` for `op IN ('c','u','r')` rows and `before.id AS id, ...` for `op = 'd'` rows. This is exactly D-06.
**Warning signs:** Staging view returns NULL for all business columns.

### Pitfall 8: Gold table not updating on re-run (full refresh)

**What goes wrong:** `mart_film_metrics` shows stale data after Silver updates.
**Why it happens:** Gold marts are materialized as `table` (full replacement each run). If `dbt run --select gold.*` succeeds but shows old data, the Silver models weren't run first.
**How to avoid:** Always run full `dbt run` (all layers) or explicitly order: `dbt run --select staging.* silver.* gold.*`. Makefile `make dbt-run` should run without `--select` to process all layers.
**Warning signs:** `mart_film_metrics.view_count` doesn't change after seeding more data.

---

## Code Examples

### profiles.yml (Thrift, localhost from inside container)

```yaml
# dbt/profiles.yml
streamcinema:
  target: dev
  outputs:
    dev:
      type: spark
      method: thrift
      host: localhost        # dbt runs inside spark-thrift container
      port: 10000
      user: spark
      schema: silver         # overridden per model via +schema config
      connect_retries: 5
      connect_timeout: 60
      retry_all: true
      server_side_parameters:
        "spark.sql.shuffle.partitions": "8"
```

Source: dbt-spark README (github.com/dbt-labs/dbt-adapters) + connections.py thrift parameters

### dbt_project.yml skeleton

```yaml
# dbt/dbt_project.yml
name: streamcinema
version: '1.0.0'
config-version: 2

profile: streamcinema

model-paths: ["models"]
test-paths: ["tests"]
packages-install-path: "dbt_packages"

# Global defaults
models:
  streamcinema:
    staging:
      +materialized: view
      +schema: bronze
    silver:
      +materialized: incremental
      +file_format: iceberg
      +incremental_strategy: merge
      +schema: silver
      +on_schema_change: append_new_columns
    gold:
      +materialized: table
      +file_format: iceberg
      +schema: gold
```

### packages.yml

```yaml
# dbt/packages.yml
packages:
  - package: dbt-labs/dbt_utils
    version: 1.3.3
```

### Staging model for CDC source (stg_users.sql)

```sql
-- dbt/models/staging/stg_users.sql
-- Materialized as view (dbt_project.yml default for staging)

WITH raw AS (
    SELECT * FROM {{ source('bronze', 'users_raw') }}
),

unpacked AS (
    SELECT
        op,
        ts_ms,
        _ingested_at,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.id
            WHEN op = 'd'              THEN before.id
        END AS user_id,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.email
            WHEN op = 'd'              THEN before.email
        END AS email,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.name
            WHEN op = 'd'              THEN before.name
        END AS name,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN after.country
            WHEN op = 'd'              THEN before.country
        END AS country,
        CASE
            WHEN op IN ('c', 'u', 'r') THEN CAST(after.created_at AS TIMESTAMP)
            WHEN op = 'd'              THEN CAST(before.created_at AS TIMESTAMP)
        END AS created_at
    FROM raw
)

SELECT * FROM unpacked
```

### sources.yml for Bronze tables

```yaml
# dbt/models/staging/sources.yml
version: 2

sources:
  - name: bronze
    database: rest     # Iceberg catalog name registered in Spark
    schema: bronze     # Iceberg namespace
    tables:
      - name: users_raw
      - name: subscriptions_raw
      - name: payments_raw
      - name: films_raw
      - name: view_events_raw
      - name: rating_events_raw
```

### schema.yml tests for Silver dimensions

```yaml
# dbt/models/silver/schema.yml
version: 2

models:
  - name: dim_users
    columns:
      - name: user_sk
        tests:
          - not_null
          - unique
      - name: user_id
        tests:
          - not_null
      - name: valid_from
        tests:
          - not_null
      - name: is_current
        tests:
          - not_null

  - name: fact_views
    columns:
      - name: view_sk
        tests:
          - not_null
          - unique
      - name: user_sk
        tests:
          - not_null
          - relationships:
              to: ref('dim_users')
              field: user_sk
      - name: film_sk
        tests:
          - not_null
          - relationships:
              to: ref('dim_films')
              field: film_sk
```

### Makefile targets (addition to existing Makefile)

```makefile
build-thrift:  ## Build shared Spark image (Iceberg + dbt JARs)
	$(COMPOSE) build spark-thrift

dbt-run:  ## Run all dbt models (staging → silver → gold)
	$(COMPOSE) exec spark-thrift dbt run --profiles-dir /opt/dbt --project-dir /opt/dbt

dbt-test:  ## Run dbt tests (not-null, unique, relationship)
	$(COMPOSE) exec spark-thrift dbt test --profiles-dir /opt/dbt --project-dir /opt/dbt

dbt-deps:  ## Install dbt packages (run once after container start)
	$(COMPOSE) exec spark-thrift dbt deps --profiles-dir /opt/dbt --project-dir /opt/dbt
```

---

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| `sasl` (compiled C lib) for PyHive | `pure-sasl` (pure Python) | dbt-spark v1.6.2 (Dec 2023) | No longer need `libsasl2-dev` in Dockerfile |
| `dbt_utils.surrogate_key(col1, col2)` (varargs) | `dbt_utils.generate_surrogate_key([col1, col2])` (list arg) | dbt-utils v1.0 | Must use list syntax; varargs removed |
| Iceberg format-version 1 (copy-on-write only) | format-version 2 (merge-on-read, row-level deletes) | Iceberg 1.x | Required for efficient MERGE INTO on Silver dims |
| `delete+insert` incremental strategy | Not available for Iceberg in dbt-spark | Always | Only `append` and `merge` supported with Iceberg |

**Deprecated/outdated:**
- `dbt_utils.surrogate_key(col1, col2)` vararg form: removed in dbt-utils v1.0. Use `dbt_utils.generate_surrogate_key(['col1', 'col2'])`.
- `sasl` system library requirement: replaced by `pure-sasl` since dbt-spark 1.6.2. Dockerfiles do NOT need `apt-get install libsasl2-dev`.

---

## Open Questions

1. **Thrift Server healthcheck in docker-compose**
   - What we know: The existing placeholder has `test: ["CMD-SHELL", "true"]` (always passes). The Thrift Server needs a real health check.
   - What's unclear: Best health check for Thrift — TCP probe on port 10000 or beeline ping?
   - Recommendation: Use bash TCP probe `bash -c 'echo > /dev/tcp/localhost/10000' 2>/dev/null || exit 1` (same pattern as iceberg-rest healthcheck in this project). Beeline is not in the image.

2. **Silver namespace creation timing**
   - What we know: Bronze namespace is created by `ingest.py` at startup. Silver/Gold namespaces must exist before dbt writes to them.
   - What's unclear: Whether dbt-spark auto-creates Iceberg namespaces or requires them pre-existing.
   - Recommendation: Add `spark.sql("CREATE NAMESPACE IF NOT EXISTS rest.silver")` style DDL in a `dbt run-operation` pre-hook or as a Wave 0 setup step. Alternatively, the Thrift Server startup script can pre-create them.

3. **`database` vs `schema` in dbt-spark source refs**
   - What we know: dbt-spark uses `schema` config to mean Iceberg namespace. `database` is used in `sources.yml` to specify the catalog name (`rest`).
   - What's unclear: Whether `database: rest` in sources.yml correctly resolves to `rest.bronze.users_raw` in Spark SQL.
   - Recommendation: Test with `dbt compile` to see the generated SQL before running. The compiled SQL should show `rest.bronze.users_raw`.

---

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|------------|-----------|---------|----------|
| Docker | Building/running spark-thrift container | ✓ | Running (confirmed by image pulls) | — |
| apache/spark:3.5.8-java17-python3 | Shared base image | ✓ | 3.5.8 (verified in existing Dockerfile) | — |
| pip (Python 3.10) | Installing dbt inside spark image | ✓ | pip 22.0.2 in image | — |
| dbt-spark[PyHive] 1.10.1 | dbt thrift connection | ✓ | Verified installs cleanly in spark image | — |
| iceberg-spark-runtime 1.10.1 | Iceberg MERGE support | ✓ | Already baked in spark-streaming Dockerfile | — |
| iceberg-rest service | Catalog registration | ✓ | tabulario/iceberg-rest:1.6.0 running | — |
| minio service | S3A data storage | ✓ | Running since Phase 1 | — |
| Bronze tables (populated) | Staging model sources | Depends on Phase 4 | Must be populated before `dbt run` | — |

**Missing dependencies with no fallback:**
- None — all tools available.

**Missing dependencies with fallback:**
- Bronze data: If Bronze tables are empty, dbt models run but produce 0 rows. This is not an error — Silver/Gold tables will be empty. Populate with `make seed` before smoke testing.

---

## Validation Architecture

### Test Framework

| Property | Value |
|----------|-------|
| Framework | dbt test (built-in) |
| Config file | `dbt/dbt_project.yml` + `dbt/models/*/schema.yml` |
| Quick run command | `docker compose exec spark-thrift dbt test --select silver --profiles-dir /opt/dbt --project-dir /opt/dbt` |
| Full suite command | `docker compose exec spark-thrift dbt test --profiles-dir /opt/dbt --project-dir /opt/dbt` |

### Phase Requirements → Test Map

| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| LAKE-03 | Silver dim tables have valid_from, valid_to, is_current | dbt not_null test | `dbt test --select silver.dim_users silver.dim_films silver.dim_subscriptions` | Wave 0 |
| LAKE-03 | Silver fact tables populated | dbt row_count / smoke | `dbt test --select silver.fact_views silver.fact_ratings silver.fact_payments` | Wave 0 |
| LAKE-04 | Gold mart tables populated with data | dbt not_null on key cols | `dbt test --select gold` | Wave 0 |
| DBT-01 | dim surrogate keys are unique and not-null | dbt unique + not_null | `dbt test --select silver.dim_users+` | Wave 0 |
| DBT-01 | fact surrogate FKs reference dim surrogate keys | dbt relationship test | `dbt test --select silver.fact_views` | Wave 0 |
| DBT-01 | Idempotent: 2nd dbt run does not double dim row counts | Smoke script (bash) | `scripts/test-silver.sh` (counts before/after 2nd run) | Wave 0 |
| DBT-02 | Gold mart tables contain rows after full dbt run | dbt not_null on partition_date | `dbt test --select gold.mart_film_metrics` | Wave 0 |

### Sampling Rate

- **Per task commit:** `docker compose exec spark-thrift dbt compile --profiles-dir /opt/dbt --project-dir /opt/dbt` (syntax check only, fast)
- **Per wave merge:** `docker compose exec spark-thrift dbt test --profiles-dir /opt/dbt --project-dir /opt/dbt`
- **Phase gate:** Full dbt test suite green + idempotency smoke test before `/gsd:verify-work`

### Wave 0 Gaps

- [ ] `dbt/models/staging/schema.yml` — source declarations for Bronze tables
- [ ] `dbt/models/silver/schema.yml` — not_null, unique, relationship tests for all 6 Silver models
- [ ] `dbt/models/gold/schema.yml` — not_null tests for Gold mart partition_date column
- [ ] `scripts/test-silver.sh` — idempotency smoke test (run dbt twice, compare row counts)
- [ ] dbt and packages installed in Docker image: `pip install dbt-spark[PyHive]==1.10.1` + `dbt deps`

---

## Sources

### Primary (HIGH confidence)

- PyPI `dbt-spark` package page — version 1.10.1 confirmed 2026-03-24
- PyPI `dbt-core` package page — version 1.11.7 confirmed 2026-03-24
- github.com/dbt-labs/dbt-adapters dbt-spark README — profiles.yml thrift connection format
- github.com/dbt-labs/dbt-spark connections.py — thrift method required/optional params
- Apache Spark docs (spark.apache.org/docs/latest/sql-distributed-sql-engine.html) — start-thriftserver.sh options, HiveServer2 hiveconf
- Apache Iceberg docs — format-version=2 TBLPROPERTIES, MERGE INTO semantics
- `docker run apache/spark:3.5.8-java17-python3` — live verified: Python 3.10, pip 22.0.2, `/opt/spark/sbin/start-thriftserver.sh` exists, `dbt-spark[PyHive]` installs without system sasl libs

### Secondary (MEDIUM confidence)

- github.com/dbt-labs/dbt-spark discussions/847 — tblproperties dict syntax for Iceberg config
- docs.getdbt.com/reference/resource-configs/spark-configs — incremental strategies, Iceberg-only supports append and merge
- deepwiki.com/dbt-labs/dbt-spark/3.2-incremental-strategies — append/merge behavior details
- discourse.getdbt.com/t/set-spark-sql-shuffle-partitions-auto — server_side_parameters approach for session-level Spark config
- startdataengineering.com SCD2 with MERGE INTO Spark+Iceberg — NULL-join-key trick for SCD2 merge pattern

### Tertiary (LOW confidence)

- WebSearch results on dbt snapshot vs incremental for SCD2 — cross-referenced with official dbt docs

---

## Metadata

**Confidence breakdown:**
- Standard stack (dbt-spark, versions): HIGH — verified on PyPI and via live docker run
- Architecture (Thrift Server startup, profiles.yml): HIGH — verified via official Spark docs + live docker inspection
- SCD2 MERGE INTO pattern: MEDIUM — pattern derived from Iceberg + dbt-spark docs + community examples; exact SQL must be tested
- Pitfalls: HIGH — several verified via live docker testing and official issue tracker

**Research date:** 2026-03-24
**Valid until:** 2026-04-24 (stable ecosystem; dbt-spark versions may advance but pattern is stable)
