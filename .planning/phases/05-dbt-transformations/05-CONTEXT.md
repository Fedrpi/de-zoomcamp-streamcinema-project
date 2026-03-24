# Phase 5: dbt Transformations - Context

**Gathered:** 2026-03-24
**Status:** Ready for planning

<domain>
## Phase Boundary

dbt models transform Bronze raw data into Silver dimensional model (SCD Type 2 dimensions + append-only facts) and Gold star schema marts, running via Spark Thrift Server. Includes activating the spark-thrift placeholder service with Iceberg JARs, creating the full dbt project, and adding Makefile convenience targets for manual execution.

Out of scope: Airflow orchestration of dbt runs (Phase 6), Streamlit dashboard queries (Phase 7).

</domain>

<decisions>
## Implementation Decisions

### SCD Type 2 strategy
- **D-01:** Change detection uses CDC `op` field — `c`/`r` = insert new dimension row, `u` = close current row and insert new version, `d` = soft-delete (close current row). Only applies to CDC-sourced dimensions (dim_users, dim_films, dim_subscriptions).
- **D-02:** DELETE handling: soft-delete — set `valid_to = ts_ms`, `is_current = false` on the current dimension row. Row stays in history but is not joinable by facts using `is_current = true`.
- **D-03:** Surrogate keys via `dbt_utils.generate_surrogate_key([natural_key, valid_from])` — deterministic, idempotent on re-runs. Requires dbt-utils package.
- **D-04:** Direct event topics (view_events, rating_events) are always new events — they become append-only facts, never dimensions. No SCD logic applies.
- **D-05:** fact_payments is CDC-aware: filter staging to `op in ('c','r')` only — only actual payment inserts become fact rows. Updates/deletes on payments do not create duplicate facts.

### Staging layer design
- **D-06:** CDC staging models extract `after.*` fields for inserts/updates/snapshots (`op in c,u,r`). For deletes (`op='d'`), extract `before.*` instead. Flattens nested structs into top-level columns.
- **D-07:** Direct event staging (view_events, rating_events): thin views — cast timestamps from epoch ms to TIMESTAMP, rename to snake_case, drop metadata columns. Events are already flat.
- **D-08:** Staging materialized as `view` (no storage cost, recomputed each run) — per DBT-01 spec.
- **D-09:** Metadata columns: keep `_ingested_at` only (useful for incremental logic downstream). Drop `_kafka_offset`, `_kafka_partition`, `_source_topic`.
- **D-10:** CDC staging also passes through `op` and `ts_ms` columns — needed by dimension models for SCD Type 2 logic and soft-delete timestamps.

### Spark Thrift Server setup
- **D-11:** Custom Docker image with Iceberg JARs baked in (like spark-streaming). Faster startup, no Maven resolution at runtime.
- **D-12:** Shared base image with spark-streaming — one Dockerfile with all JARs (Iceberg + Kafka). Both services use it with different entrypoint commands. DRY approach avoids duplicating JAR management.
- **D-13:** Resource allocation: 1g driver, 1g executor — modest for ~1M row dataset. Keeps docker-compose resource-friendly on dev machines.
- **D-14:** Connection: thrift protocol on port 10000 (already exposed in docker-compose). Iceberg REST catalog at `http://iceberg-rest:8181`, S3A to MinIO — same config pattern as spark-streaming.

### dbt project structure
- **D-15:** dbt project at `dbt/` at repo root (alongside `spark-streaming/`, `smt/`). Contains `dbt_project.yml`, `profiles.yml`, `models/`, `tests/`.
- **D-16:** Model directory layout: `models/staging/`, `models/silver/`, `models/gold/` — three top-level directories matching medallion layers. dbt_project.yml configures materialization per directory (staging=view, silver=incremental, gold=table).
- **D-17:** `profiles.yml` inside `dbt/` directory. Connection type: `thrift`, host: `spark-thrift`, port: 10000. Schema per layer (bronze/silver/gold as Iceberg namespaces).
- **D-18:** Makefile targets: `make dbt-run` (executes `dbt run` via docker exec on spark-thrift) and `make dbt-test` (executes `dbt test`). Enables manual testing before Phase 6 Airflow automation.
- **D-19:** dbt project bind-mounted into spark-thrift container at `/opt/dbt` — same path will be reused for Airflow bind-mount in Phase 6.

### Claude's Discretion
- Exact Iceberg Spark runtime JAR version (verify against Spark 3.5 at plan time)
- dbt-spark adapter version and compatibility with Spark Thrift 3.5
- Exact `dbt_project.yml` config (project name, version, vars)
- Whether to add schema.yml files per model directory or a single one
- Gold mart SQL aggregation details (GROUP BY clauses, window functions)
- dbt test specifics beyond not-null and unique (relationship tests, custom tests)

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### dbt transformation requirements
- `.planning/REQUIREMENTS.md` §DBT-01 — Bronze->Silver staging + dimensional model spec: staging views, SCD Type 2 columns, merge strategy, surrogate keys, fact append strategy
- `.planning/REQUIREMENTS.md` §DBT-02 — Silver->Gold star schema marts: enriched facts, aggregate marts, materialization, shuffle partitions
- `.planning/REQUIREMENTS.md` §LAKE-03 — Silver layer table names, dimension/fact split, SCD Type 2 columns, transformation requirements
- `.planning/REQUIREMENTS.md` §LAKE-04 — Gold layer table names, mart definitions, aggregation specs

### Bronze schema (staging model inputs)
- `.planning/phases/04-bronze-ingestion/04-CONTEXT.md` §D-01/D-02 — CDC envelope structure (nested before/after) vs flat direct events
- `.planning/phases/04-bronze-ingestion/04-CONTEXT.md` §D-04 — Bronze metadata columns (_kafka_offset, _kafka_partition, _ingested_at, _source_topic)
- `.planning/phases/04-bronze-ingestion/04-CONTEXT.md` §D-16 — DELETE event storage in Bronze (op='d', after=null, before={...})

### CDC message contract
- `.planning/REQUIREMENTS.md` §CDC-04 — Unified message format: op/ts_ms/source/before/after field semantics, per-op nullability

### Source schemas (for column definitions)
- `.planning/REQUIREMENTS.md` §DATA-01 — Postgres table fields: users, subscriptions, payments
- `.planning/REQUIREMENTS.md` §DATA-02 — MongoDB films document fields
- `.planning/REQUIREMENTS.md` §DATA-03 — Kafka direct topic fields: view_events, rating_events

### Infrastructure context
- `docker-compose.yml` §spark-thrift — Current placeholder service (port 10000, depends_on iceberg-rest)
- `spark-streaming/Dockerfile` — Existing custom Spark image pattern with baked JARs (reuse for shared image)
- `spark-streaming/ingest.py` — S3A + Iceberg REST catalog config pattern (env vars, endpoint, credentials)

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `spark-streaming/Dockerfile`: custom Spark image with Iceberg JARs — D-12 says share this image for spark-thrift, adding Thrift Server entrypoint
- `spark-thrift` service in `docker-compose.yml`: already has correct `depends_on` (iceberg-rest), port 10000 exposed, network configured — only `image:`, `command:`, and env vars need updating
- S3A + Iceberg REST catalog config in `spark-streaming/ingest.py`: MinIO endpoint, credentials, catalog URI — same config needed for Thrift Server spark-defaults.conf

### Established Patterns
- Custom Docker images: `spark-streaming/Dockerfile` and `smt/Dockerfile` both use `FROM` base + build artifacts — follow same pattern for shared Spark image
- Init containers use `restart: on-failure`; long-running services use `restart: unless-stopped` (spark-streaming already follows this)
- Makefile targets follow `make <verb>` convention: `make connectors`, `make seed`, `make build-streaming` — new targets: `make dbt-run`, `make dbt-test`

### Integration Points
- Spark Thrift Server reads/writes Iceberg tables via REST catalog at `http://iceberg-rest:8181`
- dbt-spark connects to Thrift Server at `spark-thrift:10000` (internal Docker network)
- Bronze tables already registered in `bronze` namespace — staging views SELECT from `bronze.*`
- Silver/Gold tables will be registered in `silver`/`gold` namespaces in the same Iceberg catalog
- dbt project at `/opt/dbt` will be bind-mounted into both spark-thrift (Phase 5) and airflow (Phase 6)

</code_context>

<specifics>
## Specific Ideas

- User will install dbt-related skills (MCP tools / context7 docs) before execution — use those tools when writing dbt model SQL during implementation
- Shared Spark Docker image between spark-streaming and spark-thrift avoids JAR duplication
- dbt project at `dbt/` repo root keeps it discoverable alongside other top-level service directories

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope.

</deferred>

---

*Phase: 05-dbt-transformations*
*Context gathered: 2026-03-24*
