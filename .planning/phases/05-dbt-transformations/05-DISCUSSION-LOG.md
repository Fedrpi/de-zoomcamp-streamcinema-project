# Phase 5: dbt Transformations - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-03-24
**Phase:** 05-dbt-transformations
**Areas discussed:** SCD Type 2 strategy, Staging layer design, Spark Thrift Server setup, dbt project structure

---

## SCD Type 2 Strategy

### Change detection method

| Option | Description | Selected |
|--------|-------------|----------|
| CDC op-based | Use CDC `op` field: c/r = new, u = changed, d = close. Leverages CDC envelope. | ~ |
| Hash-based comparison | Hash tracked columns and compare. Redundant with CDC. | |
| You decide | Claude picks best approach. | |

**User's choice:** CDC op-based, with clarification that this only applies to CDC topics (users, subscriptions, films). Direct event topics (view_events, rating_events) have no `op` — they're always new events and become append-only facts.

### DELETE handling

| Option | Description | Selected |
|--------|-------------|----------|
| Soft-delete: close row | Set valid_to, is_current=false. Row stays in history. | ✓ |
| Ignore deletes | Skip DELETE rows. Deleted entities still appear current. | |
| Hard-delete: remove row | Delete dimension row. Loses history. | |

**User's choice:** Soft-delete: close row

### Surrogate key generation

| Option | Description | Selected |
|--------|-------------|----------|
| dbt_utils.generate_surrogate_key | Hash-based from [natural_key, valid_from]. Deterministic. | ✓ |
| Monotonic ID via row_number | Auto-incrementing. Not idempotent. | |
| You decide | Claude picks. | |

**User's choice:** dbt_utils.generate_surrogate_key

### fact_payments CDC handling

| Option | Description | Selected |
|--------|-------------|----------|
| CDC-aware: inserts only | Filter to op in (c,r). Only inserts become fact rows. | ✓ |
| Append all CDC rows | Append every CDC event as fact. Creates audit trail. | |
| You decide | Claude picks. | |

**User's choice:** CDC-aware: inserts only

---

## Staging Layer Design

### CDC envelope unpacking

| Option | Description | Selected |
|--------|-------------|----------|
| Extract `after` fields | after.* for c/u/r, before.* for d. Flatten to top-level. | ✓ |
| Keep both before+after | Pass through both structs. More flexible but pushes complexity. | |
| You decide | Claude picks. | |

**User's choice:** Extract `after` fields

### Direct event staging

| Option | Description | Selected |
|--------|-------------|----------|
| Cast + rename only | Thin views: cast timestamps, rename snake_case, drop metadata. | ✓ |
| Add deduplication | Deduplicate in staging using _kafka_offset or composite key. | |
| You decide | Claude picks. | |

**User's choice:** Cast + rename only

### Materialization

| Option | Description | Selected |
|--------|-------------|----------|
| Views | No storage cost, recomputed each run. Standard dbt convention. | ✓ |
| Ephemeral | Compiled as CTEs. No catalog entry. | |
| You decide | Claude picks. | |

**User's choice:** Views

### Metadata columns

| Option | Description | Selected |
|--------|-------------|----------|
| Keep _ingested_at only | Drop offset/partition/topic. Keep _ingested_at for incremental. | ✓ |
| Drop all metadata | Clean break: only business columns + CDC op/ts_ms. | |
| You decide | Claude decides. | |

**User's choice:** Keep _ingested_at only

---

## Spark Thrift Server Setup

### JAR management

| Option | Description | Selected |
|--------|-------------|----------|
| Custom image with baked JARs | Dockerfile with pre-downloaded JARs. Consistent with spark-streaming. | ✓ |
| Runtime --packages | Pass --packages at start. Downloads on every restart. | |
| You decide | Claude picks. | |

**User's choice:** Custom image with baked JARs

### Image sharing

| Option | Description | Selected |
|--------|-------------|----------|
| Shared base image | One Dockerfile for both spark-streaming and spark-thrift. | ✓ |
| Separate Dockerfiles | Independent images. Cleaner separation. | |
| You decide | Claude picks. | |

**User's choice:** Shared base image

### Resource allocation

| Option | Description | Selected |
|--------|-------------|----------|
| 1g driver, 1g executor | Modest for ~1M rows. Resource-friendly. | ✓ |
| 2g driver, 2g executor | More headroom. Uses more host memory. | |
| You decide | Claude picks. | |

**User's choice:** 1g driver, 1g executor

---

## dbt Project Structure

### Project location

| Option | Description | Selected |
|--------|-------------|----------|
| dbt/ at repo root | Top-level alongside spark-streaming/, smt/. | ✓ |
| transform/dbt/ | Nested under transform/. | |
| You decide | Claude picks. | |

**User's choice:** dbt/ at repo root

### Model layout

| Option | Description | Selected |
|--------|-------------|----------|
| models/staging/, models/silver/, models/gold/ | Three dirs matching medallion layers. | ✓ |
| models/staging/, models/marts/ | Classic dbt convention with nested marts. | |
| You decide | Claude picks. | |

**User's choice:** models/staging/, models/silver/, models/gold/

### profiles.yml location

| Option | Description | Selected |
|--------|-------------|----------|
| profiles.yml in dbt/ + thrift | In dbt/ dir. thrift connection to spark-thrift:10000. | ✓ |
| profiles.yml in ~/.dbt/ | Standard dbt location. Copy into container at build. | |
| You decide | Claude picks. | |

**User's choice:** profiles.yml in dbt/ + thrift

### Makefile targets

| Option | Description | Selected |
|--------|-------------|----------|
| Yes, add make dbt-run | Convenience targets for manual testing before Airflow. | ✓ |
| No, run dbt manually | Document command in README only. | |
| You decide | Claude decides. | |

**User's choice:** Yes, add make dbt-run

---

## Additional Notes

- User will install dbt-related skills/tools before Phase 5 execution — implementation should leverage those when writing model SQL.

## Claude's Discretion

- Exact Iceberg Spark runtime JAR version
- dbt-spark adapter version
- dbt_project.yml config details
- Schema.yml organization
- Gold mart SQL details
- dbt test specifics beyond not-null/unique

## Deferred Ideas

None — discussion stayed within phase scope.
