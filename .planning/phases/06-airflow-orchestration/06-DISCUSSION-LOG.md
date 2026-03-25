# Phase 6: Airflow Orchestration - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-03-25
**Phase:** 06-airflow-orchestration
**Areas discussed:** DAG execution strategy, Iceberg maintenance approach

---

## DAG Execution Strategy

### How should Airflow DAGs trigger dbt runs?

| Option | Description | Selected |
|--------|-------------|----------|
| BashOperator + docker exec | Shell into spark-thrift to run dbt. Reuses make dbt-run pattern. Requires docker socket mount. | ✓ |
| Mount dbt + dbt-spark inside Airflow | Custom Airflow image with dbt-spark. Airflow connects to spark-thrift via Thrift directly. | |
| DockerOperator | Spawn ephemeral dbt containers per task. Clean isolation but complex. | |

**User's choice:** BashOperator + docker exec (Recommended)
**Notes:** Reuses exact Phase 5 pattern, no new dependencies.

### Task granularity for dbt DAG?

| Option | Description | Selected |
|--------|-------------|----------|
| Separate tasks per layer | silver_run → gold_run → dbt_test. Per-layer visibility and retry. | ✓ |
| Single dbt run | One task for all models. Simpler but no per-layer visibility. | |
| Per-model tasks | One task per dbt model (~16 tasks). Over-engineered for this scale. | |

**User's choice:** Separate tasks (Recommended)
**Notes:** Each layer retries independently. Silver failure skips Gold.

### Health monitoring approach?

**User's choice:** "You decide" — Claude picks simplest approach with stock Airflow image + docker socket.

---

## Iceberg Maintenance Approach

### How should maintenance operations run?

| Option | Description | Selected |
|--------|-------------|----------|
| Spark SQL CALL via docker exec | Shell into spark-thrift, run CALL procedures. Reuses existing infra. | ✓ |
| PyIceberg from Airflow | Custom Airflow image with PyIceberg + S3 deps. More Pythonic. | |
| Standalone PySpark script | Dedicated maintenance script via spark-submit. Full control. | |

**User's choice:** Spark SQL CALL via docker exec (Recommended)
**Notes:** Same docker exec pattern as dbt DAG. No new dependencies.

### Table scope per task?

| Option | Description | Selected |
|--------|-------------|----------|
| Single task per operation | One task loops all relevant tables. Simple 3-task DAG. | ✓ |
| Per-table tasks | Individual task per table per operation. 30+ tasks, over-engineered. | |

**User's choice:** Single task per operation (Recommended)
**Notes:** expire loops all tables, rewrite targets Bronze only, orphan runs weekly.

---

## Claude's Discretion

- Health check implementation details (thresholds, endpoints, query patterns)
- DAG default_args configuration
- Bash script structure (inline vs external)
- Weekly gate for remove_orphan_files

## Deferred Ideas

None.
