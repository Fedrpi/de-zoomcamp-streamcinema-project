---
phase: 6
slug: airflow-orchestration
status: draft
nyquist_compliant: false
wave_0_complete: false
created: 2026-03-25
---

# Phase 6 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | Airflow CLI (`airflow dags list`) + bash smoke tests |
| **Config file** | none — DAG syntax validated via `docker exec airflow-web airflow dags list` |
| **Quick run command** | `docker exec airflow-web airflow dags list --output table 2>&1 | grep -E "dbt_batch_run|pipeline_health|iceberg_maintenance"` |
| **Full suite command** | `docker exec airflow-web airflow dags test dbt_batch_run 2026-01-01 && docker exec airflow-web airflow dags test pipeline_health 2026-01-01 && docker exec airflow-web airflow dags test iceberg_maintenance 2026-01-01` |
| **Estimated runtime** | ~30 seconds (syntax check), ~120 seconds (full test) |

---

## Sampling Rate

- **After every task commit:** Run quick run command (DAG syntax validation)
- **After every plan wave:** Run full suite command (DAG test runs)
- **Before `/gsd:verify-work`:** Full suite must be green
- **Max feedback latency:** 30 seconds

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|-----------|-------------------|-------------|--------|
| 06-01-01 | 01 | 1 | ORCH-01/02/03 | integration | `docker exec airflow-web airflow dags list` | ❌ W0 | ⬜ pending |
| 06-01-02 | 01 | 1 | ORCH-01 | integration | `docker exec airflow-web airflow dags test dbt_batch_run 2026-01-01` | ❌ W0 | ⬜ pending |
| 06-02-01 | 02 | 2 | ORCH-01 | smoke | `docker exec airflow-web airflow dags trigger dbt_batch_run` | ❌ W0 | ⬜ pending |
| 06-02-02 | 02 | 2 | ORCH-02 | smoke | `docker exec airflow-web airflow dags trigger pipeline_health` | ❌ W0 | ⬜ pending |
| 06-02-03 | 02 | 2 | ORCH-03 | smoke | `docker exec airflow-web airflow dags trigger iceberg_maintenance` | ❌ W0 | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [ ] `dags/` directory — created at repo root for DAG files
- [ ] docker-compose.yml volume mounts — DAGs dir + Docker socket into Airflow containers

*Existing Airflow infrastructure (Phase 1) covers base services.*

---

## Manual-Only Verifications

| Behavior | Requirement | Why Manual | Test Instructions |
|----------|-------------|------------|-------------------|
| DAGs visible and unpaused in Airflow UI | ORCH-01 | Requires browser check | Navigate to localhost:8080, verify 3 DAGs listed, none paused |
| Bronze freshness failure state | ORCH-02 | Requires stale data scenario | Stop spark-streaming, wait >1hr, trigger pipeline_health, verify task failure |
| File count decrease after compaction | ORCH-03 | Requires pre/post file count | Count Bronze files, trigger iceberg_maintenance, verify count decreased |

---

## Validation Sign-Off

- [ ] All tasks have `<automated>` verify or Wave 0 dependencies
- [ ] Sampling continuity: no 3 consecutive tasks without automated verify
- [ ] Wave 0 covers all MISSING references
- [ ] No watch-mode flags
- [ ] Feedback latency < 30s
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
