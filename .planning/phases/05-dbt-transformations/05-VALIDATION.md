---
phase: 5
slug: dbt-transformations
status: draft
nyquist_compliant: false
wave_0_complete: false
created: 2026-03-24
---

# Phase 5 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | dbt test (built-in) + dbt run verification |
| **Config file** | `dbt/dbt_project.yml` (Wave 0 creates) |
| **Quick run command** | `docker compose exec dbt dbt test --select staging.*` |
| **Full suite command** | `docker compose exec dbt dbt test` |
| **Estimated runtime** | ~30 seconds |

---

## Sampling Rate

- **After every task commit:** Run `docker compose exec dbt dbt test --select staging.*`
- **After every plan wave:** Run `docker compose exec dbt dbt test`
- **Before `/gsd:verify-work`:** Full suite must be green
- **Max feedback latency:** 30 seconds

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|-----------|-------------------|-------------|--------|
| 05-01-01 | 01 | 1 | DBT-01 | infra | `docker compose exec dbt dbt debug` | ❌ W0 | ⬜ pending |
| 05-02-01 | 02 | 1 | LAKE-03 | dbt test | `docker compose exec dbt dbt test --select staging.*` | ❌ W0 | ⬜ pending |
| 05-03-01 | 03 | 2 | LAKE-04 | dbt test | `docker compose exec dbt dbt test --select silver.*` | ❌ W0 | ⬜ pending |
| 05-04-01 | 04 | 3 | LAKE-04 | dbt test | `docker compose exec dbt dbt test --select gold.*` | ❌ W0 | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [ ] `dbt/dbt_project.yml` — dbt project configuration
- [ ] `dbt/profiles.yml` — connection to Spark Thrift Server
- [ ] `dbt/models/staging/schema.yml` — staging model tests
- [ ] `dbt/models/silver/schema.yml` — silver model tests
- [ ] `dbt/models/gold/schema.yml` — gold model tests

---

## Manual-Only Verifications

| Behavior | Requirement | Why Manual | Test Instructions |
|----------|-------------|------------|-------------------|
| SCD2 idempotency | DBT-02 | Requires running dbt twice and comparing row counts | Run `dbt run` twice, compare dim table counts |
| Surrogate FK integrity | LAKE-04 | Requires cross-table query verification | Run relationship tests via `dbt test` |

---

## Validation Sign-Off

- [ ] All tasks have `<automated>` verify or Wave 0 dependencies
- [ ] Sampling continuity: no 3 consecutive tasks without automated verify
- [ ] Wave 0 covers all MISSING references
- [ ] No watch-mode flags
- [ ] Feedback latency < 30s
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
