---
phase: 7
slug: streamlit-dashboard
status: draft
nyquist_compliant: false
wave_0_complete: false
created: 2026-03-27
---

# Phase 7 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | pytest (installed in dashboard Dockerfile) |
| **Config file** | none — Wave 0 installs tests/ directory |
| **Quick run command** | `docker compose exec streamlit python3 -c "import streamlit, duckdb, plotly; print('OK')"` |
| **Full suite command** | `docker compose exec streamlit python3 -m pytest /app/tests/ -x` |
| **Estimated runtime** | ~10 seconds |

---

## Sampling Rate

- **After every task commit:** Run quick import check
- **After every plan wave:** Run full suite (`python3 -m pytest /app/tests/ -x`)
- **Before `/gsd:verify-work`:** Full suite must be green + manual browser check of all 3 pages
- **Max feedback latency:** 30 seconds

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|-----------|-------------------|-------------|--------|
| 07-01-01 | 01 | 0 | DASH-01/02/03 | smoke | `docker compose exec streamlit python3 /app/tests/test_connectivity.py` | ❌ W0 | ⬜ pending |
| 07-01-02 | 01 | 1 | DASH-01/02/03 | integration | `curl -f http://localhost:8501/_stcore/health` | ❌ W0 | ⬜ pending |
| 07-01-03 | 01 | 1 | DASH-01 | smoke | `docker compose exec streamlit python3 -m pytest /app/tests/test_connectivity.py::test_film_metrics -x` | ❌ W0 | ⬜ pending |
| 07-01-04 | 01 | 1 | DASH-02 | smoke | `docker compose exec streamlit python3 -m pytest /app/tests/test_connectivity.py::test_viewing_trends -x` | ❌ W0 | ⬜ pending |
| 07-01-05 | 01 | 1 | DASH-03 | smoke | `docker compose exec streamlit python3 -m pytest /app/tests/test_connectivity.py::test_regional_popularity -x` | ❌ W0 | ⬜ pending |
| 07-02-xx | 02 | 2 | DASH-01/02/03 | manual | Browser visit all 3 pages — no Python exceptions, charts populated | manual | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [ ] `dashboard/tests/test_connectivity.py` — DuckDB iceberg_scan smoke tests for all 3 marts
- [ ] `dashboard/tests/__init__.py` — empty init
- [ ] `dashboard/requirements.txt` — includes pytest

---

## Notes

- `mart_film_metrics` has `snapshot_date` partition — queries must filter to `MAX(snapshot_date)` to avoid duplicate aggregation
- `iceberg_scan()` must include `allow_moved_paths=true` parameter to handle path resolution
- `s3_endpoint` must be `'minio:9000'` (no `http://` prefix) — MinIO-specific requirement
- Both `httpfs` and `iceberg` extensions must be explicitly installed/loaded
