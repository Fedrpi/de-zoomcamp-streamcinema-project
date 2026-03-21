---
phase: 1
slug: infrastructure-foundation
status: draft
nyquist_compliant: false
wave_0_complete: false
created: 2026-03-21
---

# Phase 1 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | None — shell-based smoke checks (greenfield infra phase) |
| **Config file** | none — Wave 0 creates `scripts/check-health.sh` |
| **Quick run command** | `docker compose ps` |
| **Full suite command** | `bash scripts/check-health.sh` |
| **Estimated runtime** | ~30 seconds |

---

## Sampling Rate

- **After every task commit:** Run `docker compose ps` (visual check)
- **After every plan wave:** Run `bash scripts/check-health.sh`
- **Before `/gsd:verify-work`:** Full suite must be green (all 14 services `healthy`)
- **Max feedback latency:** ~30 seconds

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|-----------|-------------------|-------------|--------|
| 1-01-01 | 01 | 0 | INFRA-01 | smoke | `bash scripts/check-health.sh` | ❌ W0 | ⬜ pending |
| 1-01-02 | 01 | 1 | INFRA-01 | smoke | `docker compose ps --format json \| python3 -c "import sys,json; s=[json.loads(l) for l in sys.stdin if l.strip()]; bad=[x['Name'] for x in s if x.get('Health') not in ('healthy','')]; print('FAIL:',bad) if bad else print('PASS')"` | ❌ W0 | ⬜ pending |
| 1-01-03 | 01 | 1 | INFRA-01 | smoke | `curl -sf http://localhost:9001/minio/login` | ❌ W0 | ⬜ pending |
| 1-01-04 | 01 | 1 | INFRA-01 | smoke | `curl -sf http://localhost:8181/v1/config` | ❌ W0 | ⬜ pending |
| 1-01-05 | 01 | 1 | INFRA-01 | smoke | `curl -sf http://localhost:8080/health` | ❌ W0 | ⬜ pending |
| 1-01-06 | 01 | 1 | INFRA-01 | smoke | `docker compose restart iceberg-rest && sleep 15 && curl -sf http://localhost:8181/v1/namespaces` | ❌ W0 | ⬜ pending |
| 1-02-01 | 02 | 1 | INFRA-02 | smoke | `make help \| grep -c '##'` (expect ≥9) | ❌ W0 | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [ ] `scripts/check-health.sh` — runs all 6 smoke checks; exits 0 if all pass

*No formal test framework needed — infrastructure verification is shell-based.*

---

## Manual-Only Verifications

| Behavior | Requirement | Why Manual | Test Instructions |
|----------|-------------|------------|-------------------|
| Iceberg state survives restart | INFRA-01 | Requires restart + wait + re-query | `docker compose restart iceberg-rest && sleep 15 && curl -sf http://localhost:8181/v1/namespaces` |
| `make status` shows all services healthy | INFRA-01 | Visual output verification | Run `make status` and confirm all 14 rows show `healthy` |

---

## Validation Sign-Off

- [ ] All tasks have `<automated>` verify or Wave 0 dependencies
- [ ] Sampling continuity: no 3 consecutive tasks without automated verify
- [ ] Wave 0 covers all MISSING references (`scripts/check-health.sh`)
- [ ] No watch-mode flags
- [ ] Feedback latency < 30s
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
