---
phase: 3
slug: cdc-pipeline
status: draft
nyquist_compliant: false
wave_0_complete: false
created: 2026-03-22
---

# Phase 3 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | shell / docker exec (no automated test framework — infrastructure phase) |
| **Config file** | none — Wave 0 installs |
| **Quick run command** | `make connectors` |
| **Full suite command** | `make test-connectors` |
| **Estimated runtime** | ~30 seconds |

---

## Sampling Rate

- **After every task commit:** Run `docker compose ps debezium` to verify service health
- **After every plan wave:** Run `make connectors` (Wave 1), `make test-connectors` (Wave 2+)
- **Before `/gsd:verify-work`:** Full suite must be green
- **Max feedback latency:** 30 seconds

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|-----------|-------------------|-------------|--------|
| 3-01-01 | 01 | 1 | CDC-03 | manual | `docker compose run --rm kafka-init` | ❌ W0 | ⬜ pending |
| 3-01-02 | 01 | 1 | CDC-01 | manual | `curl -s localhost:8083/connectors` | ✅ | ⬜ pending |
| 3-01-03 | 01 | 1 | CDC-02 | manual | `curl -s localhost:8083/connectors` | ✅ | ⬜ pending |
| 3-02-01 | 02 | 2 | CDC-01 | manual | `make connectors` | ✅ | ⬜ pending |
| 3-02-02 | 02 | 2 | CDC-01,CDC-02 | manual | `make test-connectors` | ❌ W0 | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [ ] `kafka-init` service added to `docker-compose.yml` before any connector registration
- [ ] `connectors/` directory with Postgres and MongoDB connector JSON files
- [ ] `scripts/register-connectors.sh` script
- [ ] `postgres/init/03-debezium-publication.sql` for pre-creating WAL publication

*If none: "Existing infrastructure covers all phase requirements."*

---

## Manual-Only Verifications

| Behavior | Requirement | Why Manual | Test Instructions |
|----------|-------------|------------|-------------------|
| Debezium connector RUNNING status | CDC-01 | Requires live docker stack | `curl -s localhost:8083/connectors/postgres-connector/status \| python3 -c "import sys,json; s=json.load(sys.stdin); print(s['connector']['state'])"` |
| Postgres WAL events flow to Kafka | CDC-01 | Requires live docker stack + seed data | `make test-connectors` — inserts row, checks topic |
| MongoDB change stream events flow | CDC-02 | Requires live docker stack | `make test-connectors` — inserts document, checks topic |
| DELETE events have `__deleted=true` | CDC-01 | Requires live docker stack + delete operation | Manual: `docker exec postgres psql -U postgres -c "DELETE FROM users WHERE email='cdc-smoke-test@test.local'"`, then consume topic |
| All 6 topics exist with correct partitions | CDC-03 | Requires live Kafka | `docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092` |

---

## Validation Sign-Off

- [ ] All tasks have `<automated>` verify or Wave 0 dependencies
- [ ] Sampling continuity: no 3 consecutive tasks without automated verify
- [ ] Wave 0 covers all MISSING references
- [ ] No watch-mode flags
- [ ] Feedback latency < 30s
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
