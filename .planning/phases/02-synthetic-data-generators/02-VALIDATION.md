---
phase: 02
slug: synthetic-data-generators
status: draft
nyquist_compliant: false
wave_0_complete: false
created: 2026-03-22
---

# Phase 02 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | None — no test framework in repo; validation is manual SQL/Kafka smoke queries |
| **Config file** | none |
| **Quick run command** | `docker exec -i $(docker compose ps -q postgres) psql -U postgres -d streamcinema -c "SELECT COUNT(*) FROM users"` |
| **Full suite command** | `make seed` followed by all three smoke queries below |
| **Estimated runtime** | ~5-10 minutes (seed) + ~30 seconds (queries) |

---

## Sampling Rate

- **After every task commit:** Run the smoke query for that task's stage (e.g., after Postgres generator: `SELECT COUNT(*) FROM users`)
- **After every plan wave:** Run `make seed` + all three smoke queries
- **Before `/gsd:verify-work`:** All three success criteria verified manually
- **Max feedback latency:** ~30 seconds per query

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|-----------|-------------------|-------------|--------|
| 02-xx-01 | TBD | 1 | DATA-01 | smoke | `docker exec -i $(docker compose ps -q postgres) psql -U postgres -d streamcinema -c "SELECT COUNT(*) FROM users"` | ❌ W0 | ⬜ pending |
| 02-xx-02 | TBD | 1 | DATA-01 | smoke | `docker exec -i $(docker compose ps -q postgres) psql -U postgres -d streamcinema -c "SELECT COUNT(*) FROM subscriptions; SELECT COUNT(*) FROM payments"` | ❌ W0 | ⬜ pending |
| 02-xx-03 | TBD | 2 | DATA-02 | smoke | `docker exec -i $(docker compose ps -q mongodb) mongosh streamcinema --eval "db.films.countDocuments()"` | ❌ W0 | ⬜ pending |
| 02-xx-04 | TBD | 3 | DATA-03 | smoke | `docker exec -i $(docker compose ps -q kafka) kafka-console-consumer --topic view_events --bootstrap-server localhost:9092 --max-messages 5 --timeout-ms 10000` | ❌ W0 | ⬜ pending |
| 02-xx-05 | TBD | 3 | DATA-03 | idempotency | Run `make seed` twice; row counts must match expected (not doubled) | ❌ W0 | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- No pytest/test framework needed — Phase 2 verification is SQL/Kafka integration queries only
- Verify `make seed` target exists in Makefile before execution

*Existing infrastructure: None — verification via manual commands only. No unit test stubs needed for a seed script.*

---

## Manual-Only Verifications

| Behavior | Requirement | Why Manual | Test Instructions |
|----------|-------------|------------|-------------------|
| Postgres row counts correct | DATA-01 | No test framework; seed is integration-only | `docker exec ... psql -c "SELECT COUNT(*) FROM users"` — expect ~100,000 |
| MongoDB films count | DATA-02 | No test framework | `mongosh streamcinema --eval "db.films.countDocuments()"` — expect ~10,000 |
| Kafka topics contain messages | DATA-03 | Requires running Kafka broker | `kafka-console-consumer --topic view_events --max-messages 5 --timeout-ms 10000` |
| Referential consistency | DATA-03 | Queryable only after Phase 4 (Iceberg) | Post-Phase 4: SQL join between Iceberg events and Postgres users/MongoDB films |
| Idempotency (`make seed` twice) | DATA-01 | Sequence-based; run twice manually | Row counts must match expected, not doubled |

---

## Validation Sign-Off

- [ ] All tasks have smoke query documented in acceptance_criteria
- [ ] Sampling continuity: each generator task has at minimum a row-count check
- [ ] Wave 0 covers: Makefile `seed` target verified to exist
- [ ] No watch-mode flags
- [ ] Feedback latency < 30s per query
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
