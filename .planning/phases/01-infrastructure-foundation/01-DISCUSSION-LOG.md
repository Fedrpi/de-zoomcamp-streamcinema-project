# Phase 1: Infrastructure Foundation - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-03-21
**Phase:** 01-infrastructure-foundation
**Areas discussed:** Image version confidence

---

## Image Version Confidence

| Option | Description | Selected |
|--------|-------------|----------|
| Pin to major.minor, fix failures during Phase 1 work | e.g., bitnami/kafka:3.7. If a pull fails, update the tag during execution. | |
| Verify tags before writing compose, note substitutes in comments | Run `docker pull` on each image before writing docker-compose.yml. Document verified tags in comments. | ✓ |
| Claude decides — use whatever tags work | Researcher verifies working tags; planner writes compose with those. | |

**User's choice:** Verify tags before writing compose, note substitutes in comments

---

## Image Version Fallback Priority

| Option | Description | Selected |
|--------|-------------|----------|
| Nearest patch version (e.g., 3.7.1 if 3.7 doesn't exist) | Stays within same minor version — minimal compatibility risk. | ✓ |
| Latest stable tag for that major version | e.g., most recent 3.x published tag. | |
| Whatever the researcher finds working — no fixed rule | Researcher has full discretion per image. | |

**User's choice:** Nearest patch version

---

## Init Container Image Strategy

| Option | Description | Selected |
|--------|-------------|----------|
| Same pinned tag as parent service | minio-init uses same minio/mc version as minio. Consistent. | ✓ |
| latest is fine for init containers | Init containers run once and exit; exact version matters less. | |

**User's choice:** Same pinned tag as parent service

---

## Claude's Discretion

Areas not discussed — Claude has full discretion during planning/implementation:
- Secrets and credential management (.env file vs inline)
- Postgres multi-role initialization (databases/users for 3 roles)
- `make setup` wait/completion strategy
- Docker network topology
- Health check intervals/timeouts for unspecified services

## Deferred Ideas

None.
