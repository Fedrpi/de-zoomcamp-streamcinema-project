# Phase 1: Infrastructure Foundation - Context

**Gathered:** 2026-03-21
**Status:** Ready for planning

<domain>
## Phase Boundary

Stand up all 14 docker-compose services so they start, pass health checks, and reach healthy state with a single `make setup` command. This phase produces the foundational infrastructure stack — no data ingestion, no CDC, no transformations. Success is measured by `make status` showing all services healthy after `make setup`.

</domain>

<decisions>
## Implementation Decisions

### Image Version Strategy
- **D-01:** Verify all image tags against Docker Hub before writing `docker-compose.yml`. Do not write unverified tags.
- **D-02:** If an exact tag is unavailable, fall back to the nearest patch version (e.g., `bitnami/kafka:3.7.1` if `bitnami/kafka:3.7` doesn't resolve). Stay within the same minor version to minimize compatibility risk.
- **D-03:** Init containers (`minio-init`, `mongo-init`, `airflow-init`) use the same pinned tag as their parent service — not `latest`.
- **D-04:** Verified working tags are documented with inline comments in `docker-compose.yml` so future readers can see what was tested.

### Claude's Discretion
- Secrets and credential management approach (`.env` file vs inline in compose vs environment block)
- Postgres initialization structure: how to create multiple databases/users for the three roles (OLTP source, Airflow metadata, Iceberg JDBC catalog)
- `make setup` wait/completion strategy (how to detect all services are healthy before proceeding to seed/connectors)
- Docker network topology (default bridge vs named network)
- Health check command details, intervals, retries, and timeouts for services not explicitly specified in REQUIREMENTS.md

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Requirements
- `.planning/REQUIREMENTS.md` §INFRA-01 — Full service list (14 services), exact image names, startup ordering, health check notes, acceptance criteria
- `.planning/REQUIREMENTS.md` §INFRA-02 — Exact Makefile targets and their descriptions

### Project context
- `.planning/PROJECT.md` — Tech stack constraints (fixed), reproducibility requirement, course context

No external ADRs or design docs for this phase — all requirements are captured in REQUIREMENTS.md.

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- None — repo is fully greenfield. No existing Dockerfiles, compose files, or scripts.

### Established Patterns
- None established yet — this is Phase 1.

### Integration Points
- `docker-compose.yml` is the foundation that all subsequent phases depend on. Service names chosen here become the hostnames used in Phase 2 (data generators connecting to Postgres/Mongo/Kafka) and Phase 3 (Debezium connector config).
- `Makefile` targets established here (`make seed`, `make connectors`) are invoked by downstream `make setup` — the interface is fixed by REQUIREMENTS.md.

</code_context>

<specifics>
## Specific Ideas

- STATE.md notes: "tabulario/iceberg-rest JDBC env var exact names may differ — test against pinned tag at Phase 1" → researcher should verify exact env var names for JDBC catalog configuration against the actual image documentation.
- STATE.md notes: "Image versions LOW confidence — verify bitnami/kafka, debezium/connect, apache/spark, apache/airflow tags before first `docker-compose pull`" → researcher must check all tags before planner writes compose.

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope.

</deferred>

---

*Phase: 01-infrastructure-foundation*
*Context gathered: 2026-03-21*
