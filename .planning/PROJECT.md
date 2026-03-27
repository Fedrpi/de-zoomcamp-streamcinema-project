# StreamCinema DE Platform

## What This Is

End-to-end data engineering platform for a synthetic streaming cinema service, built as a final project for the DataTalks.Club DE Zoomcamp course. The platform ingests data from multiple sources (PostgreSQL, MongoDB, real-time Kafka events), processes it through a medallion datalakehouse architecture on S3/Iceberg, and exposes content analytics dashboards via Streamlit showing film ratings, viewing trends, and regional popularity.

## Core Value

A fully reproducible, end-to-end data pipeline demonstrating the complete modern data engineering stack — from CDC ingestion through Kafka to dbt transformations on Iceberg, with visible business insights in Streamlit.

## Requirements

### Validated

- [x] Synthetic data generators: PostgreSQL generators write directly to DB (CDC captures via WAL); MongoDB generator writes directly to collection (CDC captures via change streams); Kafka event generator reads IDs from Postgres + MongoDB for consistency — *Validated in Phase 02: synthetic-data-generators*

### Validated

- [x] CDC pipelines from PostgreSQL and MongoDB to Kafka using Debezium — *Validated in Phase 03: cdc-pipeline*
- [x] Kafka topics for all data streams (CDC + direct events), pre-created with explicit partition counts — *Validated in Phase 03: cdc-pipeline*
- [x] S3/Iceberg datalakehouse with Bronze/Silver/Gold medallion architecture — *Validated in Phase 04+05*
- [x] Kafka → Bronze layer ingestion via Spark Structured Streaming — *Validated in Phase 04: bronze-ingestion*
- [x] dbt transformations: Bronze → Silver (SCD2 dims + append facts) and Silver → Gold (mart_film_metrics, mart_viewing_trends, mart_regional_popularity) — *Validated in Phase 05: dbt-transformations*

### Validated

- [x] Airflow DAGs orchestrating batch transformations, pipeline health monitoring, and Iceberg maintenance operations — *Validated in Phase 06: airflow-orchestration*
- [x] Streamlit dashboard: content analytics (film ratings, trends, regional popularity) — *Validated in Phase 07: streamlit-dashboard*
- [x] Full project reproducibility via docker-compose + Makefile — *Validated in Phase 08: documentation-polish*
- [x] Architecture documentation with README and data flow diagram — *Validated in Phase 08: documentation-polish*

### Out of Active Scope

- [ ] Optional: ClickHouse as serving layer for Gold data marts

### Out of Scope

- Real-time streaming transformations (Flink/Spark Streaming) — batch-first approach sufficient for course
- ML/recommendation engine — analytics only, no modeling
- Authentication/multi-tenancy — single-user local deployment
- Production deployment (cloud infra) — docker-compose local is sufficient for course

## Context

- **Course:** DataTalks.Club Data Engineering Zoomcamp final project
- **Reviewers expect:** All declared technologies visible and working, reproducibility (one-command startup), architecture diagram, documented README
- **Data sources:**
  - PostgreSQL: users table, subscriptions table, payments table (structured, normalized)
  - MongoDB: films collection with metadata (title, genre, director, cast, country, year, duration)
  - Kafka direct events: `view_events` (user_id, film_id, timestamp, progress_pct, device), `rating_events` (user_id, film_id, stars, timestamp)
- **CDC tool:** Debezium (connects Postgres WAL + Mongo Oplog → Kafka topics)
- **Scale:** ~1M events total for demo dataset, realistic for pipeline demonstration
- **Synthetic data:** Python scripts generating plausible cinema platform data

## Constraints

- **Tech Stack:** Fixed — Kafka, Debezium, S3/Iceberg, dbt, Airflow, Streamlit (course requirement)
- **ClickHouse:** Optional serving layer — include if it adds clear value without blocking delivery
- **Reproducibility:** Must start with `docker-compose up` or equivalent single command
- **Timeline:** Course deadline-driven — prioritize working E2E pipeline over polish

## Key Decisions

| Decision | Rationale | Outcome |
|----------|-----------|---------|
| Variant B source split (Postgres=users/subscriptions/payments, Mongo=catalog, Kafka=events) | Clean separation of concerns: OLTP data via CDC, behavioral events via streaming | — Pending |
| ClickHouse is optional | Reduces scope risk; Streamlit can query Iceberg/dbt Gold directly via DuckDB | — Pending |
| Synthetic data scale ~1M events | Realistic enough to demonstrate pipeline without over-engineering generator | — Pending |
| Batch-first transformations via dbt+Airflow | Simpler than Spark Streaming; meets course requirements | — Pending |
| CDC topics need Kafka Connect envelope unwrapping | JsonConverter wraps SMT output in `{schema, payload}` — Spark `from_json` must parse envelope first | Fixed 2026-03-25 |
| SMT must convert non-primitive Java types to strings | `BigDecimal` from Postgres `numeric` crashes schemaless JsonConverter | Fixed 2026-03-25 |
| SCD2 NULL-key trick only valid in incremental mode | On initial load, NULL SK propagates to all facts → empty Gold marts | Fixed 2026-03-25 |

## Current Milestone: v1.0 Full Build — COMPLETE (2026-03-28)

**Goal:** Build the complete end-to-end StreamCinema DE platform from scratch — ingestion, lakehouse, transformations, orchestration, and dashboard.

**Target features:**
- Synthetic data generators (Postgres, MongoDB, Kafka events)
- CDC pipelines via Debezium (Postgres + MongoDB → Kafka)
- S3/Iceberg Bronze/Silver/Gold medallion lakehouse
- dbt transformations (Bronze→Silver→Gold)
- Airflow DAGs for orchestration and health monitoring
- Streamlit dashboard (film ratings, trends, regional popularity)
- Full docker-compose reproducibility + documentation

## Evolution

This document evolves at phase transitions and milestone boundaries.

**After each phase transition** (via `/gsd:transition`):
1. Requirements invalidated? → Move to Out of Scope with reason
2. Requirements validated? → Move to Validated with phase reference
3. New requirements emerged? → Add to Active
4. Decisions to log? → Add to Key Decisions
5. "What This Is" still accurate? → Update if drifted

**After each milestone** (via `/gsd:complete-milestone`):
1. Full review of all sections
2. Core Value check — still the right priority?
3. Audit Out of Scope — reasons still valid?
4. Update Context with current state

---
*Last updated: 2026-03-25 — Phase 6 complete: 3 Airflow DAGs (dbt_batch_run daily, pipeline_health 30-min, iceberg_maintenance daily) with Docker socket exec pattern, beeline for Iceberg CALL procedures, and s3:// orphan-files workaround.*
