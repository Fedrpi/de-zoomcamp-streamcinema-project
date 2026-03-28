# StreamCinema — End-to-End Data Engineering Platform

A fully containerized, reproducible data engineering pipeline built as a [DataTalks.Club Data Engineering Zoomcamp](https://datatalks.club/blog/data-engineering-zoomcamp.html) capstone project. Ingests synthetic streaming-service data through CDC and event streams, transforms it through a Bronze-Silver-Gold lakehouse, and surfaces business insights in a Streamlit dashboard.

## Problem Statement

Streaming services accumulate data across isolated systems: transactional databases track users and payments, document stores hold content catalogs, and event streams capture real-time viewing behavior. Without a unified data platform, answering business questions — which films drive retention, which regions are underserved, how viewing patterns shift over time — requires ad-hoc joins across systems that were never designed to talk to each other.

StreamCinema solves this by building a lakehouse that continuously captures changes from all three source systems via CDC and event streaming, consolidates them into a consistent dimensional model, and surfaces aggregated metrics through an analytics dashboard. The result is a single source of truth that turns operational noise into actionable insight.

## Data Sources

Three source systems provide ~1M events total with referential consistency (all IDs cross-reference real records):

- **PostgreSQL** — transactional data: `users` (~100K), `subscriptions` (~150K), `payments` (~250K)
- **MongoDB** — film catalog: `films` (~10K documents with title, genre, director, cast, country, year, duration, rating)
- **Kafka** — event streams: `view_events` (~600K with user_id, film_id, progress_pct, device) and `rating_events` (~400K with user_id, film_id, stars)

## Technologies

- **Apache Kafka** (KRaft) — event streaming and CDC message bus
- **Debezium** — change data capture from PostgreSQL (WAL) and MongoDB (change streams)
- **Apache Spark** — Structured Streaming (Bronze ingestion) + Thrift Server (dbt backend)
- **Apache Iceberg** — table format for Bronze/Silver/Gold lakehouse on S3
- **MinIO** — S3-compatible object storage
- **dbt** (dbt-spark) — dimensional modeling: staging views, SCD Type 2 dimensions, append-only facts, Gold marts
- **Apache Airflow** — orchestration: daily dbt runs, health monitoring, Iceberg maintenance
- **Streamlit** + **DuckDB** — analytics dashboard reading Gold Iceberg tables
- **Docker Compose** — single-command reproducible deployment (15+ services)

## Quick Start

### Prerequisites

- Docker Desktop >= 4.x (or Docker Engine + Compose V2)
- At least 8 GB RAM allocated to Docker
- The following ports must be free: 5432, 8080, 8083, 8090, 8181, 8501, 9000, 9001, 9092, 10000, 27017

### Setup

```bash
git clone https://github.com/fedrpi/de-zoomcamp-streamcinema-project.git
cd de-zoomcamp-streamcinema-project
cp .env.example .env    # defaults work out of the box
make setup              # builds images, starts 15 services, registers CDC connectors (~5 min)
make seed               # generates ~1M synthetic events (~2 min)
make dbt-deps           # install dbt packages (one-time)
make dbt-run            # run Bronze -> Silver -> Gold transformations
```

`make setup` builds the custom Spark and SMT images, starts all services, waits for health checks, and registers Debezium connectors automatically.

Once complete, open the dashboard at [http://localhost:8501](http://localhost:8501).

## Services

| Service | Port | Description | UI |
|---------|------|-------------|----|
| Kafka | 9092 | Message broker (KRaft, no Zookeeper) | — |
| PostgreSQL | 5432 | OLTP source + Airflow metadata + Iceberg catalog | — |
| MongoDB | 27017 | Film catalog source | — |
| MinIO | 9000/9001 | S3-compatible object storage | [Console](http://localhost:9001) |
| Iceberg REST | 8181 | Iceberg catalog (JDBC-backed) | — |
| Debezium | 8083 | CDC connectors (Postgres + MongoDB) | — |
| Spark Thrift | 10000/4040 | HiveServer2 for dbt-spark | [Spark UI](http://localhost:4040) |
| Airflow | 8080 | DAG orchestration | [Web UI](http://localhost:8080) |
| Spark Streaming | — | Kafka to Bronze Iceberg ingestion | — |
| Streamlit | 8501 | Analytics dashboard | [Dashboard](http://localhost:8501) |
| Kafka UI | 8090 | Kafka topic browser | [Kafka UI](http://localhost:8090) |

## Architecture

![](./arch/architecture.png)

Data flows left-to-right: source systems produce changes captured by Debezium CDC and direct Kafka producers. Spark Structured Streaming writes raw events to Iceberg Bronze tables on MinIO. dbt transforms Bronze into Silver (SCD Type 2 dimensions + append-only facts) and Gold (aggregated marts). Streamlit reads Gold tables via DuckDB for interactive dashboards.

## How It Works

**Sources:** PostgreSQL holds users, subscriptions, and payments. MongoDB holds the film catalog (title, genre, director, cast, country, year, duration, rating). Kafka receives real-time view and rating events from synthetic producers.

**CDC & Ingestion:** Debezium captures PostgreSQL WAL events and MongoDB change streams via a custom `UnifyDebeziumRecord` SMT that produces a unified JSON envelope for all CDC topics. Direct events go straight to Kafka topics without CDC wrapping.

**Bronze Layer:** Spark Structured Streaming reads all 6 Kafka topics and writes raw Iceberg tables partitioned by ingestion date. Metadata columns (`_kafka_offset`, `_kafka_partition`, `_ingested_at`, `_source_topic`) are added to every Bronze row.

**Silver Layer:** dbt staging views clean and type-cast Bronze data. Dimension models (`dim_users`, `dim_films`, `dim_subscriptions`) use SCD Type 2 with surrogate keys, `valid_from`, `valid_to`, and `is_current`. Fact models (`fact_views`, `fact_ratings`, `fact_payments`) are full-refresh tables with deduplication and foreign key lookups to current dimension rows.

**Gold Layer:** Enriched facts join dimensions for denormalized views. Aggregate marts: `mart_film_metrics` (per-film stats), `mart_viewing_trends` (daily trends by genre/device), `mart_regional_popularity` (top films by country).

**Dashboard:** Streamlit reads Gold Iceberg tables via the DuckDB iceberg extension. Three pages: Film Ratings, Viewing Trends, Regional Popularity.

## Reproducibility Proof

After cloning and running `make setup && make seed && make dbt-deps && make dbt-run`, all services reach healthy state:

```bash
$ make status
# [Run `make status` to see current service health]
```

**Note:** The Streamlit dashboard displays data from the Gold Iceberg tables. If the dashboard shows empty charts after the initial setup, trigger the `dbt_batch_run` Airflow DAG manually at [http://localhost:8080](http://localhost:8080) or re-run `make dbt-run`. The DAG must complete at least once for aggregated Gold mart data to appear.

## Project Structure

### Airflow DAGs

| DAG | Schedule | Purpose |
|-----|----------|---------|
| `dbt_batch_run` | Daily 00:00 UTC | Runs dbt Silver, then Gold, then tests |
| `pipeline_health` | Every 30 min | Checks Kafka lag, Bronze freshness, Debezium status |
| `iceberg_maintenance` | Daily 02:00 UTC | Expires snapshots, compacts Bronze files, removes orphans (Sunday) |

### dbt Model Layers

| Layer | Models | Materialization | Description |
|-------|--------|-----------------|-------------|
| Staging | `stg_users`, `stg_subscriptions`, `stg_payments`, `stg_films`, `stg_view_events`, `stg_rating_events` | view | Type-cast, rename, filter deletes from Bronze |
| Silver Dimensions | `dim_users`, `dim_films`, `dim_subscriptions` | incremental (merge) | SCD Type 2 with `valid_from`, `valid_to`, `is_current` |
| Silver Facts | `fact_views`, `fact_ratings`, `fact_payments` | table | Deduplicated events with surrogate FK to dimensions |
| Gold Facts | `fact_film_views`, `fact_ratings_enriched` | table | Enriched events joined with dimension attributes |
| Gold Marts | `mart_film_metrics`, `mart_viewing_trends`, `mart_regional_popularity` | table | Aggregated business metrics for dashboard |

### Directory Layout

```
streaming_project/
├── dags/                    # Airflow DAG definitions
├── dbt/                     # dbt project (models, profiles, packages)
│   └── models/
│       ├── staging/         # Bronze → typed views
│       ├── silver/          # SCD2 dims + append facts
│       └── gold/            # Enriched facts + aggregate marts
├── generators/              # Synthetic data generator (Dockerfile + seed.py)
├── spark-streaming/         # Spark Structured Streaming app (ingest.py)
├── smt/                     # Custom Debezium SMT (Java/Maven)
├── connectors/              # Debezium connector JSON configs
├── dashboard/               # Streamlit app
├── postgres/init/           # PostgreSQL init scripts (DDL, grants, publication)
├── scripts/                 # Helper scripts (register-connectors.sh, test-bronze.sh)
├── docker-compose.yml       # All services
├── Makefile                 # Convenience targets
└── .env.example             # Environment variable template
```

## Useful Commands

| Command | Description |
|---------|-------------|
| `make setup` | Full first-time setup (build + start + register connectors) |
| `make seed` | Generate ~1M synthetic events |
| `make status` | Show service health status |
| `make dbt-run` | Run all dbt models |
| `make dbt-test` | Run dbt tests |
| `make reset` | Destroy all data and restart from scratch |
| `make logs SERVICE=kafka` | Tail logs for a specific service |
| `make help` | List all available targets |
