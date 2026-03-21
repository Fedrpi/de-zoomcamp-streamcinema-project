# Architecture Patterns — StreamCinema DE Platform

**Researched:** 2026-03-21 | **Knowledge cutoff:** August 2025 | **Confidence:** HIGH

---

## 1. docker-compose Structure

### Single file, single bridge network

All services in one `docker-compose.yml` on a single `streamcinema-net` bridge network. Services reference each other by service name as hostname.

```yaml
networks:
  streamcinema-net:
    driver: bridge

volumes:
  postgres-data:
  mongo-data:
  minio-data:
  airflow-logs:
```

### Startup Dependency Chain

Critical ordering — race conditions here cause the most common failures:

```
minio → minio-init (bucket creation)
postgres → (ready for connections)
  ├── airflow-init → airflow-web, airflow-sched
  └── iceberg-rest (JDBC backend)
mongodb → mongo-init (rs.initiate()) → debezium
kafka (KRaft, no Zookeeper) → debezium
debezium (depends on: kafka healthy + mongo-init complete + postgres healthy)
spark-thrift (depends on: iceberg-rest healthy + minio healthy)
bronze-consumer (depends on: kafka healthy + iceberg-rest healthy)
streamlit (depends on: minio healthy)
```

All service dependencies use `condition: service_healthy` with explicit `healthcheck` blocks.

### Volume Mounts

| Service | Mount | Purpose |
|---------|-------|---------|
| postgres | `postgres-data:/var/lib/postgresql/data` | Data persistence |
| mongodb | `mongo-data:/data/db` | Data persistence |
| minio | `minio-data:/data` | Object storage |
| airflow-web/sched | `./dags:/opt/airflow/dags` | DAG hot-reload |
| airflow-web/sched | `./dbt:/opt/airflow/dbt` | dbt project access |
| spark-thrift | `./spark/conf:/opt/spark/conf` | Catalog config |
| bronze-consumer | `./consumer:/app` | Consumer code |

---

## 2. Airflow in docker-compose

### LocalExecutor (no Redis, no Celery)

For single-machine local dev, LocalExecutor runs tasks in subprocess on the scheduler. No worker containers, no message broker.

**Minimum 3 services:**
- `airflow-init` — runs `airflow db init` + create admin user, exits
- `airflow-webserver` — UI on port 8080
- `airflow-scheduler` — task scheduling + execution (LocalExecutor)

All three use the same image `apache/airflow:2.9-python3.11` and share the same Postgres database (separate from the OLTP Postgres — reuse with a second DB `airflow` or use SQLite for simplicity [but SQLite breaks LocalExecutor concurrency — use Postgres]).

```yaml
x-airflow-common: &airflow-common
  image: apache/airflow:2.9-python3.11
  environment:
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
    AIRFLOW__CORE__DAGS_FOLDER: /opt/airflow/dags
    AIRFLOW__CORE__LOAD_EXAMPLES: "false"
  volumes:
    - ./dags:/opt/airflow/dags
    - ./dbt:/opt/airflow/dbt
    - airflow-logs:/opt/airflow/logs
  depends_on:
    postgres:
      condition: service_healthy
  networks:
    - streamcinema-net
```

### Airflow + dbt Integration

**Use BashOperator for simplicity** (not KubernetesPodOperator, not AstroCosmosOperator):

```python
from airflow.operators.bash import BashOperator

dbt_run_silver = BashOperator(
    task_id="dbt_run_silver",
    bash_command="cd /opt/airflow/dbt && dbt run --select silver.*",
    env={"DBT_PROFILES_DIR": "/opt/airflow/dbt"},
)
```

The dbt project is bind-mounted into the Airflow container. `dbt run` connects to the Spark Thrift Server via the dbt profile.

---

## 3. Synthetic Data Initialization

### PostgreSQL DDL: `docker-entrypoint-initdb.d`

```
postgres/
  init/
    01_create_databases.sql   -- CREATE DATABASE airflow; CREATE DATABASE iceberg_catalog;
    02_schema.sql             -- CREATE TABLE users, subscriptions, payments
    03_users.sql              -- CREATE USER debezium WITH REPLICATION LOGIN ...
```

Postgres runs all `.sql` files in `docker-entrypoint-initdb.d` on first startup (when data volume is empty). Use numeric prefixes to control order.

**For 1M event seeding:** Use a separate `make seed` target (a Python script run outside the containers, or a dedicated `data-generator` service that exits after completion).

```yaml
data-generator:
  build: ./generator
  profiles: ["seed"]   # only runs with: docker-compose --profile seed up data-generator
  depends_on:
    postgres:
      condition: service_healthy
    mongodb:
      condition: service_healthy
```

Using `profiles:` keeps it out of the normal `docker-compose up` flow.

### MongoDB Replica Set Init

```yaml
mongo-init:
  image: mongo:7.0
  depends_on:
    mongodb:
      condition: service_healthy
  entrypoint: >
    mongosh --host mongodb:27017 --eval
    'rs.initiate({_id: "rs0", members: [{_id: 0, host: "mongodb:27017"}]})'
  networks:
    - streamcinema-net
  restart: "no"
```

This runs once and exits. Debezium must `depends_on: mongo-init: condition: service_completed_successfully`.

---

## 4. Makefile Patterns

```makefile
.PHONY: up down reset seed status logs connectors setup

## Start all services
up:
	docker-compose up -d

## Stop all services
down:
	docker-compose down

## Full reset (remove volumes, start fresh)
reset:
	docker-compose down -v
	docker-compose up -d

## Seed demo data (~1M events)
seed:
	docker-compose --profile seed up data-generator

## Show running services and health
status:
	docker-compose ps

## Tail logs for a service (make logs SERVICE=kafka)
logs:
	docker-compose logs -f $(SERVICE)

## Register Debezium connectors
connectors:
	curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d @debezium/postgres-connector.json
	curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d @debezium/mongodb-connector.json

## Full setup: up + wait + seed + register connectors
setup: up
	sleep 30
	$(MAKE) seed
	$(MAKE) connectors

## Self-documenting help
help:
	@grep -E '^## ' Makefile | sed 's/## //'
```

---

## 5. Common Anti-Patterns (Critical)

| Anti-pattern | Impact | Fix |
|--------------|--------|-----|
| Missing Kafka health check | Debezium connects before Kafka is ready → silent failure | Add `healthcheck` with `kafka-topics.sh --bootstrap-server localhost:9092 --list` |
| SQLite as Airflow DB | LocalExecutor breaks with concurrency | Use Postgres (add `airflow` database to existing Postgres container) |
| `localhost` in Kafka `KAFKA_ADVERTISED_LISTENERS` | Containers can't reach Kafka by service name | Use service name: `PLAINTEXT://kafka:9092` |
| Not mounting dbt project into Airflow | `dbt run` fails in DAG | Bind-mount `./dbt:/opt/airflow/dbt` in airflow common config |
| iceberg-rest in-memory catalog | All table metadata lost on restart | Always configure JDBC backend from first run |
| Debezium starts before MongoDB rs.initiate() | Connector fails to start, no error surfaced | `depends_on: mongo-init: condition: service_completed_successfully` |

---

## 6. Reference Projects

- **debezium/debezium-examples**: Official Debezium docker-compose examples (Postgres, MongoDB, Outbox)
- **apache/iceberg**: Contains docker-compose examples for Spark + REST catalog
- **DataTalks.Club DE Zoomcamp cohort repos**: Search GitHub `datatalks-club zoomcamp` — many final projects with similar stacks
- **startreedata/pinot-recipes**: Shows Kafka + Iceberg patterns (different serving layer but same ingestion)
