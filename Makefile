.DEFAULT_GOAL := help

COMPOSE := docker compose

help:  ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

build-smt:  ## Build the Debezium SMT JAR via Docker (run once before 'make up')
	docker run --rm \
	  -v "$(PWD)/smt:/app" \
	  -w /app \
	  maven:3.9-eclipse-temurin-17 \
	  mvn package -q -DskipTests

build-streaming:  ## Build the Spark Structured Streaming Docker image
	$(COMPOSE) build spark-streaming

build-thrift:  ## Build Spark Thrift Server image (shared with streaming)
	$(COMPOSE) build spark-thrift

start-streaming:  ## Start Spark Structured Streaming (Bronze ingestion)
	$(COMPOSE) up -d spark-streaming

stop-streaming:  ## Stop Spark Structured Streaming
	$(COMPOSE) stop spark-streaming

dbt-deps:  ## Install dbt packages (dbt_utils) — run once after build
	$(COMPOSE) exec spark-thrift dbt deps --profiles-dir /opt/dbt --project-dir /opt/dbt

dbt-run:  ## Run all dbt models (staging -> silver -> gold)
	$(COMPOSE) exec spark-thrift dbt run --profiles-dir /opt/dbt --project-dir /opt/dbt

dbt-test:  ## Run dbt tests (not-null, unique, relationships)
	$(COMPOSE) exec spark-thrift dbt test --profiles-dir /opt/dbt --project-dir /opt/dbt

dbt-debug:  ## Verify dbt connection to Spark Thrift Server
	$(COMPOSE) exec spark-thrift dbt debug --profiles-dir /opt/dbt --project-dir /opt/dbt


up:  ## Start all services (docker compose up -d)
	$(COMPOSE) up -d

down:  ## Stop all services
	$(COMPOSE) down

reset:  ## Destroy all volumes and restart (WARNING: deletes all data)
	$(COMPOSE) down -v && $(MAKE) up

seed:  ## Run data generators (Phase 2)
	$(COMPOSE) --profile seed up data-generator --build

status:  ## Show running service status
	$(COMPOSE) ps

logs:  ## Tail logs (use SERVICE=name to filter, e.g. make logs SERVICE=kafka)
	$(COMPOSE) logs -f $(SERVICE)

connectors:  ## Register Debezium connectors via REST API
	@bash scripts/register-connectors.sh

recreate-connectors:  ## Delete and re-register all Debezium connectors (NAME=connector-name to do one)
	@if [ -n "$(NAME)" ]; then \
	  echo "Deleting connector: $(NAME)..."; \
	  curl -s -o /dev/null -X DELETE http://localhost:8083/connectors/$(NAME); \
	  echo "Re-registering $(NAME)..."; \
	  bash scripts/register-connectors.sh $(NAME); \
	else \
	  echo "Deleting all connectors..."; \
	  for name in $$(curl -s http://localhost:8083/connectors | python3 -c "import sys,json; [print(c) for c in json.load(sys.stdin)]" 2>/dev/null); do \
	    echo "  Deleting $$name..."; \
	    curl -s -o /dev/null -X DELETE http://localhost:8083/connectors/$$name; \
	  done; \
	  echo "Re-registering all connectors..."; \
	  bash scripts/register-connectors.sh; \
	fi

test-bronze:  ## Smoke test: verify all 6 Bronze Iceberg tables have rows and metadata columns
	@bash scripts/test-bronze.sh

test-connectors:  ## Smoke test: insert test data, verify CDC messages on Kafka topics
	@echo "CDC smoke test — inserting test rows..."
	@PGPASSWORD=$(POSTGRES_PASSWORD) $(COMPOSE) exec -T postgres \
	  psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -q -c \
	  "INSERT INTO users (email, name, country) VALUES ('cdc-smoke-test@test.local', 'CDC Smoke Test', 'US') ON CONFLICT (email) DO NOTHING;"
	@$(COMPOSE) exec -T mongodb mongosh --quiet --eval \
	  "db = db.getSiblingDB('streamcinema'); if (!db.films.findOne({title:'CDC Smoke Test Film'})) db.films.insertOne({title:'CDC Smoke Test Film', genre:'Test', director:'Test', cast:['Test'], country:'US', year:2026, duration_min:1, rating:5.0, description:'Smoke test document'});"
	@echo "Waiting 10s for CDC propagation..."
	@sleep 10
	@echo "Checking Postgres CDC topic..."
	@$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
	  --bootstrap-server localhost:9092 \
	  --topic dbserver1.public.users \
	  --max-messages 1 \
	  --timeout-ms 10000 > /dev/null 2>&1 \
	  && echo "  dbserver1.public.users: PASS" \
	  || { echo "  dbserver1.public.users: FAIL"; exit 1; }
	@echo "Checking MongoDB CDC topic..."
	@$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
	  --bootstrap-server localhost:9092 \
	  --topic mongoserver1.streamcinema.films \
	  --max-messages 1 \
	  --timeout-ms 10000 > /dev/null 2>&1 \
	  && echo "  mongoserver1.streamcinema.films: PASS" \
	  || { echo "  mongoserver1.streamcinema.films: FAIL"; exit 1; }
	@echo ""
	@echo "Cleaning up smoke test data..."
	@PGPASSWORD=$(POSTGRES_PASSWORD) $(COMPOSE) exec -T postgres \
	  psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -q -c \
	  "DELETE FROM users WHERE email = 'cdc-smoke-test@test.local';"
	@$(COMPOSE) exec -T mongodb mongosh --quiet --eval \
	  "db.getSiblingDB('streamcinema').films.deleteOne({title:'CDC Smoke Test Film'});"
	@echo "CDC smoke test complete."

setup: build-smt build-streaming build-thrift up  ## Full first-time setup: build-smt + build-streaming + build-thrift + up + wait + seed + connectors
	@echo "Waiting for all services to be healthy..."
	@for i in $$(seq 1 60); do \
	  UNHEALTHY=$$($(COMPOSE) ps --format json 2>/dev/null | python3 -c "\
import sys, json; \
lines = [l.strip() for l in sys.stdin if l.strip()]; \
svcs = [json.loads(l) for l in lines]; \
bad = [s.get('Name','?') for s in svcs if s.get('Health','') not in ('healthy','')]; \
print(len(bad))" 2>/dev/null || echo "99"); \
	  if [ "$$UNHEALTHY" = "0" ]; then \
	    echo "All services healthy!"; \
	    break; \
	  fi; \
	  if [ "$$i" = "60" ]; then \
	    echo "ERROR: Timed out waiting for services (5 min). Run 'make status' to check."; \
	    exit 1; \
	  fi; \
	  echo "  Waiting... ($$UNHEALTHY unhealthy services)"; \
	  sleep 5; \
	done
	@$(MAKE) connectors
	@echo ""
	@echo "Setup complete. Run 'make status' to verify."

dags-test:  ## Validate Airflow DAG syntax (check for import errors)
	$(COMPOSE) exec airflow-sched airflow dags list-import-errors

airflow-logs:  ## Tail Airflow scheduler logs
	$(COMPOSE) logs -f airflow-sched

.PHONY: help build-smt build-streaming build-thrift start-streaming stop-streaming up down reset seed status logs connectors recreate-connectors test-bronze test-connectors dbt-deps dbt-run dbt-test dbt-debug setup dags-test airflow-logs
