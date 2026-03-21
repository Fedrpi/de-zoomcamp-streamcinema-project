.DEFAULT_GOAL := help

COMPOSE := docker compose

help:  ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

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

connectors:  ## Register Debezium connectors via REST API (Phase 3)
	@echo "Debezium connector registration not yet implemented (Phase 3)"

setup: up  ## Full first-time setup: up + wait + seed + connectors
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
	@echo ""
	@echo "Setup complete. Run 'make status' to verify."

.PHONY: help up down reset seed status logs connectors setup
