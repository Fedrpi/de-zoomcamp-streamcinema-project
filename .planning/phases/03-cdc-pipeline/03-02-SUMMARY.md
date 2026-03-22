---
phase: 03-cdc-pipeline
plan: "02"
subsystem: cdc
tags: [debezium, connectors, makefile, smoke-test, kafka]
dependency_graph:
  requires: ["03-01"]
  provides: ["connector-registration", "cdc-smoke-test", "setup-wiring"]
  affects: ["make setup", "make connectors", "make test-connectors"]
tech_stack:
  added: []
  patterns: ["curl REST registration with HTTP code capture", "python3 JSON parsing (not jq)", "kafka-console-consumer --max-messages smoke test"]
key_files:
  created:
    - scripts/register-connectors.sh
  modified:
    - Makefile
decisions:
  - "D-03: 409 exits with clear error message, not silent delete/recreate"
  - "D-07: outputs final RUNNING/FAILED status after polling, not intermediate states"
  - "D-08: FAILED message includes 'make logs SERVICE=debezium' hint"
  - "D-09: exit code is non-zero if any connector fails to reach RUNNING"
  - "D-10: smoke test inserts synthetic rows, waits 10s, checks kafka-console-consumer for both topics"
  - "D-11: test-connectors is standalone, NOT called by make setup"
metrics:
  duration: "84 seconds"
  completed: "2026-03-22T09:13:51Z"
  tasks_completed: 2
  files_created: 1
  files_modified: 1
---

# Phase 03 Plan 02: Connector Registration and CDC Smoke Test Summary

Debezium connector registration script with status polling and Makefile targets for `make connectors`, `make test-connectors`, and wired `make setup`.

## What Was Built

### scripts/register-connectors.sh

Shell script that registers both Debezium connectors via REST API and polls for RUNNING status.

- `register_connector()` POSTs JSON config to `$DEBEZIUM_URL/connectors`, captures HTTP code
- 409 exits immediately with clear error message instructing user to run `make reset` (D-03)
- Non-201 exits with HTTP code in error message
- `poll_status()` polls `/connectors/$name/status` every 3s for up to 60s (20 attempts)
- Uses `python3 -c` for JSON parsing to avoid jq dependency on macOS
- FAILED state prints hint: "Run 'make logs SERVICE=debezium' to investigate." (D-08)
- TIMEOUT condition after 60s without RUNNING
- `exit $FAILED` ensures non-zero exit if any connector fails (D-09)
- `DEBEZIUM_URL` env var defaults to `http://localhost:8083`, overridable

### Makefile changes

- `connectors` target: replaced stub echo with `@bash scripts/register-connectors.sh`
- `test-connectors` target (new): inserts synthetic row into `users` and doc into MongoDB `films`, waits 10s, checks both CDC topics with `kafka-console-consumer.sh --max-messages 1 --timeout-ms 10000`, prints PASS/FAIL per topic, cleans up test data (D-10, D-11)
- `setup` target: added `@$(MAKE) connectors` after health wait loop completes
- `.PHONY`: added `test-connectors`

## Deviations from Plan

None - plan executed exactly as written.

## Known Stubs

None.

## Self-Check: PASSED

- `/Users/fdr/SqlProjects/Datatalks/streaming_project/scripts/register-connectors.sh` exists and is executable
- `/Users/fdr/SqlProjects/Datatalks/streaming_project/Makefile` contains all required changes
- Task 1 commit: 6fd687b
- Task 2 commit: 865b997
