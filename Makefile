.DEFAULT_GOAL := help
SHELL := /bin/bash

UV ?= uv
COMPOSE ?= docker compose
# One-off Python commands run in the runtime image with the stack's network and env.
RUN_PY := $(COMPOSE) run --rm --no-deps airflow-scheduler python -m
AIRFLOW := $(COMPOSE) exec -T airflow-apiserver airflow

# Replay window: the REPLAY_DAYS full days before today (UTC).
# Override: make data REPLAY_START=2026-12-01 REPLAY_DAYS=7
REPLAY_DAYS ?= 3
REPLAY_START ?= $(shell date -u -v-$(REPLAY_DAYS)d +%F 2>/dev/null || date -u -d "$(REPLAY_DAYS) days ago" +%F)
REPLAY_END ?= $(shell date -u +%F)
LIVE_EPS ?= 100
LIVE_SECONDS ?= 3600

.PHONY: help setup lint fmt test smoke test-dags test-all up down reset data run live faults \
	backfill trino query report logs ps

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

## ---------------------------------------------------------------- development
setup: ## Create the virtualenv and install git hooks
	$(UV) sync
	$(UV) run pre-commit install

lint: ## Ruff + Black check
	$(UV) run ruff check .
	$(UV) run black --check .

fmt: ## Auto-format
	$(UV) run ruff check --fix .
	$(UV) run black .

test: ## Unit tests (Spark tests need Java 17)
	$(UV) run pytest

smoke: ## End-to-end run on fixtures with a local Iceberg catalog
	$(UV) run pytest -m smoke

test-dags: ## DAG integrity tests, inside the Airflow image
	$(COMPOSE) run --rm --no-deps -v $(CURDIR)/tests:/opt/pulse/tests -v $(CURDIR)/dags:/opt/pulse/dags \
		-e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow-test.db airflow-scheduler \
		bash -c "pip install -q pytest==9.2.0 && airflow db migrate >/dev/null && python -m pytest -p no:cacheprovider -m airflow tests/test_dags.py"

test-all: test smoke ## Unit + smoke tests

## ---------------------------------------------------------------- local stack
up: ## Build the image and start Kafka, MinIO, Postgres, Trino and Airflow
	$(COMPOSE) up -d --build
	@# `up --wait` fails when one-shot init containers exit, so wait on health explicitly.
	@echo "waiting for trino and airflow to report healthy..."
	@until [ "$$($(COMPOSE) ps --format '{{.Health}}' trino airflow-apiserver | grep -c '^healthy')" = 2 ]; do sleep 5; done
	@echo "stack is up: Airflow http://localhost:8088, MinIO console http://localhost:9001"

data: ## Create tables, seed dimensions, replay REPLAY_DAYS days of events into Kafka
	$(RUN_PY) pulse.jobs.seed_dims
	$(COMPOSE) run --rm generator replay --start $(REPLAY_START) --days $(REPLAY_DAYS)

run: ## Stream into ODS, wait for it to catch up, backfill DWD/DWS, enable schedules
	$(COMPOSE) --profile stream up -d ods-stream
	$(RUN_PY) pulse.ops.wait_for_stream
	$(MAKE) backfill START=$(REPLAY_START) END=$(REPLAY_END)
	$(AIRFLOW) dags unpause pulse_hourly
	$(AIRFLOW) dags unpause pulse_daily
	@echo "Airflow UI: http://localhost:8088   Trino: make trino   Report: make report"

backfill: ## Trigger the backfill DAG and wait: make backfill START=YYYY-MM-DD END=YYYY-MM-DD
	@test -n "$(START)" -a -n "$(END)" || (echo "usage: make backfill START=... END=..." && exit 1)
	$(AIRFLOW) dags unpause pulse_backfill
	$(AIRFLOW) dags trigger pulse_backfill --run-id backfill_$(START)_$(END)_$$(date +%s) \
		-c '{"start": "$(START)", "end": "$(END)"}'
	@until $(AIRFLOW) dags list-runs pulse_backfill -o plain 2>/dev/null | sed -n 2p | grep -qE "success|failed"; do sleep 5; done
	@$(AIRFLOW) dags list-runs pulse_backfill -o plain 2>/dev/null | sed -n 1,2p

live: ## Stream real-time events (LIVE_EPS events/s for LIVE_SECONDS s) in the background
	$(COMPOSE) run -d --rm --name pulse-live-generator generator live --eps $(LIVE_EPS) --duration $(LIVE_SECONDS)

faults: ## Inject 2 minutes of malformed events (8% missing user_id) to trip the quality gates
	$(COMPOSE) run --rm generator live --eps $(LIVE_EPS) --duration 120 --null-user-rate 0.08

trino: ## Open a Trino shell on the lake catalog
	$(COMPOSE) exec trino trino --catalog lake

query: ## Run a SQL file through Trino: make query Q=sql/trino/user_segments.sql
	@$(COMPOSE) exec -T trino trino --catalog lake --output-format ALIGNED --execute "$$(cat $(Q))"

report: ## Print a Markdown summary of every layer, quality results and alerts
	@$(RUN_PY) pulse.ops.report 2>/dev/null

logs: ## Tail the streaming job's logs
	$(COMPOSE) logs -f ods-stream

ps: ## Show service status
	$(COMPOSE) ps

down: ## Stop all containers (keeps data volumes)
	$(COMPOSE) --profile stream --profile tools down

reset: ## Stop all containers AND delete their data volumes (asks first)
	@read -p "Delete all Pulse data volumes? [y/N] " ans && [ "$$ans" = y ]
	$(COMPOSE) --profile stream --profile tools down --volumes
