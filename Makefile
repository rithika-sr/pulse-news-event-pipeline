.DEFAULT_GOAL := help
SHELL := /bin/bash

UV ?= uv
COMPOSE ?= docker compose

.PHONY: help setup lint fmt test smoke test-all

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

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
		airflow-scheduler bash -c "pip install -q pytest==9.2.0 && python -m pytest -p no:cacheprovider -m airflow tests/test_dags.py"

test-all: test smoke ## Unit + smoke tests
