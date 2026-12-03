.DEFAULT_GOAL := help
SHELL := /bin/bash

PYTHON ?= python
DBT := dbt --project-dir dbt --profiles-dir dbt
MONTH ?= 2024-03
ROWS ?= 50000

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

.PHONY: install
install: ## Install the package and dev tooling into the active environment
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e ".[dev]"
	pre-commit install || true

.PHONY: lint
lint: ## Ruff check + format check
	ruff check src tests scripts
	ruff format --check src tests scripts

.PHONY: format
format: ## Apply ruff formatting and autofixes
	ruff check --fix src tests scripts
	ruff format src tests scripts

.PHONY: typecheck
typecheck: ## Static types
	mypy

.PHONY: test
test: ## Unit tests with coverage
	pytest

.PHONY: fixture
fixture: ## Generate a deterministic synthetic partition (MONTH=, ROWS=)
	$(PYTHON) scripts/generate_fixture.py --month $(MONTH) --rows $(ROWS)

.PHONY: seed
seed: ## Load dbt seeds
	$(DBT) seed

.PHONY: register
register: ## Refresh the DuckDB view over the bronze layer
	stratus register --dataset yellow

.PHONY: build
build: register seed ## Run the full dbt build (models + tests)
	$(DBT) build

.PHONY: docs
docs: ## Generate and serve the dbt documentation site
	$(DBT) docs generate
	$(DBT) docs serve

.PHONY: demo
demo: fixture register seed build ## End-to-end run on synthetic data, no network required
	@echo
	@echo "Marts built. Try:"
	@echo "  stratus sql \"select * from gold.agg_data_quality_by_month\""

.PHONY: ingest
ingest: ## Ingest a real month from the TLC CDN (MONTH=YYYY-MM-01)
	stratus ingest --dataset yellow --start $(MONTH)-01

.PHONY: dev
dev: ## Launch the Dagster UI at http://localhost:3000
	dagster dev -m stratus_dagster

.PHONY: ci
ci: lint typecheck test ## Everything CI runs, locally

.PHONY: clean
clean: ## Remove generated data and build artefacts
	rm -rf data dbt/target dbt/logs .pytest_cache .ruff_cache .mypy_cache htmlcov .coverage
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
