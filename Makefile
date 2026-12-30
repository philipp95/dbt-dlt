# Common tasks. Every target runs the same command locally and in CI.
#
#   make install   create the environment from the lock file
#   make run       ingest, reconcile, build and test (the scheduled run)
#   make check     everything CI checks, except the live API run

UV ?= uv

.DEFAULT_GOAL := help
.PHONY: help install install-fabric run ingest transform status docs \
        test lint lint-python lint-sql conventions check-fabric check clean

help: ## Show this help
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

install: ## Create the virtual environment from the lock file and install the dbt packages
	$(UV) sync --locked
	$(UV) run dbt-dlt dbt deps

install-fabric: ## Same, with the optional Fabric Warehouse dependencies
	$(UV) sync --locked --extra fabric
	$(UV) run dbt-dlt dbt deps

run: ## Ingest, reconcile, then build and test all models
	$(UV) run dbt-dlt run

ingest: ## Load the raw tables only
	$(UV) run dbt-dlt ingest

transform: ## Build and test the dbt models on the data already loaded
	$(UV) run dbt-dlt transform

status: ## Show the most recent runs
	$(UV) run dbt-dlt status

docs: ## Generate the dbt documentation site into dbt/target
	$(UV) run dbt-dlt dbt docs generate

test: ## Run the Python tests (offline: the API is stubbed)
	$(UV) run pytest

lint-python: ## Lint and format-check the Python code
	$(UV) run ruff check src tests
	$(UV) run ruff format --check src tests

lint-sql: ## Lint the dbt models with sqlfluff
	mkdir -p data
	cd dbt && $(UV) run sqlfluff lint models tests

conventions: ## Check naming, layering, documentation and test conventions
	$(UV) run dbt-dlt dbt parse
	cd dbt && $(UV) run dbt-bouncer --config-file dbt-bouncer.yml

check-fabric: ## Compile the project for Fabric and check the SQL is valid T-SQL (needs install-fabric)
	$(UV) run scripts/check_fabric_sql.sh

lint: lint-python lint-sql conventions ## All linters

check: lint test ## Everything CI checks, except the live API run

clean: ## Remove build artifacts (keeps the data directory)
	rm -rf dbt/target dbt/logs .pytest_cache .ruff_cache
