UV := uv
DBT_PROJECT_DIR := airflow/dags/support/cwe/dbt
DBT_PROFILES_DIR ?= $(DBT_PROJECT_DIR)
DBT_TARGET ?= dev
DUCKDB_PATH ?= $(abspath cwe.duckdb)

AIRFLOW_PROJECT_DIR := airflow
AIRFLOW_HOME := $(abspath airflow/.airflow-home)
AIRFLOW := $(abspath airflow/.venv/bin/airflow)
AIRFLOW_ENV := \
	PATH="$(abspath airflow/.venv/bin):$(PATH)" \
	AIRFLOW_HOME=$(AIRFLOW_HOME) \
	AIRFLOW__CORE__DAGS_FOLDER=$(abspath airflow/dags) \
	AIRFLOW__CORE__LOAD_EXAMPLES=False \
	CWE_PROJECT_ROOT=$(abspath .) \
	CWE_VENV=$(abspath .venv) \
	CWE_DATABASE=$(DUCKDB_PATH)

PYTEST_PATHS := tests
SQLFLUFF_PATHS := \
	$(DBT_PROJECT_DIR)/models \
	$(DBT_PROJECT_DIR)/macros \
	$(DBT_PROJECT_DIR)/tests

.PHONY: \
	setup setup-notebooks setup-airflow lock-check \
	format lint lint-python lint-sql \
	typecheck test test-unit test-integration test-recovery test-dags coverage \
	dbt-parse dbt-test dbt-run dbt-format \
	airflow-up airflow-password airflow-dags \
	java-test \
	pre-commit-install pre-commit \
	check ci

setup:
	$(UV) sync --locked

setup-notebooks:
	$(UV) sync --locked --group notebooks

setup-airflow:
	$(UV) sync --project $(AIRFLOW_PROJECT_DIR) --locked

airflow-up: setup-airflow
	$(AIRFLOW_ENV) $(AIRFLOW) standalone

airflow-password:
	cat $(AIRFLOW_HOME)/simple_auth_manager_passwords.json.generated

airflow-dags: setup-airflow
	$(AIRFLOW_ENV) $(AIRFLOW) dags list

lock-check:
	$(UV) lock --check

format:
	$(UV) run ruff check --fix airflow/dags tests
	$(UV) run ruff format airflow/dags tests

lint: lint-python lint-sql

lint-python:
	$(UV) run ruff check airflow/dags tests
	$(UV) run ruff format --check airflow/dags tests

lint-sql:
	$(UV) run sqlfluff lint $(SQLFLUFF_PATHS)

typecheck:
	$(UV) run pyright

test:
	$(UV) run pytest $(PYTEST_PATHS)

test-unit:
	$(UV) run pytest tests/unit

test-integration:
	$(UV) run pytest -m integration tests/integration

coverage:
	$(UV) run pytest \
		--cov=airflow/dags/support \
		--cov-report=term-missing \
		--cov-report=xml \
		$(PYTEST_PATHS)

dbt-parse:
	DUCKDB_PATH=$(DUCKDB_PATH) $(UV) run dbt parse \
		--project-dir $(DBT_PROJECT_DIR) \
		--profiles-dir $(DBT_PROFILES_DIR) \
		--target $(DBT_TARGET)

dbt-test:
	DUCKDB_PATH=$(DUCKDB_PATH) $(UV) run dbt test \
		--project-dir $(DBT_PROJECT_DIR) \
		--profiles-dir $(DBT_PROFILES_DIR) \
		--target $(DBT_TARGET)

java-test:
	cd java && ./mvnw test

pre-commit-install:
	$(UV) run pre-commit install

pre-commit:
	$(UV) run pre-commit run --all-files

dbt-run:
	DUCKDB_PATH=$(DUCKDB_PATH) $(UV) run dbt run \
		--project-dir $(DBT_PROJECT_DIR) \
		--profiles-dir $(DBT_PROFILES_DIR) \
		--target $(DBT_TARGET)

dbt-format:
	$(UV) run sqlfluff fix $(SQLFLUFF_PATHS)

test-dags: setup-airflow
	$(AIRFLOW_ENV) $(AIRFLOW) dags list-import-errors

check: lock-check lint typecheck coverage test-dags dbt-parse java-test

ci: check
