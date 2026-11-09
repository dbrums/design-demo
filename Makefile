UV := uv
UV_ENV_FILE := $(if $(wildcard .env),--env-file .env,)

DBT_PROJECT_DIR := airflow/dags/support/cwe/dbt
DBT_PROFILES_DIR ?= $(DBT_PROJECT_DIR)
DBT_TARGET ?= dev
CWE_DATABASE ?= $(abspath runtime/cwe.duckdb)
CWE_PIPELINES_DIR ?= $(abspath runtime/dlt-pipelines)
DUCKDB_PATH ?= $(CWE_DATABASE)

AIRFLOW_PROJECT_DIR := airflow
AIRFLOW_HOME := $(abspath airflow/.airflow-home)
AIRFLOW_ENV := \
	PATH="$(abspath airflow/.venv/bin):$(PATH)" \
	AIRFLOW_HOME=$(AIRFLOW_HOME) \
	AIRFLOW__CORE__DAGS_FOLDER=$(abspath airflow/dags) \
	AIRFLOW__CORE__LOAD_EXAMPLES=False \
	CWE_PROJECT_ROOT=$(abspath .) \
	CWE_VENV=$(abspath .venv) \
	CWE_DATABASE=$(CWE_DATABASE) \
	CWE_PIPELINES_DIR=$(CWE_PIPELINES_DIR)

PYTEST_PATHS := tests
SQLFLUFF_PATHS := \
	$(DBT_PROJECT_DIR)/models \
	$(DBT_PROJECT_DIR)/macros \
	$(DBT_PROJECT_DIR)/tests

.PHONY: \
	setup setup-notebooks setup-airflow lock-check \
	setup-runtime \
	format lint lint-python lint-sql \
	typecheck test test-unit test-dags coverage \
	dbt-parse dbt-test dbt-run dbt-format \
	airflow-up airflow-password airflow-dags \
	oracle-up oracle-down oracle-logs oracle-status oracle-migrate \
	check ci

setup:
	$(UV) sync --locked

setup-notebooks:
	$(UV) sync --locked --group notebooks

setup-airflow:
	$(UV) sync --project $(AIRFLOW_PROJECT_DIR) --locked

setup-runtime:
	mkdir -p \
		$(dir $(CWE_DATABASE)) \
		$(CWE_PIPELINES_DIR)

oracle-up:
	docker compose up -d --wait oracle

oracle-down:
	docker compose down

oracle-logs:
	docker compose logs -f oracle

oracle-status:
	docker compose ps oracle

oracle-migrate:
	docker compose exec -T oracle sqlplus -s / as sysdba \
		< oracle/init/migrations/001-create-duckdb-backups.sql

airflow-up: setup-airflow
	$(AIRFLOW_ENV) $(UV) run --project $(AIRFLOW_PROJECT_DIR) \
		$(UV_ENV_FILE) airflow standalone

airflow-password:
	cat $(AIRFLOW_HOME)/simple_auth_manager_passwords.json.generated

airflow-dags: setup-airflow
	$(AIRFLOW_ENV) $(UV) run --project $(AIRFLOW_PROJECT_DIR) \
		$(UV_ENV_FILE) airflow dags list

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
	DUCKDB_PATH=$(DUCKDB_PATH) $(UV) run sqlfluff lint $(SQLFLUFF_PATHS)

typecheck:
	$(UV) run pyright

test:
	$(UV) run pytest $(PYTEST_PATHS)

test-unit:
	$(UV) run pytest tests/unit

coverage:
	$(UV) run pytest \
		--cov=airflow/dags/support \
		--cov-report=term-missing \
		--cov-report=xml \
		$(PYTEST_PATHS)

dbt-parse: setup-runtime
	DUCKDB_PATH=$(DUCKDB_PATH) $(UV) run dbt parse \
		--project-dir $(DBT_PROJECT_DIR) \
		--profiles-dir $(DBT_PROFILES_DIR) \
		--target $(DBT_TARGET)

dbt-test: setup-runtime
	DUCKDB_PATH=$(DUCKDB_PATH) $(UV) run dbt test \
		--project-dir $(DBT_PROJECT_DIR) \
		--profiles-dir $(DBT_PROFILES_DIR) \
		--target $(DBT_TARGET)

dbt-run: setup-runtime
	DUCKDB_PATH=$(DUCKDB_PATH) $(UV) run dbt run \
		--project-dir $(DBT_PROJECT_DIR) \
		--profiles-dir $(DBT_PROFILES_DIR) \
		--target $(DBT_TARGET)

dbt-format:
	DUCKDB_PATH=$(DUCKDB_PATH) $(UV) run sqlfluff fix $(SQLFLUFF_PATHS)

test-dags: setup-airflow
	$(AIRFLOW_ENV) $(UV) run --project $(AIRFLOW_PROJECT_DIR) \
		$(UV_ENV_FILE) airflow dags list-import-errors

check: lock-check lint typecheck coverage test-dags dbt-parse

ci: check
