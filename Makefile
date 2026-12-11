UV := uv
UV_ENV_FILE := $(if $(wildcard .env),--env-file .env,)

DBT_PROJECT_DIR := airflow/dags/support/cwe/dbt
DBT_PROFILES_DIR ?= $(DBT_PROJECT_DIR)
DBT_TARGET ?= dev
DBT_VARS ?=
DBT_VARS_ARG = $(if $(strip $(DBT_VARS)),--vars '$(DBT_VARS)')
DBT_SELECT ?=
DBT_SELECT_ARG = $(if $(strip $(DBT_SELECT)),--select '$(DBT_SELECT)')
CWE_DATABASE ?= $(abspath data_lake/cwe.duckdb)
CWE_LANDING_URL ?= $(abspath data_lake/landing)
CWE_LANDING_DATASET ?= cwe
CWE_LANDING_PATH ?= $(CWE_LANDING_URL)/$(CWE_LANDING_DATASET)
CWE_PIPELINES_DIR ?= $(abspath data_lake/dlt)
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
	CWE_LANDING_URL=$(CWE_LANDING_URL) \
	CWE_PIPELINES_DIR=$(CWE_PIPELINES_DIR)

AIRFLOW_PYTEST_PATHS := tests/unit/test_airflow_tasks.py
PYTEST_PATHS := tests --ignore=$(AIRFLOW_PYTEST_PATHS)
SQLFLUFF_PATHS := \
	$(DBT_PROJECT_DIR)/models \
	$(DBT_PROJECT_DIR)/macros \
	$(DBT_PROJECT_DIR)/tests

.PHONY: \
	setup setup-notebooks setup-airflow lock-check \
	setup-data-lake \
	format lint lint-python lint-sql \
	typecheck test test-unit test-dags test-publisher benchmark-publisher coverage \
	dbt-deps inventory-dbt-deps dbt-parse dbt-conventions dbt-test dbt-run dbt-build dbt-format \
	reporting-ddl \
	airflow-up airflow-password airflow-dags \
	oracle-migrate \
	oracle-up oracle-down oracle-logs oracle-status \
	check ci

setup:
	$(UV) sync --locked
	$(MAKE) dbt-deps

setup-notebooks:
	$(UV) sync --locked --group notebooks

setup-airflow:
	$(UV) sync --project $(AIRFLOW_PROJECT_DIR) --locked

setup-data-lake:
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
	docker compose exec -T oracle sqlplus -s "/ as sysdba" \
		< oracle/migrations/001_add_category_load_metadata.sql

airflow-up: setup-airflow dbt-deps inventory-dbt-deps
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
	$(UV) run ruff check --fix airflow/dags tests tooling
	$(UV) run ruff format airflow/dags tests tooling

lint: lint-python lint-sql

lint-python:
	$(UV) run ruff check airflow/dags tests tooling
	$(UV) run ruff format --check airflow/dags tests tooling

lint-sql: dbt-deps
	DUCKDB_PATH=$(DUCKDB_PATH) DLT_LANDING_PATH=$(CWE_LANDING_PATH) \
		$(UV) run $(UV_ENV_FILE) \
		sqlfluff lint $(SQLFLUFF_PATHS)

typecheck:
	$(UV) run pyright

test:
	$(UV) run pytest $(PYTEST_PATHS)
	$(AIRFLOW_ENV) $(UV) run --project $(AIRFLOW_PROJECT_DIR) \
		pytest $(AIRFLOW_PYTEST_PATHS)

test-unit:
	$(UV) run pytest tests/unit --ignore=$(AIRFLOW_PYTEST_PATHS)
	$(AIRFLOW_ENV) $(UV) run --project $(AIRFLOW_PROJECT_DIR) \
		pytest $(AIRFLOW_PYTEST_PATHS)

test-publisher:
	RUN_ORACLE_TESTS=1 $(UV) run $(UV_ENV_FILE) \
		pytest tests/integration/test_publisher_oracle.py -m integration

benchmark-publisher:
	RUN_ORACLE_TESTS=1 RUN_PUBLISHER_BENCHMARKS=1 $(UV) run $(UV_ENV_FILE) \
		pytest tests/integration/test_publisher_oracle.py -k benchmark -q -s

coverage:
	$(UV) run pytest \
		--cov=airflow/dags/support \
		--cov-report=term-missing \
		--cov-report=xml \
		$(PYTEST_PATHS)
	$(AIRFLOW_ENV) $(UV) run --project $(AIRFLOW_PROJECT_DIR) \
		pytest $(AIRFLOW_PYTEST_PATHS)

dbt-deps:
	$(UV) run $(UV_ENV_FILE) dbt deps --project-dir $(DBT_PROJECT_DIR)

inventory-dbt-deps:
	$(UV) run $(UV_ENV_FILE) dbt deps --project-dir airflow/dags/support/inventory/dbt

dbt-parse: setup-data-lake dbt-deps
	DUCKDB_PATH=$(DUCKDB_PATH) DLT_LANDING_PATH=$(CWE_LANDING_PATH) \
		$(UV) run $(UV_ENV_FILE) dbt parse \
		--project-dir $(DBT_PROJECT_DIR) \
		--profiles-dir $(DBT_PROFILES_DIR) \
		--target $(DBT_TARGET) $(DBT_VARS_ARG)

dbt-conventions: dbt-parse
	DBT_PROJECT_DIR="$(abspath $(DBT_PROJECT_DIR))" \
		$(UV) run dbt-bouncer run --only manifest_checks

dbt-test: setup-data-lake dbt-deps
	DUCKDB_PATH=$(DUCKDB_PATH) DLT_LANDING_PATH=$(CWE_LANDING_PATH) \
		$(UV) run $(UV_ENV_FILE) dbt test \
		--project-dir $(DBT_PROJECT_DIR) \
		--profiles-dir $(DBT_PROFILES_DIR) \
		--target $(DBT_TARGET) $(DBT_VARS_ARG)

dbt-run: setup-data-lake dbt-deps
	DUCKDB_PATH=$(DUCKDB_PATH) DLT_LANDING_PATH=$(CWE_LANDING_PATH) \
		$(UV) run $(UV_ENV_FILE) dbt run \
		--project-dir $(DBT_PROJECT_DIR) \
		--profiles-dir $(DBT_PROFILES_DIR) \
		--target $(DBT_TARGET) $(DBT_SELECT_ARG) $(DBT_VARS_ARG)

dbt-build: setup-data-lake dbt-deps
	DUCKDB_PATH=$(DUCKDB_PATH) DLT_LANDING_PATH=$(CWE_LANDING_PATH) \
		$(UV) run $(UV_ENV_FILE) dbt build \
		--project-dir $(DBT_PROJECT_DIR) \
		--profiles-dir $(DBT_PROFILES_DIR) \
		--target $(DBT_TARGET) $(DBT_SELECT_ARG) $(DBT_VARS_ARG)

dbt-format: dbt-deps
	DUCKDB_PATH=$(DUCKDB_PATH) DLT_LANDING_PATH=$(CWE_LANDING_PATH) \
		$(UV) run $(UV_ENV_FILE) \
		sqlfluff fix $(SQLFLUFF_PATHS)

reporting-ddl:
	PYTHONPATH=$(abspath airflow/dags) $(UV) run python \
		-m reporting_ddl --database $(CWE_DATABASE)

test-dags: setup-airflow
	$(AIRFLOW_ENV) $(UV) run --project $(AIRFLOW_PROJECT_DIR) \
		$(UV_ENV_FILE) airflow dags list-import-errors

check: lock-check lint typecheck coverage test-dags dbt-conventions

ci: check
