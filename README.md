# CWE API pipeline

This repository keeps Airflow DAG definitions separate from their supporting
project code:

```text
airflow/
├── dags/
│   ├── main/cwe/cwe_ingest.py
│   └── support/cwe/
│       ├── ingest.py
│       └── dbt/
└── pyproject.toml
```

Airflow ignores `dags/support/` during DAG discovery. The `cwe_ingest` DAG in
`dags/main/` invokes the support code explicitly.

## Python environments

The repository uses two independent virtual environments:

- `.venv` contains dlt, dbt, DuckDB, and the project development tools.
- `airflow/.venv` contains Airflow only.

Create both environments from the repository root:

```bash
make setup
make setup-airflow
```

The DAG's dlt task uses `task.external_python` with `.venv/bin/python`. Its dbt
task uses `.venv/bin/dbt`. Airflow itself does not need the dlt, dbt, or
DuckDB packages installed.

## Run Airflow locally

Start Airflow in the foreground:

```bash
make airflow-up
```

Wait for `Airflow is ready`, then open <http://localhost:8080>. Sign in as
`admin`; the generated password appears in the startup output and can also be
read from another terminal with:

```bash
make airflow-password
```

Press Ctrl+C in the Airflow terminal to stop it. Runtime metadata is retained
under `airflow/.airflow-home/` and is ignored by Git.

To list the discovered DAGs:

```bash
make airflow-dags
```

Trigger `cwe_ingest` from the UI. It runs these tasks in sequence:

1. Load the MITRE CWE API into the `landing` schema in `cwe.duckdb`.
2. Run `dbt deps` and `dbt build` against the same DuckDB file.

The DAG defaults to the repository root, `.venv`, and `cwe.duckdb`. A deployed
Airflow environment can override those locations with `CWE_PROJECT_ROOT`,
`CWE_VENV`, and `CWE_DATABASE`.

## Corporate proxy

Export proxy variables before creating either environment or starting
Airflow. Child tasks inherit them:

```bash
export HTTP_PROXY="http://proxy.company.com:8080"
export HTTPS_PROXY="$HTTP_PROXY"
export NO_PROXY="localhost,127.0.0.1"

make setup
make setup-airflow
make airflow-up
```

This standalone Airflow configuration is intended for local DAG development,
not production deployment.
