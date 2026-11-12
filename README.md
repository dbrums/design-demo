# CWE dlt, DuckDB, dbt, and Oracle POC

This repository demonstrates a simple on-premises landing and transformation flow:

```text
CWE API -> dlt -> Oracle landing (append-only)
                         |
                         +-> DuckDB/oracle_scanner -> dbt -> DuckDB reporting
                                                           |
                                                           +-> Oracle reporting
```

Oracle landing is the durable source of truth. DuckDB is a rebuildable transformation
workspace and is not backed up. The production DAG has three sequential tasks:

1. Run the pipeline-owned dlt source against Oracle landing.
2. Run `dbt build`; dbt reads the newest completed dlt load from Oracle and
   materializes staging and reporting tables in DuckDB.
3. Replace the Oracle reporting tables in one transaction.

Airflow supplies task status, retries, and logs. dlt's `_dlt_loads` table identifies
completed loads, so the POC does not add another ingestion control table.

## Repository layout

```text
airflow/dags/
├── main/cwe/cwe_ingest.py       # three-task Airflow DAG
└── support/
    ├── common/
    │   ├── airflow_tasks.py     # reusable task chain
    │   ├── ingestion.py         # supplies the Oracle dlt destination
    │   ├── oracle.py            # Oracle settings and connections
    │   └── reporting.py         # transactional reporting refresh
    └── cwe/
        ├── ingest.py            # CWE-specific append-only dlt source
        └── dbt/                 # CWE-specific dbt project
oracle/init/                     # landing and reporting users
runtime/cwe.duckdb               # rebuildable dbt workspace (ignored)
runtime/dlt-pipelines-oracle/    # Oracle-target dlt working directory (ignored)
```

## Pipeline developer contract

A pipeline developer supplies:

1. a normal dlt source and an entrypoint accepting a destination, dataset name, and
   pipeline working directory;
2. a dbt project that interprets the immutable landing history and produces final
   models in the DuckDB `reporting` schema; and
3. a small DAG configuration dictionary.

Production landing resources use `write_disposition="append"`. dlt adds a
`_dlt_load_id` to top-level rows and records completed packages in `_dlt_loads`. dbt
filters to completed loads and owns snapshot selection, deduplication, or merge logic.
For CWE, every API response is a complete snapshot, so dbt selects the newest completed
load.

Common code owns Oracle credentials and destination construction. The CWE source does
not contain Oracle-specific code.

## Python environments

The repository uses two independent virtual environments:

- `.venv` contains dlt, SQLAlchemy, dbt, DuckDB, Pandas, Oracle's Python driver, and
  development tools.
- `airflow/.venv` contains Airflow only.

Create both from the repository root:

```bash
make setup
make setup-airflow
```

Copy the local configuration and choose new passwords before starting Oracle:

```bash
cp .env.example .env
```

## Run the Airflow pipeline

Start Oracle and Airflow:

```bash
make oracle-up
make airflow-up
```

Open <http://localhost:8080>, sign in as `admin`, and trigger `cwe_ingest`.

The dbt profile installs the community `oracle_scanner` extension. It speaks Oracle's
network protocol directly, so the host does not need Oracle Instant Client. In a
restricted environment, mirror and preinstall the version-matched signed extension
instead of allowing runtime downloads.

An Oracle volume created by an older revision may still contain
`landing.duckdb_backup`. It is unused and can be left in place. A completely clean local
database can be recreated with `docker compose down -v` followed by `make oracle-up`.
The `-v` option permanently deletes the local Oracle volume and all of its data.

## dbt data flow

The dbt source points to the attached `oracle_landing.main` catalog; the attachment
connects as the Oracle `landing` user, so that catalog exposes its schema. The
ephemeral `current_cwe_load` model selects the newest row in `_dlt_loads` with
`status = 0`. Source completeness tests and staging models reuse that selector as an
inline CTE; it is not persisted as a DuckDB table. Each staging model materializes its
selected Oracle rows locally, so downstream reporting models query DuckDB only.

If the DuckDB file is missing, `dbt build` recreates it from Oracle landing. A failed
dlt package may leave partial Oracle rows, but those rows are ignored because their
load ID is not recorded as completed in `_dlt_loads`.

## Run the dlt source directly

For fast source development, run the same CWE source directly against a local DuckDB:

```bash
PYTHONPATH=airflow/dags uv run python airflow/dags/support/cwe/ingest.py \
  --database runtime/cwe.duckdb \
  --pipelines-dir runtime/dlt-pipelines-local
```

This does not write Oracle or publish reporting data. The production dbt project reads
Oracle landing, so use `make dbt-run` after an Oracle ingest when testing the complete
flow.

## Reporting publication

The generic publisher discovers every DuckDB table in the `reporting` schema, validates
that its Oracle table and columns already exist, and replaces all reporting data in one
Oracle transaction. It never executes DDL. The Oracle scanner is used for landing reads
only; publication uses `python-oracledb` to preserve atomic multi-table replacement.

Generate reviewed Oracle `CREATE TABLE` statements from the current DuckDB reporting
schema without connecting to Oracle:

```bash
make reporting-ddl
```

The generator prints SQL to standard output. It can also write a file explicitly:

```bash
PYTHONPATH=airflow/dags uv run python -m support.common.reporting_ddl \
  --database runtime/cwe.duckdb \
  --output /tmp/reporting-tables.sql
```

DDL must be reviewed and deployed separately through the normal change process before
the pipeline publishes a new table or column.

## Accepted POC tradeoffs

- Oracle landing grows with every accepted source snapshot; retention is not yet
  automated.
- CWE staging performs a full latest-snapshot read. Larger incremental sources should
  use incremental dbt staging models.
- Orphan rows from permanently aborted dlt packages are ignored but not automatically
  deleted.
- Reporting history and rollback are not provided. A successful publication replaces
  current reporting contents transactionally.
- Breaking Oracle column-type changes require an explicit migration.
- Removing a dbt reporting model does not automatically drop its old Oracle table.
- `oracle_scanner` is a community extension and must be version-pinned and qualified
  before production use.

## Corporate proxy

Export proxy variables before dependency or extension installation. External Python
and Bash tasks inherit them:

```bash
export HTTP_PROXY="http://proxy.company.com:8080"
export HTTPS_PROXY="$HTTP_PROXY"
export NO_PROXY="localhost,127.0.0.1"
```

## Useful commands

```bash
make dbt-parse
make dbt-run
make dbt-test
make reporting-ddl
make check
make airflow-dags
make airflow-password
make oracle-status
make oracle-logs
make oracle-down
```
