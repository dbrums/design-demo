# CWE dlt, DuckDB, dbt, and Oracle POC

This repository demonstrates a deliberately simple sequential pipeline:

```text
CWE API -> dlt -> DuckDB -> backup store (Oracle or filesystem/NFS)
                     |
                     +-> dbt -> DuckDB reporting schema -> Oracle reporting tables
```

The production DAG has four tasks:

1. Run the pipeline-owned dlt entrypoint directly against one persistent DuckDB.
2. Save the complete DuckDB file through the configured durable backup store.
3. Run `dbt build` against the same DuckDB.
4. Replace the Oracle reporting tables in one transaction.

Airflow supplies task status, retries, and logs. There are no custom control tables,
candidate databases, release manifests, immutable local releases, or activation
pointers. The DAG has `max_active_runs=1`, and this POC assumes it is the only process
that writes the DuckDB file.

## Repository layout

```text
airflow/dags/
├── main/cwe/cwe_ingest.py       # four-task Airflow DAG
└── support/
    ├── common/
    │   ├── airflow_tasks.py     # reusable task chain
    │   ├── backup.py            # DuckDB snapshot creation and validation
    │   ├── backup_store.py      # Oracle and filesystem/NFS persistence
    │   ├── ingestion.py         # invokes a pipeline-owned dlt entrypoint
    │   ├── oracle.py            # Oracle settings and connections
    │   └── reporting.py         # transactional reporting refresh
    └── cwe/
        ├── ingest.py            # CWE-specific dlt source
        └── dbt/                 # CWE-specific dbt project
oracle/init/                     # landing and reporting schemas
runtime/cwe.duckdb               # pipeline DuckDB file (ignored)
runtime/dlt-pipelines/           # local dlt working directory (ignored)
```

By default, the `landing.duckdb_backup` table retains complete DuckDB files keyed by
source and Airflow run ID. The `reporting` schema contains the current reporting
tables.

## Pipeline developer contract

A pipeline developer supplies:

1. a normal dlt entrypoint accepting `database_path` and `pipelines_dir`;
2. a dbt project whose final models are materialized in the DuckDB `reporting`
   schema; and
3. a small DAG configuration dictionary.

The dlt entrypoint owns source configuration, write disposition, primary keys,
incremental state, nesting, schema contracts, and all other dlt behavior. Common code
does not reconstruct resources or records.

dlt stores synchronized source state and schemas in its destination tables. A complete
DuckDB backup therefore contains the normal state needed to continue append,
incremental, and merge pipelines even if the local dlt working directory is lost.

## Python environments

The repository uses two independent virtual environments:

- `.venv` contains dlt, dbt, DuckDB, Pandas, Oracle's Python driver, and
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

The ingest task restores the newest configured backup only when the local DuckDB file
is missing. After dlt succeeds, the backup task checkpoints and saves the complete
file. The dbt task then transforms that same file. Finally, reporting publication
performs all deletes and inserts in one Oracle transaction; readers continue seeing
the prior committed data if publication fails.

### Backup stores

Oracle remains the default backup store:

```text
BACKUP_STORE=oracle
```

For a local directory or mounted NFS share, configure:

```text
BACKUP_STORE=filesystem
BACKUP_FILESYSTEM_ROOT=/mnt/durable-backups
```

The filesystem store writes each snapshot under a source-specific directory and
atomically updates `latest.json` only after the snapshot and metadata are durable.
DuckDB checkpointing and validation remain independent of the selected store.

### Existing local Oracle volumes

The simplified schema is not compatible with the earlier control/release schema.
For an existing POC volume, run `make oracle-migrate` to add the backup table and remove
the four legacy CWE reporting views. The old versioned tables remain but are unused.

For a completely clean local database, `docker compose down -v` followed by
`make oracle-up` recreates Oracle. **The `-v` option permanently deletes the local
Oracle volume and all data in it.**

## Run dlt directly during development

There is no separate development framework. Run the pipeline-owned script directly:

```bash
PYTHONPATH=airflow/dags uv run python airflow/dags/support/cwe/ingest.py \
  --database runtime/cwe.duckdb \
  --pipelines-dir runtime/dlt-pipelines
```

Run dbt separately when needed:

```bash
make dbt-run
make dbt-test
```

These commands do not back up to Oracle or publish reporting data.

## Recovery and accepted tradeoffs

- Every successful backup is retained; no automatic retention policy is implemented.
- If the local DuckDB is deleted, the next DAG run restores the newest configured
  backup.
- A machine failure after dlt completes but before backup finishes can lose that run.
- A failed dlt run relies on dlt's normal retry behavior. For an explicit rollback, an
  operator may remove both the local database and its dlt working directory; the next
  run restores the newest durable database and dlt reconstructs its synchronized state.
- Reporting history and rollback are not provided. A successful publication replaces
  the current reporting contents transactionally.
- Breaking Oracle column-type changes require an explicit migration.
- Removing a dbt reporting model does not automatically drop its old Oracle table.

These are intentional POC constraints. More elaborate control or release machinery
should be added only when a demonstrated production requirement calls for it.

## Corporate proxy

Export proxy variables before dependency installation or service startup. External
Python and Bash tasks inherit them:

```bash
export HTTP_PROXY="http://proxy.company.com:8080"
export HTTPS_PROXY="$HTTP_PROXY"
export NO_PROXY="localhost,127.0.0.1"
```

## Useful commands

```bash
make check
make airflow-dags
make airflow-password
make oracle-status
make oracle-logs
make oracle-down
```
