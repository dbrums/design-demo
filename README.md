# CWE Class C pipeline POC

This repository demonstrates a complete local pipeline in which:

- pipeline-specific dlt code loads the current MITRE CWE API version natively
  into an isolated candidate DuckDB;
- common code commits the complete, checksummed candidate DuckDB to Oracle;
- common code promotes the candidate only after the Oracle commit and validates
  both the database and native dlt state before acceptance;
- dbt builds and tests reporting tables in DuckDB;
- a successful build becomes a checksummed, read-only DuckDB release;
- the release is loaded into versioned Oracle reporting tables; and
- one Oracle transaction activates the complete reporting release.

CWE is treated as a Class C source because MITRE replaces the prior API version
when a new version is published. The committed Oracle DuckDB snapshot and dlt
state are therefore the recovery copy; all local DuckDB files are replaceable.

## Repository layout

```text
airflow/dags/
├── main/cwe/cwe_ingest.py       # Airflow orchestration only
└── support/
    ├── common/                  # reusable Class C, control, release, publication code
    └── cwe/
        ├── ingest.py            # CWE-specific dlt source and DuckDB entrypoint
        └── dbt/                 # CWE-specific dbt project
oracle/init/                     # Oracle schemas, generic tables, and migrations
runtime/source/cwe.duckdb        # accepted native dlt database (ignored)
runtime/dlt-state/cwe.tar        # accepted native dlt pipeline state (ignored)
runtime/build/cwe.duckdb         # disposable dbt build database (ignored)
runtime/releases/cwe_reporting/  # immutable release artifacts (ignored)
```

Oracle uses exactly these schema names:

- `control`: `source_checkpoint`, `release_registry`, and
  `active_reporting_release`;
- `landing`: generic `source_batch` metadata and checksummed DuckDB snapshots;
- `reporting`: versioned tables plus stable consumer views.

Names are not prefixed with `CWE_`, so the schemas can support additional
pipelines later.

`DURABLE_STORE_TYPE=oracle` selects the current durable backend. The common
code targets a small storage protocol rather than Oracle directly. A future
NAS/NFS or on-premises S3-compatible backend can therefore replace Oracle
durability without changing pipeline-specific dlt, dbt, or DAG code. The
decision and tradeoffs are recorded in
[`docs/adr/0002-staged-duckdb-snapshots.md`](docs/adr/0002-staged-duckdb-snapshots.md).

## Pipeline developer contract

A pipeline developer supplies three things:

1. a dlt entrypoint under `support/<pipeline>/ingest.py` that accepts a target
   DuckDB path and dlt pipelines directory;
2. a dbt project under `support/<pipeline>/dbt`; and
3. a DAG containing a small `PipelineSpec` dictionary.

The dlt entrypoint owns the source, destination, dispositions, keys, nesting,
schema contracts, and every other dlt setting. It knows only that its target is
DuckDB. The reusable task builder in `support/common/airflow_tasks.py` owns
candidate creation, backup, recovery, promotion, controls, release creation,
Oracle publication, and activation. Pipeline ingest code does not import
Oracle, Airflow, or control code.

## Direct DuckDB development

Developers can run the same dlt entrypoint and dbt project directly against
DuckDB:

```bash
make dev-pipeline
```

This runs `support.cwe.ingest:run_ingest` directly into the `raw` DuckDB schema
in `runtime/build/cwe-development.duckdb` and then executes
`dbt build --selector cwe_reporting`. It does not connect to Oracle, create
control records, create a release, publish, or activate reporting tables. It is
an iteration workflow, not a Class C production execution.

The target is configurable for another pipeline through `DEV_INGEST_CALLABLE`,
`DEV_DBT_SELECTOR`, `DBT_PROJECT_DIR`, `DBT_TARGET`, and `DEV_DUCKDB_PATH`.

## Python environments

The repository intentionally uses two independent virtual environments:

- `.venv` contains dlt, dbt, DuckDB, Oracle's Python driver, and development
  tools;
- `airflow/.venv` contains Airflow only.

Create both from the repository root:

```bash
make setup
make setup-airflow
```

Airflow's dlt and lifecycle tasks use `task.external_python` to run `.venv`.
The dbt build uses `task.bash` and `.venv/bin/dbt`. The Airflow environment
does not need the data-pipeline dependencies.

## Local configuration

Create the ignored local environment file and replace all example passwords:

```bash
cp .env.example .env
```

Docker Compose and the Makefile read `.env`. If you run Python or Airflow
commands without Make, export it into that shell first:

```bash
set -a
source .env
set +a
```

The credentials are for local development only. Do not reuse them in a
deployed environment.

## Start Oracle and Airflow

Start the pinned Oracle Free container and wait for its health check:

```bash
make oracle-up
```

On the first start, `oracle/init/01-create-schemas.sh` creates the three schemas
and their generic objects. Reporting tables and views are created from the dbt
release manifest at publication time; they are not duplicated in bootstrap SQL.
The named Docker volume preserves Oracle data across `make oracle-down` and
subsequent starts.

If the Oracle volume predates the current schema, apply the idempotent migration
after the container is healthy:

```bash
make oracle-migrate
```

Then start local Airflow in the foreground:

```bash
make airflow-up
```

Open <http://localhost:8080>, sign in as `admin`, and trigger `cwe_ingest`.
The generated password is printed during startup and can also be read with:

```bash
make airflow-password
```

The DAG executes these ordered boundaries:

1. `capture_and_accept`: seed an isolated candidate from the last accepted
   source database and dlt state, run the pipeline's native dlt entrypoint,
   checkpoint and archive both, commit both artifacts and their manifest to
   Oracle, promote them to the accepted local paths, and mark the batch
   `ACCEPTED`;
2. `prepare_release`: verify the exact accepted source checksum, record its
   release identity in Oracle, and copy it to a disposable dbt build database;
3. `transform`: run `dbt build --selector cwe_reporting`;
4. `freeze_release`: copy only reporting tables to an immutable DuckDB release;
5. `publish`: load and validate versioned Oracle reporting rows; and
6. `activate`: atomically change the stable reporting views to the new release.

Each file promotion uses an atomic rename. Because the DuckDB file and dlt state
archive are two files, their pair is not a filesystem transaction; control state
does not advance to `ACCEPTED` until both validate. A crash between renames is
reconciled from the committed Oracle snapshot on retry. If a retry begins after
the Oracle commit, common code restores the committed artifacts instead of
rereading the source. Retries reuse deterministic batch and release IDs, and a
frozen release manifest is anchored in Oracle so a local manifest cannot redirect
publication. Publication rows remain hidden from stable views until validation
and activation complete.

### Explicit durability window

This POC deliberately accepts a durability window during native dlt execution.
The source has been read, and the candidate exists only on local disk, until dlt
finishes and the complete candidate DuckDB is committed to Oracle. A machine or
disk failure in that interval can require rereading the source. If the source
changes before the retry, the exact attempted batch may be unrecoverable.

The window preserves an important property: dlt itself applies every source,
resource, schema, disposition, merge, and destination configuration. Common
code never reconstructs records or substitutes its own dlt resource settings.
The path to remove this window is documented below and in ADR 0002.

Manifest inspection, Oracle BLOB upload and restoration, and Oracle reporting
publication use bounded chunks or batches. The defaults are:

- `ORACLE_BLOB_TRANSFER_BYTES=4194304`: an approximately 4 MiB target, rounded
  to a multiple of the LOB chunk size reported by Oracle;
- `ORACLE_REPORTING_BATCH_ROWS=1000`: maximum Oracle publication rows per
  batch;
- `ORACLE_REPORTING_BATCH_BYTES=16777216`: estimated 16 MiB maximum publication
  payload per batch.

The entire candidate DuckDB plus its native dlt state is currently retained as
one durable snapshot per accepted batch. No automatic retention deletion is
implemented: removing an accepted snapshot can destroy the only exact recovery
copy of a Class C source. Establish a retention policy and protect the current
accepted batch before adding cleanup. Tune BLOB and reporting batch sizes with
representative payloads rather than the small CWE dataset.

### Paths beyond the POC

The strict Class C upgrade is to journal dlt's native extract/load package in
Oracle before dlt loads the candidate. After a complete DuckDB snapshot is
committed, that temporary journal can be removed. This closes the extraction-to-
backup window without translating records or overriding dlt semantics.

Enterprise NAS/NFS or an on-premises S3-compatible store can later implement
the same durable-store interface. NAS/NFS can offer copy-on-write clones and
filesystem snapshots; object storage can retain immutable candidate databases
and native dlt packages without Oracle BLOB overhead. Pipeline-specific dlt,
dbt, and DAG code should not change for either migration.

## DuckDB ownership and serialization

This POC uses one accepted DuckDB and one disposable build DuckDB for the CWE
pipeline, not files shared by all DAGs. The DAG has `max_active_runs=1`, and
every DuckDB-writing task is ordered within that single DAG. There is therefore
no `duckdb_writer` pool yet.

Add a CWE-specific one-slot pool such as `duckdb_cwe_writer` if another DAG or
maintenance workflow is later allowed to write `runtime/build/cwe.duckdb`.

## Inspect data

With the DuckDB CLI installed separately:

```bash
duckdb runtime/source/cwe.duckdb
```

Then, for example:

```sql
show all tables;
select * from raw.version;
select count(*) from raw.weakness;
```

The Python package does not require the CLI. You can inspect the same file with
Python, a database IDE with DuckDB support, or a notebook. Do not open a
write-capable connection while Airflow or dbt is writing the file.

Useful service commands are:

```bash
make oracle-status
make oracle-logs
make oracle-down
make airflow-dags
```

## Corporate proxy

Export proxy variables before dependency installation or Airflow startup.
External Python and Bash tasks inherit them:

```bash
export HTTP_PROXY="http://proxy.company.com:8080"
export HTTPS_PROXY="$HTTP_PROXY"
export NO_PROXY="localhost,127.0.0.1"

make setup
make setup-airflow
make oracle-up
make airflow-up
```

If the company proxy intercepts TLS, install the corporate CA using your
organization's approved Python, Docker, and operating-system process rather
than disabling certificate verification.

## Validation

Run the local checks with:

```bash
make check
```

The repository's standalone Airflow setup and development passwords are for a
local POC, not a production deployment. Oracle integration and recovery drills
must also be run against a disposable Oracle instance before deploying schema
migrations or lifecycle changes.
