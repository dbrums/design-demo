# CWE dlt, DuckDB, dbt, and Oracle POC

This repository demonstrates a portable on-premises ELT flow:

```text
CWE API -> dlt -> gzip JSONL landing files
                         |
                         +-> DuckDB/dbt -> DuckDB reporting -> Oracle reporting
```

The landing filesystem is the durable source of truth. It can be a local directory,
an NFS mount, or an S3-compatible object store. DuckDB is the transformation workspace,
and Oracle is the final reporting layer. The current CWE tables can be rebuilt from
landing; future stateful dbt projects own their state backup/reconstruction procedures.

The production DAG has three sequential tasks:

1. Run the pipeline-owned dlt source against the filesystem destination.
2. Run `dbt build`; Airflow supplies completed load IDs as `load_selection`,
   and DuckDB reads it directly from the landing files before materializing staging
   and reporting tables.
3. Replace the Oracle reporting tables in one transaction.

Airflow supplies task status, retries, and logs. dlt's filesystem `_dlt_loads` files
identify completed loads, so the POC does not add another ingestion control table.
Direct dbt runs default to the newest completed load.

## Repository layout

```text
airflow/dags/
├── main/cwe/cwe_ingest.py       # three-task Airflow DAG
└── support/
    ├── common/
    │   ├── airflow_tasks.py     # reusable task chain
    │   ├── ingestion.py         # supplies the dlt filesystem destination
    │   ├── oracle.py            # reporting connection settings
    │   └── reporting.py         # transactional reporting refresh
    └── cwe/
        ├── ingest.py            # CWE-specific append-only dlt source
        └── dbt/                 # CWE-specific dbt project
oracle/init/                     # Oracle reporting user
reporting_ddl.py                 # read-only Oracle DDL generator
runtime/landing/cwe/             # local durable landing (ignored)
runtime/cwe.duckdb               # rebuildable dbt workspace (ignored)
runtime/dlt/cwe_api/             # dlt working state (ignored)
runtime/dbt/cwe_ingest/          # attempt-scoped dbt artifacts and logs (ignored)
```

## Pipeline developer contract

A pipeline developer supplies:

1. a normal dlt source and an entrypoint accepting a destination, dataset name, and
   pipeline working directory;
2. a dbt project that interprets the landing history and produces final models in the
   DuckDB `reporting` schema; and
3. a small DAG configuration dictionary.

Common code constructs the filesystem destination. Pipeline code does not know whether
landing is local, NFS, or S3-compatible storage.

For immutable source history, resources use `write_disposition="append"`. dlt adds
`_dlt_load_id` to top-level rows and writes completed packages under `_dlt_loads`.
dbt filters rows through those markers and owns snapshot selection, deduplication,
merge, and deletion semantics. For CWE, every extraction is a complete snapshot, so
dbt selects the newest completed load.

Keep pipeline code ordinary: dlt owns ingestion and its working state, dbt owns SQL,
selection, materializations, and tests, and Airflow owns scheduling, dependencies,
retries, and logs. Append-only landing and pipeline-specific retry/replay procedures
are documented policies, not a common-code enforcement framework. The existing
task chain is a convenience, not a requirement to restrict dlt/dbt features.

The plain-file filesystem destination implements `append` and `replace`; `merge` falls
back to append. Pipelines needing current-state merge behavior implement it in dbt
staging or adopt a transactional table format such as Delta or Iceberg.

## Python environments

The repository uses two independent virtual environments:

- `.venv` contains dlt filesystem/S3 support, dbt, DuckDB, Pandas, Oracle's Python
  driver, and development tools.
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

## Landing storage

Local development defaults to:

```text
runtime/landing/cwe/
├── _dlt_loads/
├── _dlt_pipeline_state/
├── _dlt_version/
├── category/
├── version/
├── view/
└── weakness/
```

Resource data is gzip-compressed JSONL. The default layout is:

```text
{table_name}/load_date={YYYY}-{MM}-{DD}/load_id={load_id}/{file_id}.{ext}
```

The current common helper sets `load_date` from the UTC ingestion-attempt start.
Both it and `load_id` are Hive partition columns, allowing DuckDB to skip unrelated
landing partitions when a model supplies partition predicates. dlt's internal
`_dlt_loads` completion markers retain their fixed flat layout. dbt uses `inserted_at`
to order completed loads and check freshness, not to infer their data partition dates.

Set the landing root without changing pipeline code:

```bash
# Local filesystem
export CWE_LANDING_URL=/var/lib/data-platform/landing

# NFS mounted on the Airflow worker
export CWE_LANDING_URL=/mnt/enterprise-nfs/landing

# Future S3-compatible storage
export CWE_LANDING_URL=s3://data-platform/landing
```

S3 also requires the endpoint and credentials expected by `s3fs`/`fsspec`. DuckDB
must receive corresponding S3/httpfs settings before dbt reads the same URLs.

The local default is persistent between runs but is not resilient to machine or disk
loss. Back it up until NFS is available.

## Run the Airflow pipeline

Start Oracle and Airflow:

```bash
make oracle-up
make airflow-up
```

Open <http://localhost:8080>, sign in as `admin`, and trigger `cwe_ingest`.

Oracle is required only for the publication task. Ingest and dbt can be run without
Oracle.

Fresh Oracle volumes create the reporting user and tables from `oracle/init`. To
upgrade an existing local volume after pulling a reporting-schema change, apply the
checked-in migration once:

```bash
make oracle-migrate
```

## dbt data flow

The dbt sources use `external_location` expressions that compile to Hive-aware DuckDB
`read_json_auto` calls over the landing folders. In Airflow, each pipeline's
`multiple_load_policy=last|all_returned` converts the ingest task's completed load IDs
into a `load_selection` with `mode: load_ids`: `last` selects only the last returned
ID, while `all_returned` selects every ID returned by that ingestion. These are the
only supported ingestion policies; `all` is rejected. For all retained landing
history, use dbt's separate `load_selection: {mode: all}`.

Staging models and source completeness tests compile the selected load IDs into
literal Hive partition predicates, without assuming all files share the attempt or
completion date. A direct dbt
invocation without `load_selection` uses the `selected_load` macro to find the newest
`_dlt_loads` marker with `status = 0`.

Each staging model materializes its selected file rows in DuckDB. Downstream reporting
models query DuckDB tables only. If the DuckDB file is missing, `dbt build` recreates
it from landing. Airflow first checks freshness of the completed-load markers, then
runs the build and generates the dbt catalog. Each Airflow run retains its manifest,
build results, catalog, and freshness artifacts under
`runtime/dbt/<dag_id>/<run_id>/transform_try_<n>/artifacts/` for longer-term
storage. dbt's log for the attempt is retained alongside them under `logs/`.
Attempt-specific directories prevent a transform retry from overwriting the prior
attempt's artifacts or log.

## Run ingest and dbt directly

Run the same CWE source against local file landing:

```bash
PYTHONPATH=airflow/dags uv run python airflow/dags/support/cwe/ingest.py \
  --landing-url runtime/landing \
  --dataset-name cwe \
  --pipelines-dir runtime/dlt
```

Then build DuckDB from those files:

```bash
make dbt-run
make dbt-test
```

Those commands select the latest completed load. To build a particular load instead:

```bash
make dbt-build \
  DBT_VARS='{"load_selection":{"mode":"exact","load_date":"2026-11-12","load_id":"1794526303.842299"}}'
```

The dbt load-selection macro also supports date ranges, explicit sets of load IDs,
all retained history, and loads after a high-water mark. For example:

```bash
# Materialize version rows from an inclusive date range
make dbt-run DBT_SELECT=stg_version \
  DBT_VARS='{"load_selection":{"mode":"date_range","start_date":"2026-11-01","end_date":"2026-11-30"}}'

# Materialize version rows after an exclusive dlt load high-water mark
make dbt-run DBT_SELECT=stg_version \
  DBT_VARS='{"load_selection":{"mode":"after","load_date":"2026-11-12","load_id":"1794524485.279853"}}'
```

All selection modes ignore loads without a successful dlt completion marker. The
current CWE reporting product represents one snapshot, so normal CWE runs should
continue to use latest or exact selection. Multi-load modes are intended for models
that explicitly implement history, incremental, or SCD2 semantics. See the dbt
project README for the complete variable contract.

## Reporting publication

Reporting models opt into Oracle publication with `config.meta.publish`. The generic
publisher reads that allowlist from the retained dbt manifest, verifies in
`run_results.json` that every selected model succeeded in the same build, validates
that each Oracle table and its columns already exist, then replaces all selected
reporting data in one Oracle transaction. Unmarked DuckDB tables are not published.
The publisher never executes DDL.

Airflow is the execution-history authority: its task instances retain attempts and
outcomes, the ingest XCom contains the returned dlt load IDs, and its logs cover dlt,
dbt, and Oracle publication. Native dbt artifacts and `dbt.log` are retained per
transform attempt; no separate run receipt duplicates those records.

DuckDB remains a shared mutable workspace. Airflow's task dependencies prevent
publication after a failed transform, and the transform XCom identifies the exact dbt
artifacts used by publication. Retrying `publish` alone is permitted only while that
transform's database output is unchanged. After any later write, including a failed
transform, publish-only replay is unsupported. This restriction is enforced through
the [recovery runbook](docs/operations/pipeline-recovery.md), without a generation
guard. After exhausted publication retries, hold later writes until that publication
is recovered or explicitly abandoned. Stateful transforms require their own tested
recovery procedure before transform and publication can be rerun together.

The [shared publisher plan](docs/plans/shared-publisher.md) describes the proposed
addition of append and set-based merge, including large-dataset batching, Oracle
staging/schema preparation, tests, and operational retry guidance. Only replace is
implemented today; the plan does not add a dlt/dbt policy-enforcement framework.

The [review follow-up plan](docs/plans/pipeline-review-follow-up.md) records the
implemented partition-date fix and `all_returned` rename. Remaining work covers
separate freshness/build/docs tasks, pipeline-owned selection and no-data handling,
per-task retries, and merge staging ownership. It also proposes one DAG with
normal/replay modes, explicit full-history replay, and native backfills for genuinely
time-partitioned pipelines. Only section 1 is implemented. Freshness, build, and docs
currently still share the transform task, and the DAG has no replay parameters yet.

Published SQL models use enforced dbt contracts so a column name or type mismatch
fails during the dbt build, before Oracle publication. The Pandas reporting model has
declared column metadata but is not contract-enforced because it is a Python model.

Generate reviewed Oracle `CREATE TABLE` statements from the DuckDB reporting schema:

```bash
make reporting-ddl
```

The generator prints SQL to standard output. It can also write a file explicitly:

```bash
uv run python -m reporting_ddl \
  --database runtime/cwe.duckdb \
  --output /tmp/reporting-tables.sql
```

DDL must be reviewed and deployed separately through the normal change process.

## Accepted POC tradeoffs

- Landing history grows until a retention policy removes it.
- Per-run dbt artifacts grow until a retention policy removes them.
- CWE staging performs a full latest-snapshot file scan. Larger incremental sources
  should use incremental dbt staging models and process only new load IDs.
- Plain filesystem `merge` lands additional files; dbt must interpret merge keys and
  deletion semantics.
- `replace` removes older table files and therefore does not retain immutable history.
- Reporting history and rollback are not provided. Publication transactionally
  replaces current reporting contents.
- Breaking Oracle reporting-column changes require an explicit migration.
- Removing a dbt reporting model does not automatically drop its old Oracle table.

## Corporate proxy

Export proxy variables before dependency installation or access to external services:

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
