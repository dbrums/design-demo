# CWE dlt, DuckDB, dbt, and Oracle POC

For the rationale, benefits, limitations, and rollout strategy, see the
[management brief](docs/architecture/pipeline-design-management-brief.md) or the
[original detailed summary](docs/architecture/pipeline-design-management-summary.md).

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

Normal DAG runs perform four stages, with small native Airflow control-flow tasks:

1. Run the pipeline-owned dlt source against the filesystem destination.
2. Run `dbt source freshness` for all configured source checks.
3. Run `dbt build`; Airflow supplies completed load IDs as `load_selection`,
   and DuckDB reads it directly from the landing files before materializing staging
   and reporting tables.
4. Replace the Oracle reporting tables in one transaction.

Manual replay bypasses ingestion and freshness, builds from an explicit retained-input
selection, and publishes after a successful dbt build. Use `"publish": false` for a
build-only replay. Successful incremental ingestion with no new package still checks
freshness, then skips build and publication. CWE's snapshot entrypoint requires a load
package.

Airflow supplies task status, retries, and logs. dlt's filesystem `_dlt_loads` files
identify completed loads, so the POC does not add another ingestion control table.
Direct dbt runs default to the newest completed load.

## Repository layout

```text
airflow/dags/
├── main/cwe/cwe_ingest.py       # normal/replay Airflow DAG
└── support/
    ├── common/
    │   ├── airflow_tasks.py     # independent ingest/dbt/publish tasks
    │   ├── pipeline.py          # optional standard task wiring
    │   ├── ingestion.py         # supplies the dlt filesystem destination
    │   ├── oracle.py            # reporting connection settings
    │   └── reporting.py         # transactional replace/append/merge publication
    └── cwe/
        ├── ingest.py            # CWE-specific append-only dlt source
        └── dbt/                 # CWE-specific dbt project
oracle/init/                     # Oracle reporting user
reporting_ddl.py                 # read-only Oracle DDL generator
data_lake/landing/cwe/             # local durable landing (ignored)
data_lake/cwe.duckdb               # rebuildable dbt workspace (ignored)
data_lake/dlt/cwe_api/             # dlt working state (ignored)
data_lake/dbt/cwe_ingest/          # attempt-scoped dbt artifacts and logs (ignored)
```

## Pipeline developer contract

A pipeline developer supplies:

1. a normal dlt source and an entrypoint accepting a destination, dataset name, and
   pipeline working directory;
2. a dbt project that interprets the landing history and produces final models in the
   DuckDB `reporting` schema; and
3. a DAG that assembles the reusable tasks, optionally using the `build_pipeline`
   convenience function with keyword-only configuration arguments.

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

`support/common/airflow_tasks.py` exports independent `ingest`, `dbt`, and `publish`
TaskFlow tasks with explicit arguments. They do not accept a pipeline spec or impose
task ordering, input selection, or replay policy. Configure their native operator
settings with `.override()`; external-Python tasks require `.override(python=...)`.
Other pipelines can define their own configuration and task graphs without using
the standard builder.

`support/common/pipeline.py` owns the optional standard normal/replay composition.
Its `build_pipeline` function takes explicit keyword-only arguments, not a spec
object. Shared dbt options are grouped locally and forwarded with `**dbt_options`
where they are reused. External-Python tasks also receive ordinary arguments.
The builder accepts `dbt_target` (default `dev`), ordinary project `dbt_vars`, and an optional
`dbt_selector`; without a selector, dbt builds the project's full graph. The standard
composition's transform input selection updates only the `ingest_source` entry in
`dbt_vars.load_selection`, preserving other sources' configured windows.
Freshness receives the base `dbt_vars` unchanged; configure filters in dbt sources,
using `var(...)` to reference those variables when needed. CWE exposes the
target through `CWE_DBT_TARGET`. Each dbt project validates its own selection fields.

The builder returns native operator handles keyed by task ID. Inside the DAG,
customize settings directly:

```python
from support.common.pipeline import build_pipeline

tasks = build_pipeline(
    dags_directory=DAGS_DIR,
    project_venv=str(PROJECT_VENV),
    ingest_callable="support.cwe.ingest:run_ingest",
    ingest_source="cwe",
    landing_url=LANDING_URL,
    landing_dataset=LANDING_DATASET,
    landing_path=f"{LANDING_URL}/{LANDING_DATASET}",
    pipelines_dir=str(PIPELINES_DIR),
    database_path=str(DATABASE),
    dbt_project_dir=str(DAGS_DIR / "support/cwe/dbt"),
    dbt_runs_dir=str(PROJECT_ROOT / "data_lake/dbt" / DAG_ID),
    dbt_selector="cwe_reporting",
)
tasks["publish"].retries = 0
tasks["freshness"].retries = 2
```

Unchanged settings retain DAG defaults. There is no custom task-override API;
authors changing control flow own the resulting dependencies and failure/skip
behavior. CWE keeps its existing replace retry default. Before future plain-append
onboarding, disable publish retries unless a tested idempotency/reconciliation procedure exists.
Disabling retries alone does not resolve an uncertain commit outcome.

For a different composition, import a task directly, for example inside your DAG:

```python
from support.common.airflow_tasks import dbt

dbt.override(task_id="transform", env={"DUCKDB_PATH": database_path})(
    "run",
    executable=dbt_executable,
    project_dir=dbt_project_dir,
    profiles_dir=dbt_profiles_dir,
    runs_dir=dbt_runs_dir,
    stage="transform",
    target="dev",
    variables={"custom_input": "pipeline-owned"},
)
```

The dbt task accepts developer-authored commands, selectors, and ordinary variables.
It retains artifacts/logs per run and attempt without interpreting source selection.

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

`make setup` installs the local `cyber_dbt` dependency for the CWE project.
When deploying to a separate Airflow worker, ship both
`airflow/dags/support/common/dbt` and `airflow/dags/support/cwe/dbt` in the same
relative layout and run `make dbt-deps` in the worker's checkout before running
the DAG.

Copy the local configuration and choose new passwords before starting Oracle:

```bash
cp .env.example .env
```

## Landing storage

Local development defaults to:

```text
data_lake/landing/cwe/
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

The `load_date` directory uses the dlt load package's persisted creation date in
UTC, not the ingestion attempt or completion date. Retries/resumed packages therefore
keep the same date directory. Both it and `load_id` are Hive partition columns,
allowing DuckDB to skip unrelated
landing partitions when a model supplies partition predicates. dlt's internal
`_dlt_loads` completion markers retain their fixed flat layout. dbt uses `inserted_at`
to order completed loads and check freshness, not to infer their data partition dates.

Existing landing files are not moved. Older loads written with the attempt-date
override may span date directories; use `load_ids` to process those loads in full.
The ingest result's legacy `load_date` remains attempt metadata, not a partition locator.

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

To add the preserved nested CWE fields to an existing schema, apply migration
`oracle/migrations/002_preserve_cwe_nested_fields.sql` once:

```bash
docker compose exec -T oracle sqlplus -s "/ as sysdba" \
  < oracle/migrations/002_preserve_cwe_nested_fields.sql
```

This adds columns without deleting existing rows. Fresh volumes already include them.

Existing Oracle schemas also need the reporting-table rename before the new dbt
models publish. Pause the publishing DAG, apply earlier migrations as needed, then
run:

```bash
docker compose exec -T oracle sqlplus -s "/ as sysdba" \
  < oracle/migrations/003_prefix_cwe_reporting_tables.sql
```

The rename keeps existing rows. Update downstream SQL to the `rpt_` names and
apply the reporting-key migration before resuming publication:

```bash
docker compose exec -T oracle sqlplus -s "/ as sysdba" \
  < oracle/migrations/004_add_cwe_reporting_keys.sql
```

The next successful replace publication populates the new key columns. Fresh
volumes already create the prefixed tables and key columns.

For the `inventory_ingest` DAG, see the [inventory pipeline guide](airflow/dags/support/inventory/README.md#publish-to-oracle)
for the Oracle migration, batch replay, and full reseed.

## dbt data flow

The dbt sources use `external_location` expressions that compile to Hive-aware DuckDB
`read_json_auto` calls over the landing folders. In Airflow, each pipeline's
`multiple_load_policy=last|all_returned` converts the ingest task's completed load IDs
into `load_selection: {cwe: {mode: load_ids, load_ids: [...]}}`: `last` selects only the last returned
ID, while `all_returned` selects every ID returned by that ingestion. These are the
only supported ingestion policies; `all` is rejected. For all retained landing
history, use dbt's separate `load_selection: {cwe: {mode: all}}`.

Staging models and source completeness tests compile the selected load IDs into
literal Hive partition predicates, without assuming all files share the attempt or
completion date. A direct dbt
invocation uses the project's default `load_selection: {cwe: {mode: latest}}` to find
the newest `_dlt_loads` marker with `status = 0`. Selections are keyed by dbt source
name, and missing source entries fail instead of implicitly selecting `latest`.
For a rolling window, use `{cwe: {mode: lookback, days: 7}}`: the previous seven UTC
dates plus today, inclusive, based on the dbt invocation's start time. This filters
package creation dates, not event/completion dates. See the
[dbt project guide](airflow/dags/support/cwe/dbt/README.md) for multi-source wiring.

Each staging model materializes its selected file rows in DuckDB. Downstream reporting
models query DuckDB tables only. If the DuckDB file is missing, `dbt build` recreates
it from landing. A separate required `freshness` task checks all configured sources
before the normal build. A source freshness error blocks the build; retrying build
does not rerun freshness. With no source freshness configured, the command succeeds
without running checks under the default warning settings. Do not turn dbt's
no-checks warning into an error if relying on this behavior.

Each Airflow run retains build manifests/results under
`data_lake/dbt/<dag_id>/<run_id>/transform_try_<n>/artifacts/`, with dbt logs alongside
under `logs/`. Freshness artifacts/logs use the sibling `freshness_try_<n>` directory.
Run IDs have `:` and `+` replaced by `_`. Attempt-specific directories prevent retries
from overwriting previous output. The DAG does not run `dbt docs generate`; generate
documentation separately if needed. Existing runtime files/catalogs are preserved.

## Replay retained landing input through Airflow

Manual UI/CLI/API runs default to normal ingestion. Supply JSON configuration to
request replay. The following Airflow CLI example builds and tests a retained
snapshot in DuckDB with publication disabled.

```bash
airflow dags trigger cwe_ingest --conf \
  '{"run_mode":"replay","load_selection":{"cwe":{"mode":"load_ids","load_ids":["123.456"]}},"publish":false}'
```

Replay skips ingestion and freshness and runs the same project selector. With
the `publish` flag omitted, a successful replay publishes to Oracle. Replay
requires a selection with a mode other than `latest` and a manual trigger.
Prepare the required DuckDB state according to the project's rebuild
procedure before triggering the replay.

For a history-aware project's DAG, this request builds and tests the full history
in DuckDB.

```json
{"run_mode":"replay","load_selection":{"inventory":{"mode":"all"}},"publish":false}
```

CWE reporting represents one snapshot, so use a known snapshot's load IDs instead
of `all`. Replay writes the configured DuckDB even when publication is off; coordinate
other writers and use a clean/isolated database when the project's rebuild procedure
requires it. Keep selected landing history unchanged during retries, particularly for
`all`/date-range selections. See the [recovery runbook](docs/operations/pipeline-recovery.md).

## Run ingest and dbt directly

Run the same CWE source against local file landing:

```bash
PYTHONPATH=airflow/dags uv run python airflow/dags/support/cwe/ingest.py \
  --landing-url data_lake/landing \
  --dataset-name cwe \
  --pipelines-dir data_lake/dlt
```

Then build DuckDB from those files:

```bash
make dbt-run
make dbt-test
```

Those commands select the latest completed load. To build a particular load instead:

```bash
make dbt-build \
  DBT_VARS='{"load_selection":{"cwe":{"mode":"exact","load_date":"2026-11-12","load_id":"1794526303.842299"}}}'
```

The dbt load-selection macro also supports date ranges, explicit sets of load IDs,
all retained history, and loads after a high-water mark. For example:

```bash
# Materialize version rows from an inclusive date range
make dbt-run DBT_SELECT=stg_version \
  DBT_VARS='{"load_selection":{"cwe":{"mode":"date_range","start_date":"2026-11-01","end_date":"2026-11-30"}}}'

# Materialize version rows after an exclusive dlt load high-water mark
make dbt-run DBT_SELECT=stg_version \
  DBT_VARS='{"load_selection":{"cwe":{"mode":"after","load_date":"2026-11-12","load_id":"1794524485.279853"}}}'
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
that each Oracle table and its columns already exist, then publishes all selected
models in one Oracle transaction. Unmarked relations are not published. Readable
dbt tables/views are supported; the publisher never executes DDL.

Default to a full reporting build and `strategy: replace` when changes can affect
many rows. Use watermarked `merge` for incremental current-state models and append
with output-batch receipts for immutable batches. See the
[workflow and recovery guide](docs/operations/pipeline-recovery.md#choose-a-reporting-workflow).

Merge uses direct batched `MERGE` without staging tables, requires a scalar
`unique_key`, and rejects duplicate/null incoming keys. Deployment must provide an
enabled/validated Oracle primary/unique constraint, target-compatible model values,
and matching key comparison semantics; the publisher does not revalidate that
deployment contract on every run. For example:

```yaml
publish:
  enabled: true
  destination: oracle
  strategy: merge
  unique_key: [customer_id]
  update_columns: [name, status] # omit to update all non-key columns; [] inserts only
```

Absent source keys are not deleted by merge. Deploy suitable key types and indexes.
For append, expose only the intended batch in dbt. Set `append_batch_id` to a stable
ID for that output batch, and reuse it on replay. Oracle records the receipt in the
same transaction as the inserts. Disable automatic retries for plain append unless
the project has a tested recovery procedure. See the
[publisher guide](docs/plans/shared-publisher.md) for configuration, DDL, and examples.

Merge models can opt into `meta.publish.use_watermark: true`. Declare a non-null
UTC `_last_updated_at` column of DuckDB type `timestamp` and increase its value
on each writing build. Oracle stores the last successfully published timestamp per
target in `reporting.publication_watermarks` and advances it with the merge in one
transaction. The column stays internal to DuckDB. See the
[inventory publication guide](airflow/dags/support/inventory/README.md#publish-to-oracle).

`ORACLE_REPORTING_BATCH_ROWS` bounds fetched/bound row batches, not bytes or total
transaction size. The returned per-model count means input rows processed, not final
target size. No strategy counts/reconciles the entire target after writing. Target
column descriptions supply native bind types, without a custom compatibility matrix.
Merge LOB values need temporary LOB bindings with this driver's SELECT-bind
behavior, which adds transfer overhead and must be benchmarked with real payloads.
Only opted-in source relations are inspected; unrelated tables/views do not affect
publication. Missing objects/columns and malformed artifacts raise native errors.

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
guard. A newer validated snapshot or watermarked merge can publish after retries
are exhausted. Recover a missed append batch separately from retained input.
Stateful transforms require their own tested recovery procedure before transform
and publication can be rerun together.

The [shared publisher guide](docs/plans/shared-publisher.md) documents the implemented
strategies, retry guidance, and local narrow/wide benchmark results. Use
`make test-publisher` for isolated real Oracle tests and `make benchmark-publisher`
for opt-in performance measurements. Both load local `.env` credentials and create
and remove only UUID-prefixed scratch tables; start local Oracle first. Normal unit
tests skip Oracle tests unless explicitly enabled. Existing CWE data stays unchanged.

The [review follow-up plan](docs/plans/pipeline-review-follow-up.md) records the
implemented partition-date fix, `all_returned` rename, required freshness/build split,
docs removal, manual replay/no-new-data handling, and per-task retry overrides
(sections 1-4), plus direct batched merge (section 5). Backfill-specific work is
deferred until a pipeline needs calendar-partition reprocessing.

Published SQL models use enforced dbt contracts so a column name or type mismatch
fails during the dbt build, before Oracle publication. The Pandas model runs in
the intermediate layer, and its SQL reporting model enforces the output contract.

Generate reviewed Oracle `CREATE TABLE` statements from the DuckDB reporting schema:

```bash
make reporting-ddl
```

For a workspace built before the `rpt_` rename, use a fresh DuckDB file when
generating DDL so stale relations with the old names are excluded.

The generator prints SQL to standard output. It can also write a file explicitly:

```bash
uv run python -m reporting_ddl \
  --database data_lake/cwe.duckdb \
  --output /tmp/reporting-tables.sql
```

DDL must be reviewed and deployed separately through the normal change process.

Nested CWE fields are retained as JSON in staging and reporting and published as
Oracle 19c-compatible `CLOB CHECK (column IS JSON)` columns. The publisher transfers
the JSON text unchanged; the constraint validates objects and arrays.

DuckDB VARCHAR is unbounded and does not retain declared `VARCHAR(n)` lengths.
The generator explicitly maps it to CLOB to avoid inventing a size limit.
Choose bounded `VARCHAR2(n BYTE)` or `VARCHAR2(n CHAR)` types in the reviewed
deployment DDL where the business schema defines a maximum length, particularly
for indexed/merge keys. Do not size columns solely from today's data.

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
