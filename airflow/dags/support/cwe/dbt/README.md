# CWE reporting dbt project

This project reads append-only CWE snapshots directly from dlt's gzip JSONL filesystem
destination. `DLT_LANDING_PATH` identifies the `cwe` dataset directory on local storage,
NFS, or an S3-compatible object store.

Landing files use Hive-style `load_date` and `load_id` partitions. Airflow passes the
completed load to dbt as an exact `load_selection`. Staging models compile it into
literal partition predicates, materialize the snapshot in DuckDB, and then build the
`reporting` schema. When `load_selection` is absent, the `selected_load` macro queries
dlt's flat `_dlt_loads` markers and selects the newest completed load. The
`cwe_reporting` selector builds and tests the complete product.

Before the build, Airflow runs source freshness against `_dlt_loads.inserted_at`.
Markers older than one hour warn and markers older than six hours fail. A successful
Airflow ingestion should therefore be fresh when transformation begins.

The macro also accepts a `load_selection` dictionary for models that operate on more
than one load:

```yaml
# Select one load explicitly.
load_selection: {mode: exact, load_date: "2026-11-12", load_id: "123.456"}

# Select every load on an inclusive range of UTC load dates.
load_selection: {mode: date_range, start_date: "2026-11-01", end_date: "2026-11-30"}

# Select noncontiguous loads.
load_selection: {mode: load_ids, load_ids: ["123.456", "125.789"]}

# Select all retained history.
load_selection: {mode: all}

# Select loads after an exclusive dlt load high-water mark.
load_selection: {mode: after, load_date: "2026-11-12", load_id: "123.456"}
```

Use `--vars '{load_selection: {mode: latest}}'` to request the default latest-load
behavior explicitly. Every mode excludes packages without a successful `_dlt_loads`
marker. Date and exact predicates are literal Hive partition filters, allowing DuckDB
to prune unrelated directories.

Selection only defines which landed rows are visible. A multi-load model must still
define its own semantics for snapshots, deduplication, upserts, deletes, or SCD2.
The current CWE reporting models represent one snapshot and should normally use
`latest` or `exact`; the other modes are building blocks for future historical and
incremental models.

`weakness_by_abstraction.py` demonstrates a local dbt Python model: dbt passes the
`stg_weakness` relation to Pandas, Pandas builds the summary DataFrame, and dbt-duckdb
materializes the returned DataFrame as a reporting table.

Oracle-bound models declare `meta.publish` in `models.yml`. The shared publisher reads
those declarations from the exact build's `manifest.json` and publishes only
explicitly enabled models that succeeded according to its `run_results.json`.
Published SQL models also enforce column contracts; reporting SQL therefore uses
explicit projections instead of `select *`.

Airflow stores each task attempt under a separate `transform_try_<n>` run directory.
The dbt-generated output is isolated in that directory's `artifacts/` child and
its `dbt.log` is retained under `logs/`. Airflow retains task attempts, outcomes,
XCom values, and task logs, so the pipeline does not create a second run receipt.
Airflow's task dependencies prevent publication after a failed transform. Because
DuckDB is a shared mutable workspace, retrying `publish` alone is permitted only while
the successful transform's output is unchanged. After any later write, including a
failed transform or manual dbt command, publish-only replay is unsupported. Follow the
[pipeline recovery runbook](../../../../../docs/operations/pipeline-recovery.md).

From the repository root, use `make dbt-parse`, `make dbt-run`, `make dbt-build`,
and `make dbt-test`.
`DUCKDB_PATH` selects the DuckDB file; `CWE_LANDING_PATH` can override the dbt source
location independently of the default local landing path. Pass an explicit selection
through Make when needed:

```bash
make dbt-run \
  DBT_VARS='{"load_selection":{"mode":"exact","load_date":"2026-11-12","load_id":"123.456"}}'
```
