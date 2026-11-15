# CWE reporting dbt project

This project reads append-only CWE snapshots directly from dlt's gzip JSONL filesystem
destination. `DLT_LANDING_PATH` identifies the `cwe` dataset directory on local storage,
NFS, or an S3-compatible object store.

Landing files use Hive-style `load_date` and `load_id` partitions. Airflow passes the
completed load IDs to dbt as `load_selection: {mode: load_ids, load_ids: [...]}`.
Staging models compile them into literal load-ID partition predicates, materialize
the snapshot in DuckDB, and then build the
`reporting` schema. When `load_selection` is absent, the `selected_load` macro queries
dlt's flat `_dlt_loads` markers and selects the newest completed load. The
`cwe_reporting` selector builds and tests the complete product.

Neither Airflow's default `last` policy nor direct dbt `latest` selection assumes a
data partition date from the attempt/completion clock. A resumed load can span dates.
Airflow's `all_returned` policy selects every ID returned by that ingestion; `last`
and `all_returned` are the only accepted ingestion policies. This is distinct from
dbt's `mode: all`, which selects all retained, completed landing history.

Before a normal build, Airflow runs a separate required `freshness` task. It checks
all sources with freshness configured; this project checks `_dlt_loads.inserted_at`.
Markers older than one hour warn and markers older than six hours fail. A successful
Airflow ingestion should therefore be fresh when transformation begins. A freshness
error prevents the build/publication, and build retries do not rerun freshness.
Manual replay bypasses this wall-clock recency gate for intentionally old input.

The macro also accepts a `load_selection` dictionary for models that operate on more
than one load:

```yaml
# Select one known date partition of a load explicitly.
load_selection: {mode: exact, load_date: "2026-11-12", load_id: "123.456"}

# Select every load on an inclusive range of UTC load dates.
load_selection: {mode: date_range, start_date: "2026-11-01", end_date: "2026-11-30"}

# Select loads across every date partition containing their files.
load_selection: {mode: load_ids, load_ids: ["123.456", "125.789"]}

# Select all retained history.
load_selection: {mode: all}

# Select loads after an exclusive dlt load high-water mark.
load_selection: {mode: after, load_date: "2026-11-12", load_id: "123.456"}
```

Use `--vars '{load_selection: {mode: latest}}'` to request the default latest-load
behavior explicitly. Every mode excludes packages without a successful `_dlt_loads`
marker. Load-ID, date, and exact predicates are literal Hive partition filters,
allowing DuckDB to prune unrelated directories. For cross-date recovery, prefer
`mode: load_ids`; `exact` intentionally restricts both the ID and date.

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

Airflow stores build attempts under separate `transform_try_<n>` directories and
freshness attempts under sibling `freshness_try_<n>` directories.
The dbt-generated output is isolated in that directory's `artifacts/` child and
its `dbt.log` is retained under `logs/`. Airflow retains task attempts, outcomes,
XCom values, and task logs, so the pipeline does not create a second run receipt.
These are execution records, not immutable snapshots of DuckDB or Oracle data.
The DAG no longer generates a dbt catalog or documentation site. Run `dbt docs
generate` separately when needed; existing catalogs are left intact.
Airflow's task dependencies prevent publication after a failed transform. Because
DuckDB is a shared mutable workspace, retrying `publish` alone is permitted only while
the successful transform's output is unchanged. After any later write, including a
failed transform or manual dbt command, publish-only replay is unsupported. Follow the
[pipeline recovery runbook](../../../../../docs/operations/pipeline-recovery.md).

CWE uses transactional `replace`, unchanged. The
[shared publisher](../../../../../docs/plans/shared-publisher.md) also supports append
and direct batched merge; those belong in publication metadata, not in a custom
dbt materialization or an ingestion/replay framework. Other projects can use normal
dbt incremental models and snapshots with project-specific tests/recovery procedures.

From the repository root, use `make dbt-parse`, `make dbt-run`, `make dbt-build`,
and `make dbt-test`.
`DUCKDB_PATH` selects the DuckDB file; `CWE_LANDING_PATH` can override the dbt source
location independently of the default local landing path. Pass an explicit selection
through Make when needed:

```bash
make dbt-run \
  DBT_VARS='{"load_selection":{"mode":"exact","load_date":"2026-11-12","load_id":"123.456"}}'
```

The same Airflow DAG supports explicit manual replay without extracting again:

```bash
airflow dags trigger cwe_ingest --conf \
  '{"run_mode":"replay","load_selection":{"mode":"load_ids","load_ids":["123.456"]}}'
```

Publication defaults off; add `"publish": true` to intentionally publish the replay.
The same `cwe_reporting` build/tests run against the configured DuckDB. Replay is not
an isolated workspace or automatic full refresh. Keep other writers out and follow
the recovery runbook before publishing historical output. `mode: all` is available
for history-aware projects, not a valid single-snapshot CWE reporting rebuild.
