# CWE reporting dbt project

This project reads append-only CWE snapshots directly from dlt's gzip JSONL filesystem
destination. `DLT_LANDING_PATH` identifies the `cwe` dataset directory on local storage,
NFS, or an S3-compatible object store.

Nested category, view, and weakness fields remain JSON through staging and reporting
and are published as Oracle 19c-compatible CLOBs with IS JSON check constraints.
Objects/arrays are not flattened or double-encoded.
The small `get_column_names` override preserves dbt's column quoting
for `references` during contract-enforced inserts (dbt-duckdb 1.11).

Landing files use Hive-style `load_date` and `load_id` partitions. Airflow passes the
completed load IDs to dbt as `load_selection: {cwe: {mode: load_ids, load_ids: [...]}}`.
Staging models compile them into literal load-ID partition predicates, materialize
the snapshot in DuckDB, and then build the
`reporting` schema. The project's default selection is `{cwe: {mode: latest}}`:
the `selected_loads` model queries dlt's flat `_dlt_loads` markers and selects the
newest completed load. Missing source entries in an explicit selection are errors. The
`cwe_reporting` selector builds and tests the complete product.

Neither Airflow's default `last` policy nor direct dbt `latest` selection assumes a
data partition date from the attempt/completion clock. New loads use the package's
persisted UTC creation date, which stays fixed across retries. Older loads written
with the attempt-date override can still span date directories; they are not moved.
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
# Select one completed load identified by its landing date and ID.
load_selection: {cwe: {mode: exact, load_date: "2026-11-12", load_id: "123.456"}}

# Select every load on an inclusive range of UTC load dates.
load_selection: {cwe: {mode: date_range, start_date: "2026-11-01", end_date: "2026-11-30"}}

# Select loads across every date partition containing their files.
load_selection: {cwe: {mode: load_ids, load_ids: ["123.456", "125.789"]}}

# Select all retained history.
load_selection: {cwe: {mode: all}}

# Select the previous seven UTC dates plus today (both bounds inclusive).
load_selection: {cwe: {mode: lookback, days: 7}}

# Select loads after an exclusive dlt load high-water mark.
load_selection: {cwe: {mode: after, load_date: "2026-11-12", load_id: "123.456"}}
```

Use `--vars '{load_selection: {cwe: {mode: latest}}}'` to request the default latest-load
behavior explicitly. Every mode excludes packages without a successful `_dlt_loads`
marker. Every mode resolves to completed load IDs in `selected_loads`, and models
use those IDs as literal Hive partition filters. Date modes first match actual
landing directory dates using DuckDB's `glob`; they do not infer the date from
completion time or from the format of the load ID. `after` compares numeric dlt
load IDs within its boundary date.

Dates select **loads**, not fragments of their contents: once selected, every file
for that load is processed. Stable UTC package dates give each new load one date
directory. Landing history must preserve that convention.

Selection only defines which landed rows are visible. A multi-load model must still
define its own semantics for snapshots, deduplication, upserts, deletes, or SCD2.
The current CWE reporting models represent one snapshot and should normally use
`latest` or `exact`; the other modes are building blocks for future historical and
incremental models.

### Processing windows and replay

The `selected_loads` table resolves completed load IDs once per invocation before
dependent models/tests run. It is replaced on each build and does not track which
loads were previously transformed. Repeating a selection processes matching loads
again; transformations must tolerate retries and overlapping windows.

`lookback.days` is a non-negative integer; `0` means today only. The UTC anchor is
`run_started_at`, fixed for this dbt invocation. A later invocation/retry can have
a different window; use explicit `date_range` bounds or load IDs for reproducible
historical replay. Future-dated packages are excluded. Empty windows select no rows.

Each pipeline owns its selection/window policy. Lookback windows should account
for delayed package completion and processing outages. Loads missed outside that
window require an explicit replay using load IDs, `exact`, or a wider date range.
Date selections use package creation dates, not business-event or completion dates.

Serialize builds using the same mutable database/selection relation. An empty
selection can empty ordinary table models; incremental/history models must preserve
their intended state. Rebuild history-aware models from retained input in a
clean/isolated database using `mode: all`, with `--full-refresh` where appropriate.
Publication recovery remains separate; follow the recovery runbook below.

### Multiple sources

Keys in `load_selection` are dbt source names, not DAG IDs or table names:

```yaml
load_selection:
  cwe: {mode: exact, load_date: "2026-11-26", load_id: "123.456"}
  other: {mode: lookback, days: 7}
```

Each source declares its own `_dlt_loads` relation and landing locations in dbt.
The pipeline-owned `selected_loads` model resolves each source explicitly, for example:

```sql
{{ config(materialized='table', schema='pipeline_state') }}
select * from (
    {{ resolve_selected_loads('cwe', env_var('DLT_LANDING_PATH')) }}
)
union all
select * from (
    {{ resolve_selected_loads('other', env_var('OTHER_LANDING_PATH')) }}
)
```

Staging models use `selected_load_predicate('other', 'relation_alias')` for that
source. The resolved table stores `(source_name, load_id)`, so identical load IDs
from different sources do not leak into each other's selection. There is no global
source registry: each dbt project owns its source declarations and resolver calls.

Airflow's builder requires `ingest_source` to identify the dbt source populated by
its ingestion task. Normal runs update only that source's selection, preserving
other entries in `dbt_vars.load_selection`. Replay entries override the corresponding
configured source entries; unspecified entries remain configured. Explicit replay
entries must not use `latest`. Freshness still receives base dbt variables unchanged.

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
  DBT_VARS='{"load_selection":{"cwe":{"mode":"exact","load_date":"2026-11-12","load_id":"123.456"}}}'
```

The same Airflow DAG supports explicit manual replay without extracting again:

```bash
airflow dags trigger cwe_ingest --conf \
  '{"run_mode":"replay","load_selection":{"cwe":{"mode":"load_ids","load_ids":["123.456"]}}}'
```

Publication defaults off; add `"publish": true` to intentionally publish the replay.
The same `cwe_reporting` build/tests run against the configured DuckDB. Replay is not
an isolated workspace or automatic full refresh. Keep other writers out and follow
the recovery runbook before publishing historical output. `mode: all` is available
for history-aware projects, not a valid single-snapshot CWE reporting rebuild.
