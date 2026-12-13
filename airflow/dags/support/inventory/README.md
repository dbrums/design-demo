# Inventory fixture pipeline

The fixture generator writes `batch-0001.jsonl` and later batches under
`inventory_source_data/`. Each event records an absolute stock quantity, a stable
event ID, a warehouse and SKU, and a UTC event timestamp. Batch 1 sets A to 10
and B to 5. Batch 2 sets A to 12 and C to 7. Batch 3 supplies an older A=9 event
and a copy of the A=12 event from batch 2.

The dlt filesystem source selects filenames after the last loaded filename
before `read_jsonl` opens them. Zero padding keeps filename order aligned with
batch order. `source_batch` records arrival order in landed rows. Release files
in sequence and keep them immutable. Touching a loaded file does not reload it.
The pipeline uses `data_lake/dlt/inventory/` for
state and `data_lake/landing/inventory/` for landed rows and `_dlt_loads` markers.

## Generate, ingest, and build

Run these commands from the repository root. DuckDB uses its own inventory file.

```bash
export PYTHONPATH="$PWD/airflow/dags${PYTHONPATH:+:$PYTHONPATH}"
export DLT_LANDING_PATH="$PWD/data_lake/landing/inventory"
export DUCKDB_PATH="$PWD/data_lake/inventory.duckdb"
inventory_project=airflow/dags/support/inventory/dbt
uv run dbt deps --project-dir "$inventory_project"

for batch in 1 2 3; do
  uv run python -m support.inventory.generate --through-batch "$batch"
  receipt=$(uv run python -m support.inventory.ingest) || break
  printf '%s\n' "$receipt"
  dbt_vars=$(printf '%s\n' "$receipt" | jq -c '.dbt_vars // empty')
  if [ -n "$dbt_vars" ]; then
    uv run dbt build --project-dir "$inventory_project" \
      --profiles-dir "$inventory_project" --selector inventory_reporting --vars "$dbt_vars"
  fi
done
```

Each ingestion receipt includes every load ID returned by dlt and matching dbt
variables. A repeat ingestion returns `load_ids: []` and `dbt_vars: null`. Use
`--source-dir` on the generator and `INVENTORY_SOURCE_DATA_DIR` for ingestion to
use a different source directory. `--landing-url` and `--pipelines-dir` override
ingestion storage for an isolated run.

If you generated fixtures before `source_batch` was added, rerun the generator
through your last batch. For a landing created with the earlier row cursor,
initialize the `filesystem_events` resource's `file_name` cursor to the last
loaded batch filename before running the new reader.

The filename cursor skips files that arrive with names at or below the last
loaded filename. Recover those files through an explicit backfill onto landing,
then include the completed loads in an [inventory replay](#load-selection-and-replay).

## Load selection and replay

| Workflow | Supported selection |
| --- | --- |
| Normal Airflow run | Build with every completed load returned by the current ingest. |
| Manual replay | Use `mode: load_ids` and include **every completed load from the first load being replayed through the most recent completed load**, inclusive. |
| Full rebuild | Use `mode: all` with `--full-refresh` against all retained completed loads. |

For example, if batch 2 needs recovery and batch 3 has already landed, replay
batches 2 and 3 together. Staging can then pick the latest observation for each
affected stock key across the whole range. Identify the first load from the
original ingest receipt or Airflow XCom, and use the completed landing markers
to enumerate the range. Fix the upper end at the most recent completed load
when preparing the replay. The direct dbt default of `latest` selects only one
load and is for inspecting the newest input against existing DuckDB state.

## Current stock

Staging reads the selected completed loads, collapses identical observations,
and picks the greatest `occurred_at` per warehouse and SKU, with greatest event
ID breaking ties. Conflicting copies stay visible so the staging event-ID
uniqueness test can block them during `dbt build`. Landing retains the
observations for replay and rebuilds.

The report merges the staged rows using a stable `stock_pk`. It writes a row
only if it outranks the stored row by event time and event ID
or the key is new. A changed payload for the stored event ID on the same stock
key fails the build. After batch 3, current stock is A=12, B=5, C=7. Serialize
builds that use the same DuckDB file and its shared selected-load table.

Rebuild from the retained completed loads in a separate DuckDB file:

```bash
DUCKDB_PATH="$PWD/data_lake/inventory-rebuild.duckdb" \
  uv run dbt build --project-dir "$inventory_project" \
  --profiles-dir "$inventory_project" --selector inventory_reporting --full-refresh \
  --target-path "$PWD/data_lake/dbt/inventory_rebuild/artifacts" \
  --vars '{load_selection: {inventory: {mode: all}}}'
```

The reporting contract includes the six current-stock columns and the internal
`_last_updated_at` timestamp. Use the full-refresh command above to rebuild older
DuckDB tables that predate the timestamp before resuming incremental builds.

## Publish to Oracle

Fresh Oracle volumes create the stock and checkpoint tables at startup. On an
existing local volume, apply the migrations that have yet to run before triggering
publication.

```bash
docker compose exec -T oracle sqlplus -s "/ as sysdba" \
  < oracle/migrations/005_create_inventory_current_stock.sql
docker compose exec -T oracle sqlplus -s "/ as sysdba" \
  < oracle/migrations/006_create_publication_watermarks.sql
```

After a dbt build, generate the table definition for review. The stock key is a
32-character MD5 hash. Other strings use the generator's unbounded mapping to CLOB.

```bash
uv run python -m reporting_ddl --database "$DUCKDB_PATH" \
  --table rpt_inventory_current_stock --varchar-length stock_pk=32 --primary-key stock_pk
```

Start Airflow with `make airflow-up`. Generate or release a batch, then manually
trigger `inventory_ingest`. On a normal run the DAG checks source freshness and
builds using every load ID returned by dlt. When ingest finds no new load and
freshness passes, it skips dbt build and Oracle publication. The DAG uses its own
DuckDB file and artifact directory. Set `INVENTORY_SOURCE_DATA_DIR`,
`INVENTORY_DATABASE`, `INVENTORY_LANDING_URL`, or `INVENTORY_PIPELINES_DIR` in the
Airflow environment to override their local defaults.

Each dbt build gives its inserts and updates the same UTC timestamp. Builds use
a single DuckDB writer and a clock that advances between builds. The publisher
reads `rpt_inventory_current_stock` directly and merges rows whose timestamp is
newer than Oracle's saved checkpoint. The checkpoint advances in the same Oracle
transaction as the merge. `_last_updated_at` stays out of the Oracle stock table.
When each fixture batch is published in order, the publisher sends two, two, and
zero rows. Batch 3 changes no stock rows.

### Recover a failed publication

Retry the `publish` task while its DuckDB output is still current. A retry after
an uncertain Oracle commit reads the checkpoint and sends any outstanding rows.
If a later build succeeds and publishes, it picks up outstanding rows from the
failed publication too. When recovery requires rerunning the build, select the
complete [replay range](#load-selection-and-replay). A successful replay
publishes by default. Replace `LOAD_ID_2` and `LOAD_ID_3` with the completed load
IDs for the example range. Include all intervening IDs for a longer range.

```bash
airflow dags trigger inventory_ingest --conf \
  '{"run_mode":"replay","load_selection":{"inventory":{"mode":"load_ids","load_ids":["LOAD_ID_2","LOAD_ID_3"]}}}'
```

If DuckDB state was lost or is suspect, pause the DAG and rebuild in a separate
DuckDB file from all retained completed loads using the full-refresh command above.
Verify the rebuilt stock. To seed an empty Oracle target or repair current values
across all retained keys, publish the verified rebuild with its own dbt artifacts
while the DAG is paused. Run this from the repository root with the `PYTHONPATH`
set in the build example above. The Oracle connection comes from `.env`.

```bash
uv run --env-file .env python - <<'PY'
from pathlib import Path

from support.common.reporting import publish_reporting

artifacts = Path("data_lake/dbt/inventory_rebuild/artifacts")
print(publish_reporting(
    "data_lake/inventory-rebuild.duckdb",
    manifest_path=artifacts / "manifest.json",
    run_results_path=artifacts / "run_results.json",
    reset_watermarks=True,
))
PY
```

Oracle merge preserves keys absent from the rebuilt data. For an exact reseed,
start with an empty target during the maintenance window. Verify the Oracle rows
before resuming normal runs. If the DAG's DuckDB state needed recovery, promote the
verified rebuild to its database path while writes are paused.

See the [pipeline recovery runbook](../../../../docs/operations/pipeline-recovery.md)
and the [inventory pipeline plan](../../../../docs/plans/inventory-pipeline.md).

## Generate profiling reports

From the repository root, run the profiler after the inventory dbt build.
The script opens DuckDB read-only and writes two HTML reports under
`data_lake/profiling/inventory`. `landed-events.html` covers completed loads and
`current-stock.html` covers the reporting table.

```bash
uv run --locked --script tooling/profile_inventory.py
```

The script has its own locked environment because `fg-data-profiling` requires
pandas 2 or earlier and the pipeline uses pandas 3. For the scaled fixtures in
the Testgen example below, point the profiler at that database and landing path.

```bash
uv run --locked --script tooling/profile_inventory.py \
  --database inventory_source_data_extra/inventory_extra.duckdb \
  --landing-path inventory_source_data_extra/landing/inventory \
  --output-dir data_lake/profiling/inventory-extra
```

## Testgen review

Use `--extra-rows` to add deterministic profiling data while preserving the
three small recovery cases. Each larger batch contains the two original rows
plus the requested extra rows. The extra data includes shared SKUs across
warehouses, zero and repeated quantities, new keys, later updates, late
observations, and duplicate event IDs with identical business values.

Keep the larger fixtures in separate source and landing directories so the
existing batch files and dlt cursor stay intact. Generate and ingest all three
files, build once from the completed loads, then profile the resulting stock table.

```bash
profile_dir=inventory_source_data_extra
export PYTHONPATH="$PWD/airflow/dags${PYTHONPATH:+:$PYTHONPATH}"
export INVENTORY_SOURCE_DATA_DIR="$profile_dir/source"
export DUCKDB_PATH="$profile_dir/inventory_extra.duckdb"
export DLT_LANDING_PATH="$profile_dir/landing/inventory"
inventory_project=airflow/dags/support/inventory/dbt
uv run dbt deps --project-dir "$inventory_project"

uv run python -m support.inventory.generate --source-dir "$INVENTORY_SOURCE_DATA_DIR" \
  --through-batch 3 --extra-rows 2000
uv run python -m support.inventory.ingest \
  --landing-url "$profile_dir/landing" --pipelines-dir "$profile_dir/dlt"
uv run dbt build --project-dir "$inventory_project" --profiles-dir "$inventory_project" \
  --selector inventory_reporting --vars '{"load_selection":{"inventory":{"mode":"all"}}}'
uv run dbt compile --quiet --project-dir "$inventory_project" --profiles-dir "$inventory_project" \
  --inline "{{ testgen.get_test_suggestions(ref('rpt_inventory_current_stock'), tests=['uniqueness', 'accepted_values', 'range', 'string_length']) }}"
```

With 2,000 extra rows per batch, the report contained 2,503 stock rows across
25 warehouses and 108 SKUs. Testgen dropped the accidental
uniqueness suggestions for SKU, quantity, and event time. It still identified
the stock and event IDs and suggested warehouse/SKU uniqueness when asked to
check combinations of those two fields. Its suggested quantity range of
`0–250` comes from the generator's bounds. The accepted update timestamps and
natural identifier lengths also remain fixture-specific.

### Initial review

Profiled `stg_inventory_events` and `rpt_inventory_current_stock` after each of
the three fixture batches using a scratch DuckDB database. A fourth scratch batch
added SKUs A and B in a second warehouse with repeated quantities and event times.
The report had two, three, three, and five rows after the respective builds.
The scratch dbt project used [Testgen 1.0.3](https://hub.getdbt.com/kgmcquate/testgen/1.0.3/).

| Suggestion | Decision |
| --- | --- |
| Unique, non-null `stock_pk` and `last_event_id` | Keep the existing staging tests and reporting stock-key tests. Require a non-null, unique winning event ID in the report because one event describes one stock observation. |
| Non-null reporting fields | Require identifiers, quantity, and timestamps based on what each stock row represents. Several required fields were constant in small samples. |
| Unique `(warehouse_id, sku)` | Enforce one reporting row per warehouse and SKU with a singular dbt test. `dbt_utils.unique_combination_of_columns` provides the same check. Keep `stock_pk` as the dbt and Oracle merge key. |
| Unique SKU, quantity, event time, or warehouse | Reject. The multi-warehouse batch repeats SKUs, quantities, and event times. The single-row staging result for batch 3 also makes warehouse look unique. |
| Accepted values and observed ranges or widths | Reject fixture-specific lists and thresholds. The report's proposed quantity range changes from `5–10` to `5–12`. The observed lengths for SKU and event ID come from fixture labels. Stock-key width comes from the hash expression and Oracle DDL. |
| Recency | Keep the existing completed-load freshness check. Testgen's recency inference failed on the first report because rows shared one update timestamp and the macro got a null interval standard deviation. Unchanged stock and historical replay can legitimately have old row timestamps. |

The native test and `dbt_utils` 1.4.2 passed the valid data and both flagged an
injected duplicate warehouse and SKU with a different `stock_pk`. The native
test keeps the check available without the package in the project. The existing
regression compares exact reporting rows between incremental and full builds, so
this phase needed no additional relation comparison tooling. [dbt_utils composite uniqueness](https://github.com/dbt-labs/dbt-utils#unique_combination_of_columns-source), [dbt-audit-helper](https://github.com/dbt-labs/dbt-audit-helper)

## Elementary volume anomaly pilot

Run from the repository root with the locked dbt and DuckDB environment.

```bash
uv run --locked python tooling/inventory_anomaly/run.py
```

The pilot creates 21 daily batches in the dlt landing layout with a fixed UTC
evaluation time. It writes the synthetic landing files, a separate DuckDB
database, and both dbt runs' artifacts under a fresh
`data_lake/inventory-anomaly/pilot-*` directory. The command prints that path.

The monitor counts each event ID on the UTC day it first appeared in a completed
load. It uses the dlt completion marker's `inserted_at`, so an old observation
that lands for the first time counts on its landing day. A package with a
nonzero status contributes zero events. Redelivery of an existing event ID and
reporting replays that read the same landing files leave the counts unchanged.
The monitor needs the first successful copy of each redelivered event. If that
copy is purged, a later copy can be counted on a newer day.

Normal batches contain 90–110 events across two warehouses. The final batch
omits one warehouse, dropping volume to 55 events. Elementary warned at a lower
bound of 79.4 events based on 13 training buckets averaging 100.5. Both pilot
builds completed successfully with the same warning. The second build repeats
the check after redelivering an older batch under a new completed load ID in the
training window. Elementary stores measurements from each run. The runner
verifies that the values for each day and the warning threshold stay the same.
A separate inventory build and replay of the last five completed loads also
left all 21 daily counts and the warning threshold unchanged. See
`initial/run_results.json`, `rerun/run_results.json`, and
`main_dbt_test__audit.inventory_completed_event_volume` in the pilot database.

Elementary 0.26.1 stays pinned in the opt-in pilot dbt project. The inventory DAG
and Oracle publisher have no Elementary dependency. Evaluate the window and
threshold on real arrival history before deploying a scheduled monitor.
[Elementary package](https://hub.getdbt.com/elementary-data/elementary/0.26.1/),
[Volume anomaly test](https://docs.elementary-data.com/data-tests/anomaly-detection-tests/volume-anomalies)
