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
then replay their completed load IDs in dbt.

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
failed publication too. To retry after a later run skipped the build because
there was no new input, use the original load IDs from the ingest XCom and opt in
to publication on a manual replay.

```bash
airflow dags trigger inventory_ingest --conf \
  '{"run_mode":"replay","load_selection":{"inventory":{"mode":"load_ids","load_ids":["123.456"]}},"publish":true}'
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
