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

## Generate, ingest, and select loads

Run these commands from the repository root. DuckDB uses its own inventory file.

```bash
export PYTHONPATH="$PWD/airflow/dags${PYTHONPATH:+:$PYTHONPATH}"
export DLT_LANDING_PATH="$PWD/data_lake/landing/inventory"
export DUCKDB_PATH="$PWD/data_lake/inventory.duckdb"
inventory_project=airflow/dags/support/inventory/dbt
uv run dbt deps --project-dir "$inventory_project"

for batch in 1 2; do
  uv run python -m support.inventory.generate --through-batch "$batch"
  receipt=$(uv run python -m support.inventory.ingest) || break
  printf '%s\n' "$receipt"
  dbt_vars=$(printf '%s\n' "$receipt" | jq -c '.dbt_vars // empty')
  if [ -n "$dbt_vars" ]; then
    uv run dbt run --project-dir "$inventory_project" \
      --profiles-dir "$inventory_project" --select selected_loads --vars "$dbt_vars"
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

Release batch 3 with `--through-batch 3` when checking late-arrival handling. The
dbt project still contains its scaffold models. Incremental inventory models
and Oracle publication are later phases. [Inventory pipeline plan](../../../../docs/plans/inventory-pipeline.md)
