from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import dlt
from dlt.common.destination.reference import TDestinationReferenceArg
from dlt.common.pipeline import LoadInfo
from dlt.sources.filesystem import filesystem, read_jsonl
from support.common import ingestion


def run_ingest(
    *,
    destination: TDestinationReferenceArg,
    dataset_name: str,
    pipelines_dir: str | Path,
) -> LoadInfo:
    source_dir = Path(
        os.environ.get("INVENTORY_SOURCE_DATA_DIR", "inventory_source_data")
    )
    if not source_dir.is_dir():
        raise FileNotFoundError(
            f"Inventory source directory does not exist: {source_dir}"
        )
    files = filesystem(
        bucket_url=source_dir.resolve().as_uri(),
        file_glob="batch-" + "[0-9]" * 4 + ".jsonl",
        incremental=dlt.sources.incremental("file_name", range_start="open"),
    )
    events = (files | read_jsonl()).with_name("events")
    pipeline = dlt.pipeline(
        pipeline_name="inventory",
        pipelines_dir=str(pipelines_dir),
        destination=destination,
        dataset_name=dataset_name,
    )
    return pipeline.run(events)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Load new inventory batches into file landing"
    )
    parser.add_argument("--landing-url", default="data_lake/landing")
    parser.add_argument("--pipelines-dir", type=Path, default=Path("data_lake/dlt"))
    args = parser.parse_args()
    result = ingestion.run_ingest(
        ingest_callable="support.inventory.ingest:run_ingest",
        landing_url=args.landing_url,
        pipelines_dir=args.pipelines_dir,
        dataset_name="inventory",
    )
    load_ids = result["load_ids"]
    dbt_vars = None
    if load_ids:
        dbt_vars = {
            "load_selection": {"inventory": {"mode": "load_ids", "load_ids": load_ids}}
        }
    print(json.dumps({"load_ids": load_ids, "dbt_vars": dbt_vars}))


if __name__ == "__main__":
    main()
