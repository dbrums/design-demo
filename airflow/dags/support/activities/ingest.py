from __future__ import annotations

import os
from pathlib import Path

import dlt
from dlt.common.destination.reference import TDestinationReferenceArg
from dlt.common.pipeline import LoadInfo
from dlt.sources.filesystem import filesystem, read_jsonl


def run_ingest(
    *,
    destination: TDestinationReferenceArg,
    dataset_name: str,
    pipelines_dir: str | Path,
    source_dir: Path | None = None,
    file_glob: str = "batch-[0-9][0-9][0-9][0-9].jsonl",
) -> LoadInfo:
    source_dir = source_dir or Path(os.environ["ACTIVITIES_SOURCE_DATA_DIR"])
    if not source_dir.is_dir():
        raise FileNotFoundError(
            f"Activities source directory does not exist: {source_dir}"
        )
    files = filesystem(
        bucket_url=source_dir.resolve().as_uri(),
        file_glob=file_glob,
        incremental=dlt.sources.incremental("file_name", range_start="open"),
    )
    activities = (files | read_jsonl()).with_name("activities")
    pipeline = dlt.pipeline(
        pipeline_name="activities",
        pipelines_dir=str(pipelines_dir),
        destination=destination,
        dataset_name=dataset_name,
    )
    return pipeline.run(activities, write_disposition="append")
