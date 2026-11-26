from __future__ import annotations

import importlib
import logging
from pathlib import Path
from typing import Any

import dlt
import pendulum

LANDING_LAYOUT = (
    "{table_name}/load_date={YYYY}-{MM}-{DD}/load_id={load_id}/{file_id}.{ext}"
)


def run_ingest(
    *,
    ingest_callable: str,
    landing_url: str,
    pipelines_dir: str | Path,
    dataset_name: str,
) -> dict[str, str | list[str]]:
    """Invoke a pipeline-owned dlt source against durable file landing."""
    pipelines = Path(pipelines_dir)
    pipelines.mkdir(parents=True, exist_ok=True)

    ingest = _load_callable(ingest_callable)
    attempt_datetime = pendulum.now("UTC")
    destination = dlt.destinations.filesystem(
        bucket_url=landing_url,
        layout=LANDING_LAYOUT,
        # Leave current_datetime unset: dlt uses the persisted package creation
        # timestamp, so resumed files retain their original UTC date directory.
    )
    result = ingest(
        destination=destination,
        dataset_name=dataset_name,
        pipelines_dir=pipelines,
    )
    raw_load_ids = getattr(result, "loads_ids", None)
    load_ids = [str(load_id) for load_id in raw_load_ids or []]
    if getattr(result, "has_failed_jobs", False):
        load_context = f"; load IDs: {', '.join(load_ids)}" if load_ids else ""
        raise RuntimeError(f"dlt ingest completed with failed load jobs{load_context}")
    if not load_ids:
        logging.getLogger(__name__).info(
            "dlt ingest completed without a new load package"
        )
    return {
        "load_ids": load_ids,
        # Legacy attempt metadata, not the package's landing partition date.
        "load_date": attempt_datetime.date().isoformat(),
    }


def _load_callable(reference: str) -> Any:
    module_name, separator, attribute_name = reference.partition(":")
    if not separator:
        raise ValueError(
            f"Ingest callable must use module:attribute syntax: {reference}"
        )
    ingest = getattr(importlib.import_module(module_name), attribute_name)
    if not callable(ingest):
        raise TypeError(f"Ingest entrypoint is not callable: {reference}")
    return ingest
