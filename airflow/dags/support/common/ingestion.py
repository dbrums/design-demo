from __future__ import annotations

import importlib
from pathlib import Path
from typing import Any

from support.common.backup import restore_latest_if_missing


def run_ingest(
    *,
    source_id: str,
    ingest_callable: str,
    database_path: str | Path,
    pipelines_dir: str | Path,
) -> str:
    """Restore when necessary and invoke the pipeline-owned dlt entrypoint."""
    database = Path(database_path)
    pipelines = Path(pipelines_dir)
    restore_latest_if_missing(source_id, database)
    database.parent.mkdir(parents=True, exist_ok=True)
    pipelines.mkdir(parents=True, exist_ok=True)

    ingest = _load_callable(ingest_callable)
    result = ingest(database_path=database, pipelines_dir=pipelines)
    if getattr(result, "has_failed_jobs", False):
        raise RuntimeError("dlt ingest completed with failed load jobs")
    if not database.is_file():
        raise RuntimeError(f"dlt ingest did not create its DuckDB database: {database}")
    return str(database)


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
