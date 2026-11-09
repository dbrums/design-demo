from __future__ import annotations

import importlib
from collections.abc import Callable
from pathlib import Path
from typing import Any


def load_ingest_callable(reference: str) -> Callable[..., Any]:
    module_name, separator, attribute_name = reference.partition(":")
    if not separator:
        raise ValueError(
            f"Ingest callable must use module:attribute syntax: {reference}"
        )
    ingest = getattr(importlib.import_module(module_name), attribute_name)
    if not callable(ingest):
        raise TypeError(f"Ingest entrypoint is not callable: {reference}")
    return ingest


def execute_ingest(
    ingest_callable: Callable[..., Any],
    *,
    database_path: Path,
    pipelines_dir: Path,
) -> Any:
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    result = ingest_callable(
        database_path=database_path,
        pipelines_dir=pipelines_dir,
    )
    if getattr(result, "has_failed_jobs", False):
        raise RuntimeError("dlt ingest completed with failed load jobs")
    if not database_path.is_file():
        raise RuntimeError(
            f"Ingest entrypoint did not create its target DuckDB: {database_path}"
        )
    return result
