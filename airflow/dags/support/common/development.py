from __future__ import annotations

import argparse
import os
import shutil
import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from support.common.execution import execute_ingest, load_ingest_callable


def run_ingest_directly_to_duckdb(
    *,
    ingest_callable: Callable[..., Any],
    database_path: Path,
    pipelines_dir: Path,
) -> None:
    """Run the pipeline's native dlt entrypoint without durable capture."""
    database_path.parent.mkdir(parents=True, exist_ok=True)
    execute_ingest(
        ingest_callable,
        database_path=database_path,
        pipelines_dir=pipelines_dir,
    )


def run_dbt_build(
    *,
    database_path: Path,
    project_dir: Path,
    selector: str,
    target: str,
    dbt_executable: Path | None = None,
) -> None:
    executable = dbt_executable or _find_dbt()
    environment = os.environ.copy()
    environment["DUCKDB_PATH"] = str(database_path)
    subprocess.run(
        [
            str(executable),
            "build",
            "--selector",
            selector,
            "--project-dir",
            str(project_dir),
            "--profiles-dir",
            str(project_dir),
            "--target",
            target,
        ],
        check=True,
        env=environment,
    )


def run_development_pipeline(
    *,
    ingest_reference: str,
    database_path: Path,
    pipelines_dir: Path,
    dbt_project_dir: Path,
    dbt_selector: str,
    dbt_target: str = "dev",
    dbt_executable: Path | None = None,
) -> None:
    run_ingest_directly_to_duckdb(
        ingest_callable=load_ingest_callable(ingest_reference),
        database_path=database_path,
        pipelines_dir=pipelines_dir,
    )
    run_dbt_build(
        database_path=database_path,
        project_dir=dbt_project_dir,
        selector=dbt_selector,
        target=dbt_target,
        dbt_executable=dbt_executable,
    )


def _find_dbt() -> Path:
    executable = shutil.which("dbt")
    if executable is None:
        raise RuntimeError("Could not find dbt on PATH")
    return Path(executable)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run a native dlt entrypoint and dbt build directly in DuckDB."
    )
    parser.add_argument("--ingest", required=True)
    parser.add_argument("--database", required=True, type=Path)
    parser.add_argument("--pipelines-dir", required=True, type=Path)
    parser.add_argument("--dbt-project", required=True, type=Path)
    parser.add_argument("--dbt-selector", required=True)
    parser.add_argument("--dbt-target", default="dev")
    parser.add_argument("--dbt-executable", type=Path)
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    arguments = _parser().parse_args(argv)
    run_development_pipeline(
        ingest_reference=arguments.ingest,
        database_path=arguments.database,
        pipelines_dir=arguments.pipelines_dir,
        dbt_project_dir=arguments.dbt_project,
        dbt_selector=arguments.dbt_selector,
        dbt_target=arguments.dbt_target,
        dbt_executable=arguments.dbt_executable,
    )


if __name__ == "__main__":
    main()
