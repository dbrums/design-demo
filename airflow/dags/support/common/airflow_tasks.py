# pyright: reportMissingImports=false
# pyright: reportOperatorIssue=false, reportUnusedExpression=false

from __future__ import annotations

import json
import shlex
from pathlib import Path
from typing import Any

from airflow.sdk import task

MULTIPLE_LOAD_POLICIES = {"last", "all"}


def build_pipeline(spec: dict[str, Any], *, dags_directory: Path) -> Any:
    """Build the standard file ingest, DuckDB transform, and publish chain."""
    project_python = str(Path(spec["project_venv"]) / "bin" / "python")
    dbt_executable = str(Path(spec["project_venv"]) / "bin" / "dbt")
    multiple_load_policy = spec.get("multiple_load_policy", "last")
    if multiple_load_policy not in MULTIPLE_LOAD_POLICIES:
        supported = ", ".join(sorted(MULTIPLE_LOAD_POLICIES))
        raise ValueError(
            f"multiple_load_policy must be one of: {supported}; "
            f"got {multiple_load_policy!r}"
        )

    @task.external_python(python=project_python, expect_airflow=False)
    def ingest(
        pipeline_spec: dict[str, Any], dags_path: str
    ) -> dict[str, str | list[str]]:
        import sys

        sys.path.insert(0, dags_path)
        from support.common.ingestion import run_ingest

        return run_ingest(
            ingest_callable=pipeline_spec["ingest_callable"],
            landing_url=pipeline_spec["landing_url"],
            pipelines_dir=pipeline_spec["pipelines_dir"],
            dataset_name=pipeline_spec["landing_dataset"],
        )

    @task.bash(
        env={
            "DBT_EXECUTABLE": dbt_executable,
            "DBT_PROJECT_DIR": spec["dbt_project_dir"],
            "DBT_SELECTOR": spec["dbt_selector"],
            "DUCKDB_PATH": spec["database_path"],
            "DLT_LANDING_PATH": spec["landing_path"],
        },
        append_env=True,
        do_xcom_push=False,
    )
    def transform(completed_load: dict[str, str | list[str]]) -> str:
        dbt_vars = shlex.quote(
            json.dumps(
                {
                    "load_selection": _build_load_selection(
                        completed_load, multiple_load_policy
                    )
                }
            )
        )
        return f"""
            "$DBT_EXECUTABLE" build \
                --selector "$DBT_SELECTOR" \
                --project-dir "$DBT_PROJECT_DIR" \
                --profiles-dir "$DBT_PROJECT_DIR" \
                --target dev \
                --vars {dbt_vars}
        """

    @task.external_python(python=project_python, expect_airflow=False)
    def publish(
        database_path: str, dags_path: str, project_root: str
    ) -> dict[str, Any]:
        import sys

        sys.path.insert(0, dags_path)
        sys.path.insert(0, project_root)
        from support.common.reporting import publish_reporting

        return publish_reporting(database_path)

    dags_path = str(dags_directory)
    ingested = ingest(spec, dags_path)
    transformed = transform(ingested)
    published = publish(spec["database_path"], dags_path, spec["project_root"])
    transformed >> published
    return published


def _build_load_selection(
    completed_load: dict[str, str | list[str]], multiple_load_policy: str
) -> dict[str, str | list[str]]:
    load_ids = completed_load["load_ids"]
    if not isinstance(load_ids, list) or not load_ids:
        raise ValueError("completed load must contain a non-empty load_ids list")

    if multiple_load_policy == "last":
        load_date = completed_load["load_date"]
        if not isinstance(load_date, str):
            raise ValueError("completed load must contain a load_date string")
        return {
            "mode": "exact",
            "load_date": load_date,
            "load_id": load_ids[-1],
        }
    if multiple_load_policy == "all":
        return {"mode": "load_ids", "load_ids": load_ids}

    supported = ", ".join(sorted(MULTIPLE_LOAD_POLICIES))
    raise ValueError(
        f"multiple_load_policy must be one of: {supported}; "
        f"got {multiple_load_policy!r}"
    )
