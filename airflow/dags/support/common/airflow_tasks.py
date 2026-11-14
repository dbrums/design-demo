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
    dbt_runs_dir = str(
        Path(
            spec.get(
                "dbt_runs_dir",
                Path(spec["project_root"])
                / "runtime"
                / "dbt"
                / spec["landing_dataset"],
            )
        )
    )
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
            "DBT_RUNS_DIR": dbt_runs_dir,
            "DUCKDB_PATH": spec["database_path"],
            "DLT_LANDING_PATH": spec["landing_path"],
        },
        append_env=True,
        do_xcom_push=True,
    )
    def transform(completed_load: dict[str, str | list[str]]) -> str:
        load_selection = _build_load_selection(completed_load, multiple_load_policy)
        dbt_vars = shlex.quote(json.dumps({"load_selection": load_selection}))
        run_attempt_path = (
            "{{ run_id | replace(':', '_') | replace('+', '_') }}"
            "/transform_try_{{ ti.try_number }}"
        )
        freshness_command = " ".join(
            (
                '"$DBT_EXECUTABLE" --log-path "$DBT_LOG_PATH" source freshness',
                '--select "source:*._dlt_loads"',
                '--project-dir "$DBT_PROJECT_DIR"',
                '--profiles-dir "$DBT_PROJECT_DIR"',
                '--target-path "$DBT_TARGET_PATH"',
                "--target dev",
                f"--vars {dbt_vars}",
            )
        )
        build_command = " ".join(
            (
                '"$DBT_EXECUTABLE" --log-path "$DBT_LOG_PATH" build',
                '--selector "$DBT_SELECTOR"',
                '--project-dir "$DBT_PROJECT_DIR"',
                '--profiles-dir "$DBT_PROJECT_DIR"',
                '--target-path "$DBT_TARGET_PATH"',
                "--target dev",
                f"--vars {dbt_vars}",
            )
        )
        docs_command = " ".join(
            (
                '"$DBT_EXECUTABLE" --log-path "$DBT_LOG_PATH" docs generate',
                "--no-compile",
                '--project-dir "$DBT_PROJECT_DIR"',
                '--profiles-dir "$DBT_PROJECT_DIR"',
                '--target-path "$DBT_TARGET_PATH"',
                "--target dev",
                f"--vars {dbt_vars}",
            )
        )
        return f"""
            set -euo pipefail
            RUN_ATTEMPT_PATH="$DBT_RUNS_DIR/{run_attempt_path}"
            DBT_TARGET_PATH="$RUN_ATTEMPT_PATH/artifacts"
            DBT_LOG_PATH="$RUN_ATTEMPT_PATH/logs"
            {freshness_command}
            {build_command}
            {docs_command}
            echo "$DBT_TARGET_PATH"
        """

    @task.external_python(python=project_python, expect_airflow=False)
    def publish(
        database_path: str,
        artifacts_path: str,
        dags_path: str,
        project_root: str,
    ) -> dict[str, Any]:
        import sys
        from pathlib import Path

        sys.path.insert(0, dags_path)
        sys.path.insert(0, project_root)
        from support.common.reporting import publish_reporting

        artifacts = Path(artifacts_path)
        return publish_reporting(
            database_path,
            manifest_path=artifacts / "manifest.json",
            run_results_path=artifacts / "run_results.json",
        )

    dags_path = str(dags_directory)
    ingested = ingest(spec, dags_path)
    transformed = transform(ingested)
    published = publish(
        spec["database_path"],
        transformed,
        dags_path,
        spec["project_root"],
    )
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
