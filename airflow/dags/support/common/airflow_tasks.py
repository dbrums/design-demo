# pyright: reportMissingImports=false
# pyright: reportOperatorIssue=false, reportUnusedExpression=false

from __future__ import annotations

import json
import shlex
from pathlib import Path
from typing import Any

from airflow.sdk import task


def build_pipeline(spec: dict[str, Any], *, dags_directory: Path) -> Any:
    """Build the standard file ingest, DuckDB transform, and publish chain."""
    project_python = str(Path(spec["project_venv"]) / "bin" / "python")
    dbt_executable = str(Path(spec["project_venv"]) / "bin" / "dbt")

    @task.external_python(python=project_python, expect_airflow=False)
    def ingest(pipeline_spec: dict[str, Any], dags_path: str) -> dict[str, str]:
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
    def transform(completed_load: dict[str, str]) -> str:
        dbt_vars = shlex.quote(
            json.dumps(
                {
                    "load_selection": {
                        "mode": "exact",
                        **completed_load,
                    }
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
