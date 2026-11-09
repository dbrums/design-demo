# pyright: reportMissingImports=false
# pyright: reportOperatorIssue=false, reportUnusedExpression=false

from __future__ import annotations

from pathlib import Path
from typing import Any

from airflow.sdk import task


def build_pipeline(spec: dict[str, Any], *, dags_directory: Path) -> Any:
    """Build the standard ingest, backup, transform, and publish task chain."""
    project_python = str(Path(spec["project_venv"]) / "bin" / "python")
    dbt_executable = str(Path(spec["project_venv"]) / "bin" / "dbt")

    @task.external_python(python=project_python, expect_airflow=False)
    def ingest(pipeline_spec: dict[str, Any], dags_path: str) -> str:
        import sys

        sys.path.insert(0, dags_path)
        from support.common.ingestion import run_ingest

        return run_ingest(
            source_id=pipeline_spec["source_id"],
            ingest_callable=pipeline_spec["ingest_callable"],
            database_path=pipeline_spec["database_path"],
            pipelines_dir=pipeline_spec["pipelines_dir"],
        )

    @task.external_python(python=project_python, expect_airflow=False)
    def backup(
        source_id: str, backup_id: str, database_path: str, dags_path: str
    ) -> dict[str, Any]:
        import sys

        sys.path.insert(0, dags_path)
        from support.common.backup import backup_database

        return backup_database(source_id, backup_id, database_path)

    @task.bash(
        env={
            "DBT_EXECUTABLE": dbt_executable,
            "DBT_PROJECT_DIR": spec["dbt_project_dir"],
            "DBT_SELECTOR": spec["dbt_selector"],
            "DUCKDB_PATH": spec["database_path"],
        },
        append_env=True,
        do_xcom_push=False,
    )
    def transform() -> str:
        return """
            "$DBT_EXECUTABLE" build \
                --selector "$DBT_SELECTOR" \
                --project-dir "$DBT_PROJECT_DIR" \
                --profiles-dir "$DBT_PROJECT_DIR" \
                --target dev
        """

    @task.external_python(python=project_python, expect_airflow=False)
    def publish(database_path: str, dags_path: str) -> dict[str, Any]:
        import sys

        sys.path.insert(0, dags_path)
        from support.common.reporting import publish_reporting

        return publish_reporting(database_path)

    dags_path = str(dags_directory)
    database = ingest(spec, dags_path)
    backed_up = backup(spec["source_id"], "{{ run_id }}", database, dags_path)
    transformed = transform()
    backed_up >> transformed
    published = publish(spec["database_path"], dags_path)
    transformed >> published
    return published
