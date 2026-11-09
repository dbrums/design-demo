# pyright: reportMissingImports=false
# pyright: reportOperatorIssue=false, reportUnusedExpression=false

from __future__ import annotations

from pathlib import Path
from typing import Any

from airflow.sdk import task


def build_class_c_pipeline(
    spec: dict[str, Any], *, dag_id: str, dags_directory: Path
) -> Any:
    """Create the standard capture, build, release, and publication task chain."""
    project_python = str(Path(spec["project_venv"]) / "bin" / "python")
    dbt_executable = str(Path(spec["project_venv"]) / "bin" / "dbt")

    @task.external_python(python=project_python, expect_airflow=False)
    def capture_and_accept(
        pipeline_spec: dict[str, Any], airflow_run_id: str, dags_path: str
    ) -> dict[str, Any]:
        import sys

        sys.path.insert(0, dags_path)

        from support.common.ingestion import capture_and_accept_class_c
        from support.common.runtime import PipelineSpec

        return capture_and_accept_class_c(
            PipelineSpec.from_dict(pipeline_spec), airflow_run_id
        )

    @task.external_python(python=project_python, expect_airflow=False)
    def prepare_release(
        pipeline_spec: dict[str, Any],
        accepted: dict[str, Any],
        airflow_run_id: str,
        dags_path: str,
    ) -> dict[str, Any]:
        import sys

        sys.path.insert(0, dags_path)

        from support.common.releases import prepare_release as prepare
        from support.common.runtime import PipelineSpec

        if accepted["status"] != "ACCEPTED":
            raise RuntimeError("Source must be ACCEPTED before preparing a release")
        return prepare(
            PipelineSpec.from_dict(pipeline_spec),
            airflow_run_id,
            expected_batch_id=accepted["batch_id"],
            expected_payload_checksum=accepted["payload_checksum"],
        )

    @task.bash(
        env={
            "DBT_EXECUTABLE": dbt_executable,
            "PROJECT_PYTHON": project_python,
            "DBT_PROJECT_DIR": spec["dbt_project_dir"],
            "DBT_SELECTOR": spec["dbt_selector"],
            "DAGS_DIRECTORY": str(dags_directory),
            "DUCKDB_PATH": spec["database_path"],
            "RELEASE_ID": (
                "{{ ti.xcom_pull(task_ids='prepare_release')['release_id'] }}"
            ),
        },
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=False,
    )
    def transform() -> str:
        return """
            set +e
            PYTHONPATH="$DAGS_DIRECTORY" "$PROJECT_PYTHON" \
                -m support.common.release_cli begin-build "$RELEASE_ID"
            BEGIN_STATUS=$?
            set -e

            if [ "$BEGIN_STATUS" -eq 10 ]; then
                exit 0
            fi
            if [ "$BEGIN_STATUS" -ne 0 ]; then
                exit "$BEGIN_STATUS"
            fi

            if "$DBT_EXECUTABLE" build \
                    --selector "$DBT_SELECTOR" \
                    --project-dir "$DBT_PROJECT_DIR" \
                    --profiles-dir "$DBT_PROJECT_DIR" \
                    --target dev; then
                exit 0
            fi

            PYTHONPATH="$DAGS_DIRECTORY" "$PROJECT_PYTHON" \
                -m support.common.release_cli fail-build "$RELEASE_ID"
            exit 1
        """

    @task.external_python(python=project_python, expect_airflow=False)
    def freeze_release(
        pipeline_spec: dict[str, Any],
        prepared: dict[str, Any],
        airflow_dag_id: str,
        dags_path: str,
    ) -> dict[str, Any]:
        import sys

        sys.path.insert(0, dags_path)

        from support.common.releases import create_release
        from support.common.runtime import PipelineSpec

        return create_release(
            PipelineSpec.from_dict(pipeline_spec),
            prepared,
            airflow_dag_id=airflow_dag_id,
            airflow_task_id="freeze_release",
        )

    @task.external_python(python=project_python, expect_airflow=False)
    def publish(frozen: dict[str, Any], dags_path: str) -> dict[str, Any]:
        import sys

        sys.path.insert(0, dags_path)

        from support.common.publication import publish_release

        return publish_release(
            frozen["manifest_path"], expected_release_id=frozen["release_id"]
        )

    @task.external_python(
        python=project_python,
        expect_airflow=False,
        do_xcom_push=False,
    )
    def activate(published: dict[str, Any], dags_path: str) -> None:
        import sys

        sys.path.insert(0, dags_path)

        from support.common.publication import activate_release

        activate_release(published["release_id"])

    dags_path = str(dags_directory)
    accepted = capture_and_accept(spec, "{{ run_id }}", dags_path)
    prepared = prepare_release(spec, accepted, "{{ run_id }}", dags_path)
    transformed = transform()
    prepared >> transformed
    frozen = freeze_release(spec, prepared, dag_id, dags_path)
    transformed >> frozen
    published = publish(frozen, dags_path)
    return activate(published, dags_path)
