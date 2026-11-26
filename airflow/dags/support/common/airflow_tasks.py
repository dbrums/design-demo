# pyright: reportMissingImports=false

from __future__ import annotations

import json
import shlex
from typing import Any

from airflow.sdk import task


@task.external_python(expect_airflow=False)
def ingest(
    *,
    ingest_callable: str,
    landing_url: str,
    pipelines_dir: str,
    dataset_name: str,
    dags_path: str,
) -> dict[str, str | list[str]]:
    """Run a dlt entrypoint; configure the interpreter with .override(python=...)."""
    import sys

    sys.path.insert(0, dags_path)
    from support.common.ingestion import run_ingest

    return run_ingest(
        ingest_callable=ingest_callable,
        landing_url=landing_url,
        pipelines_dir=pipelines_dir,
        dataset_name=dataset_name,
    )


@task.bash(append_env=True, do_xcom_push=True)
def dbt(
    command: str,
    *,
    executable: str,
    project_dir: str,
    runs_dir: str,
    stage: str,
    variables: dict[str, Any] | None = None,
    target: str = "dev",
    profiles_dir: str | None = None,
    selector: str = "",
) -> str:
    """Run a developer-supplied dbt command and return its attempt artifact path.

    Configure project-specific environment variables through .override(env=...).
    This task does not interpret variables or impose selection/replay policy.
    """
    run_attempt_path = (
        "{{ run_id | replace(':', '_') | replace('+', '_') }}"
        f"/{stage}_try_" + "{{ ti.try_number }}"
    )
    selector_arg = f" --selector {shlex.quote(selector)}" if selector else ""
    return f"""
        set -euo pipefail
        RUN_ATTEMPT_PATH={shlex.quote(runs_dir)}/"{run_attempt_path}"
        DBT_TARGET_PATH="$RUN_ATTEMPT_PATH/artifacts"
        DBT_LOG_PATH="$RUN_ATTEMPT_PATH/logs"
        {shlex.quote(executable)} --log-path "$DBT_LOG_PATH" {command}{selector_arg} \\
            --project-dir {shlex.quote(project_dir)} \\
            --profiles-dir {shlex.quote(profiles_dir or project_dir)} \\
            --target-path "$DBT_TARGET_PATH" --target {shlex.quote(target)} \\
            --vars {shlex.quote(json.dumps(variables or {}))}
        echo "$DBT_TARGET_PATH"
    """


@task.external_python(expect_airflow=False)
def publish(
    database_path: str,
    artifacts_path: str,
    dags_path: str,
) -> dict[str, Any]:
    """Publish a completed dbt build; configure the interpreter via .override()."""
    import logging
    import sys
    from pathlib import Path

    # This interpreter has no Airflow logging setup; stderr is task-captured.
    logging.basicConfig(level=logging.INFO)
    sys.path.insert(0, dags_path)
    from support.common.reporting import publish_reporting

    artifacts = Path(artifacts_path)
    return publish_reporting(
        database_path,
        manifest_path=artifacts / "manifest.json",
        run_results_path=artifacts / "run_results.json",
    )
