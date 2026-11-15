# pyright: reportMissingImports=false
# pyright: reportOperatorIssue=false, reportUnusedExpression=false

from __future__ import annotations

import json
import logging
import shlex
from pathlib import Path
from typing import Any

from airflow.sdk import task

MULTIPLE_LOAD_POLICIES = {"last", "all_returned"}


def build_pipeline(
    spec: dict[str, Any],
    *,
    dags_directory: Path,
    task_overrides: dict[str, dict[str, Any]] | None = None,
) -> Any:
    """Build normal/replay paths using native Airflow control flow."""
    overrides = task_overrides or {}
    for task_id, settings in overrides.items():
        if task_id not in {"ingest", "freshness", "transform", "publish"}:
            raise ValueError(f"Unknown pipeline task override: {task_id}")
        if {"task_id", "trigger_rule"} & settings.keys():
            raise ValueError("Task overrides cannot change task IDs or trigger rules")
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
    _validate_multiple_load_policy(multiple_load_policy)

    @task.branch
    def route(dag_run: Any = None) -> str:
        options = _run_options(dag_run.conf or {}, dag_run.run_type)
        return "select_input" if options["run_mode"] == "replay" else "ingest"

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

    dbt_env = {
        "DBT_EXECUTABLE": dbt_executable,
        "DBT_PROJECT_DIR": spec["dbt_project_dir"],
        "DBT_SELECTOR": spec.get("dbt_selector", ""),
        "DBT_TARGET": spec.get("dbt_target", "dev"),
        "DBT_RUNS_DIR": dbt_runs_dir,
        "DUCKDB_PATH": spec["database_path"],
        "DLT_LANDING_PATH": spec["landing_path"],
    }

    @task.bash(env=dbt_env, append_env=True, do_xcom_push=True)
    def freshness(completed_load: dict[str, Any]) -> str:
        variables = dict(spec.get("dbt_vars", {}))
        if completed_load["load_ids"]:
            variables["load_selection"] = _build_load_selection(
                completed_load, multiple_load_policy
            )
        return _dbt_command("source freshness", "freshness", variables)

    @task.short_circuit(trigger_rule="none_failed_min_one_success")
    def select_input(
        completed_load: dict[str, Any] | None, dag_run: Any = None
    ) -> dict[str, Any] | None:
        options = _run_options(dag_run.conf or {}, dag_run.run_type)
        if options["run_mode"] == "replay":
            return options["load_selection"]
        if completed_load is None:
            raise ValueError("Normal runs require a successful ingest result")
        if not completed_load["load_ids"]:
            logging.getLogger(__name__).info(
                "No new load package; freshness passed, skipping build/publication"
            )
            return None
        return _build_load_selection(completed_load, multiple_load_policy)

    @task.bash(env=dbt_env, append_env=True, do_xcom_push=True)
    def transform(load_selection: dict[str, Any]) -> str:
        variables = {**spec.get("dbt_vars", {}), "load_selection": load_selection}
        command = (
            'build --selector "$DBT_SELECTOR"' if spec.get("dbt_selector") else "build"
        )
        return _dbt_command(command, "transform", variables)

    @task.short_circuit
    def should_publish(artifacts_path: str, dag_run: Any = None) -> bool:
        # Depend on a successful build, even for build-only replay.
        return _run_options(dag_run.conf or {}, dag_run.run_type)["publish"]

    @task.external_python(python=project_python, expect_airflow=False)
    def publish(
        database_path: str,
        artifacts_path: str,
        dags_path: str,
        project_root: str,
    ) -> dict[str, Any]:
        import logging
        import sys
        from pathlib import Path

        # This interpreter has no Airflow logging setup; stderr is task-captured.
        logging.basicConfig(level=logging.INFO)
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
    routed = route()
    ingested = ingest.override(**overrides.get("ingest", {}))(spec, dags_path)
    checked = freshness.override(**overrides.get("freshness", {}))(ingested)
    selected = select_input(ingested)
    routed >> [ingested, selected]
    checked >> selected
    transformed = transform.override(**overrides.get("transform", {}))(selected)
    publication_requested = should_publish(transformed)
    published = publish.override(**overrides.get("publish", {}))(
        spec["database_path"],
        transformed,
        dags_path,
        spec["project_root"],
    )
    publication_requested >> published
    return published


def _dbt_command(command: str, stage: str, variables: dict[str, Any]) -> str:
    run_attempt_path = (
        "{{ run_id | replace(':', '_') | replace('+', '_') }}"
        f"/{stage}_try_" + "{{ ti.try_number }}"
    )
    return f"""
        set -euo pipefail
        RUN_ATTEMPT_PATH="$DBT_RUNS_DIR/{run_attempt_path}"
        DBT_TARGET_PATH="$RUN_ATTEMPT_PATH/artifacts"
        DBT_LOG_PATH="$RUN_ATTEMPT_PATH/logs"
        "$DBT_EXECUTABLE" --log-path "$DBT_LOG_PATH" {command} \\
            --project-dir "$DBT_PROJECT_DIR" --profiles-dir "$DBT_PROJECT_DIR" \\
            --target-path "$DBT_TARGET_PATH" --target "$DBT_TARGET" \\
            --vars {shlex.quote(json.dumps(variables))}
        echo "$DBT_TARGET_PATH"
    """


def _run_options(conf: dict[str, Any], run_type: str) -> dict[str, Any]:
    mode = conf.get("run_mode", "normal")
    if mode not in {"normal", "replay"}:
        raise ValueError("run_mode must be normal or replay")
    selection = conf.get("load_selection")
    if mode == "replay":
        if run_type != "manual":
            raise ValueError("Replay requires an explicitly triggered manual run")
        if (
            not isinstance(selection, dict)
            or not selection.get("mode")
            or selection["mode"] == "latest"
        ):
            raise ValueError("Replay requires explicit load_selection, not latest")
        # Each dbt project validates the fields/semantics of its selection modes.
    elif selection is not None:
        raise ValueError("load_selection requires run_mode=replay")
    publish = conf.get("publish", mode == "normal")
    if not isinstance(publish, bool):
        raise ValueError("publish must be a JSON boolean")
    return {"run_mode": mode, "load_selection": selection, "publish": publish}


def _build_load_selection(
    completed_load: dict[str, str | list[str]], multiple_load_policy: str
) -> dict[str, str | list[str]]:
    load_ids = completed_load["load_ids"]
    if not isinstance(load_ids, list) or not load_ids:
        raise ValueError("completed load must contain a non-empty load_ids list")

    _validate_multiple_load_policy(multiple_load_policy)
    return {
        "mode": "load_ids",
        "load_ids": load_ids[-1:] if multiple_load_policy == "last" else load_ids,
    }


def _validate_multiple_load_policy(policy: str) -> None:
    if policy in MULTIPLE_LOAD_POLICIES:
        return

    supported = ", ".join(sorted(MULTIPLE_LOAD_POLICIES))
    raise ValueError(
        f"multiple_load_policy must be one of: {supported}; got {policy!r}"
    )
