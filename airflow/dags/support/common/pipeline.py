# pyright: reportMissingImports=false
# pyright: reportOperatorIssue=false, reportUnusedExpression=false

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from airflow.sdk import task
from support.common.airflow_tasks import dbt, ingest, publish

MULTIPLE_LOAD_POLICIES = {"last", "all_returned"}


def build_pipeline(
    *,
    dags_directory: Path,
    project_venv: str,
    ingest_callable: str,
    ingest_source: str,
    landing_url: str,
    landing_dataset: str,
    landing_path: str,
    pipelines_dir: str,
    database_path: str,
    dbt_project_dir: str,
    dbt_runs_dir: str,
    dbt_selector: str = "",
    dbt_target: str = "dev",
    dbt_vars: dict[str, Any] | None = None,
    multiple_load_policy: str = "last",
) -> dict[str, Any]:
    """Assemble the standard normal/replay flow and return native task handles."""
    _validate_multiple_load_policy(multiple_load_policy)
    dbt_vars = dict(dbt_vars or {})
    project_python = str(Path(project_venv) / "bin" / "python")
    dbt_options = {
        "executable": str(Path(project_venv) / "bin" / "dbt"),
        "project_dir": dbt_project_dir,
        "runs_dir": dbt_runs_dir,
        "target": dbt_target,
    }
    dbt_env = {
        "DUCKDB_PATH": database_path,
        "DLT_LANDING_PATH": landing_path,
    }

    @task.branch
    def route(dag_run: Any = None) -> str:
        options = _run_options(dag_run.conf or {}, dag_run.run_type)
        return "select_input" if options["run_mode"] == "replay" else "ingest"

    @task.short_circuit(trigger_rule="none_failed_min_one_success")
    def select_input(
        completed_load: dict[str, Any] | None, dag_run: Any = None
    ) -> dict[str, Any] | None:
        options = _run_options(dag_run.conf or {}, dag_run.run_type)
        if options["run_mode"] == "replay":
            return {**dbt_vars.get("load_selection", {}), **options["load_selection"]}
        if completed_load is None:
            raise ValueError("Normal runs require a successful ingest result")
        if not completed_load["load_ids"]:
            logging.getLogger(__name__).info(
                "No new load package; freshness passed, skipping build/publication"
            )
            return None
        return {
            **dbt_vars.get("load_selection", {}),
            ingest_source: _build_load_selection(completed_load, multiple_load_policy),
        }

    @task.short_circuit
    def should_publish(artifacts_path: str, dag_run: Any = None) -> bool:
        # Depend on a successful build, even for build-only replay.
        return _run_options(dag_run.conf or {}, dag_run.run_type)["publish"]

    dags_path = str(dags_directory)
    routed = route()
    ingested = ingest.override(python=project_python)(
        ingest_callable=ingest_callable,
        landing_url=landing_url,
        pipelines_dir=pipelines_dir,
        dataset_name=landing_dataset,
        dags_path=dags_path,
    )
    checked = dbt.override(task_id="freshness", env=dbt_env)(
        "source freshness", stage="freshness", variables=dbt_vars, **dbt_options
    )
    ingested >> checked
    selected = select_input(ingested)
    routed >> [ingested, selected]
    checked >> selected
    transformed = dbt.override(task_id="transform", env=dbt_env)(
        "build",
        stage="transform",
        variables={**dbt_vars, "load_selection": selected},
        selector=dbt_selector,
        **dbt_options,
    )
    publication_requested = should_publish(transformed)
    published = publish.override(python=project_python)(
        database_path, transformed, dags_path
    )
    publication_requested >> published
    return {
        result.operator.task_id: result.operator
        for result in [
            routed,
            ingested,
            checked,
            selected,
            transformed,
            publication_requested,
            published,
        ]
    }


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
            or not selection
            or any(
                not isinstance(value, dict)
                or not value.get("mode")
                or value["mode"] == "latest"
                for value in selection.values()
            )
        ):
            raise ValueError(
                "Replay requires source-keyed explicit load_selection, not latest"
            )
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
