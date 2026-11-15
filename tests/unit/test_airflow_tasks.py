import pytest
from airflow.sdk import DAG
from support.common.airflow_tasks import _build_load_selection, build_pipeline

COMPLETED_LOAD = {
    "load_ids": ["123.456", "125.789"],
    "load_date": "2026-11-12",
}


def test_last_load_policy_selects_only_last_load() -> None:
    assert _build_load_selection(COMPLETED_LOAD, "last") == {
        "mode": "load_ids",
        "load_ids": ["125.789"],
    }


def test_all_returned_policy_selects_every_returned_load() -> None:
    assert _build_load_selection(COMPLETED_LOAD, "all_returned") == {
        "mode": "load_ids",
        "load_ids": ["123.456", "125.789"],
    }


@pytest.mark.parametrize("load_date", [None, "2020-01-01", "2026-11-14"])
def test_last_policy_does_not_depend_on_attempt_date(load_date) -> None:
    completed_load = {"load_ids": ["resumed-load"]}
    if load_date is not None:
        completed_load["load_date"] = load_date

    assert _build_load_selection(completed_load, "last") == {
        "mode": "load_ids",
        "load_ids": ["resumed-load"],
    }


@pytest.mark.parametrize("policy", ["last", "all_returned"])
def test_task_builder_accepts_load_policies(tmp_path, policy) -> None:
    spec = {
        "project_root": str(tmp_path),
        "project_venv": str(tmp_path / ".venv"),
        "landing_dataset": "fixture",
        "landing_path": str(tmp_path / "landing"),
        "database_path": str(tmp_path / "fixture.duckdb"),
        "dbt_project_dir": str(tmp_path / "dbt"),
        "dbt_selector": "fixture",
        "multiple_load_policy": policy,
    }
    with DAG("load_policy_test") as dag:
        build_pipeline(spec, dags_directory=tmp_path)

    assert set(dag.task_ids) == {"ingest", "transform", "publish"}


@pytest.mark.parametrize("load_ids", [[], "not-a-list"])
def test_empty_or_invalid_returned_loads_are_rejected(load_ids) -> None:
    with pytest.raises(ValueError, match="non-empty load_ids"):
        _build_load_selection({"load_ids": load_ids}, "last")


@pytest.mark.parametrize("policy", ["all", "newest"])
def test_unsupported_load_policy_is_rejected(policy) -> None:
    with pytest.raises(ValueError, match="all_returned"):
        _build_load_selection(COMPLETED_LOAD, policy)


@pytest.mark.parametrize("policy", ["all", "newest"])
def test_task_builder_rejects_unsupported_load_policy(tmp_path, policy) -> None:
    with pytest.raises(ValueError, match="all_returned"):
        build_pipeline(
            {
                "project_root": str(tmp_path),
                "project_venv": str(tmp_path / ".venv"),
                "landing_dataset": "fixture",
                "multiple_load_policy": policy,
            },
            dags_directory=tmp_path,
        )
