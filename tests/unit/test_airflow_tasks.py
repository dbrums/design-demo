import json
import logging
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from airflow.sdk import DAG
from airflow.sdk.bases.skipmixin import SkipMixin
from airflow.serialization.serialized_objects import DagSerialization
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.deps.trigger_rule_dep import TriggerRuleDep
from jinja2 import Environment
from support.common.airflow_tasks import dbt, ingest, publish
from support.common.pipeline import (
    _build_load_selection,
    _run_options,
    build_pipeline,
)

COMPLETED_LOAD = {
    "load_ids": ["123.456", "125.789"],
    "load_date": "2026-11-12",
}

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def pipeline_options(tmp_path):
    return dict(
        project_venv=str(PROJECT_ROOT / ".venv"),
        ingest_callable="support.fixture.ingest:run_ingest",
        ingest_source="cwe",
        landing_url=str(tmp_path / "landing"),
        landing_dataset="fixture",
        landing_path=str(tmp_path / "landing/fixture"),
        pipelines_dir=str(tmp_path / "dlt"),
        database_path=str(tmp_path / "fixture.duckdb"),
        dbt_project_dir=str(tmp_path / "dbt"),
        dbt_runs_dir=str(tmp_path / "data_lake/dbt/fixture"),
        dbt_selector="fixture",
    )


@pytest.fixture
def dag(pipeline_options, tmp_path):
    with DAG("pipeline_test", default_args={"retries": 1}) as dag:
        build_pipeline(**pipeline_options, dags_directory=tmp_path)
    return dag


def run_request(conf=None, run_type="manual"):
    return SimpleNamespace(conf=conf or {}, run_type=run_type)


def render_dbt_command(task, *, selection=None):
    task.render_template_fields(
        {"ti": SimpleNamespace(task=task, xcom_pull=Mock(return_value=selection))}
    )
    return task.python_callable(*task.op_args, **task.op_kwargs)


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
def test_task_builder_accepts_load_policies(tmp_path, pipeline_options, policy) -> None:
    with DAG("load_policy_test") as dag:
        build_pipeline(
            **pipeline_options, multiple_load_policy=policy, dags_directory=tmp_path
        )

    assert set(dag.task_ids) == {
        "route",
        "ingest",
        "freshness",
        "select_input",
        "transform",
        "should_publish",
        "publish",
    }


@pytest.mark.parametrize("load_ids", [[], "not-a-list"])
def test_empty_or_invalid_returned_loads_are_rejected(load_ids) -> None:
    with pytest.raises(ValueError, match="non-empty load_ids"):
        _build_load_selection({"load_ids": load_ids}, "last")


@pytest.mark.parametrize("policy", ["all", "newest"])
def test_unsupported_load_policy_is_rejected(policy) -> None:
    with pytest.raises(ValueError, match="all_returned"):
        _build_load_selection(COMPLETED_LOAD, policy)


@pytest.mark.parametrize("policy", ["all", "newest"])
def test_task_builder_rejects_unsupported_load_policy(
    pipeline_options, tmp_path, policy
) -> None:
    with pytest.raises(ValueError, match="all_returned"):
        build_pipeline(
            **pipeline_options, multiple_load_policy=policy, dags_directory=tmp_path
        )


@pytest.mark.parametrize("run_type", ["manual", "scheduled"])
def test_normal_is_default(dag, run_type) -> None:
    request = run_request(run_type=run_type)
    assert dag.get_task("route").python_callable(request) == "ingest"
    assert dag.get_task("select_input").python_callable(COMPLETED_LOAD, request) == {
        "cwe": {"mode": "load_ids", "load_ids": ["125.789"]},
    }
    assert dag.get_task("should_publish").python_callable("artifacts", request)


@pytest.mark.parametrize(
    "publish,expected",
    [(None, True), (False, False), (True, True)],
    ids=["default", "opt-out", "explicit-publish"],
)
def test_replay_publication_defaults_and_overrides(dag, publish, expected) -> None:
    conf = {"run_mode": "replay", "load_selection": {"cwe": {"mode": "all"}}}
    if publish is not None:
        conf["publish"] = publish
    request = run_request(conf)
    assert dag.get_task("route").python_callable(request) == "select_input"
    assert dag.get_task("select_input").python_callable(None, request) == {
        "cwe": {"mode": "all"}
    }
    gate = dag.get_task("should_publish")
    assert gate.python_callable("artifacts", request) is expected


@pytest.mark.parametrize(
    "conf,run_type",
    [
        ({"run_mode": "typo"}, "manual"),
        ({"run_mode": "replay"}, "manual"),
        ({"run_mode": "replay", "load_selection": {"mode": "latest"}}, "manual"),
        (
            {"run_mode": "replay", "load_selection": {"cwe": {"mode": "latest"}}},
            "manual",
        ),
        ({"run_mode": "replay", "load_selection": {"mode": "all"}}, "manual"),
        ({"run_mode": "replay", "load_selection": {"mode": "all"}}, "scheduled"),
        ({"load_selection": {"mode": "all"}}, "manual"),
        ({"publish": "false"}, "manual"),
    ],
)
def test_invalid_requests_fail_before_ingestion(dag, conf, run_type) -> None:
    with pytest.raises(ValueError):
        dag.get_task("route").python_callable(run_request(conf, run_type))


def test_no_new_package_skips_all_downstream_tasks_after_freshness(dag, monkeypatch):
    gate = dag.get_task("select_input")
    skipped = Mock()
    monkeypatch.setattr(SkipMixin, "skip", skipped)
    assert "freshness" in gate.upstream_task_ids
    gate.op_args = ({"load_ids": []},)
    result = gate.execute(
        {
            "dag_run": run_request(),
            "task": gate,
            "ti": SimpleNamespace(map_index=-1),
        }
    )
    assert result is None
    assert {t.task_id for t in skipped.call_args.kwargs["tasks"]} == {
        "transform",
        "should_publish",
        "publish",
    }


@pytest.mark.parametrize(
    "branch,skipped_ids",
    [
        ("ingest", set()),
        ("select_input", {"ingest"}),
    ],
)
def test_native_branch_keeps_join_on_normal_and_replay_paths(
    dag, monkeypatch, branch, skipped_ids
):
    skipped = Mock()
    monkeypatch.setattr(SkipMixin, "_set_state_to_skipped", skipped)
    route = dag.get_task("route")
    route.skip_all_except(
        SimpleNamespace(task=route, map_index=-1, xcom_push=Mock()), branch
    )
    assert {task_id for task_id, _ in skipped.call_args.args[0]} == skipped_ids


@pytest.mark.parametrize(
    "failed_task,replay",
    [
        ("ingest", False),
        ("freshness", False),
        ("transform", False),
        ("transform", True),
    ],
)
def test_failures_propagate_to_the_publish_leaf(dag, failed_task, replay):
    states = {task_id: "success" for task_id in dag.task_ids}
    if replay:
        states.update(ingest="skipped", freshness="skipped")
    states[failed_task] = "failed"
    for task in dag.topological_sort():
        if task.task_id == failed_task:
            continue
        ti = SimpleNamespace(
            task=task,
            dag_id=dag.dag_id,
            run_id="test",
            region_index=-1,
            get_dagrun=lambda **_: None,
        )
        ti.set_state = lambda state, task_id=task.task_id, **_: (
            states.update({task_id: state}) or True
        )
        finished = [
            SimpleNamespace(
                task_id=t.task_id,
                task=t,
                state=states[t.task_id],
                map_index=-1,
                region_index=-1,
            )
            for t in task.upstream_list
        ]
        context = DepContext(finished_tis=finished, flag_upstream_failed=True)
        list(TriggerRuleDep()._get_dep_statuses(ti, context, session=None))
    assert states["publish"] == "upstream_failed"


def test_completed_empty_snapshot_is_not_treated_as_no_package(dag):
    assert dag.get_task("select_input").python_callable(
        {"load_ids": ["empty-snapshot"], "row_count": 0}, run_request()
    ) == {"cwe": {"mode": "load_ids", "load_ids": ["empty-snapshot"]}}


@pytest.mark.parametrize(
    "publish_config,expected", [({}, True), ({"publish": False}, False)]
)
def test_replay_publication_gate_after_success(
    dag, monkeypatch, publish_config, expected
):
    gate = dag.get_task("should_publish")
    gate.op_args = ("successful-build/artifacts",)
    skipped = Mock()
    monkeypatch.setattr(SkipMixin, "skip", skipped)
    assert (
        gate.execute(
            {
                "task": gate,
                "ti": SimpleNamespace(map_index=-1),
                "dag_run": run_request(
                    {
                        "run_mode": "replay",
                        "load_selection": {"cwe": {"mode": "all"}},
                        **publish_config,
                    }
                ),
            }
        )
        is expected
    )
    if expected:
        skipped.assert_not_called()
    else:
        assert {t.task_id for t in skipped.call_args.kwargs["tasks"]} == {"publish"}


def test_task_retries_can_be_overridden_independently(pipeline_options, tmp_path):
    with DAG("retry_test", default_args={"retries": 1}) as dag:
        tasks = build_pipeline(**pipeline_options, dags_directory=tmp_path)
        tasks["publish"].retries = 0
        tasks["freshness"].retries = 3
    assert tasks == dag.task_dict
    assert dag.get_task("publish").retries == 0
    assert dag.get_task("freshness").retries == 3
    assert dag.get_task("ingest").retries == dag.get_task("transform").retries == 1
    serialized = DagSerialization.from_dict(DagSerialization.to_dict(dag))
    assert serialized.get_task("publish").retries == 0
    assert serialized.get_task("freshness").retries == 3


def test_builder_requires_keyword_only_configuration(tmp_path):
    with pytest.raises(TypeError, match="positional"):
        build_pipeline(".venv")
    with pytest.raises(TypeError, match="required keyword-only"):
        build_pipeline(project_venv=".venv", dags_directory=tmp_path)


def test_tasks_can_be_reused_with_an_unrelated_spec(tmp_path):
    @dataclass
    class CustomSpec:
        python: str
        source: str
        dbt_dir: str

    config = CustomSpec(
        python=str(PROJECT_ROOT / ".venv/bin/python"),
        source="support.other.ingest:extract",
        dbt_dir=str(tmp_path / "other_dbt"),
    )
    with DAG("custom_pipeline", default_args={"retries": 1}) as dag:
        captured = ingest.override(task_id="capture", python=config.python)(
            ingest_callable=config.source,
            landing_url="s3://landing",
            pipelines_dir=str(tmp_path / "dlt"),
            dataset_name="other",
            dags_path=str(tmp_path),
        )
        built = dbt.override(task_id="custom_run", env={"CUSTOM_SOURCE": "other"})(
            "run",
            executable=str(PROJECT_ROOT / ".venv/bin/dbt"),
            project_dir=config.dbt_dir,
            profiles_dir=str(tmp_path / "profiles"),
            runs_dir=str(tmp_path / "attempts"),
            stage="custom_run",
            variables={"custom_input": ["one", "two"]},
        )
        captured >> built
        publish.override(task_id="deliver", python=config.python, retries=0)(
            str(tmp_path / "other.duckdb"), built, str(tmp_path)
        )
    assert set(dag.task_ids) == {"capture", "custom_run", "deliver"}
    assert dag.get_task("capture").op_kwargs["ingest_callable"] == config.source
    assert dag.get_task("capture").python == config.python
    assert dag.get_task("custom_run").upstream_task_ids == {"capture"}
    assert dag.get_task("custom_run").env == {"CUSTOM_SOURCE": "other"}
    assert dag.get_task("deliver").retries == 0
    assert not any(
        isinstance(value, CustomSpec)
        for task in dag.tasks
        for value in [*task.op_args, *task.op_kwargs.values()]
    )


def test_standard_pipeline_serializes_task_arguments(dag):
    encoded = json.dumps(DagSerialization.to_dict(dag))
    assert set(DagSerialization.from_dict(json.loads(encoded)).task_ids) == set(
        dag.task_ids
    )


@pytest.mark.parametrize(
    "source,selected_ids",
    [("cwe", ["125.789"]), ("inventory", ["123.456", "125.789"])],
)
def test_dag_loads_with_keyword_configuration(source, selected_ids):
    from airflow.dag_processing.dagbag import DagBag

    dag_file = PROJECT_ROOT / "airflow/dags/main" / source / f"{source}_ingest.py"
    bag = DagBag(dag_folder=str(dag_file), collect_dags=False)
    bag.process_file(str(dag_file))
    assert bag.import_errors == {}
    dag = bag.dags[f"{source}_ingest"]
    assert set(dag.task_ids) == {
        "route",
        "ingest",
        "freshness",
        "select_input",
        "transform",
        "should_publish",
        "publish",
    }
    assert dag.get_task("ingest").op_kwargs["dataset_name"] == source
    assert "pipeline_spec" not in dag.get_task("ingest").op_kwargs
    assert dag.get_task("transform").op_kwargs["selector"] == f"{source}_reporting"
    select = dag.get_task("select_input").python_callable
    assert select(COMPLETED_LOAD, run_request()) == {
        source: {"mode": "load_ids", "load_ids": selected_ids}
    }
    assert select({"load_ids": []}, run_request()) is None


def test_dbt_commands_are_separate_and_preserve_build_xcom(dag):
    freshness_task = dag.get_task("freshness")
    transform_task = dag.get_task("transform")
    assert (
        freshness_task.python_callable is transform_task.python_callable is dbt.function
    )
    assert freshness_task.upstream_task_ids == {"ingest"}
    assert transform_task.op_kwargs["variables"]["load_selection"].operator is (
        dag.get_task("select_input")
    )
    freshness = render_dbt_command(freshness_task)
    selection = {"cwe": {"mode": "all"}}
    build = render_dbt_command(transform_task, selection=selection)
    assert transform_task.op_kwargs["variables"]["load_selection"] == selection
    assert "source freshness" in freshness and "--select" not in freshness
    assert "freshness_try_" in freshness and "transform_try_" not in freshness
    assert " build " in build and "freshness" not in build and "docs" not in build
    assert "transform_try_" in build
    assert 'echo "$DBT_TARGET_PATH"' in build
    publish = dag.get_task("publish")
    assert publish.op_args[1].operator is dag.get_task("transform")
    assert dag.get_task("transform").upstream_task_ids == {"select_input"}


def test_freshness_receives_base_vars_without_an_ingestion_selection(
    pipeline_options, tmp_path
):
    variables = {"region": "EU", "load_selection": {"cwe": {"mode": "all"}}}
    with DAG("freshness_variables") as dag:
        build_pipeline(**pipeline_options, dbt_vars=variables, dags_directory=tmp_path)
    freshness = dag.get_task("freshness")
    assert freshness.op_kwargs["variables"] == variables
    assert "completed_load" not in freshness.op_kwargs
    assert dag.get_task("transform").op_kwargs["variables"]["region"] == "EU"


@pytest.mark.parametrize("replay", [False, True])
def test_input_selection_preserves_other_sources(pipeline_options, tmp_path, replay):
    configured = {
        "cwe": {"mode": "latest"},
        "other": {"mode": "lookback", "days": 7},
    }
    with DAG("source_selection") as dag:
        build_pipeline(
            **pipeline_options,
            dbt_vars={"load_selection": configured},
            dags_directory=tmp_path,
        )
    request = run_request(
        {"run_mode": "replay", "load_selection": {"cwe": {"mode": "all"}}}
        if replay
        else {}
    )
    selected = dag.get_task("select_input").python_callable(
        None if replay else COMPLETED_LOAD, request
    )
    assert selected == {
        "cwe": {"mode": "all"}
        if replay
        else {"mode": "load_ids", "load_ids": ["125.789"]},
        "other": {"mode": "lookback", "days": 7},
    }
    assert configured["cwe"] == {"mode": "latest"}


@pytest.mark.parametrize("stale_source", [False, True], ids=["no-checks", "stale"])
def test_generated_commands_execute_with_nondefault_target(
    pipeline_options, tmp_path, stale_source, installed_dbt_project
):
    project = installed_dbt_project(
        Path("tests/fixtures/load_selection"),
        dbt_python=Path(pipeline_options["project_venv"]) / "bin/python",
    )
    if stale_source:
        sources = project / "models/sources.yml"
        sources.write_text(
            sources.read_text().replace(
                "      - name: _dlt_loads\n        config:\n",
                "      - name: _dlt_loads\n        config:\n"
                "          loaded_at_field: inserted_at\n"
                "          freshness:\n"
                "            error_after: {count: 1, period: minute}\n"
                "            filter: \"status = {{ var('freshness_status') }}\"\n",
            )
        )
    pipeline_options = {
        **pipeline_options,
        "dbt_project_dir": str(project),
        "dbt_target": "test",
        "dbt_selector": "",
        "dbt_vars": {
            "fixture_note": "quotes ' and spaces",
            "freshness_status": 0,
            # The ingest source gets its selection only before transform, not freshness.
            "load_selection": {"other": {"mode": "lookback", "days": 7}},
        },
    }
    with DAG("dbt_command_test") as dag:
        build_pipeline(**pipeline_options, dags_directory=tmp_path)
    env = {
        **os.environ,
        **dag.get_task("transform").env,
        "TEST_DATABASE_PATH": str(tmp_path / "dbt.duckdb"),
        "TEST_LANDING_PATH": str(project / "landing"),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    request = run_request(
        {
            "run_mode": "replay",
            "load_selection": {"cwe": {"mode": "all"}},
        }
    )
    selection = dag.get_task("select_input").python_callable(None, request)
    for task_id, tries in [
        ("freshness", [1]),
        ("transform", [1, 2]),
    ]:
        for attempt in tries:
            command = render_dbt_command(dag.get_task(task_id), selection=selection)
            command = (
                Environment()
                .from_string(command)
                .render(
                    run_id="manual:test+run", ti=SimpleNamespace(try_number=attempt)
                )
            )
            result = subprocess.run(
                ["bash", "-c", command],
                env=env,
                text=True,
                capture_output=True,
                timeout=60,
                check=False,
            )
            if stale_source:
                assert task_id == "freshness"
                assert result.returncode != 0, result.stdout + result.stderr
                results = json.loads(
                    next(
                        (tmp_path / "data_lake/dbt/fixture").rglob("sources.json")
                    ).read_text()
                )
                assert results["results"][0]["status"] == "error"
                assert not list(tmp_path.rglob("run_results.json"))
                return
            assert result.returncode == 0, result.stdout + result.stderr
            artifacts = Path(result.stdout.strip().splitlines()[-1])
            assert artifacts.parent.name == f"{task_id}_try_{attempt}"
            assert (artifacts.parent / "logs/dbt.log").is_file()
            if task_id == "transform":
                results = json.loads((artifacts / "run_results.json").read_text())
                assert all(
                    r["status"] in {"success", "pass"} for r in results["results"]
                )
                assert results["args"]["target"] == "test"
                assert results["args"]["vars"]["load_selection"] == selection
                assert results["args"]["vars"]["fixture_note"] == "quotes ' and spaces"
                assert artifacts.parent.parent.name == "manual_test_run"
                assert not (artifacts / "catalog.json").exists()


def test_project_owns_replay_selection_fields():
    selection = {"other": {"mode": "project_specific", "batch": "kept-by-dbt"}}
    assert (
        _run_options({"run_mode": "replay", "load_selection": selection}, "manual")[
            "load_selection"
        ]
        == selection
    )


def test_publish_enables_info_logs_in_its_external_interpreter(
    dag, tmp_path, monkeypatch
):
    configure_logging = Mock()
    publish = Mock(return_value={"summary": 1})
    monkeypatch.setattr(logging, "basicConfig", configure_logging)
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setitem(
        sys.modules,
        "support.common.reporting",
        SimpleNamespace(
            publish_reporting=publish,
        ),
    )
    result = dag.get_task("publish").python_callable(
        "fixture.duckdb", str(tmp_path), str(tmp_path)
    )
    assert result == {"summary": 1}
    configure_logging.assert_called_once_with(level=logging.INFO)
    assert publish.call_args.kwargs["manifest_path"] == tmp_path / "manifest.json"


def test_ingest_forwards_explicit_arguments_without_a_spec(tmp_path, monkeypatch):
    run_ingest = Mock(return_value=COMPLETED_LOAD)
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setitem(
        sys.modules, "support.common.ingestion", SimpleNamespace(run_ingest=run_ingest)
    )
    arguments = {
        "ingest_callable": "support.other.ingest:extract",
        "landing_url": "s3://landing",
        "pipelines_dir": str(tmp_path / "dlt"),
        "dataset_name": "other",
    }
    assert ingest.function(**arguments, dags_path=str(tmp_path)) == COMPLETED_LOAD
    run_ingest.assert_called_once_with(**arguments)


def test_ingest_runs_in_the_project_interpreter_without_airflow(tmp_path):
    (tmp_path / "fixture_source.py").write_text(
        "from types import SimpleNamespace\n"
        "def extract(**kwargs):\n"
        "    return SimpleNamespace(\n"
        "        loads_ids=['fixture-load'], has_failed_jobs=False\n"
        "    )\n"
    )
    with DAG("external_ingest"):
        captured = ingest.override(
            python=str(PROJECT_ROOT / ".venv/bin/python"),
            env_vars={"PYTHONPATH": str(tmp_path)},
        )(
            ingest_callable="fixture_source:extract",
            landing_url=str(tmp_path / "landing"),
            pipelines_dir=str(tmp_path / "dlt"),
            dataset_name="fixture",
            dags_path=str(PROJECT_ROOT / "airflow/dags"),
        )
    operator = captured.operator
    operator._bundle_path = None
    result = operator._execute_python_callable_in_subprocess(Path(operator.python))
    assert result["load_ids"] == ["fixture-load"]
