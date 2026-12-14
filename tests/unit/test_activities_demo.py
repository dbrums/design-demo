import json
import shutil
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import date, datetime, timedelta
from subprocess import CompletedProcess

import pytest
from invoke.exceptions import Exit
from support.common.ingestion import run_ingest

from activities_demo import tasks as demo_tasks
from activities_demo.fixtures import (
    ANOMALY_DAY,
    FALL_QUIZ,
    QUIZ_1,
    QUIZ_3,
    prepare_fixtures,
)


def rows(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_install_ingest_recreates_the_dag_support_module(tmp_path, monkeypatch):
    support = tmp_path / "dags/support"
    demo = tmp_path / "demo"
    monkeypatch.setattr(demo_tasks, "SUPPORT", support)
    monkeypatch.setattr(demo_tasks, "DEMO", demo)

    demo_tasks.install_ingest.body(None)
    deployed = support / "activities/ingest.py"
    assert deployed.read_bytes() == demo_tasks.INGEST_SOURCE.read_bytes()
    demo_tasks.install_ingest.body(None)


def test_reset_accepts_uninitialized_airflow_but_checks_existing_runs(
    tmp_path, monkeypatch
):
    database = tmp_path / "airflow.db"
    events = iter(
        [
            CompletedProcess([], 1, "", "Database migration required."),
            CompletedProcess([], 0, f"sqlite:///{database}", ""),
            CompletedProcess([], 1, "", "Database migration required."),
            CompletedProcess([], 0, f"sqlite:///{database}", ""),
            CompletedProcess([], 0, '[{"state": "queued"}]', ""),
        ]
    )
    monkeypatch.setattr(demo_tasks, "airflow_cli", lambda *_: next(events))
    demo_tasks.require_idle(allow_uninitialized=True)

    with closing(sqlite3.connect(database)) as conn:
        conn.execute("CREATE TABLE dag_run (state TEXT)")

    with pytest.raises(Exit, match="Database migration required"):
        demo_tasks.require_idle(allow_uninitialized=True)
    with pytest.raises(Exit, match="Wait for the queued Activities run"):
        demo_tasks.require_idle(allow_uninitialized=True)


def test_activities_fixtures_are_repeatable_and_keep_the_walkthrough_scenarios(
    tmp_path,
):
    prepare_fixtures(tmp_path)
    contents = {
        path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()
    }
    prepare_fixtures(tmp_path)
    assert {path: path.read_bytes() for path in contents} == contents

    first, second, third = [
        rows(tmp_path / f"batch-{batch:04}.jsonl") for batch in (1, 2, 3)
    ]
    for batch in (first, second, third):
        assert Counter(item["zone"] for item in batch) == {1: 500, 2: 500}
    original = next(item for item in first if item["activity_id"] == QUIZ_1)
    correction = next(item for item in second if item["activity_id"] == QUIZ_1)
    collision = next(item for item in third if item["activity_id"] == QUIZ_1)
    assert (original["zone"], original["score"]) == (1, 70.0)
    assert (correction["zone"], correction["score"]) == (1, 85.0)
    assert (collision["zone"], collision["score"]) == (2, 60.0)
    assert correction["loaded_at"] == original["loaded_at"] < correction["updated_at"]
    assert (
        next(item for item in first if item["activity_id"] == FALL_QUIZ)[
            "testing_window"
        ]
        == "Fall"
    )
    assert {item["testing_window"] for item in second + third} == {"Winter"}
    for window, boundary, compare in (
        ("Fall", date(2026, 11, 30), max),
        ("Winter", date(2026, 12, 1), min),
    ):
        completion_dates = [
            datetime.fromisoformat(item["completed_at"]).date()
            for item in first + second + third
            if item["testing_window"] == window
        ]
        assert compare(completion_dates) == boundary
    late = next(item for item in second if item["activity_id"] == QUIZ_3)
    assert datetime.fromisoformat(late["loaded_at"]) - datetime.fromisoformat(
        late["completed_at"]
    ) == timedelta(hours=21)

    history = sorted((tmp_path / "baseline").glob("day-*.jsonl"))
    assert [date.fromisoformat(path.stem.removeprefix("day-")) for path in history] == [
        ANOMALY_DAY.date() - timedelta(days=days) for days in range(21, 0, -1)
    ]
    cases = {
        path.parent.name: rows(path)
        for path in tmp_path.glob("anomalies/*/batch-0004.jsonl")
    }
    assert {case: len(batch) for case, batch in cases.items()} == {
        "score": 1000,
        "volume": 500,
        "mix": 1000,
    }
    assert {item["zone"] for item in cases["volume"]} == {1}
    assert {
        datetime.fromisoformat(item["updated_at"]).date()
        for batch in cases.values()
        for item in batch
    } == {ANOMALY_DAY.date()}
    assert len(rows(tmp_path / "anomalies/volume/held-back.jsonl")) == 500


def test_activities_ingest_advances_by_filename_and_marks_completed_loads(
    tmp_path, monkeypatch
):
    source = tmp_path / "source"
    landing = tmp_path / "landing"
    fixtures = tmp_path / "fixtures"
    prepare_fixtures(fixtures)
    source.mkdir()
    monkeypatch.setenv("ACTIVITIES_SOURCE_DATA_DIR", str(source))

    def ingest():
        return run_ingest(
            ingest_callable="support.activities.ingest:run_ingest",
            landing_url=str(landing),
            pipelines_dir=tmp_path / "dlt",
            dataset_name="activities",
        )["load_ids"]

    load_ids = set()
    for batch in (1, 2):
        name = f"batch-{batch:04}.jsonl"
        shutil.copyfile(fixtures / name, source / name)
        [load_id] = ingest()
        load_ids.add(load_id)
        assert list(
            (landing / "activities/activities").glob(f"*/load_id={load_id}/*.jsonl*")
        )

    (source / "batch-0001.jsonl").touch()
    assert ingest() == []
    markers = [
        row
        for path in (landing / "activities/_dlt_loads").glob("*.jsonl")
        for row in rows(path)
    ]
    assert len(markers) == 2
    assert {row["load_id"] for row in markers if row["status"] == 0} == load_ids
