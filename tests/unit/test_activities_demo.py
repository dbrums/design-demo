import json
import shutil
from collections import Counter
from datetime import datetime, timedelta

from support.common.ingestion import run_ingest

from tooling.activities_demo.fixtures import FALL_QUIZ, QUIZ_1, QUIZ_3, prepare_fixtures


def rows(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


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
    late = next(item for item in second if item["activity_id"] == QUIZ_3)
    assert datetime.fromisoformat(late["loaded_at"]) - datetime.fromisoformat(
        late["completed_at"]
    ) == timedelta(hours=21)

    history = sorted((tmp_path / "history").glob("day-*.jsonl"))
    assert len(history) == 21
    last_day_keys = {(item["zone"], item["activity_id"]) for item in rows(history[-1])}
    cases = {
        path.parent.name: rows(path)
        for path in tmp_path.glob("anomalies/*/batch-0004.jsonl")
    }
    assert {case: len(batch) for case, batch in cases.items()} == {
        "score": 1000,
        "volume": 500,
        "lag": 1000,
        "mix": 1000,
        "corrections": 1000,
    }
    assert {item["zone"] for item in cases["volume"]} == {1}
    assert len(rows(tmp_path / "anomalies/volume/held-back.jsonl")) == 500
    assert (
        sum(
            (item["zone"], item["activity_id"]) in last_day_keys
            for item in cases["corrections"]
        )
        == 300
    )
    assert len(rows(tmp_path / "profiling/activities.jsonl")) == 2000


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
