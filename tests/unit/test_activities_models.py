import json
import os
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import duckdb
from support.common.ingestion import run_ingest

from activities_demo.fixtures import (
    FALL_QUIZ,
    QUIZ_1,
    QUIZ_2,
    QUIZ_3,
    prepare_fixtures,
)
from activities_demo.project import (
    add_aggregate,
    add_package,
    add_tests,
    include_fall,
    install_models,
    repair_key,
)

SHARED_PACKAGE = Path(__file__).resolve().parents[2] / "airflow/dags/support/common/dbt"


def test_activities_keep_newer_versions_and_audit_guids_across_loads(
    tmp_path, monkeypatch
):
    project = tmp_path / "activities/dbt"
    subprocess.run(
        [
            sys.executable,
            "-m",
            "copier",
            "copy",
            "--defaults",
            "-d",
            "project_name=activities",
            "-d",
            "source_name=activities",
            "-d",
            "resource_name=activities",
            "-d",
            "resource_key=activity_id",
            "templates/dbt-project",
            str(project),
        ],
        capture_output=True,
        check=True,
    )
    shared = tmp_path / "common/dbt"
    shared.parent.mkdir()
    shared.symlink_to(SHARED_PACKAGE, target_is_directory=True)
    install_models(project)
    add_tests(project)
    add_package(project, "dbt-labs/dbt_utils")
    deps = subprocess.run(
        [sys.executable, "-m", "dbt.cli.main", "deps", "--project-dir", str(project)],
        env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert deps.returncode == 0, deps.stdout + deps.stderr
    database = tmp_path / "activities.duckdb"
    landing = tmp_path / "landing"
    fixtures = tmp_path / "fixtures"
    source = tmp_path / "source"
    source.mkdir()
    prepare_fixtures(fixtures)
    monkeypatch.setenv("ACTIVITIES_SOURCE_DATA_DIR", str(source))

    def land(batch):
        name = f"batch-{batch:04}.jsonl"
        shutil.copyfile(fixtures / name, source / name)
        [load_id] = run_ingest(
            ingest_callable="support.activities.ingest:run_ingest",
            landing_url=str(landing),
            pipelines_dir=tmp_path / "dlt",
            dataset_name="activities",
        )["load_ids"]
        return load_id

    def build(load_ids, *, expected=0, db=database):
        selection = {"activities": {"mode": "load_ids", "load_ids": load_ids}}
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "dbt.cli.main",
                "build",
                "--project-dir",
                str(project),
                "--profiles-dir",
                str(project),
                "--selector",
                "activities_reporting",
                "--vars",
                json.dumps({"load_selection": selection}),
            ],
            env={
                **os.environ,
                "DUCKDB_PATH": str(db),
                "DLT_LANDING_PATH": str(landing / "activities"),
                "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            },
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        assert result.returncode == expected, result.stdout + result.stderr

    def report(activity_id):
        with duckdb.connect(str(database), read_only=True) as connection:
            return connection.execute(
                """
                select zone, score, activity_date, _last_updated_at
                from reporting.rpt_activities
                where activity_id = ?
                """,
                [activity_id],
            ).fetchone()

    first = land(1)
    build([first])
    assert report(QUIZ_1)[:3] == (1, 70.0, date(2027, 1, 11))
    assert report(QUIZ_2)[:3] == (2, 80.0, date(2027, 1, 11))
    assert report(FALL_QUIZ) is None

    second = land(2)
    build([second])
    corrected = report(QUIZ_1)
    assert corrected[:3] == (1, 85.0, date(2027, 1, 11))
    assert report(QUIZ_3)[:3] == (1, 95.0, date(2027, 1, 11))
    build([first])
    assert report(QUIZ_1) == corrected

    third = land(3)
    build([third], expected=1)
    results = json.loads((project / "target/run_results.json").read_text())["results"]
    failed = [result["unique_id"] for result in results if result["status"] == "fail"]
    assert len(failed) == 1
    assert failed[0].startswith("test.activities.unique_rpt_activities_activity_pk.")

    rebuilt = tmp_path / "activities_by_zone.duckdb"
    repair_key(project)
    build([first, second, third], db=rebuilt)

    def by_zone(activity_id):
        with duckdb.connect(str(rebuilt), read_only=True) as connection:
            return connection.execute(
                """
                select zone, score, activity_pk, _last_updated_at
                from reporting.rpt_activities_by_zone
                where activity_id = ?
                order by zone
                """,
                [activity_id],
            ).fetchall()

    winter = by_zone(QUIZ_1)
    assert [row[:2] for row in winter] == [(1, 85.0), (2, 60.0)]
    assert winter[0][2] != winter[1][2]
    assert by_zone(FALL_QUIZ) == []

    include_fall(project)
    build([first], db=rebuilt)
    assert by_zone(QUIZ_1) == winter
    [fall] = by_zone(FALL_QUIZ)
    assert fall[:2] == (1, 76.0)
    assert fall[3] > winter[0][3]

    with duckdb.connect(str(rebuilt), read_only=True) as connection:
        assert connection.execute(
            """
            select count(*) from information_schema.tables
            where table_name = 'rpt_activity_score_summary'
            """
        ).fetchone() == (0,)

    add_aggregate(project)
    build([first, second, third], db=rebuilt)
    manifest = json.loads((project / "target/manifest.json").read_text())["nodes"]
    results = json.loads((project / "target/run_results.json").read_text())["results"]
    successful_publications = {
        manifest[result["unique_id"]]["alias"]
        for result in results
        if result["status"] == "success"
        and manifest[result["unique_id"]]["config"]["meta"]
        .get("publish", {})
        .get("enabled")
    }
    assert successful_publications == {
        "rpt_activities_by_zone",
        "rpt_activity_score_summary",
    }

    with duckdb.connect(str(rebuilt), read_only=True) as connection:
        summary = connection.execute(
            """
            select activity_date, zone, testing_window, activity_count,
                   round(average_score, 8)
            from reporting.rpt_activity_score_summary
            order by activity_date, zone, testing_window
            """
        ).fetchall()
        expected = connection.execute(
            """
            select activity_date, zone, testing_window, count(*), round(avg(score), 8)
            from reporting.rpt_activities_by_zone
            group by activity_date, zone, testing_window
            order by activity_date, zone, testing_window
            """
        ).fetchall()
    assert summary == expected
    assert {row[2] for row in summary} == {"Fall", "Winter"}
    assert sum(row[3] for row in summary) == 2999

    def quiz_versions():
        with duckdb.connect(str(rebuilt), read_only=True) as connection:
            return connection.execute(
                """
                select score, first_arrived_at, is_selected
                from staging.stg_activities
                where activity_id = ? and zone = 1
                order by updated_at
                """,
                [QUIZ_1],
            ).fetchall()

    before = quiz_versions()
    shutil.copyfile(fixtures / "batch-0001.jsonl", fixtures / "batch-0004.jsonl")
    redelivered = land(4)
    build([redelivered], db=rebuilt)
    assert quiz_versions() == [(70.0, before[0][1], True), (85.0, before[1][1], False)]
    assert by_zone(QUIZ_1) == winter
