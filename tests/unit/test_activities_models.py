import json
import os
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import duckdb
from support.common.ingestion import run_ingest

from tooling.activities_demo.fixtures import (
    FALL_QUIZ,
    QUIZ_1,
    QUIZ_2,
    QUIZ_3,
    prepare_fixtures,
)

PROJECT = Path("airflow/dags/support/activities/dbt")


def test_activities_keep_newer_versions_and_audit_guids_across_loads(
    tmp_path, monkeypatch, installed_dbt_project
):
    project = installed_dbt_project(PROJECT)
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

    def build(load_id, expected=0):
        selection = {"activities": {"mode": "load_ids", "load_ids": [load_id]}}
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
                "DUCKDB_PATH": str(database),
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
    build(first)
    assert report(QUIZ_1)[:3] == (1, 70.0, date(2027, 1, 11))
    assert report(QUIZ_2)[:3] == (2, 80.0, date(2027, 1, 11))
    assert report(FALL_QUIZ) is None

    build(land(2))
    corrected = report(QUIZ_1)
    assert corrected[:3] == (1, 85.0, date(2027, 1, 11))
    assert report(QUIZ_3)[:3] == (1, 95.0, date(2027, 1, 11))
    build(first)
    assert report(QUIZ_1) == corrected

    build(land(3), expected=1)
    results = json.loads((project / "target/run_results.json").read_text())["results"]
    failed = [result["unique_id"] for result in results if result["status"] == "fail"]
    assert len(failed) == 1
    assert failed[0].startswith("test.activities.unique_rpt_activities_activity_pk.")
