import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_PROJECT = PROJECT_ROOT / "tests/fixtures/load_selection"
MACRO_PATH = PROJECT_ROOT / "airflow/dags/support/cwe/dbt/macros/selected_load.sql"
STATE_MODEL_PATH = MACRO_PATH.parents[1] / "models/state/selected_loads.sql"


@pytest.mark.parametrize(
    ("selection", "expected_ids"),
    [
        (None, [2, 3]),
        ({"mode": "latest"}, [2, 3]),
        ({"mode": "load_ids", "load_ids": ["resumed-load"]}, [2, 3]),
        (
            {
                "mode": "load_ids",
                "load_ids": ["resumed-load", "incomplete-load", "failed-load"],
            },
            [2, 3],
        ),
        ({"mode": "all"}, [1, 2, 3]),
        (
            {"mode": "exact", "load_date": "2026-11-12", "load_id": "resumed-load"},
            [2, 3],
        ),
        (
            {
                "mode": "date_range",
                "start_date": "2026-11-12",
                "end_date": "2026-11-12",
            },
            [2, 3],
        ),
        ({"mode": "after", "load_date": "2026-11-09", "load_id": "0"}, [1, 2, 3]),
        (
            {"mode": "exact", "load_date": "2026-11-10", "load_id": "resumed-load"},
            [],
        ),
        (
            {
                "mode": "date_range",
                "start_date": "2030-01-01",
                "end_date": "2030-01-02",
            },
            [],
        ),
        ({"mode": "after", "load_date": "2030-01-01", "load_id": "0"}, []),
        (
            {"mode": "exact", "load_date": "2026-11-14", "load_id": "incomplete-load"},
            [],
        ),
        ({"mode": "after", "load_date": "2026-11-20", "load_id": "9"}, [10]),
        ({"mode": "unprocessed"}, None),
    ],
    ids=[
        "default-latest",
        "latest",
        "load-id",
        "incomplete",
        "all-history",
        "exact",
        "date-range",
        "after",
        "exact-wrong-date",
        "empty-date-range",
        "empty-after",
        "exact-incomplete",
        "after-numeric-boundary",
        "reject-removed-mode",
    ],
)
def test_dbt_selects_completed_loads_across_partitions(
    tmp_path: Path, selection, expected_ids: list[int] | None
) -> None:
    project = tmp_path / "project"
    shutil.copytree(
        FIXTURE_PROJECT,
        project,
        ignore=shutil.ignore_patterns(".user.yml", "logs", "target"),
    )
    (project / "macros").mkdir()
    shutil.copyfile(MACRO_PATH, project / "macros/selected_load.sql")
    shutil.copyfile(STATE_MODEL_PATH, project / "models/selected_loads.sql")
    database_path = tmp_path / "selection.duckdb"
    landing = project / "landing"
    if selection and selection.get("load_id") == "9":
        landing = project / "numeric_landing"
        markers = []
        for load_id in [8, 9, 10, 11]:
            folder = landing / f"events/load_date=2026-11-20/load_id={load_id}"
            folder.mkdir(parents=True)
            (folder / "rows.jsonl").write_text(json.dumps({"row_id": load_id}) + "\n")
            markers.append(
                {
                    "load_id": str(load_id),
                    "status": 1 if load_id == 11 else 0,
                    # Completion dates deliberately differ from the landing date.
                    "inserted_at": "2026-11-24T00:00:00Z",
                }
            )
        (landing / "_dlt_loads").mkdir()
        (landing / "_dlt_loads/markers.jsonl").write_text(
            "\n".join(json.dumps(marker) for marker in markers) + "\n"
        )
    variables = {} if selection is None else {"load_selection": selection}

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "dbt.cli.main",
            "run",
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(project),
            "--target-path",
            str(project / "target"),
            "--log-path",
            str(project / "logs"),
            "--vars",
            json.dumps(variables),
        ],
        env={
            **os.environ,
            "TEST_DATABASE_PATH": str(database_path),
            "TEST_LANDING_PATH": str(landing),
            "DLT_LANDING_PATH": str(landing),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        },
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if expected_ids is None:
        assert result.returncode != 0
        assert (
            "load_selection.mode must be latest, exact, date_range, "
            "load_ids, all, or after" in result.stdout + result.stderr
        )
        return
    assert result.returncode == 0, result.stdout + result.stderr
    with duckdb.connect(str(database_path), read_only=True) as connection:
        rows = connection.execute(
            "SELECT row_id FROM selected_events ORDER BY row_id"
        ).fetchall()
        selected = connection.execute(
            "SELECT load_id FROM main_pipeline_state.selected_loads ORDER BY load_id"
        ).fetchall()
        expected_loads = [
            (load_id,)
            for load_id in sorted(
                {
                    str(row_id)
                    if row_id >= 8
                    else "older-load"
                    if row_id == 1
                    else "resumed-load"
                    for row_id in expected_ids
                }
            )
        ]
        assert selected == expected_loads
        assert connection.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema IN ('pipeline_state', 'main_pipeline_state') "
            "ORDER BY table_name"
        ).fetchall() == [("selected_loads",)]
    assert [row[0] for row in rows] == expected_ids


def test_repeated_selection_reprocesses_loads(tmp_path):
    project = tmp_path / "project"
    shutil.copytree(
        FIXTURE_PROJECT,
        project,
        ignore=shutil.ignore_patterns(".user.yml", "logs", "target"),
    )
    (project / "macros").mkdir()
    shutil.copyfile(MACRO_PATH, project / "macros/selected_load.sql")
    shutil.copyfile(STATE_MODEL_PATH, project / "models/selected_loads.sql")
    database = tmp_path / "selection.duckdb"

    def run():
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
                "--vars",
                json.dumps({"load_selection": {"mode": "all"}}),
            ],
            env={
                **os.environ,
                "TEST_DATABASE_PATH": str(database),
                "TEST_LANDING_PATH": str(project / "landing"),
                "DLT_LANDING_PATH": str(project / "landing"),
                "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            },
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        assert result.returncode == 0, result.stdout + result.stderr

    def rows(query):
        with duckdb.connect(str(database), read_only=True) as connection:
            return connection.execute(query).fetchall()

    run()
    assert rows("SELECT row_id FROM selected_events ORDER BY row_id") == [
        (1,),
        (2,),
        (3,),
    ]
    run()
    assert rows("SELECT row_id FROM selected_events ORDER BY row_id") == [
        (1,),
        (2,),
        (3,),
    ]
