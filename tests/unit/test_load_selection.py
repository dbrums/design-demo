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
            [3],
        ),
    ],
    ids=["default-latest", "latest", "load-id", "incomplete", "all-history", "exact"],
)
def test_dbt_selects_completed_loads_across_partitions(
    tmp_path: Path, selection, expected_ids: list[int]
) -> None:
    project = tmp_path / "project"
    shutil.copytree(
        FIXTURE_PROJECT,
        project,
        ignore=shutil.ignore_patterns(".user.yml", "logs", "target"),
    )
    (project / "macros").mkdir()
    shutil.copyfile(MACRO_PATH, project / "macros/selected_load.sql")
    database_path = tmp_path / "selection.duckdb"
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
            "TEST_LANDING_PATH": str(project / "landing"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        },
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    with duckdb.connect(str(database_path), read_only=True) as connection:
        rows = connection.execute(
            "SELECT row_id FROM selected_events ORDER BY row_id"
        ).fetchall()
    assert [row[0] for row in rows] == expected_ids
