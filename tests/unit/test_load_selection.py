import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_PROJECT = PROJECT_ROOT / "tests/fixtures/load_selection"
MACRO_PATH = PROJECT_ROOT / "airflow/dags/support/cwe/dbt/macros/selected_load.sql"
STATE_MODEL_PATH = MACRO_PATH.parents[1] / "models/state/selected_loads.sql"


@pytest.fixture
def selection_project(tmp_path):
    project = tmp_path / "project"
    shutil.copytree(
        FIXTURE_PROJECT,
        project,
        ignore=shutil.ignore_patterns(".user.yml", "logs", "target"),
    )
    (project / "macros").mkdir()
    shutil.copyfile(MACRO_PATH, project / "macros/selected_load.sql")
    shutil.copyfile(STATE_MODEL_PATH, project / "models/selected_loads.sql")
    return project


def run_selection(project, database, selections, **extra_env):
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "dbt.cli.main",
            "run",
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(project),
            "--vars",
            json.dumps({"load_selection": selections}),
        ],
        env={
            **os.environ,
            "TEST_DATABASE_PATH": str(database),
            "TEST_LANDING_PATH": str(project / "landing"),
            "DLT_LANDING_PATH": str(project / "landing"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            **extra_env,
        },
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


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
    tmp_path: Path, selection_project, selection, expected_ids: list[int] | None
) -> None:
    project = selection_project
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
    variables = {} if selection is None else {"load_selection": {"cwe": selection}}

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
            "load_selection.cwe.mode must be latest, exact, "
            "date_range, load_ids, all, after, or lookback"
            in result.stdout
            + result.stderr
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
                json.dumps({"load_selection": {"cwe": {"mode": "all"}}}),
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


@pytest.mark.parametrize("days", [0, 7])
def test_sources_have_independent_selections_and_lookback_boundaries(
    tmp_path, selection_project, days
):
    project = selection_project
    sources = project / "models/sources.yml"
    source_text = sources.read_text()
    sources.write_text(
        source_text
        + source_text.split("sources:\n", 1)[1]
        .replace("name: cwe", "name: other")
        .replace("TEST_LANDING_PATH", "OTHER_LANDING_PATH")
    )
    (project / "models/selected_loads.sql").write_text(
        "{{ config(materialized='table', schema='pipeline_state') }}\n"
        "select * from (\n"
        "{{ resolve_selected_loads('cwe', env_var('TEST_LANDING_PATH')) }}\n)\n"
        "union all\nselect * from (\n"
        "{{ resolve_selected_loads('other', env_var('OTHER_LANDING_PATH')) }}\n)\n"
    )
    (project / "models/selected_other_events.sql").write_text(
        "select row_id from {{ source('other', 'events') }} as landed\n"
        "where {{ selected_load_predicate('other', 'landed') }}\n"
    )
    today = datetime.now(UTC).date()
    for source_name, loads in {
        "cwe": [("shared", 8, 1, 0), ("other-only", 0, 2, 0)],
        "other": [
            ("shared", 8, 11, 0),
            ("other-only", 0, 12, 0),
            ("boundary", 7, 13, 0),
            ("yesterday", 1, 14, 0),
            ("future", -1, 15, 0),
            ("pending", 0, 16, 1),
        ],
    }.items():
        markers = []
        for load_id, age, row_id, status in loads:
            load_date = today - timedelta(days=age)
            folder = (
                tmp_path
                / source_name
                / f"events/load_date={load_date}/load_id={load_id}"
            )
            folder.mkdir(parents=True)
            (folder / "rows.jsonl").write_text(json.dumps({"row_id": row_id}) + "\n")
            markers.append(
                {
                    "load_id": load_id,
                    "status": status,
                    "inserted_at": f"{today}T00:00:00Z",
                }
            )
        marker_folder = tmp_path / source_name / "_dlt_loads"
        marker_folder.mkdir()
        (marker_folder / "markers.jsonl").write_text(
            "\n".join(json.dumps(marker) for marker in markers) + "\n"
        )
    database = tmp_path / "multiple.duckdb"
    result = run_selection(
        project,
        database,
        {
            "cwe": {
                "mode": "exact",
                "load_date": str(today - timedelta(days=8)),
                "load_id": "shared",
            },
            "other": {"mode": "lookback", "days": days},
        },
        TEST_LANDING_PATH=str(tmp_path / "cwe"),
        OTHER_LANDING_PATH=str(tmp_path / "other"),
    )
    assert result.returncode == 0, result.stdout + result.stderr
    with duckdb.connect(str(database), read_only=True) as connection:
        assert connection.execute("select row_id from selected_events").fetchall() == [
            (1,)
        ]
        assert connection.execute(
            "select row_id from selected_other_events order by row_id"
        ).fetchall() == ([(12,)] if days == 0 else [(12,), (13,), (14,)])
        assert connection.execute(
            "select source_name, load_id from main_pipeline_state.selected_loads "
            "order by source_name, load_id"
        ).fetchall() == (
            [("cwe", "shared"), ("other", "other-only")]
            if days == 0
            else [
                ("cwe", "shared"),
                ("other", "boundary"),
                ("other", "other-only"),
                ("other", "yesterday"),
            ]
        )


@pytest.mark.parametrize("days", [-1, True, 1.5, "7", None])
def test_lookback_rejects_invalid_days(tmp_path, selection_project, days):
    result = run_selection(
        selection_project,
        tmp_path / "invalid.duckdb",
        {"cwe": {"mode": "lookback", "days": days}},
    )
    assert result.returncode != 0
    message = "requires days" if days is None else "days must be a non-negative integer"
    assert message in result.stdout + result.stderr


@pytest.mark.parametrize(
    "selections",
    [{}, {"mode": "all"}, {"other": {"mode": "all"}}, {"cwe": "all"}],
)
def test_selection_requires_a_source_entry(tmp_path, selection_project, selections):
    result = run_selection(selection_project, tmp_path / "invalid.duckdb", selections)
    assert result.returncode != 0
    message = (
        "load_selection.cwe must be a dictionary"
        if "cwe" in selections
        else "load_selection requires an entry for source cwe"
    )
    assert message in result.stdout + result.stderr
