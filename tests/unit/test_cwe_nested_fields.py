"""Exercise the real CWE dbt project against a small nested landing snapshot."""

import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
import yaml

PROJECT = Path("airflow/dags/support/cwe/dbt")


@pytest.mark.parametrize("mode", ["all", "exact", "date_range", "after"])
def test_cwe_dbt_preserves_nested_fields(tmp_path, mode, installed_dbt_project):
    project = installed_dbt_project(PROJECT)
    reporting_yaml = project / "models/reporting/_reporting__models.yml"
    models = yaml.safe_load(reporting_yaml.read_text())["models"]
    landing = tmp_path / "landing"
    document = [
        {"text": "Unicode é", "children": [{"flag": True, "value": None}]},
        {"different_keys": {}, "empty": []},
    ]
    expected = {}
    for name, source_name in [
        ("rpt_category", "category"),
        ("rpt_classification_view", "view"),
        ("rpt_weakness", "weakness"),
        ("rpt_version_summary", "version"),
    ]:
        model = next(model for model in models if model["name"] == name)
        row = {}
        for column in model["columns"]:
            field, data_type = column["name"], column["data_type"]
            if field.endswith("_pk"):
                continue
            row[field] = (
                document
                if data_type == "json"
                else 2
                if data_type == "bigint"
                else "2026-11-16"
                if data_type == "date"
                else "test"
            )
        row.update(load_id="test-load", load_date="2026-11-16")
        if source_name == "version":
            rows = [row]
        else:
            row["id"] = "1"
            # Null nested fields must remain null, not empty objects or strings.
            second = {**row, "id": "2"}
            for column in model["columns"]:
                if column["data_type"] == "json":
                    second[column["name"]] = None
            rows = [row, second]
        directory = landing / source_name / "load_date=2026-11-16/load_id=test-load"
        directory.mkdir(parents=True)
        (directory / "rows.jsonl").write_text(
            "\n".join(json.dumps(record) for record in rows) + "\n"
        )
        expected[name] = model
    (landing / "_dlt_loads").mkdir()
    (landing / "_dlt_loads/completed.jsonl").write_text(
        json.dumps(
            {
                "load_id": "test-load",
                "status": 0,
                "inserted_at": datetime.now(UTC).isoformat(),
            }
        )
        + "\n"
    )
    database = tmp_path / "cwe.duckdb"
    selection = {"mode": mode}
    if mode == "exact":
        selection.update(load_date="2026-11-16", load_id="test-load")
    elif mode == "date_range":
        selection.update(start_date="2026-11-16", end_date="2026-11-16")
    elif mode == "after":
        selection.update(load_date="2026-11-15", load_id="0")

    def run_dbt(*args):
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "dbt.cli.main",
                *args,
                "--project-dir",
                str(project),
                "--profiles-dir",
                str(project),
            ],
            env={
                **os.environ,
                "DUCKDB_PATH": str(database),
                "DLT_LANDING_PATH": str(landing),
                "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            },
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        assert result.returncode == 0, result.stdout + result.stderr

    if mode == "all":
        # Like the Airflow freshness task, run before a state table exists.
        run_dbt("source", "freshness")
    run_dbt(
        "build",
        "--vars",
        json.dumps({"load_selection": {"cwe": selection}}),
        "--selector",
        "cwe_reporting",
    )
    manifest = json.loads((project / "target/manifest.json").read_text())
    selected_loads = "model.cyber_dbt.selected_loads"
    state = manifest["nodes"][selected_loads]
    assert state["depends_on"]["nodes"] == ["source.cwe_project.cwe._dlt_loads"]
    assert "cwe_reporting" in state["tags"]
    for name in ("stg_category", "stg_view", "stg_weakness", "stg_version"):
        node = manifest["nodes"][f"model.cwe_project.{name}"]
        assert selected_loads in node["depends_on"]["nodes"]
    publication = {
        node["name"]: node["config"]["meta"]["publish"]
        for node in manifest["nodes"].values()
        if node["config"].get("meta", {}).get("publish", {}).get("enabled")
    }
    assert set(publication) == set(expected) | {"rpt_weakness_by_abstraction"}
    intermediate_id = "model.cwe_project.int_weakness_by_abstraction"
    summary = manifest["nodes"]["model.cwe_project.rpt_weakness_by_abstraction"]
    assert summary["depends_on"]["nodes"] == [intermediate_id]
    assert manifest["nodes"][intermediate_id]["schema"] == "intermediate"
    assert all(
        settings == {"enabled": True, "destination": "oracle", "strategy": "replace"}
        for settings in publication.values()
    )
    with duckdb.connect(str(database), read_only=True) as connection:
        assert connection.execute(
            "SELECT load_id FROM pipeline_state.selected_loads"
        ).fetchall() == [("test-load",)]
        assert connection.execute(
            "SELECT abstraction, weakness_count "
            "FROM reporting.rpt_weakness_by_abstraction"
        ).fetchall() == [("test", 2)]
        for name, model in expected.items():
            if name == "rpt_version_summary":
                continue
            staging = (
                "stg_view"
                if name == "rpt_classification_view"
                else f"stg_{name.removeprefix('rpt_')}"
            )
            for relation in [f"staging.{staging}", f"reporting.{name}"]:
                for column in model["columns"]:
                    if column["data_type"] != "json":
                        continue
                    field = column["name"]
                    rows = connection.execute(
                        f'SELECT "{field}", typeof("{field}") '
                        f"FROM {relation} ORDER BY id"
                    ).fetchall()
                    assert json.loads(rows[0][0]) == document
                    assert rows[0][1] == "JSON"
                    assert rows[1] == (None, "JSON")
