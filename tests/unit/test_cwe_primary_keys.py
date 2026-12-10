"""Exercise CWE keys across selected loads and a replay of one load."""

import json
import os
import subprocess
import sys
from pathlib import Path

import duckdb
import yaml

PROJECT = Path("airflow/dags/support/cwe/dbt")
RESOURCES = {
    "category": ("rpt_category", "category_pk"),
    "view": ("rpt_classification_view", "view_pk"),
    "version": ("rpt_version_summary", "version_pk"),
    "weakness": ("rpt_weakness", "weakness_pk"),
}


def test_cwe_keys_deduplicate_entities_and_are_stable_on_replay(
    tmp_path, installed_dbt_project
):
    project = installed_dbt_project(PROJECT)
    properties = project / "models/reporting/_reporting__models.yml"
    columns_by_model = {
        model["name"]: model["columns"]
        for model in yaml.safe_load(properties.read_text())["models"]
    }
    landing = tmp_path / "landing"
    database = tmp_path / "cwe.duckdb"
    load_dates = {"first-load": "2026-11-16", "second-load": "2026-11-17"}
    values_by_type = {
        "varchar": "example",
        "date": "2026-11-16",
        "json": [],
        "bigint": 1,
    }
    version_files = []
    for load_id, load_date in load_dates.items():
        for resource, (model, key) in RESOURCES.items():
            row = {
                column["name"]: values_by_type[column["data_type"]]
                for column in columns_by_model[model]
                if column["name"] not in {key, "load_date", "load_id"}
            }
            if resource == "version":
                row["content_date"] = load_date
            else:
                row["name"] = load_id
            directory = (
                landing / resource / f"load_date={load_date}" / f"load_id={load_id}"
            )
            directory.mkdir(parents=True)
            data = directory / "data.jsonl"
            data.write_text(json.dumps(row) + "\n")
            if resource == "version":
                version_files.append(data)

    (landing / "_dlt_loads").mkdir()
    (landing / "_dlt_loads/loads.jsonl").write_text(
        "".join(
            json.dumps({"load_id": load_id, "status": 0, "inserted_at": load_date})
            + "\n"
            for load_id, load_date in load_dates.items()
        )
    )
    env = {
        **os.environ,
        "DUCKDB_PATH": str(database),
        "DLT_LANDING_PATH": str(landing),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }

    def run_dbt(*args, expected=0):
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
                "--no-use-colors",
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
        assert result.returncode == expected, result.stdout + result.stderr

    def read_keys(expected_load_id):
        with duckdb.connect(str(database), read_only=True) as connection:
            by_resource = {}
            for resource, (model, key) in RESOURCES.items():
                payload = "content_date" if resource == "version" else "name"
                staged = connection.execute(
                    f"select {key}, cast({payload} as varchar) "
                    f"from staging.stg_{resource}"
                ).fetchall()
                reported = connection.execute(
                    f"select {key}, cast({payload} as varchar) from reporting.{model}"
                ).fetchall()
                assert reported == staged
                [(key_value, value)] = reported
                assert value == (
                    load_dates[expected_load_id]
                    if resource == "version"
                    else expected_load_id
                )
                by_resource[resource] = key_value
            ((abstraction_key, count),) = connection.execute(
                "select abstraction_pk, weakness_count "
                "from reporting.rpt_weakness_by_abstraction"
            ).fetchall()
            assert count == 1
            return by_resource, abstraction_key

    all_loads = json.dumps({"load_selection": {"cwe": {"mode": "all"}}})
    run_dbt("build", "--selector", "cwe_reporting", "--vars", all_loads)
    all_keys, abstraction_key = read_keys(expected_load_id="second-load")

    # Redistributing the expected counts leaves the total unchanged.
    original_versions = [path.read_text() for path in version_files]
    for count, path, original in zip(
        (0, 2), version_files, original_versions, strict=True
    ):
        version = json.loads(original)
        version["total_categories"] = count
        path.write_text(json.dumps(version) + "\n")
    run_dbt("test", "--select", "source:cwe.category", "--vars", all_loads, expected=1)
    results = json.loads((project / "target/run_results.json").read_text())["results"]
    assert [result["failures"] for result in results if result["status"] == "fail"] == [
        2
    ]
    for path, original in zip(version_files, original_versions, strict=True):
        path.write_text(original)

    single_load = {
        "mode": "exact",
        "load_id": "first-load",
        "load_date": load_dates["first-load"],
    }
    run_dbt(
        "build",
        "--selector",
        "cwe_reporting",
        "--vars",
        json.dumps({"load_selection": {"cwe": single_load}}),
    )
    replay_keys, replay_abstraction_key = read_keys(expected_load_id="first-load")
    assert replay_keys == all_keys
    assert replay_abstraction_key == abstraction_key
