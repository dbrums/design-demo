import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def test_scaffold_builds_and_rejects_missing_merge_key(tmp_path):
    support = tmp_path / "support"
    shutil.copytree(
        PROJECT_ROOT / "airflow/dags/support/common/dbt",
        support / "common/dbt",
        ignore=shutil.ignore_patterns("logs", "target", "dbt_packages"),
    )
    project = support / "scratch/dbt"
    database = tmp_path / "scratch.duckdb"
    landing = tmp_path / "landing"
    env = {
        **os.environ,
        "DBT_PROJECT_DIR": str(project),
        "DBT_BOUNCER_CACHE_DIR": str(tmp_path / "bouncer-cache"),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DUCKDB_PATH": str(database),
        "DLT_LANDING_PATH": str(landing),
    }

    def run(tool, *args, expected=0):
        result = subprocess.run(
            [str(Path(sys.executable).with_name(tool)), *args],
            cwd=PROJECT_ROOT,
            env=env,
            text=True,
            capture_output=True,
            timeout=60,
            check=False,
        )
        output = result.stdout + result.stderr
        assert result.returncode == expected, output
        return output

    def dbt(*args):
        run("dbt", *args, "--project-dir", str(project), "--no-use-colors")

    run(
        "copier",
        "copy",
        "--defaults",
        "-d",
        "project_name=scratch",
        "-d",
        "source_name=sample_source",
        "-d",
        "resource_name=shipments",
        "-d",
        "resource_key=shipment_id",
        "-d",
        "warn_after_hours=2",
        "-d",
        "error_after_hours=8",
        str(PROJECT_ROOT / "templates/dbt-project"),
        str(project),
    )
    dbt("deps")
    dbt("parse", "--profiles-dir", str(project))
    assert (project / "macros/generate_schema_name.sql").is_file()
    assert (project / "macros/get_column_names.sql").is_file()
    run("dbt-bouncer", "run", "--only", "manifest_checks")

    source = landing / "shipments/load_date=2026-12-08/load_id=sample"
    source.mkdir(parents=True)
    (source / "rows.jsonl").write_text('{"shipment_id": "ship-1"}\n', encoding="utf-8")
    (landing / "_dlt_loads").mkdir()
    (landing / "_dlt_loads" / "loads.jsonl").write_text(
        json.dumps(
            {
                "load_id": "sample",
                "status": 0,
                "inserted_at": datetime.now(UTC).isoformat(),
            }
        )
        + "\n",
        encoding="utf-8",
    )
    dbt("source", "freshness", "--profiles-dir", str(project))
    dbt("build", "--profiles-dir", str(project), "--selector", "scratch_reporting")
    with duckdb.connect(str(database), read_only=True) as connection:
        assert connection.execute(
            "SELECT event_pk FROM reporting.rpt_example_events"
        ).fetchall() == [("ship-1",)]

    properties = project / "models/reporting/_reporting__models.yml"
    config = yaml.safe_load(properties.read_text(encoding="utf-8"))
    config["models"][0]["name"] = "example_events"
    config["models"][0]["config"]["meta"]["publish"]["strategy"] = "merge"
    properties.write_text(yaml.safe_dump(config), encoding="utf-8")
    model_sql = properties.with_name("rpt_example_events.sql")
    model_sql.rename(model_sql.with_name("example_events.sql"))
    source_yaml = project / "models/staging/sample_source/_sample_source__sources.yml"
    source_yaml.rename(source_yaml.with_name("sources.yml"))
    staging_yaml = source_yaml.with_name("_stg_sample_source__models.yml")
    staging_config = yaml.safe_load(staging_yaml.read_text(encoding="utf-8"))
    staging_config["models"][0]["columns"][0]["data_tests"] = ["not_null"]
    staging_yaml.write_text(yaml.safe_dump(staging_config), encoding="utf-8")
    staging_yaml.rename(staging_yaml.parent.parent / "_staging__models.yml")
    dbt("parse", "--profiles-dir", str(project))
    results_path = tmp_path / "bouncer-results.json"
    run(
        "dbt-bouncer",
        "run",
        "--only",
        "manifest_checks",
        "--output-format",
        "json",
        "--output-file",
        str(results_path),
        expected=1,
    )
    results = json.loads(results_path.read_text(encoding="utf-8"))
    messages = [result["failure_message"] or "" for result in results]
    assert any("meta.publish.unique_key" in message for message in messages)
    assert any("_sample_source__sources.yml" in message for message in messages)
    failed_checks = {
        result["check_run_id"].split(":")[0]
        for result in results
        if result["failure_message"]
    }
    assert {
        "check_model_names",
        "check_model_column_has_specified_test",
        "check_model_property_file_location",
        "check_model_documented_in_same_directory",
    } <= failed_checks
