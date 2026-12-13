import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import dlt

from airflow.dags.support.activities.ingest import run_ingest
from airflow.dags.support.common.ingestion import LANDING_LAYOUT
from airflow.dags.support.common.oracle import OracleSettings, oracle_connection

CASES = {
    "score": "activities_zero_score_spike",
    "volume": "activities_volume_drop",
    "lag": "activities_arrival_lag_spike",
    "mix": "activities_mix_change",
    "corrections": "activities_correction_share_spike",
}
ORACLE_TARGETS = ("rpt_activities_anomaly", "rpt_activity_score_anomaly")


def seed_history(workspace: Path, fixtures: Path, project: Path) -> None:
    """Land one real dlt load per fixture day and build the starting current state."""
    history = fixtures / "history"
    clock = json.loads((history / "clock.json").read_text(encoding="utf-8"))
    source = workspace / "source"
    source.mkdir(parents=True)
    landing = workspace / "landing"
    destination = dlt.destinations.filesystem(
        bucket_url=str(landing), layout=LANDING_LAYOUT
    )
    arrivals = []
    for filename, arrived_at in sorted(clock["baseline_arrival_times"].items()):
        name = f"baseline-{filename}"
        shutil.copyfile(history / filename, source / name)
        result = run_ingest(
            destination=destination,
            dataset_name="activities",
            pipelines_dir=workspace / "dlt",
            source_dir=source,
            file_glob=name,
        )
        if result.has_failed_jobs or len(result.loads_ids) != 1:
            raise RuntimeError(f"Expected one completed dlt load for {filename}")
        arrivals.append({"load_id": result.loads_ids[0], "arrived_at": arrived_at})
    (workspace / "arrivals.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in arrivals), encoding="utf-8"
    )

    subprocess.run(
        [
            str(Path(sys.executable).with_name("dbt")),
            "run",
            "--select",
            "+int_activities_current",
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(project),
            "--target-path",
            str(workspace / "seed_artifacts"),
            "--log-path",
            str(workspace / "seed_logs"),
            "--vars",
            json.dumps({"load_selection": {"activities": {"mode": "all"}}}),
        ],
        env={
            **os.environ,
            "ACTIVITIES_MODEL": "zone_all_with_aggregate",
            "ACTIVITIES_ANOMALY_CASE": "",
            "DUCKDB_PATH": str(workspace / "activities.duckdb"),
            "DLT_LANDING_PATH": str(landing / "activities"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        },
        check=True,
    )


def clear_oracle_targets() -> None:
    with oracle_connection(OracleSettings.from_env()) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM publication_watermarks WHERE target_name = :name",
                name=ORACLE_TARGETS[0],
            )
            for table in ORACLE_TARGETS:
                cursor.execute(f"DELETE FROM {table}")
        connection.commit()
