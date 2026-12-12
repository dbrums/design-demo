from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from tempfile import mkdtemp

import duckdb

PROJECT = Path(__file__).resolve().parent / "dbt"
DEFAULT_OUTPUT = PROJECT.parents[2] / "data_lake/inventory-anomaly"
AS_OF = datetime(2026, 11, 30, 12, tzinfo=UTC)
DROP_DAY = AS_OF.date() - timedelta(days=1)
WAREHOUSES = ("warehouse-1", "warehouse-2")


def events_per_warehouse(day: date) -> int:
    return 45 + day.day % 6 * 2


def write_load(
    landing: Path,
    event_day: date,
    completed_at: datetime,
    *,
    warehouses: tuple[str, ...] = WAREHOUSES,
    status: int = 0,
) -> None:
    load_id = str(int(completed_at.timestamp()))
    partition = landing / f"events/load_date={completed_at:%Y-%m-%d}/load_id={load_id}"
    partition.mkdir(parents=True)
    with (partition / "events.jsonl").open("x", encoding="utf-8") as file:
        for warehouse in warehouses:
            for index in range(events_per_warehouse(event_day)):
                event = {
                    "event_id": f"{event_day}-{warehouse}-{index}",
                    "warehouse_id": warehouse,
                    "sku": f"sku-{index}",
                    "quantity_on_hand": index % 25,
                    "occurred_at": f"{event_day}T10:00:00Z",
                }
                file.write(json.dumps(event) + "\n")
    markers = landing / "_dlt_loads"
    markers.mkdir(exist_ok=True)
    with (markers / f"{load_id}.jsonl").open("x", encoding="utf-8") as file:
        marker = {
            "load_id": load_id,
            "status": status,
            "inserted_at": completed_at.isoformat(),
        }
        file.write(json.dumps(marker) + "\n")


def check_monitor(
    database: Path, artifacts: Path
) -> tuple[list[tuple[date, int]], tuple[date, float, int, float, float]]:
    results = json.loads((artifacts / "run_results.json").read_text(encoding="utf-8"))
    warnings = [row for row in results["results"] if row["status"] == "warn"]
    if len(warnings) != 1 or not warnings[0]["unique_id"].startswith(
        "test.inventory_anomaly_pilot.inventory_completed_event_volume."
    ):
        raise RuntimeError(
            f"Expected one warning for the missing warehouse. See {artifacts}"
        )

    with duckdb.connect(str(database), read_only=True) as connection:
        buckets = connection.sql("""
            select distinct cast(bucket_start as date) as bucket_day, metric_value
            from main_elementary.data_monitoring_metrics
            where metric_name = 'row_count'
            order by bucket_day
        """).fetchall()
        arrivals = connection.sql("""
            select cast(first_arrived_at as date), count(*)
            from main.stg_inventory_arrivals
            group by 1
            order by 1
        """).fetchall()
        flagged = connection.sql("""
            select cast(bucket_start as date), metric_value, training_set_size,
                training_avg, min_metric_value
            from main_dbt_test__audit.inventory_completed_event_volume
        """).fetchall()

    drop_volume = events_per_warehouse(DROP_DAY)
    if len(flagged) != 1 or flagged[0][:2] != (DROP_DAY, drop_volume):
        raise RuntimeError(
            f"Expected only {DROP_DAY} with {drop_volume} events, got {flagged}"
        )
    if flagged[0][-1] is None or flagged[0][-1] <= drop_volume:
        raise RuntimeError(f"Expected {drop_volume} events below the lower bound")
    window_start = AS_OF.date() - timedelta(days=14)
    expected_buckets = [(day, count) for day, count in arrivals if day >= window_start]
    if buckets != expected_buckets:
        raise RuntimeError("Elementary's stored metrics differ from landing counts")
    return arrivals, flagged[0]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the inventory volume anomaly pilot"
    )
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    run_dir = Path(mkdtemp(prefix="pilot-", dir=args.output_dir.resolve()))
    print(f"Pilot artifacts: {run_dir}", flush=True)

    project = run_dir / "dbt"
    shutil.copytree(
        PROJECT,
        project,
        ignore=shutil.ignore_patterns("dbt_packages", "target", "logs", ".user.yml"),
    )
    database = run_dir / "inventory.duckdb"
    landing = run_dir / "landing"
    env = {
        **os.environ,
        "INVENTORY_PILOT_DATABASE": str(database),
        "INVENTORY_PILOT_LANDING": str(landing),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }

    def dbt(*arguments: str) -> None:
        subprocess.run(
            [
                str(Path(sys.executable).with_name("dbt")),
                "--no-use-colors",
                *arguments,
                "--profiles-dir",
                str(project),
            ],
            cwd=project,
            env=env,
            check=True,
        )

    for days_ago in range(21, 0, -1):
        day = AS_OF.date() - timedelta(days=days_ago)
        completed_at = datetime.combine(day, time(12), UTC)
        warehouses = WAREHOUSES[:1] if day == DROP_DAY else WAREHOUSES
        write_load(landing, day, completed_at, warehouses=warehouses)
    write_load(landing, AS_OF.date(), AS_OF - timedelta(days=1, hours=1), status=1)

    dbt("deps")
    variables = json.dumps({"custom_run_started_at": AS_OF.isoformat()})
    initial = run_dir / "initial"
    dbt("build", "--vars", variables, "--target-path", str(initial))
    before = check_monitor(database, initial)

    # Re-deliver an old batch under a new, completed load in the training window.
    original_day = AS_OF.date() - timedelta(days=7)
    retried_at = AS_OF - timedelta(days=4, hours=1)
    write_load(landing, original_day, retried_at)
    rerun = run_dir / "rerun"
    dbt("build", "--vars", variables, "--target-path", str(rerun))
    after = check_monitor(database, rerun)
    if before != after:
        raise RuntimeError(
            "The repeated build or redelivery changed the volume baseline"
        )

    _, (day, volume, training_size, average, lower_limit) = after
    print(
        f"Warning on {day}: {volume:g} events (expected lower bound {lower_limit:.1f})."
    )
    print(f"Training: {training_size} daily buckets averaging {average:.1f} events.")
    print("The repeated build and completed redelivery left the baseline unchanged.")


if __name__ == "__main__":
    main()
