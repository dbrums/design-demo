import json
import os
import subprocess
import sys
from pathlib import Path

import duckdb
from support.common.ingestion import run_ingest
from support.inventory.generate import generate_batches

from reporting_ddl import generate_oracle_ddl

PROJECT = Path("airflow/dags/support/inventory/dbt")


def test_inventory_stock_matches_rebuild_and_rejects_conflicts(
    tmp_path, monkeypatch, installed_dbt_project
):
    project = installed_dbt_project(PROJECT)
    database = tmp_path / "inventory.duckdb"
    source = tmp_path / "inventory_source_data"
    landing = tmp_path / "landing"
    monkeypatch.setenv("INVENTORY_SOURCE_DATA_DIR", str(source))
    env = {
        **os.environ,
        "DUCKDB_PATH": str(database),
        "DLT_LANDING_PATH": str(landing / "inventory"),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }

    def ingest():
        return run_ingest(
            ingest_callable="support.inventory.ingest:run_ingest",
            landing_url=str(landing),
            pipelines_dir=tmp_path / "dlt",
            dataset_name="inventory",
        )["load_ids"]

    def build(load_ids=None, *options, mode="latest", expected=0):
        selection = (
            {"mode": mode}
            if load_ids is None
            else {"mode": "load_ids", "load_ids": load_ids}
        )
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
                "inventory_reporting",
                "--no-use-colors",
                "--vars",
                json.dumps({"load_selection": {"inventory": selection}}),
                *options,
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        output = result.stdout + result.stderr
        assert result.returncode == expected, output
        return output

    def stock():
        with duckdb.connect(str(database), read_only=True) as connection:
            return connection.sql("""
                select sku, quantity_on_hand, last_event_id, stock_pk,
                    warehouse_id, occurred_at
                from reporting.rpt_inventory_current_stock order by sku
            """).fetchall()

    batch1_stock = [("A", 10, "event-001"), ("B", 5, "event-002")]
    current_stock = [
        ("A", 12, "event-003"),
        ("B", 5, "event-002"),
        ("C", 7, "event-004"),
    ]
    load_ids_by_batch = []
    for batch, expected_stock in enumerate(
        (batch1_stock, current_stock, current_stock), 1
    ):
        generate_batches(source, batch)
        load_ids = ingest()
        assert len(load_ids) == 1
        load_ids_by_batch.append(load_ids)
        build()
        assert [row[:3] for row in stock()] == expected_stock

    with duckdb.connect(str(database), read_only=True) as connection:
        staged = connection.sql("""
            select sku, quantity_on_hand, last_event_id
            from staging.stg_inventory_events
        """).fetchall()
    assert staged == [("A", 12, "event-003")]

    incremental = stock()
    build(load_ids_by_batch[0])
    assert stock() == incremental
    build(None, "--full-refresh", mode="all")
    assert stock() == incremental
    ddl = generate_oracle_ddl(
        database,
        table="rpt_inventory_current_stock",
        varchar_lengths={"stock_pk": 32},
        primary_key=("stock_pk",),
    )
    migration = Path(
        "oracle/migrations/005_create_inventory_current_stock.sql"
    ).read_text()
    assert ddl.replace("CREATE TABLE ", "CREATE TABLE reporting.") in migration
    assert ddl in Path("oracle/init/02-create-reporting-tables.sql").read_text()

    # Keep a valid new stock key in the conflicting batch to detect a partial merge.
    previous = json.loads((source / "batch-0002.jsonl").read_text().splitlines()[0])
    conflict = {**previous, "source_batch": 4, "quantity_on_hand": 999}
    new_event = {**previous, "source_batch": 4, "event_id": "event-006", "sku": "D"}
    (source / "batch-0004.jsonl").write_text(
        json.dumps(conflict) + "\n" + json.dumps(new_event) + "\n"
    )
    assert "Conflicting inventory payload for event ID event-003" in build(
        ingest(), expected=1
    )
    assert stock() == incremental
    # A rebuild stops at the staging uniqueness test for conflicting copies.
    build(None, "--full-refresh", mode="all", expected=1)
    results = json.loads((project / "target/run_results.json").read_text())["results"]
    assert any(
        result["unique_id"].startswith(
            "test.inventory.unique_stg_inventory_events_last_event_id."
        )
        and result["status"] == "fail"
        for result in results
    )
    assert any(
        result["unique_id"] == "model.inventory.rpt_inventory_current_stock"
        and result["status"] == "skipped"
        for result in results
    )
    assert stock() == incremental
