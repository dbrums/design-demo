import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag
from support.common.pipeline import build_pipeline

DAG_ID = "inventory_ingest"
DAGS_DIR = Path(__file__).resolve().parents[2]
PROJECT_ROOT = Path(os.environ.get("INVENTORY_PROJECT_ROOT", DAGS_DIR.parents[1]))
PROJECT_VENV = os.environ.get("INVENTORY_VENV", str(PROJECT_ROOT / ".venv"))
DATA_LAKE = PROJECT_ROOT / "data_lake"
LANDING_URL = os.environ.get(
    "INVENTORY_LANDING_URL", str(DATA_LAKE / "landing")
).rstrip("/")


@dag(
    dag_id=DAG_ID,
    description="Land inventory batches and publish current stock through DuckDB.",
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["inventory"],
)
def inventory_ingest() -> None:
    tasks = build_pipeline(
        dags_directory=DAGS_DIR,
        project_venv=PROJECT_VENV,
        ingest_callable="support.inventory.ingest:run_ingest",
        ingest_source="inventory",
        landing_url=LANDING_URL,
        landing_dataset="inventory",
        landing_path=f"{LANDING_URL}/inventory",
        pipelines_dir=os.environ.get("INVENTORY_PIPELINES_DIR", str(DATA_LAKE / "dlt")),
        database_path=os.environ.get(
            "INVENTORY_DATABASE", str(DATA_LAKE / "inventory.duckdb")
        ),
        dbt_project_dir=str(DAGS_DIR / "support" / "inventory" / "dbt"),
        dbt_runs_dir=str(DATA_LAKE / "dbt" / DAG_ID),
        dbt_selector="inventory_reporting",
        multiple_load_policy="all_returned",
    )
    tasks["ingest"].env_vars = {
        "INVENTORY_SOURCE_DATA_DIR": os.environ.get(
            "INVENTORY_SOURCE_DATA_DIR", str(PROJECT_ROOT / "inventory_source_data")
        )
    }


inventory_ingest()
