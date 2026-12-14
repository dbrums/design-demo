import os
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import dag
from support.common.pipeline import build_pipeline

DAGS_DIR = Path(__file__).resolve().parents[2]
PROJECT_ROOT = DAGS_DIR.parents[1]
WORKSPACE = Path(os.environ.get("ACTIVITIES_WORKSPACE", PROJECT_ROOT)).resolve()
DATA_LAKE = WORKSPACE / "data_lake"
LANDING = DATA_LAKE / "landing"
DBT_PROJECT = os.environ.get(
    "ACTIVITIES_DBT_PROJECT_DIR", str(DAGS_DIR / "support/activities/dbt")
)


@dag(
    dag_id="activities_ingest",
    description="Land learning activity batches, audit them, and publish to Oracle.",
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["activities"],
)
def activities_ingest() -> None:
    tasks = build_pipeline(
        dags_directory=DAGS_DIR,
        project_venv=str(PROJECT_ROOT / ".venv"),
        ingest_callable="support.activities.ingest:run_ingest",
        ingest_source="activities",
        landing_url=str(LANDING),
        landing_dataset="activities",
        landing_path=str(LANDING / "activities"),
        pipelines_dir=str(DATA_LAKE / "dlt"),
        database_path=str(DATA_LAKE / "activities.duckdb"),
        dbt_project_dir=DBT_PROJECT,
        dbt_runs_dir=str(DATA_LAKE / "dbt/activities_ingest"),
        dbt_selector="activities_reporting",
        multiple_load_policy="all_returned",
    )
    tasks["ingest"].env_vars = {
        "ACTIVITIES_SOURCE_DATA_DIR": os.environ.get(
            "ACTIVITIES_SOURCE_DATA_DIR", str(WORKSPACE / "activities_source_data")
        )
    }


activities_ingest()
