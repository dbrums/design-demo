import os
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import dag
from support.common.pipeline import build_pipeline

DAGS_DIR = Path(__file__).resolve().parents[2]
PROJECT_ROOT = DAGS_DIR.parents[1]
WORKSPACE = Path(os.environ.get("ACTIVITIES_WORKSPACE", PROJECT_ROOT)).resolve()
STATE = WORKSPACE / "data_lake/demo/activities/state"
LANDING = WORKSPACE / "data_lake/landing"
MODEL = "dag_run.conf.get('activities_model', 'guid_winter')"


@dag(
    dag_id="activities_ingest",
    description="Land learning activity batches, audit them, and publish to Oracle.",
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["activities", "demo"],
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
        pipelines_dir=str(STATE / "dlt"),
        database_path=str(STATE)
        + "/activities{{ '_by_zone' if "
        + MODEL
        + " in ['zone_winter', 'zone_all', 'zone_all_with_aggregate'] "
        "else '' }}.duckdb",
        dbt_project_dir=str(DAGS_DIR / "support/activities/dbt"),
        dbt_runs_dir=str(STATE / "dbt"),
        dbt_selector="activities_reporting",
        multiple_load_policy="all_returned",
    )
    tasks["ingest"].env_vars = {
        "ACTIVITIES_SOURCE_DATA_DIR": str(WORKSPACE / "activities_source_data")
    }
    tasks["transform"].env["ACTIVITIES_MODEL"] = "{{ " + MODEL + " }}"


activities_ingest()
