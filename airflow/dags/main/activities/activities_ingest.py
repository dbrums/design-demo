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
CASE = "dag_run.conf.get('anomaly_case', '')"
EVALUATE_AT = "{{ dag_run.conf.get('anomaly_evaluate_at', '') }}"
ARRIVED_AT = "{{ dag_run.conf.get('anomaly_arrived_at', '') }}"


def run_path(normal: str | Path, anomaly: str) -> str:
    return (
        f"{{% if {MODEL} == 'anomaly' %}}{STATE}/anomaly/"
        f"{{{{ {CASE} if {CASE} in ['score', 'volume', 'lag', 'mix', 'corrections'] "
        f"else 'invalid' }}}}/{anomaly}{{% else %}}{normal}{{% endif %}}"
    )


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
        landing_url=run_path(LANDING, "landing"),
        landing_dataset="activities",
        landing_path=run_path(LANDING / "activities", "landing/activities"),
        pipelines_dir=run_path(STATE / "dlt", "dlt"),
        database_path=run_path(
            str(STATE)
            + "/activities"
            + "{{ '' if "
            + MODEL
            + " == 'guid_winter' else '_by_zone' }}.duckdb",
            "activities.duckdb",
        ),
        dbt_project_dir=str(DAGS_DIR / "support/activities/dbt"),
        dbt_runs_dir=str(STATE / "dbt"),
        dbt_selector="activities_reporting",
        dbt_vars={
            "custom_run_started_at": EVALUATE_AT,
            "activities_batch_arrival": ARRIVED_AT,
        },
        multiple_load_policy="all_returned",
    )
    ingest = tasks["ingest"]
    # The external Python operator does not ordinarily template its environment.
    ingest.template_fields = (*ingest.template_fields, "env_vars")
    ingest.env_vars = {
        "ACTIVITIES_SOURCE_DATA_DIR": run_path(
            WORKSPACE / "activities_source_data", "source"
        )
    }
    transform = tasks["transform"]
    transform.env = {
        **transform.env,
        "ACTIVITIES_MODEL": "{{ " + MODEL + " }}",
        "ACTIVITIES_ANOMALY_CASE": "{{ " + CASE + " }}",
        "ACTIVITIES_ARRIVAL_CLOCK": run_path("", "arrivals.jsonl"),
    }


activities_ingest()
