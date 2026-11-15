import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag
from support.common.airflow_tasks import build_pipeline

DAG_ID = "cwe_ingest"
DAGS_DIR = Path(__file__).resolve().parents[2]
PROJECT_ROOT = Path(os.environ.get("CWE_PROJECT_ROOT", DAGS_DIR.parents[1]))
PROJECT_VENV = Path(os.environ.get("CWE_VENV", PROJECT_ROOT / ".venv"))
DATABASE = Path(os.environ.get("CWE_DATABASE", PROJECT_ROOT / "runtime" / "cwe.duckdb"))
LANDING_URL = os.environ.get(
    "CWE_LANDING_URL",
    str(PROJECT_ROOT / "runtime" / "landing"),
).rstrip("/")
LANDING_DATASET = "cwe"
PIPELINES_DIR = Path(
    os.environ.get(
        "CWE_PIPELINES_DIR",
        PROJECT_ROOT / "runtime" / "dlt",
    )
)

PIPELINE_SPEC = {
    "project_root": str(PROJECT_ROOT),
    "ingest_callable": "support.cwe.ingest:run_ingest",
    "landing_url": LANDING_URL,
    "landing_dataset": LANDING_DATASET,
    "landing_path": f"{LANDING_URL}/{LANDING_DATASET}",
    "dbt_project_dir": str(DAGS_DIR / "support" / "cwe" / "dbt"),
    "dbt_runs_dir": str(PROJECT_ROOT / "runtime" / "dbt" / DAG_ID),
    "dbt_selector": "cwe_reporting",
    "dbt_target": os.environ.get("CWE_DBT_TARGET", "dev"),
    "database_path": str(DATABASE),
    "pipelines_dir": str(PIPELINES_DIR),
    "project_venv": str(PROJECT_VENV),
    "multiple_load_policy": "last",
}


@dag(
    dag_id=DAG_ID,
    description=(
        "Durably capture CWE as files, build in DuckDB, and publish to Oracle."
    ),
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["cwe", "class-c"],
)
def cwe_ingest() -> None:
    build_pipeline(PIPELINE_SPEC, dags_directory=DAGS_DIR)


cwe_ingest()
