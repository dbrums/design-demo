import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag
from support.common.airflow_tasks import build_class_c_pipeline

DAG_ID = "cwe_ingest"
DAGS_DIR = Path(__file__).resolve().parents[2]
PROJECT_ROOT = Path(os.environ.get("CWE_PROJECT_ROOT", DAGS_DIR.parents[1]))
PROJECT_VENV = Path(os.environ.get("CWE_VENV", PROJECT_ROOT / ".venv"))
SOURCE_DATABASE = Path(
    os.environ.get(
        "CWE_SOURCE_DATABASE", PROJECT_ROOT / "runtime" / "source" / "cwe.duckdb"
    )
)
DATABASE = Path(
    os.environ.get("CWE_DATABASE", PROJECT_ROOT / "runtime" / "build" / "cwe.duckdb")
)
PIPELINE_STATE = Path(
    os.environ.get(
        "CWE_PIPELINE_STATE",
        PROJECT_ROOT / "runtime" / "dlt-state" / "cwe.tar",
    )
)
RELEASES_ROOT = Path(
    os.environ.get("CWE_RELEASES_ROOT", PROJECT_ROOT / "runtime" / "releases")
)

PIPELINE_SPEC = {
    "source_id": "cwe_api",
    "ingest_callable": "support.cwe.ingest:run_ingest",
    "product_id": "cwe_reporting",
    "dbt_project_dir": str(DAGS_DIR / "support" / "cwe" / "dbt"),
    "dbt_selector": "cwe_reporting",
    "source_database_path": str(SOURCE_DATABASE),
    "database_path": str(DATABASE),
    "pipeline_state_path": str(PIPELINE_STATE),
    "releases_root": str(RELEASES_ROOT),
    "project_root": str(PROJECT_ROOT),
    "project_venv": str(PROJECT_VENV),
    "dataset_name": "raw",
    "source_version_table": "version",
    "source_version_field": "content_version",
}


@dag(
    dag_id=DAG_ID,
    description=(
        "Durably capture CWE in Oracle, build in DuckDB, and publish to Oracle."
    ),
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["cwe", "class-c"],
)
def cwe_ingest() -> None:
    build_class_c_pipeline(PIPELINE_SPEC, dag_id=DAG_ID, dags_directory=DAGS_DIR)


cwe_ingest()
