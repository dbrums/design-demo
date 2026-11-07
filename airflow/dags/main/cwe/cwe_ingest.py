import os
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import dag, task

DAGS_DIR = Path(__file__).resolve().parents[2]
PROJECT_ROOT = Path(os.environ.get("CWE_PROJECT_ROOT", DAGS_DIR.parents[1]))
PROJECT_VENV = Path(os.environ.get("CWE_VENV", PROJECT_ROOT / ".venv"))
DATABASE = Path(os.environ.get("CWE_DATABASE", PROJECT_ROOT / "cwe.duckdb"))
DBT_PROJECT_DIR = DAGS_DIR / "support" / "cwe" / "dbt"


@dag(
    dag_id="cwe_ingest",
    description="Ingest the MITRE CWE API and build the dbt models.",
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["cwe"],
)
def cwe_ingest() -> None:
    @task.external_python(
        python=str(PROJECT_VENV / "bin" / "python"),
        expect_airflow=False,
        do_xcom_push=False,
    )
    def ingest(dags_directory: str, database_path: str) -> None:
        import sys

        sys.path.insert(0, dags_directory)

        from support.cwe.ingest import run_pipeline

        run_pipeline(database_path=database_path)

    @task.bash(
        env={
            "DBT_EXECUTABLE": str(PROJECT_VENV / "bin" / "dbt"),
            "DBT_PROJECT_DIR": str(DBT_PROJECT_DIR),
            "DUCKDB_PATH": str(DATABASE),
        },
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=False,
    )
    def transform() -> str:
        return """
            "$DBT_EXECUTABLE" deps \
                --project-dir "$DBT_PROJECT_DIR" \
                --profiles-dir "$DBT_PROJECT_DIR" &&
            exec "$DBT_EXECUTABLE" build \
                --project-dir "$DBT_PROJECT_DIR" \
                --profiles-dir "$DBT_PROJECT_DIR" \
                --target dev
        """

    load_task = ingest(
        dags_directory=str(DAGS_DIR),
        database_path=str(DATABASE),
    )
    load_task >> transform()


cwe_ingest()
