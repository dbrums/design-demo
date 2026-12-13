import json
import os
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import dag, get_current_context, task
from support.common.airflow_tasks import ingest

DAGS_DIR = Path(__file__).resolve().parents[2]
PROJECT_ROOT = DAGS_DIR.parents[1]
WORKSPACE = Path(os.environ.get("ACTIVITIES_WORKSPACE", PROJECT_ROOT)).resolve()
STATE = WORKSPACE / "data_lake/demo/activities/state"


@dag(
    dag_id="activities_ingest",
    description="Land numbered learning activity batches.",
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["activities", "demo"],
)
def activities_ingest() -> None:
    loaded = ingest.override(python=str(PROJECT_ROOT / ".venv/bin/python"))(
        ingest_callable="support.activities.ingest:run_ingest",
        landing_url=str(WORKSPACE / "data_lake/landing"),
        pipelines_dir=str(STATE / "dlt"),
        dataset_name="activities",
        dags_path=str(DAGS_DIR),
    )
    loaded.operator.env_vars = {
        "ACTIVITIES_SOURCE_DATA_DIR": str(WORKSPACE / "activities_source_data")
    }

    @task
    def record_landing(receipt: dict[str, str | list[str]], directory: str) -> None:
        context = get_current_context()
        run = context["dag_run"]
        path = Path(directory) / f"{run.run_id}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        pending_path = path.with_suffix(".tmp")
        pending_path.write_text(
            json.dumps(
                {
                    "batch": (run.conf or {}).get("batch"),
                    "run_id": run.run_id,
                    **receipt,
                }
            )
            + "\n",
            encoding="utf-8",
        )
        pending_path.replace(path)

    record_landing(loaded, str(STATE / "receipts"))


activities_ingest()
