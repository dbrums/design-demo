import shutil
from pathlib import Path

import dlt

from airflow.dags.support.activities.ingest import run_ingest
from airflow.dags.support.common.ingestion import LANDING_LAYOUT
from airflow.dags.support.common.oracle import OracleSettings, oracle_connection

CASES = {
    "score": "activities_zero_score_spike",
    "volume": "activities_volume_drop",
    "mix": "activities_mix_change",
}
ORACLE_TARGETS = ("rpt_activities_anomaly", "rpt_activity_score_anomaly")


def land_local_batches(files: list[Path], source: Path, data_lake: Path) -> None:
    """Extract fixtures through the same dlt source into developer-local landing."""
    source.mkdir(parents=True, exist_ok=True)
    for file in files:
        shutil.copyfile(file, source / file.name)
    result = run_ingest(
        destination=dlt.destinations.filesystem(
            bucket_url=str(data_lake / "landing"), layout=LANDING_LAYOUT
        ),
        dataset_name="activities",
        pipelines_dir=data_lake / "dlt",
        source_dir=source,
    )
    if result.has_failed_jobs:
        raise RuntimeError("dlt failed to land the developer-local Activities sample.")


def clear_oracle_targets() -> None:
    with oracle_connection(OracleSettings.from_env()) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM publication_watermarks WHERE target_name = :name",
                name=ORACLE_TARGETS[0],
            )
            for table in ORACLE_TARGETS:
                cursor.execute(f"DELETE FROM {table}")
        connection.commit()
