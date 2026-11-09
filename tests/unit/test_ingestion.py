from pathlib import Path
from types import SimpleNamespace

import dlt
import duckdb
import pytest
from support.common import ingestion


def test_ingest_uses_pipeline_owned_merge_configuration(
    tmp_path: Path, monkeypatch
) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    pipelines_dir = tmp_path / "pipelines"
    monkeypatch.setattr(ingestion, "restore_latest_if_missing", lambda *_: False)

    def merge_ingest(rows):  # type: ignore[no-untyped-def]
        def run(*, database_path: Path, pipelines_dir: Path) -> None:
            pipeline = dlt.pipeline(
                pipeline_name="test_merge",
                pipelines_dir=str(pipelines_dir),
                destination=dlt.destinations.duckdb(str(database_path)),
                dataset_name="raw",
            )
            pipeline.run(
                dlt.resource(
                    rows,
                    name="record",
                    write_disposition="merge",
                    primary_key="id",
                )
            )

        return run

    first = merge_ingest([{"id": 1, "value": "old"}])
    monkeypatch.setattr(ingestion, "_load_callable", lambda _: first)
    ingestion.run_ingest(
        source_id="test",
        ingest_callable="unused:first",
        database_path=database_path,
        pipelines_dir=pipelines_dir,
    )

    second = merge_ingest([{"id": 1, "value": "new"}, {"id": 2, "value": "added"}])
    monkeypatch.setattr(ingestion, "_load_callable", lambda _: second)
    ingestion.run_ingest(
        source_id="test",
        ingest_callable="unused:second",
        database_path=database_path,
        pipelines_dir=pipelines_dir,
    )

    with duckdb.connect(str(database_path), read_only=True) as connection:
        rows = connection.execute(
            "SELECT id, value FROM raw.record ORDER BY id"
        ).fetchall()
    assert rows == [(1, "new"), (2, "added")]


def test_failed_dlt_jobs_fail_the_ingest_task(tmp_path: Path, monkeypatch) -> None:
    database_path = tmp_path / "failed.duckdb"
    monkeypatch.setattr(ingestion, "restore_latest_if_missing", lambda *_: False)

    def failed_ingest(*, database_path: Path, pipelines_dir: Path):  # type: ignore[no-untyped-def]
        database_path.touch()
        return SimpleNamespace(has_failed_jobs=True)

    monkeypatch.setattr(ingestion, "_load_callable", lambda _: failed_ingest)
    with pytest.raises(RuntimeError, match="failed load jobs"):
        ingestion.run_ingest(
            source_id="test",
            ingest_callable="unused:failed",
            database_path=database_path,
            pipelines_dir=tmp_path / "pipelines",
        )
