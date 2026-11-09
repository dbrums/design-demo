from pathlib import Path
from types import SimpleNamespace

import dlt
import duckdb
import pytest
from support.common.development import run_ingest_directly_to_duckdb
from support.common.execution import execute_ingest


def development_ingest(*, database_path: Path, pipelines_dir: Path) -> None:
    pipeline = dlt.pipeline(
        pipeline_name="test_development",
        pipelines_dir=str(pipelines_dir),
        destination=dlt.destinations.duckdb(str(database_path)),
        dataset_name="raw",
    )
    pipeline.run(
        dlt.resource(
            [{"id": "1"}, {"id": "2"}],
            name="record",
            write_disposition="replace",
        )
    )


def test_direct_development_load_runs_native_ingest(tmp_path: Path) -> None:
    database_path = tmp_path / "development.duckdb"

    run_ingest_directly_to_duckdb(
        ingest_callable=development_ingest,
        database_path=database_path,
        pipelines_dir=tmp_path / "pipelines",
    )

    with duckdb.connect(str(database_path), read_only=True) as connection:
        rows = connection.execute("SELECT id FROM raw.record ORDER BY id").fetchall()
    assert rows == [("1",), ("2",)]


def test_native_ingest_controls_merge_semantics(tmp_path: Path) -> None:
    database_path = tmp_path / "development.duckdb"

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

    run_ingest_directly_to_duckdb(
        ingest_callable=merge_ingest([{"id": 1, "value": "old"}]),
        database_path=database_path,
        pipelines_dir=tmp_path / "pipelines-first",
    )
    run_ingest_directly_to_duckdb(
        ingest_callable=merge_ingest(
            [{"id": 1, "value": "new"}, {"id": 2, "value": "added"}]
        ),
        database_path=database_path,
        pipelines_dir=tmp_path / "pipelines-second",
    )

    with duckdb.connect(str(database_path), read_only=True) as connection:
        rows = connection.execute(
            "SELECT id, value FROM raw.record ORDER BY id"
        ).fetchall()
    assert rows == [(1, "new"), (2, "added")]


def test_failed_dlt_load_jobs_fail_the_common_executor(tmp_path: Path) -> None:
    database_path = tmp_path / "failed.duckdb"

    def failed_ingest(*, database_path: Path, pipelines_dir: Path):  # type: ignore[no-untyped-def]
        database_path.touch()
        return SimpleNamespace(has_failed_jobs=True)

    with pytest.raises(RuntimeError, match="failed load jobs"):
        execute_ingest(
            failed_ingest,
            database_path=database_path,
            pipelines_dir=tmp_path / "pipelines",
        )
