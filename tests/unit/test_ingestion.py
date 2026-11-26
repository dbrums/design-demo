from pathlib import Path
from types import SimpleNamespace

import dlt
import pendulum
import pytest
from support.common import ingestion


def test_ingest_supplies_filesystem_destination_to_pipeline_entrypoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = object()
    received: dict[str, object] = {}
    destination_config: dict[str, object] = {}
    attempt_time = pendulum.datetime(2026, 11, 24, tz="UTC")
    monkeypatch.setattr(ingestion.pendulum, "now", lambda *_: attempt_time)

    def filesystem(**kwargs: object) -> object:
        destination_config.update(kwargs)
        return destination

    monkeypatch.setattr(ingestion.dlt.destinations, "filesystem", filesystem)

    def ingest_entrypoint(**kwargs: object) -> SimpleNamespace:
        received.update(kwargs)
        return SimpleNamespace(
            has_failed_jobs=False,
            loads_ids=["123.456", "125.789"],
        )

    monkeypatch.setattr(ingestion, "_load_callable", lambda _: ingest_entrypoint)

    result = ingestion.run_ingest(
        ingest_callable="unused:ingest",
        landing_url=str(tmp_path / "landing"),
        pipelines_dir=tmp_path / "pipelines",
        dataset_name="cwe",
    )

    assert result == {
        "load_ids": ["123.456", "125.789"],
        "load_date": attempt_time.date().isoformat(),
    }
    assert received == {
        "destination": destination,
        "dataset_name": "cwe",
        "pipelines_dir": tmp_path / "pipelines",
    }
    assert destination_config == {
        "bucket_url": str(tmp_path / "landing"),
        "layout": ingestion.LANDING_LAYOUT,
    }


def test_failed_dlt_jobs_fail_the_ingest_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ingestion.dlt.destinations, "filesystem", lambda **_: object())
    monkeypatch.setattr(
        ingestion,
        "_load_callable",
        lambda _: (
            lambda **__: SimpleNamespace(
                has_failed_jobs=True,
                loads_ids=["failed-load-123"],
            )
        ),
    )

    with pytest.raises(
        RuntimeError, match="failed load jobs; load IDs: failed-load-123"
    ):
        ingestion.run_ingest(
            ingest_callable="unused:failed",
            landing_url=str(tmp_path / "landing"),
            pipelines_dir=tmp_path / "pipelines",
            dataset_name="cwe",
        )


@pytest.mark.parametrize("result", [None, SimpleNamespace(loads_ids=[])])
def test_successful_ingest_without_a_package_returns_empty_ids(
    tmp_path, monkeypatch, result
) -> None:
    monkeypatch.setattr(ingestion, "_load_callable", lambda _: lambda **__: result)
    result = ingestion.run_ingest(
        ingest_callable="fixture:run_ingest",
        landing_url=str(tmp_path / "landing"),
        pipelines_dir=tmp_path / "pipelines",
        dataset_name="fixture",
    )
    assert result["load_ids"] == []


def test_unchanged_incremental_dlt_source_returns_no_package(
    tmp_path, monkeypatch
) -> None:
    @dlt.resource(write_disposition="append")
    def events(cursor=dlt.sources.incremental("id")):  # noqa: B008
        yield {"id": 1}

    def entrypoint(**kwargs):
        pipeline = dlt.pipeline(pipeline_name="no_new_data", **kwargs)
        return pipeline.run(events())

    monkeypatch.setattr(ingestion, "_load_callable", lambda _: entrypoint)
    kwargs = {
        "ingest_callable": "fixture:run_ingest",
        "landing_url": str(tmp_path / "landing"),
        "pipelines_dir": tmp_path / "pipelines",
        "dataset_name": "fixture",
    }
    assert ingestion.run_ingest(**kwargs)["load_ids"]
    assert ingestion.run_ingest(**kwargs)["load_ids"] == []


def test_pending_package_keeps_creation_date_when_resumed_later(tmp_path, monkeypatch):
    @dlt.resource(write_disposition="append")
    def events():
        yield {"id": 1}

    landing = tmp_path / "landing"
    pipelines = tmp_path / "pipelines"
    pipeline = dlt.pipeline(
        pipeline_name="stable_package_date",
        pipelines_dir=str(pipelines),
        dataset_name="fixture",
        destination=dlt.destinations.filesystem(
            bucket_url=str(landing), layout=ingestion.LANDING_LAYOUT
        ),
    )
    # Establish destination state before preparing a package that will be resumed.
    pipeline.run(events())
    pipeline.extract(events())
    pipeline.normalize()
    [load_id] = pipeline.list_normalized_load_packages()
    package_time = pipeline.get_load_package_state(load_id)["created_at"]
    attempt_time = package_time.add(days=2)
    monkeypatch.setattr(ingestion.pendulum, "now", lambda *_, **__: attempt_time)

    def entrypoint(**kwargs):
        resumed = dlt.pipeline(pipeline_name="stable_package_date", **kwargs)
        return resumed.run(events())

    monkeypatch.setattr(ingestion, "_load_callable", lambda _: entrypoint)
    result = ingestion.run_ingest(
        ingest_callable="fixture:run_ingest",
        landing_url=str(landing),
        pipelines_dir=pipelines,
        dataset_name="fixture",
    )
    assert result["load_ids"] == [load_id]
    files = list((landing / "fixture/events").rglob(f"load_id={load_id}/*.jsonl*"))
    assert files
    assert {file.parent.parent.name for file in files} == {
        f"load_date={package_time.in_timezone('UTC').date().isoformat()}"
    }
    assert {file.parent.name for file in files} == {f"load_id={load_id}"}
