from pathlib import Path
from types import SimpleNamespace

import pytest
from support.common import ingestion


def test_ingest_supplies_filesystem_destination_to_pipeline_entrypoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = object()
    received: dict[str, object] = {}
    destination_config: dict[str, object] = {}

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
        "load_date": destination_config["current_datetime"].date().isoformat(),
    }
    assert received == {
        "destination": destination,
        "dataset_name": "cwe",
        "pipelines_dir": tmp_path / "pipelines",
    }
    assert destination_config == {
        "bucket_url": str(tmp_path / "landing"),
        "layout": ingestion.LANDING_LAYOUT,
        "current_datetime": destination_config["current_datetime"],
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
