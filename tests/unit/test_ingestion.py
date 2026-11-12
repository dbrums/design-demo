from pathlib import Path
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from dlt.common.destination.capabilities import DestinationCapabilitiesContext
from support.common import ingestion


class FakeEngine:
    def __init__(self) -> None:
        self.disposed = False

    def dispose(self) -> None:
        self.disposed = True


def test_ingest_supplies_oracle_destination_to_pipeline_entrypoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = FakeEngine()
    destination = object()
    received: dict[str, object] = {}

    monkeypatch.setattr(
        ingestion.OracleSettings,
        "from_env",
        lambda: SimpleNamespace(service_name="service"),
    )
    monkeypatch.setattr(ingestion, "_oracle_engine", lambda _: engine)
    monkeypatch.setattr(
        ingestion, "_sqlalchemy_destination", lambda supplied: destination
    )

    def ingest_entrypoint(**kwargs: object) -> str:
        received.update(kwargs)
        return "loaded"

    monkeypatch.setattr(ingestion, "_load_callable", lambda _: ingest_entrypoint)

    result = ingestion.run_ingest(
        ingest_callable="unused:ingest",
        pipelines_dir=tmp_path / "pipelines",
        dataset_name="landing",
    )

    assert result == "loaded"
    assert received == {
        "destination": destination,
        "dataset_name": "landing",
        "pipelines_dir": tmp_path / "pipelines",
    }
    assert engine.disposed


def test_failed_dlt_jobs_fail_the_ingest_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = FakeEngine()
    monkeypatch.setattr(
        ingestion.OracleSettings,
        "from_env",
        lambda: SimpleNamespace(service_name="service"),
    )
    monkeypatch.setattr(ingestion, "_oracle_engine", lambda _: engine)
    monkeypatch.setattr(
        ingestion, "_sqlalchemy_destination", lambda supplied: object()
    )
    monkeypatch.setattr(
        ingestion,
        "_load_callable",
        lambda _: lambda **__: SimpleNamespace(has_failed_jobs=True),
    )

    with pytest.raises(RuntimeError, match="failed load jobs"):
        ingestion.run_ingest(
            ingest_callable="unused:failed",
            pipelines_dir=tmp_path / "pipelines",
        )

    assert engine.disposed


def test_sqlalchemy_destination_derives_database_from_oracle_service_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = sa.create_engine(
        sa.URL.create(
            "oracle+oracledb",
            username="landing",
            password="secret",
            host="oracle",
            port=1521,
            query={"service_name": "FREEPDB1"},
        )
    )
    captured: dict[str, object] = {}

    def destination(credentials: object, **kwargs: object) -> object:
        captured["credentials"] = credentials
        return object()

    monkeypatch.setattr(ingestion.dlt.destinations, "sqlalchemy", destination)

    ingestion._sqlalchemy_destination(engine)

    credentials = captured["credentials"]
    assert isinstance(credentials, ingestion.SqlalchemyCredentials)
    assert credentials.database == "FREEPDB1"
    engine.dispose()


def test_oracle_type_mapper_only_bounds_internal_lookup_fields() -> None:
    mapper = ingestion.OracleTypeMapper(
        DestinationCapabilitiesContext.generic_capabilities()
    )

    load_id = mapper.db_type_from_text_type(
        {
            "name": "_dlt_load_id",
            "data_type": "text",
            "nullable": False,
            "precision": 64,
        },
        {"name": "weakness", "columns": {}},
    )
    pipeline_name = mapper.db_type_from_text_type(
        {"name": "pipeline_name", "data_type": "text", "nullable": False},
        {"name": "_dlt_pipeline_state", "columns": {}},
    )
    state = mapper.db_type_from_text_type(
        {"name": "state", "data_type": "text", "nullable": False},
        {"name": "_dlt_pipeline_state", "columns": {}},
    )
    description = mapper.db_type_from_text_type(
        {"name": "description", "data_type": "text", "nullable": True},
        {"name": "weakness", "columns": {}},
    )

    assert isinstance(load_id, sa.String) and load_id.length == 64
    assert isinstance(pipeline_name, sa.String) and pipeline_name.length == 4_000
    assert isinstance(state, sa.Text) and state.length is None
    assert isinstance(description, sa.Text) and description.length is None
