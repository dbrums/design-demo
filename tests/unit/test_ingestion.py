from pathlib import Path

import duckdb
import pytest
from support.common.artifacts import create_duckdb_snapshot_manifest
from support.common.durable import durable_store_from_env
from support.common.ingestion import (
    _archive_pipeline_state,
    _dataset_table_row_counts,
    _extract_pipeline_state,
    _promote_candidate,
    _source_version,
    _validate_snapshot,
)
from support.common.spec import PipelineSpec


def _spec(tmp_path: Path) -> PipelineSpec:
    return PipelineSpec(
        source_id="source",
        ingest_callable="package.module:run_ingest",
        product_id="product",
        dbt_project_dir=Path("dbt"),
        dbt_selector="reporting",
        source_database_path=tmp_path / "source.duckdb",
        database_path=tmp_path / "build.duckdb",
        pipeline_state_path=tmp_path / "pipeline-state.tar",
        releases_root=Path("releases"),
        project_root=Path("project"),
        project_venv=Path(".venv"),
        dataset_name="raw",
        source_version_table="version",
        source_version_field="content_version",
    )


def test_pipeline_spec_round_trip(tmp_path: Path) -> None:
    spec = _spec(tmp_path)

    assert PipelineSpec.from_dict(spec.as_dict()) == spec


def test_unknown_durable_store_fails_closed(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    monkeypatch.setenv("DURABLE_STORE_TYPE", "unknown")

    with pytest.raises(RuntimeError, match="Unsupported durable store"):
        durable_store_from_env()


def test_snapshot_metadata_reads_final_duckdb_state(tmp_path: Path) -> None:
    spec = _spec(tmp_path)
    with duckdb.connect(str(spec.database_path)) as connection:
        connection.execute("CREATE SCHEMA raw")
        connection.execute(
            "CREATE TABLE raw.version AS SELECT '4.21' AS content_version"
        )
        connection.execute(
            "CREATE TABLE raw.record AS SELECT * FROM (VALUES (1), (2)) AS t(id)"
        )
        connection.execute("CREATE TABLE raw._dlt_loads AS SELECT 1 AS id")

    assert _dataset_table_row_counts(spec.database_path, "raw") == {
        "record": 2,
        "version": 1,
    }
    assert _source_version(spec.database_path, spec) == "4.21"


def test_candidate_is_validated_and_atomically_promoted(tmp_path: Path) -> None:
    candidate = tmp_path / "candidate.duckdb"
    active = tmp_path / "active.duckdb"
    with duckdb.connect(str(candidate)) as connection:
        connection.execute("CREATE TABLE data AS SELECT 1 AS id")
        connection.execute("CHECKPOINT")
    manifest = create_duckdb_snapshot_manifest(
        root=tmp_path,
        database_path=candidate,
        pipeline_state_path=None,
        source_id="source",
        batch_id="batch",
        dlt_version="test",
        source_version=None,
        table_row_counts={"data": 1},
    )

    state = tmp_path / "state.tar"
    active_state = tmp_path / "active-state.tar"
    _validate_snapshot(candidate, state, manifest)
    _promote_candidate(candidate, active, state, active_state)
    _validate_snapshot(active, active_state, manifest)

    assert active.is_file()
    assert not candidate.exists()


def test_pipeline_state_archive_round_trip(tmp_path: Path) -> None:
    pipelines = tmp_path / "pipelines"
    (pipelines / "pipeline" / "schemas").mkdir(parents=True)
    (pipelines / "pipeline" / "state.json").write_text('{"version": 2}')
    (pipelines / "pipeline" / "schemas" / "raw.json").write_text("schema")
    archive = tmp_path / "pipeline-state.tar"

    _archive_pipeline_state(pipelines, archive)
    restored = tmp_path / "restored"
    _extract_pipeline_state(archive, restored)

    assert (restored / "pipeline" / "state.json").read_text() == '{"version": 2}'
    assert (restored / "pipeline" / "schemas" / "raw.json").read_text() == "schema"


def test_promotion_removes_state_not_present_in_legacy_snapshot(tmp_path: Path) -> None:
    candidate = tmp_path / "candidate.duckdb"
    candidate.write_bytes(b"candidate")
    active = tmp_path / "active.duckdb"
    active_state = tmp_path / "active-state.tar"
    active_state.write_bytes(b"stale state")

    _promote_candidate(
        candidate,
        active,
        tmp_path / "missing-state.tar",
        active_state,
    )

    assert active.read_bytes() == b"candidate"
    assert not active_state.exists()
