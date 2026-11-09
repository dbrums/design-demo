import pytest
from support.common.artifacts import (
    BatchManifest,
    create_duckdb_snapshot_manifest,
    safe_artifact_path,
)


def test_artifact_path_rejects_directory_traversal(tmp_path) -> None:
    with pytest.raises(ValueError, match="Unsafe artifact path"):
        safe_artifact_path(tmp_path, "../secret")


def test_duckdb_snapshot_manifest_describes_complete_database(tmp_path) -> None:
    database = tmp_path / "source.duckdb"
    database.write_bytes(b"duckdb snapshot")
    state = tmp_path / "pipeline-state.tar"
    state.write_bytes(b"native dlt state")

    manifest = create_duckdb_snapshot_manifest(
        root=tmp_path,
        database_path=database,
        pipeline_state_path=state,
        source_id="source",
        batch_id="batch",
        dlt_version="test",
        source_version="1.0",
        table_row_counts={"first": 2, "second": 3},
    )

    assert manifest.artifact_type == "duckdb"
    assert manifest.record_count == 5
    assert manifest.payload_checksum == manifest.files[0].sha256
    assert manifest.files[0].path == "source.duckdb"
    assert [file.role for file in manifest.files] == [
        "duckdb_snapshot",
        "dlt_pipeline_state",
    ]
    assert BatchManifest.from_json(manifest.to_json()) == manifest
    assert len(manifest.sha256) == 64


def test_legacy_manifest_file_metadata_is_still_readable() -> None:
    manifest = BatchManifest.from_json(
        {
            "format_version": 2,
            "source_id": "source",
            "batch_id": "batch",
            "created_at": "2026-01-01T00:00:00+00:00",
            "dlt_version": "test",
            "source_version": None,
            "record_count": 1,
            "payload_checksum": "a" * 64,
            "schema": None,
            "files": [
                {
                    "path": "source.duckdb",
                    "table_name": "__duckdb_snapshot__",
                    "row_count": 1,
                    "size_bytes": 10,
                    "sha256": "a" * 64,
                }
            ],
            "artifact_type": "duckdb",
        }
    )

    assert manifest.files[0].role == "__duckdb_snapshot__"
