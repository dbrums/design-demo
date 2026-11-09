import hashlib
import json

import duckdb
import pytest
from support.common.control import Release
from support.common.releases import (
    _create_release_database,
    _prepare_build_database,
    _release_id,
    file_sha256sum,
    read_and_verify_manifest,
)


def test_release_database_contains_only_reporting_tables(tmp_path) -> None:
    build_path = tmp_path / "build.duckdb"
    release_path = tmp_path / "release.duckdb"
    with duckdb.connect(str(build_path)) as connection:
        connection.execute("CREATE SCHEMA raw")
        connection.execute("CREATE TABLE raw.input AS SELECT 1 AS id")
        connection.execute("CREATE SCHEMA reporting")
        connection.execute("CREATE TABLE reporting.output AS SELECT 1 AS id")

    relations = _create_release_database(build_path, release_path)

    assert relations == [
        {
            "schema": "reporting",
            "name": "output",
            "columns": ["id"],
            "column_types": {"id": "INTEGER"},
            "row_count": 1,
        }
    ]
    with duckdb.connect(str(release_path), read_only=True) as connection:
        schemas = {
            row[0]
            for row in connection.execute(
                "SELECT schema_name FROM information_schema.schemata"
            ).fetchall()
        }
        assert "reporting" in schemas
        assert "raw" not in schemas


def test_release_database_does_not_rewrite_reporting_schema(tmp_path) -> None:
    build_path = tmp_path / "build.duckdb"
    release_path = tmp_path / "release.duckdb"
    with duckdb.connect(str(build_path)) as connection:
        connection.execute("CREATE SCHEMA reporting")
        connection.execute("CREATE TABLE reporting.output AS SELECT 1 AS id")

    relations = _create_release_database(build_path, release_path)

    assert relations[0]["columns"] == ["id"]
    with duckdb.connect(str(release_path), read_only=True) as connection:
        rows = connection.execute("SELECT id FROM reporting.output").fetchall()
    assert rows == [(1,)]


def test_manifest_verification_detects_release_mutation(tmp_path) -> None:
    release_file = tmp_path / "reporting.duckdb"
    release_file.write_bytes(b"original")
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "release_file": {
                    "path": str(release_file),
                    "sha256": file_sha256sum(release_file),
                }
            }
        )
    )

    read_and_verify_manifest(manifest_path)
    release_file.write_bytes(b"changed")

    with pytest.raises(RuntimeError, match="checksum mismatch"):
        read_and_verify_manifest(manifest_path)


def test_release_id_is_retry_stable() -> None:
    assert _release_id("product", "run-1", "a" * 40) == _release_id(
        "product", "run-1", "a" * 40
    )


def test_build_database_is_an_isolated_copy_of_accepted_source(tmp_path) -> None:
    source = tmp_path / "source.duckdb"
    build = tmp_path / "build.duckdb"
    with duckdb.connect(str(source)) as connection:
        connection.execute("CREATE TABLE raw AS SELECT 1 AS id")
        connection.execute("CHECKPOINT")
    source_sha256 = file_sha256sum(source)

    _prepare_build_database(source, build, source_sha256)
    with duckdb.connect(str(build)) as connection:
        connection.execute("INSERT INTO raw VALUES (2)")

    assert file_sha256sum(source) == source_sha256
    with duckdb.connect(str(source), read_only=True) as connection:
        assert connection.execute("SELECT count(*) FROM raw").fetchone() == (1,)


def test_manifest_must_match_oracle_release_metadata(tmp_path) -> None:
    release_file = tmp_path / "reporting.duckdb"
    release_file.write_bytes(b"release")
    manifest = {
        "release_id": "release-1",
        "product_id": "product",
        "source_versions": {"source": "batch"},
        "release_file": {
            "path": str(release_file),
            "sha256": file_sha256sum(release_file),
        },
    }
    manifest_text = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(manifest_text)
    release = Release(
        release_id="release-1",
        product_id="product",
        airflow_run_id="run",
        git_sha="a" * 40,
        code_sha256="b" * 64,
        git_dirty=False,
        source_versions={"source": "batch"},
        file_uri=str(release_file),
        file_sha256=file_sha256sum(release_file),
        manifest=manifest,
        manifest_sha256=hashlib.sha256(manifest_text.encode()).hexdigest(),
        status="CREATED",
        failure_stage=None,
        validation=None,
    )

    assert read_and_verify_manifest(manifest_path, release) == manifest
    manifest["product_id"] = "tampered"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")

    with pytest.raises(RuntimeError, match="Oracle registry"):
        read_and_verify_manifest(manifest_path, release)
