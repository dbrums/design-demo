from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any

import duckdb
from support.common.artifacts import file_sha256sum
from support.common.config import OracleSettings
from support.common.control import (
    Release,
    ReleaseRepository,
    SourceCheckpointRepository,
)
from support.common.oracle import oracle_connection
from support.common.spec import PipelineSpec


def prepare_release(
    spec: PipelineSpec,
    airflow_run_id: str,
    *,
    expected_batch_id: str,
    expected_payload_checksum: str,
) -> dict[str, Any]:
    """Freeze accepted source inputs before dbt is allowed to run."""
    oracle = OracleSettings.from_env()
    git_sha, code_sha256, git_dirty = _git_provenance(spec.project_root)
    release_id = _release_id(spec.product_id, airflow_run_id, code_sha256)
    release_dir = spec.releases_root / spec.product_id / release_id
    release_file = release_dir / "reporting.duckdb"
    manifest_path = release_dir / "manifest.json"

    with oracle_connection(oracle, "control") as connection:
        checkpoints = SourceCheckpointRepository(connection)
        checkpoint = checkpoints.get(spec.source_id)
        accepted_batch_id = checkpoint.accepted_batch_id if checkpoint else None
        accepted_checksum = checkpoint.accepted_payload_checksum if checkpoint else None
        if (
            checkpoint
            and accepted_batch_id is None
            and checkpoint.batch_status == "ACCEPTED"
        ):
            accepted_batch_id = checkpoint.last_batch_id
            accepted_checksum = checkpoint.payload_checksum
        if (
            checkpoint is None
            or accepted_batch_id != expected_batch_id
            or accepted_checksum != expected_payload_checksum
        ):
            connection.rollback()
            raise RuntimeError(
                f"{spec.source_id} accepted input changed before release preparation"
            )
        source_versions = {spec.source_id: expected_batch_id}
        repository = ReleaseRepository(connection)
        release = repository.create(
            release_id=release_id,
            product_id=spec.product_id,
            airflow_run_id=airflow_run_id,
            git_sha=git_sha,
            code_sha256=code_sha256,
            git_dirty=git_dirty,
            source_versions=source_versions,
        )
        if release.status == "FAILED":
            if release.failure_stage not in {"BUILD", "RELEASE"}:
                connection.rollback()
                raise RuntimeError(
                    f"Release {release_id} must resume at {release.failure_stage}"
                )
            release = repository.transition(release_id, "FAILED", "BUILDING")
        if release.status not in {
            "BUILDING",
            "CREATED",
            "PUBLISHING",
            "VALIDATED",
            "PUBLISHED",
        }:
            raise RuntimeError(f"Unexpected release status: {release.status}")

    if release.status == "BUILDING":
        try:
            _prepare_build_database(
                spec.source_database_path,
                spec.database_path,
                expected_payload_checksum,
            )
        except Exception as exc:
            mark_release_failed(
                release_id,
                "BUILD",
                str(exc),
                expected_status="BUILDING",
            )
            raise

    return {
        "release_id": release_id,
        "release_file": str(release_file),
        "manifest_path": str(manifest_path),
        "git_sha": git_sha,
        "code_sha256": code_sha256,
        "git_dirty": git_dirty,
        "source_versions": source_versions,
        "status": release.status,
    }


def create_release(
    spec: PipelineSpec,
    prepared_release: dict[str, Any],
    *,
    airflow_dag_id: str,
    airflow_task_id: str = "create_release",
) -> dict[str, Any]:
    """Freeze dbt reporting tables into a checksummed, read-only DuckDB file."""
    oracle = OracleSettings.from_env()
    release_id = prepared_release["release_id"]
    release_file = Path(prepared_release["release_file"])
    manifest_path = Path(prepared_release["manifest_path"])

    with oracle_connection(oracle, "control") as connection:
        repository = ReleaseRepository(connection)
        release = repository.get(release_id)
        if (
            release is not None
            and release.status == "FAILED"
            and release.failure_stage in {"BUILD", "RELEASE"}
        ):
            release = repository.transition(release_id, "FAILED", "BUILDING")
    if release is None:
        raise RuntimeError(f"Unknown release: {release_id}")
    if release.status in {"VALIDATED", "PUBLISHED"}:
        return prepared_release | {"status": release.status}
    if release.status in {"CREATED", "PUBLISHING"}:
        try:
            read_and_verify_manifest(manifest_path, release)
            return prepared_release | {"status": release.status}
        except (OSError, KeyError, ValueError, RuntimeError):
            if release.status != "CREATED":
                raise
            with oracle_connection(oracle, "control") as connection:
                release = ReleaseRepository(connection).transition(
                    release_id, "CREATED", "BUILDING"
                )
    if release.status != "BUILDING":
        raise RuntimeError(
            f"Release {release_id} cannot be created from {release.status}"
        )

    try:
        release_file.parent.mkdir(parents=True, exist_ok=True)
        relations = _create_release_database(spec.database_path, release_file)
        file_sha256 = file_sha256sum(release_file)
        test_summary = _dbt_test_summary(
            spec.dbt_project_dir / "target" / "run_results.json"
        )
        dbt_command = [
            str(spec.project_venv / "bin" / "dbt"),
            "build",
            "--selector",
            spec.dbt_selector,
            "--project-dir",
            str(spec.dbt_project_dir),
            "--profiles-dir",
            str(spec.dbt_project_dir),
            "--target",
            "dev",
        ]
        manifest = {
            "release_id": release_id,
            "product_id": spec.product_id,
            "created_at": datetime.now(UTC).isoformat(),
            "airflow": {
                "dag_id": airflow_dag_id,
                "task_id": airflow_task_id,
                "run_id": release.airflow_run_id,
            },
            "git_sha": prepared_release["git_sha"],
            "code_sha256": prepared_release["code_sha256"],
            "git_dirty": prepared_release["git_dirty"],
            "dbt": {
                "command": dbt_command,
                "selector": spec.dbt_selector,
                "core_version": version("dbt-core"),
                "adapter_version": version("dbt-duckdb"),
                "test_summary": test_summary,
            },
            "versions": {
                "dlt": version("dlt"),
                "duckdb": version("duckdb"),
            },
            "source_versions": prepared_release["source_versions"],
            "relations": relations,
            "release_file": {
                "path": str(release_file),
                "size_bytes": release_file.stat().st_size,
                "sha256": file_sha256,
            },
        }
        manifest_text = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
        manifest_sha256 = hashlib.sha256(manifest_text.encode()).hexdigest()
        manifest_path.write_text(manifest_text)
        release_file.chmod(0o444)

        with oracle_connection(oracle, "control") as connection:
            release = ReleaseRepository(connection).transition(
                release_id,
                "BUILDING",
                "CREATED",
                file_uri=str(release_file),
                file_sha256=file_sha256,
                manifest=manifest,
                manifest_sha256=manifest_sha256,
            )
        return prepared_release | {"status": release.status}
    except Exception as exc:
        mark_release_failed(release_id, "RELEASE", str(exc), expected_status="BUILDING")
        raise


def mark_release_failed(
    release_id: str,
    stage: str,
    message: str,
    *,
    expected_status: str,
) -> None:
    oracle = OracleSettings.from_env()
    with oracle_connection(oracle, "control") as connection:
        ReleaseRepository(connection).fail(
            release_id, stage, message, expected_status=expected_status
        )


def read_and_verify_manifest(
    manifest_path: str | Path, release: Release | None = None
) -> dict[str, Any]:
    path = Path(manifest_path)
    manifest_text = path.read_text()
    manifest = json.loads(manifest_text)
    release_file = Path(manifest["release_file"]["path"])
    actual_sha256 = file_sha256sum(release_file)
    expected_sha256 = manifest["release_file"]["sha256"]
    if actual_sha256 != expected_sha256:
        raise RuntimeError(
            f"Immutable release checksum mismatch: expected {expected_sha256}, "
            f"got {actual_sha256}"
        )
    if release is not None:
        manifest_sha256 = hashlib.sha256(manifest_text.encode()).hexdigest()
        if release.manifest_sha256 != manifest_sha256 or release.manifest != manifest:
            raise RuntimeError("Release manifest does not match the Oracle registry")
        if (
            release.release_id != manifest.get("release_id")
            or release.product_id != manifest.get("product_id")
            or release.source_versions != manifest.get("source_versions")
            or release.file_uri != str(release_file)
            or release.file_sha256 != actual_sha256
        ):
            raise RuntimeError("Release metadata does not match the Oracle registry")
    return manifest


def _create_release_database(
    build_database: Path,
    release_database: Path,
) -> list[dict[str, Any]]:
    if release_database.exists():
        release_database.chmod(0o644)
        release_database.unlink()
    with duckdb.connect(str(build_database), read_only=True) as source:
        relation_names = [
            row[0]
            for row in source.execute(
                """
                SELECT table_name
                  FROM information_schema.tables
                 WHERE table_schema = 'reporting'
                   AND table_type = 'BASE TABLE'
                 ORDER BY table_name
                """
            ).fetchall()
        ]
    if not relation_names:
        raise RuntimeError("dbt produced no reporting tables")

    release = duckdb.connect(str(release_database))
    try:
        catalog_row = release.execute("SELECT current_database()").fetchone()
        assert catalog_row is not None
        release_catalog = _identifier(catalog_row[0])
        release.execute(f"CREATE SCHEMA {release_catalog}.reporting")
        database_literal = str(build_database).replace("'", "''")
        release.execute(f"ATTACH '{database_literal}' AS build (READ_ONLY)")
        relations = []
        for relation_name in relation_names:
            identifier = _identifier(relation_name)
            release.execute(
                f"CREATE TABLE {release_catalog}.reporting.{identifier} AS "
                f"SELECT * FROM build.reporting.{identifier}"
            )
            count_row = release.execute(
                f"SELECT count(*) FROM {release_catalog}.reporting.{identifier}"
            ).fetchone()
            assert count_row is not None
            row_count = count_row[0]
            columns = [
                row[0]
                for row in release.execute(
                    """
                    SELECT column_name
                      FROM information_schema.columns
                     WHERE table_catalog = current_database()
                       AND table_schema = 'reporting'
                       AND table_name = ?
                     ORDER BY ordinal_position
                    """,
                    [relation_name],
                ).fetchall()
            ]
            column_types = {
                row[0]: row[1]
                for row in release.execute(
                    """
                    SELECT column_name, data_type
                      FROM information_schema.columns
                     WHERE table_catalog = current_database()
                       AND table_schema = 'reporting'
                       AND table_name = ?
                     ORDER BY ordinal_position
                    """,
                    [relation_name],
                ).fetchall()
            }
            relations.append(
                {
                    "schema": "reporting",
                    "name": relation_name,
                    "columns": columns,
                    "column_types": column_types,
                    "row_count": row_count,
                }
            )
        release.execute("DETACH build")
        release.execute("CHECKPOINT")
        return relations
    finally:
        release.close()


def _dbt_test_summary(run_results_path: Path) -> dict[str, int]:
    run_results = json.loads(run_results_path.read_text())
    summary: dict[str, int] = {}
    for result in run_results.get("results", []):
        status = str(result.get("status", "unknown"))
        summary[status] = summary.get(status, 0) + 1
    return summary


def _prepare_build_database(
    source_database: Path, build_database: Path, expected_sha256: str
) -> None:
    if not source_database.is_file():
        raise RuntimeError(f"Accepted source DuckDB is missing: {source_database}")
    if file_sha256sum(source_database) != expected_sha256:
        raise RuntimeError("Accepted source DuckDB does not match its checkpoint")
    with duckdb.connect(str(source_database), read_only=True) as connection:
        connection.execute("SELECT 1").fetchone()
    build_database.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix=".dbt-build-", dir=build_database.parent
    ) as temp:
        candidate = Path(temp) / "build.duckdb"
        shutil.copy2(source_database, candidate)
        candidate.chmod(0o644)
        if file_sha256sum(candidate) != expected_sha256:
            raise RuntimeError("Source DuckDB changed while preparing the dbt build")
        os.replace(candidate, build_database)


def _git_provenance(project_root: Path) -> tuple[str, str, bool]:
    commit_result = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        cwd=project_root,
    )
    git_sha = commit_result.stdout.decode().strip()
    status = subprocess.run(
        ["git", "status", "--porcelain=v1", "-z"],
        check=True,
        capture_output=True,
        cwd=project_root,
    ).stdout
    diff = subprocess.run(
        ["git", "diff", "--binary", "HEAD"],
        check=True,
        capture_output=True,
        cwd=project_root,
    ).stdout
    untracked = subprocess.run(
        ["git", "ls-files", "--others", "--exclude-standard", "-z"],
        check=True,
        capture_output=True,
        cwd=project_root,
    ).stdout.split(b"\0")
    checksum = hashlib.sha256()
    checksum.update(git_sha.encode())
    checksum.update(diff)
    for encoded_path in sorted(path for path in untracked if path):
        checksum.update(encoded_path)
        path = project_root / encoded_path.decode(errors="surrogateescape")
        if path.is_file():
            checksum.update(path.read_bytes())
    return git_sha, checksum.hexdigest(), bool(status)


def _release_id(product_id: str, airflow_run_id: str, code_sha256: str) -> str:
    digest = hashlib.sha256(airflow_run_id.encode()).hexdigest()[:20]
    return f"{product_id}_{digest}_{code_sha256[:12]}"


def _identifier(value: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ValueError(f"Unsafe relation name: {value}")
    return value
