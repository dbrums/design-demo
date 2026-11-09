from __future__ import annotations

import os
import shutil
import tarfile
import tempfile
from importlib.metadata import version
from pathlib import Path
from typing import Any

import duckdb
from support.common.artifacts import (
    ArtifactFile,
    BatchManifest,
    create_duckdb_snapshot_manifest,
    file_sha256sum,
    safe_artifact_path,
)
from support.common.class_c import deterministic_batch_id
from support.common.config import OracleSettings
from support.common.control import SourceCheckpointRepository
from support.common.durable import DurableBatchStore, durable_store_from_env
from support.common.execution import execute_ingest, load_ingest_callable
from support.common.oracle import oracle_connection
from support.common.spec import PipelineSpec


def capture_and_accept_class_c(
    spec: PipelineSpec, airflow_run_id: str
) -> dict[str, Any]:
    """Run native dlt against a candidate DuckDB, back it up, then promote it."""
    batch_id = deterministic_batch_id(spec.source_id, airflow_run_id)
    oracle = OracleSettings.from_env()
    store = durable_store_from_env()

    with oracle_connection(oracle, "control") as connection:
        repository = SourceCheckpointRepository(connection)
        checkpoint = repository.get(spec.source_id)
        if (
            checkpoint
            and checkpoint.last_batch_id != batch_id
            and checkpoint.batch_status in {"CAPTURED", "LOADED"}
        ):
            raise RuntimeError(
                f"Complete in-flight batch {checkpoint.last_batch_id} before "
                f"capturing {batch_id}"
            )

    spec.source_database_path.parent.mkdir(parents=True, exist_ok=True)
    manifest = store.get_manifest(spec.source_id, batch_id)
    with tempfile.TemporaryDirectory(
        prefix=f".{spec.source_id}-candidate-",
        dir=spec.source_database_path.parent,
    ) as temp:
        artifact_root = Path(temp)
        candidate_path = artifact_root / "source.duckdb"
        candidate_pipelines_dir = artifact_root / "dlt-pipelines"
        candidate_state_path = artifact_root / "dlt-pipeline-state.tar"

        if (
            checkpoint
            and checkpoint.last_batch_id == batch_id
            and checkpoint.batch_status == "ACCEPTED"
        ):
            if manifest is None:
                raise RuntimeError(
                    "Accepted batch has no durable snapshot: "
                    f"{spec.source_id}/{batch_id}"
                )
            _reconcile_active_snapshot(
                spec, store, manifest, artifact_root / "accepted"
            )
            return _checkpoint_result(checkpoint)

        if manifest is None:
            _seed_candidate_state(
                spec=spec,
                checkpoint=checkpoint,
                store=store,
                candidate_path=candidate_path,
                candidate_pipelines_dir=candidate_pipelines_dir,
                restore_root=artifact_root / "previous",
            )
            _run_native_ingest(
                spec,
                candidate_path,
                candidate_pipelines_dir,
            )
            _checkpoint_database(candidate_path)
            _archive_pipeline_state(candidate_pipelines_dir, candidate_state_path)
            table_row_counts = _dataset_table_row_counts(
                candidate_path, spec.dataset_name
            )
            source_version = _source_version(candidate_path, spec)
            local_manifest = create_duckdb_snapshot_manifest(
                root=artifact_root,
                database_path=candidate_path,
                pipeline_state_path=candidate_state_path,
                source_id=spec.source_id,
                batch_id=batch_id,
                dlt_version=version("dlt"),
                source_version=source_version,
                table_row_counts=table_row_counts,
            )
            _validate_snapshot(candidate_path, candidate_state_path, local_manifest)
            manifest = store.commit(artifact_root, local_manifest)
            if manifest.sha256 != local_manifest.sha256:
                manifest, candidate_path, materialized_state = _materialize_snapshot(
                    store, spec.source_id, batch_id, artifact_root / "committed"
                )
                candidate_state_path = materialized_state or (
                    artifact_root / "committed" / ".no-pipeline-state"
                )
        else:
            manifest, candidate_path, materialized_state = _materialize_snapshot(
                store, spec.source_id, batch_id, artifact_root
            )
            candidate_state_path = materialized_state or (
                artifact_root / ".no-pipeline-state"
            )

        _validate_snapshot(candidate_path, candidate_state_path, manifest)

        with oracle_connection(oracle, "control") as connection:
            checkpoint = SourceCheckpointRepository(connection).record_capture(
                source_id=spec.source_id,
                cursor_value=manifest.source_version or batch_id,
                batch_id=batch_id,
                record_count=manifest.record_count,
                payload_checksum=manifest.payload_checksum,
            )

        if checkpoint.batch_status == "ACCEPTED":
            return _checkpoint_result(checkpoint)

        try:
            if checkpoint.batch_status == "CAPTURED":
                _promote_candidate(
                    candidate_path,
                    spec.source_database_path,
                    candidate_state_path,
                    spec.pipeline_state_path,
                )
                _validate_snapshot(
                    spec.source_database_path, spec.pipeline_state_path, manifest
                )
                with oracle_connection(oracle, "control") as connection:
                    checkpoint = SourceCheckpointRepository(connection).transition(
                        spec.source_id, batch_id, "CAPTURED", "LOADED"
                    )

            if not _active_snapshot_matches(spec, manifest):
                _promote_candidate(
                    candidate_path,
                    spec.source_database_path,
                    candidate_state_path,
                    spec.pipeline_state_path,
                )
            _validate_snapshot(
                spec.source_database_path, spec.pipeline_state_path, manifest
            )
            with oracle_connection(oracle, "control") as connection:
                checkpoint = SourceCheckpointRepository(connection).transition(
                    spec.source_id, batch_id, "LOADED", "ACCEPTED"
                )
            return _checkpoint_result(checkpoint)
        except Exception as exc:
            with oracle_connection(oracle, "control") as connection:
                SourceCheckpointRepository(connection).fail(
                    spec.source_id,
                    batch_id,
                    str(exc),
                    expected_status=checkpoint.batch_status,
                )
            raise


def _run_native_ingest(
    spec: PipelineSpec, database_path: Path, pipelines_dir: Path
) -> None:
    execute_ingest(
        load_ingest_callable(spec.ingest_callable),
        database_path=database_path,
        pipelines_dir=pipelines_dir,
    )


def _seed_candidate_state(
    *,
    spec: PipelineSpec,
    checkpoint: Any,
    store: DurableBatchStore,
    candidate_path: Path,
    candidate_pipelines_dir: Path,
    restore_root: Path,
) -> None:
    """Seed append/merge runs from the current accepted database state."""
    accepted_batch_id = _accepted_batch_id(checkpoint)
    if accepted_batch_id is None:
        return

    accepted_manifest = store.get_manifest(spec.source_id, accepted_batch_id)
    if accepted_manifest is None:
        raise RuntimeError(
            "Accepted batch has no durable snapshot: "
            f"{spec.source_id}/{accepted_batch_id}"
        )
    if _active_snapshot_matches(spec, accepted_manifest):
        shutil.copy2(spec.source_database_path, candidate_path)
        if _pipeline_state_file(accepted_manifest) is not None:
            _extract_pipeline_state(spec.pipeline_state_path, candidate_pipelines_dir)
    else:
        _, restored_path, restored_state = _materialize_snapshot(
            store,
            spec.source_id,
            accepted_batch_id,
            restore_root,
        )
        shutil.copy2(restored_path, candidate_path)
        if restored_state is not None:
            _extract_pipeline_state(restored_state, candidate_pipelines_dir)
    candidate_path.chmod(0o644)


def _materialize_snapshot(
    store: DurableBatchStore,
    source_id: str,
    batch_id: str,
    target: Path,
) -> tuple[BatchManifest, Path, Path | None]:
    manifest = store.materialize(source_id, batch_id, target)
    snapshot_file = _snapshot_file(manifest)
    state_file = _pipeline_state_file(manifest)
    return (
        manifest,
        safe_artifact_path(target, snapshot_file.path),
        safe_artifact_path(target, state_file.path) if state_file else None,
    )


def _snapshot_file(manifest: BatchManifest) -> ArtifactFile:
    snapshots = [
        file
        for file in manifest.files
        if file.role in {"duckdb_snapshot", "__duckdb_snapshot__"}
    ]
    if manifest.artifact_type != "duckdb" or len(snapshots) != 1:
        raise RuntimeError(
            f"Batch {manifest.source_id}/{manifest.batch_id} is not a DuckDB snapshot"
        )
    return snapshots[0]


def _pipeline_state_file(manifest: BatchManifest) -> ArtifactFile | None:
    files = [
        file
        for file in manifest.files
        if file.role in {"dlt_pipeline_state", "__dlt_pipeline_state__"}
    ]
    if len(files) > 1:
        raise RuntimeError(
            f"Batch {manifest.source_id}/{manifest.batch_id} "
            "has multiple state archives"
        )
    return files[0] if files else None


def _checkpoint_database(database_path: Path) -> None:
    if not database_path.is_file():
        return
    with duckdb.connect(str(database_path)) as connection:
        connection.execute("CHECKPOINT")


def _promote_candidate(
    candidate_path: Path,
    database_path: Path,
    candidate_state_path: Path,
    pipeline_state_path: Path,
) -> None:
    database_path.parent.mkdir(parents=True, exist_ok=True)
    pipeline_state_path.parent.mkdir(parents=True, exist_ok=True)
    if candidate_state_path.is_file():
        os.replace(candidate_state_path, pipeline_state_path)
    elif pipeline_state_path.exists():
        pipeline_state_path.unlink()
    os.replace(candidate_path, database_path)


def _validate_snapshot(
    database_path: Path, pipeline_state_path: Path, manifest: BatchManifest
) -> None:
    snapshot_file = _snapshot_file(manifest)
    if not database_path.is_file():
        raise RuntimeError(f"DuckDB snapshot is missing: {database_path}")
    if database_path.stat().st_size != snapshot_file.size_bytes:
        raise RuntimeError(f"DuckDB snapshot size mismatch: {database_path}")
    checksum = file_sha256sum(database_path)
    if checksum != snapshot_file.sha256:
        raise RuntimeError(
            f"DuckDB snapshot checksum mismatch: expected {snapshot_file.sha256}, "
            f"got {checksum}"
        )
    with duckdb.connect(str(database_path), read_only=True) as connection:
        connection.execute("SELECT 1").fetchone()
    state_file = _pipeline_state_file(manifest)
    if state_file is not None:
        if not pipeline_state_path.is_file():
            raise RuntimeError(f"dlt pipeline state is missing: {pipeline_state_path}")
        if pipeline_state_path.stat().st_size != state_file.size_bytes:
            raise RuntimeError(
                f"dlt pipeline state size mismatch: {pipeline_state_path}"
            )
        state_checksum = file_sha256sum(pipeline_state_path)
        if state_checksum != state_file.sha256:
            raise RuntimeError(
                "dlt pipeline state checksum mismatch: "
                f"expected {state_file.sha256}, got {state_checksum}"
            )


def _active_snapshot_matches(spec: PipelineSpec, manifest: BatchManifest) -> bool:
    snapshot_file = _snapshot_file(manifest)
    if not spec.source_database_path.is_file():
        return False
    if spec.source_database_path.stat().st_size != snapshot_file.size_bytes:
        return False
    if file_sha256sum(spec.source_database_path) != snapshot_file.sha256:
        return False
    state_file = _pipeline_state_file(manifest)
    if state_file is None:
        return not spec.pipeline_state_path.exists()
    return (
        spec.pipeline_state_path.is_file()
        and spec.pipeline_state_path.stat().st_size == state_file.size_bytes
        and file_sha256sum(spec.pipeline_state_path) == state_file.sha256
    )


def _reconcile_active_snapshot(
    spec: PipelineSpec,
    store: DurableBatchStore,
    manifest: BatchManifest,
    restore_root: Path,
) -> None:
    if _active_snapshot_matches(spec, manifest):
        return
    restored_manifest, database_path, state_path = _materialize_snapshot(
        store, manifest.source_id, manifest.batch_id, restore_root
    )
    if state_path is None:
        state_path = restore_root / "empty-dlt-pipeline-state.tar"
        _archive_pipeline_state(restore_root / "empty-dlt-pipelines", state_path)
    _promote_candidate(
        database_path,
        spec.source_database_path,
        state_path,
        spec.pipeline_state_path,
    )
    _validate_snapshot(
        spec.source_database_path, spec.pipeline_state_path, restored_manifest
    )


def _archive_pipeline_state(pipelines_dir: Path, archive_path: Path) -> None:
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    archive_path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(archive_path, "w") as archive:
        for path in sorted(pipelines_dir.rglob("*")):
            if path.is_symlink():
                raise RuntimeError(f"dlt pipeline state contains a symlink: {path}")
            relative_path = path.relative_to(pipelines_dir).as_posix()
            info = archive.gettarinfo(str(path), arcname=relative_path)
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            info.mtime = 0
            if path.is_file():
                with path.open("rb") as handle:
                    archive.addfile(info, handle)
            else:
                archive.addfile(info)


def _extract_pipeline_state(archive_path: Path, pipelines_dir: Path) -> None:
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    with tarfile.open(archive_path, "r") as archive:
        for member in archive.getmembers():
            member_path = Path(member.name)
            if member_path.is_absolute() or ".." in member_path.parts:
                raise RuntimeError(f"Unsafe dlt pipeline-state path: {member.name}")
            if member.issym() or member.islnk():
                raise RuntimeError(f"dlt pipeline state contains a link: {member.name}")
        archive.extractall(pipelines_dir, filter="data")


def _accepted_batch_id(checkpoint: Any) -> str | None:
    if checkpoint is None:
        return None
    if checkpoint.accepted_batch_id:
        return str(checkpoint.accepted_batch_id)
    if checkpoint.batch_status == "ACCEPTED" and checkpoint.last_batch_id:
        return str(checkpoint.last_batch_id)
    return None


def _dataset_table_row_counts(database_path: Path, dataset_name: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    with duckdb.connect(str(database_path), read_only=True) as connection:
        tables = [
            (row[0], row[1])
            for row in connection.execute(
                """
                SELECT table_schema, table_name
                  FROM information_schema.tables
                 WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
                   AND table_type = 'BASE TABLE'
                 ORDER BY table_schema, table_name
                """
            ).fetchall()
            if not row[1].startswith("_dlt_")
        ]
        for table_schema, table_name in tables:
            row = connection.execute(
                f"SELECT count(*) FROM "  # noqa: S608
                f"{_quoted_identifier(table_schema)}.{_quoted_identifier(table_name)}"
            ).fetchone()
            key = (
                table_name
                if table_schema == dataset_name
                else f"{table_schema}.{table_name}"
            )
            counts[key] = int(row[0]) if row else 0
    return counts


def _source_version(database_path: Path, spec: PipelineSpec) -> str | None:
    if not spec.source_version_table or not spec.source_version_field:
        return None
    with duckdb.connect(str(database_path), read_only=True) as connection:
        candidate_schemas = [
            row[0]
            for row in connection.execute(
                """
                SELECT table_schema
                  FROM information_schema.columns
                 WHERE table_name = ?
                   AND column_name = ?
                   AND table_schema NOT IN ('information_schema', 'pg_catalog')
                 ORDER BY CASE WHEN table_schema = ? THEN 0 ELSE 1 END,
                          table_schema
                """,
                [
                    spec.source_version_table,
                    spec.source_version_field,
                    spec.dataset_name,
                ],
            ).fetchall()
        ]
        if len(candidate_schemas) != 1:
            raise RuntimeError(
                f"Expected one table containing {spec.source_version_table}."
                f"{spec.source_version_field}, found {len(candidate_schemas)}"
            )
        table_schema = candidate_schemas[0]
        rows = connection.execute(
            f"SELECT DISTINCT "  # noqa: S608
            f"{_quoted_identifier(spec.source_version_field)} "
            f"FROM {_quoted_identifier(table_schema)}."
            f"{_quoted_identifier(spec.source_version_table)} "
            f"WHERE {_quoted_identifier(spec.source_version_field)} IS NOT NULL"
        ).fetchall()
    if len(rows) != 1:
        raise RuntimeError(
            f"Expected one {spec.source_version_table}."
            f"{spec.source_version_field} value, found {len(rows)}"
        )
    return str(rows[0][0])


def _quoted_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _checkpoint_result(checkpoint: Any) -> dict[str, Any]:
    return {
        "source_id": checkpoint.source_id,
        "batch_id": checkpoint.last_batch_id,
        "source_version": checkpoint.cursor_value,
        "status": checkpoint.batch_status,
        "record_count": checkpoint.record_count,
        "payload_checksum": checkpoint.payload_checksum,
    }
