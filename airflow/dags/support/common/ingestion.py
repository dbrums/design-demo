from __future__ import annotations

import hashlib
import re
import shutil
import tempfile
from importlib.metadata import version
from pathlib import Path
from typing import Any

import duckdb
from support.common.control import SourceCheckpointRepository
from support.common.durable import DurableBatchStore, durable_store_from_env
from support.common.oracle import OracleSettings, oracle_connection
from support.common.runtime import (
    PipelineSpec,
    execute_ingest,
    load_ingest_callable,
)
from support.common.snapshot import (
    BatchManifest,
    DuckDBSnapshot,
    archive_pipeline_state,
)


def capture_and_accept_class_c(
    spec: PipelineSpec, airflow_run_id: str
) -> dict[str, Any]:
    """Run native dlt against a candidate, durably capture it, then accept it."""
    batch_id = _batch_id(spec.source_id, airflow_run_id)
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
            _reconcile_accepted_snapshot(
                spec, store, manifest, artifact_root / "accepted"
            )
            return _checkpoint_result(checkpoint)

        snapshot = (
            _create_snapshot(spec, checkpoint, store, batch_id, artifact_root)
            if manifest is None
            else _materialize_snapshot(store, spec.source_id, batch_id, artifact_root)
        )
        snapshot.validate()

        with oracle_connection(oracle, "control") as connection:
            checkpoint = SourceCheckpointRepository(connection).record_capture(
                source_id=spec.source_id,
                cursor_value=snapshot.manifest.source_version or batch_id,
                batch_id=batch_id,
                record_count=snapshot.manifest.record_count,
                payload_checksum=snapshot.manifest.payload_checksum,
            )

        if checkpoint.batch_status == "ACCEPTED":
            return _checkpoint_result(checkpoint)

        try:
            active = DuckDBSnapshot.accepted(
                snapshot.manifest,
                spec.source_database_path,
                spec.pipeline_state_path,
            )
            if checkpoint.batch_status == "CAPTURED":
                active = snapshot.promote_to(
                    spec.source_database_path, spec.pipeline_state_path
                )
                with oracle_connection(oracle, "control") as connection:
                    checkpoint = SourceCheckpointRepository(connection).transition(
                        spec.source_id, batch_id, "CAPTURED", "LOADED"
                    )
            elif not active.is_valid():
                active = snapshot.promote_to(
                    spec.source_database_path, spec.pipeline_state_path
                )

            active.validate()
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


def _create_snapshot(
    spec: PipelineSpec,
    checkpoint: Any,
    store: DurableBatchStore,
    batch_id: str,
    root: Path,
) -> DuckDBSnapshot:
    database_path = root / "source.duckdb"
    pipelines_dir = root / "dlt-pipelines"
    state_path = root / "dlt-pipeline-state.tar"
    _seed_candidate(
        spec=spec,
        checkpoint=checkpoint,
        store=store,
        database_path=database_path,
        pipelines_dir=pipelines_dir,
        restore_root=root / "previous",
    )
    execute_ingest(
        load_ingest_callable(spec.ingest_callable),
        database_path=database_path,
        pipelines_dir=pipelines_dir,
    )
    _checkpoint_database(database_path)
    archive_pipeline_state(pipelines_dir, state_path)
    snapshot = DuckDBSnapshot.create(
        root=root,
        database_path=database_path,
        state_path=state_path,
        source_id=spec.source_id,
        batch_id=batch_id,
        dlt_version=version("dlt"),
        source_version=_source_version(database_path, spec),
        table_row_counts=_dataset_table_row_counts(database_path, spec.dataset_name),
    )
    snapshot.validate()
    committed = store.commit(root, snapshot.manifest)
    if committed.sha256 == snapshot.manifest.sha256:
        return snapshot
    return _materialize_snapshot(store, spec.source_id, batch_id, root / "committed")


def _seed_candidate(
    *,
    spec: PipelineSpec,
    checkpoint: Any,
    store: DurableBatchStore,
    database_path: Path,
    pipelines_dir: Path,
    restore_root: Path,
) -> None:
    accepted_batch_id = _accepted_batch_id(checkpoint)
    if accepted_batch_id is None:
        return

    manifest = store.get_manifest(spec.source_id, accepted_batch_id)
    if manifest is None:
        raise RuntimeError(
            "Accepted batch has no durable snapshot: "
            f"{spec.source_id}/{accepted_batch_id}"
        )
    active = DuckDBSnapshot.accepted(
        manifest, spec.source_database_path, spec.pipeline_state_path
    )
    seed = (
        active
        if active.is_valid()
        else _materialize_snapshot(
            store, spec.source_id, accepted_batch_id, restore_root
        )
    )
    shutil.copy2(seed.database_path, database_path)
    seed.extract_state_to(pipelines_dir)
    database_path.chmod(0o644)


def _materialize_snapshot(
    store: DurableBatchStore,
    source_id: str,
    batch_id: str,
    target: Path,
) -> DuckDBSnapshot:
    manifest = store.materialize(source_id, batch_id, target)
    snapshot = DuckDBSnapshot.materialized(target, manifest)
    snapshot.validate()
    return snapshot


def _reconcile_accepted_snapshot(
    spec: PipelineSpec,
    store: DurableBatchStore,
    manifest: BatchManifest,
    restore_root: Path,
) -> None:
    active = DuckDBSnapshot.accepted(
        manifest, spec.source_database_path, spec.pipeline_state_path
    )
    if active.is_valid():
        return
    _materialize_snapshot(
        store, manifest.source_id, manifest.batch_id, restore_root
    ).promote_to(spec.source_database_path, spec.pipeline_state_path)


def _checkpoint_database(database_path: Path) -> None:
    with duckdb.connect(str(database_path)) as connection:
        connection.execute("CHECKPOINT")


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
        tables = connection.execute(
            """
            SELECT table_schema, table_name
              FROM information_schema.tables
             WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
               AND table_type = 'BASE TABLE'
             ORDER BY table_schema, table_name
            """
        ).fetchall()
        for table_schema, table_name in tables:
            if table_name.startswith("_dlt_"):
                continue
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


def _batch_id(source_id: str, airflow_run_id: str) -> str:
    safe_source = re.sub(r"[^a-zA-Z0-9_]+", "_", source_id).strip("_")
    digest = hashlib.sha256(f"{source_id}\0{airflow_run_id}".encode()).hexdigest()[:24]
    return f"{safe_source}_{digest}"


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
