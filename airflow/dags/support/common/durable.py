from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Protocol

import oracledb
from support.common.artifacts import (
    BatchManifest,
    file_sha256sum,
    safe_artifact_path,
)
from support.common.config import OracleSettings
from support.common.oracle import lob_value, oracle_connection

DEFAULT_BLOB_TRANSFER_BYTES = 4 * 1024 * 1024


class DurableBatchStore(Protocol):
    def get_manifest(self, source_id: str, batch_id: str) -> BatchManifest | None: ...

    def commit(self, root: Path, manifest: BatchManifest) -> BatchManifest: ...

    def materialize(
        self, source_id: str, batch_id: str, target: Path
    ) -> BatchManifest: ...


class OracleBatchStore:
    """Store checksummed batch artifacts in generic Oracle landing tables."""

    def __init__(self, settings: OracleSettings) -> None:
        self.settings = settings

    def get_manifest(self, source_id: str, batch_id: str) -> BatchManifest | None:
        with oracle_connection(self.settings, "landing") as connection:
            cursor = connection.cursor()
            cursor.execute(
                """
                SELECT manifest_json, manifest_sha256
                  FROM source_batch
                 WHERE source_id = :source_id
                   AND batch_id = :batch_id
                   AND status = 'COMMITTED'
                """,
                source_id=source_id,
                batch_id=batch_id,
            )
            row = cursor.fetchone()
            if row is not None:
                row = (lob_value(row[0]), row[1])
        if row is None:
            return None
        manifest = BatchManifest.from_json(row[0])
        if manifest.sha256 != row[1]:
            raise RuntimeError(f"Manifest checksum mismatch for {source_id}/{batch_id}")
        return manifest

    def commit(self, root: Path, manifest: BatchManifest) -> BatchManifest:
        existing = self.get_manifest(manifest.source_id, manifest.batch_id)
        if existing is not None:
            return existing

        with oracle_connection(self.settings, "landing") as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(
                    """
                    INSERT INTO source_batch (
                        source_id, batch_id, status, created_at
                    ) VALUES (
                        :source_id, :batch_id, 'WRITING', SYSTIMESTAMP
                    )
                    """,
                    source_id=manifest.source_id,
                    batch_id=manifest.batch_id,
                )
            except oracledb.IntegrityError:
                connection.rollback()
                existing = self.get_manifest(manifest.source_id, manifest.batch_id)
                if existing is None:
                    raise RuntimeError(
                        "Batch identity is already claimed but is not committed: "
                        f"{manifest.source_id}/{manifest.batch_id}"
                    ) from None
                return existing
            insert_sql = """
                INSERT INTO source_batch_file (
                    source_id, batch_id, file_path, artifact_role,
                    content, size_bytes, sha256
                ) VALUES (
                    :source_id, :batch_id, :file_path, :artifact_role,
                    EMPTY_BLOB(), :size_bytes, :sha256
                )
                RETURNING content INTO :content_out
            """
            for file in manifest.files:
                path = safe_artifact_path(root, file.path)
                content_out = cursor.var(oracledb.DB_TYPE_BLOB)
                cursor.execute(
                    insert_sql,
                    source_id=manifest.source_id,
                    batch_id=manifest.batch_id,
                    file_path=file.path,
                    artifact_role=file.role,
                    size_bytes=file.size_bytes,
                    sha256=file.sha256,
                    content_out=content_out,
                )
                uploaded_size, uploaded_sha256 = _write_file_to_lob(
                    _returned_lob(content_out.getvalue()), path
                )
                if uploaded_size != file.size_bytes or uploaded_sha256 != file.sha256:
                    raise RuntimeError(f"Artifact changed during commit: {file.path}")
            cursor.setinputsizes(manifest_json=oracledb.DB_TYPE_CLOB)
            cursor.execute(
                """
                UPDATE source_batch
                   SET status = 'COMMITTED',
                       manifest_json = :manifest_json,
                       manifest_sha256 = :manifest_sha256,
                       record_count = :record_count,
                       committed_at = SYSTIMESTAMP
                 WHERE source_id = :source_id
                   AND batch_id = :batch_id
                   AND status = 'WRITING'
                """,
                manifest_json=manifest.to_json(),
                manifest_sha256=manifest.sha256,
                record_count=manifest.record_count,
                source_id=manifest.source_id,
                batch_id=manifest.batch_id,
            )
            if cursor.rowcount != 1:
                connection.rollback()
                raise RuntimeError(
                    "Could not commit artifact "
                    f"{manifest.source_id}/{manifest.batch_id}"
                )
            connection.commit()
        return manifest

    def materialize(self, source_id: str, batch_id: str, target: Path) -> BatchManifest:
        manifest = self.get_manifest(source_id, batch_id)
        if manifest is None:
            raise RuntimeError(f"No committed artifact for {source_id}/{batch_id}")
        target.mkdir(parents=True, exist_ok=True)
        with oracle_connection(self.settings, "landing") as connection:
            cursor = connection.cursor()
            cursor.execute(
                """
                SELECT file_path, artifact_role, content, size_bytes, sha256
                  FROM source_batch_file
                 WHERE source_id = :source_id AND batch_id = :batch_id
                 ORDER BY file_path
                """,
                source_id=source_id,
                batch_id=batch_id,
            )
            restored_count = 0
            manifest_files = {file.path: file for file in manifest.files}
            for (
                relative_path,
                artifact_role,
                content,
                size_bytes,
                sha256,
            ) in cursor:
                expected = manifest_files.get(relative_path)
                if expected is None or (
                    expected.role != artifact_role
                    or expected.size_bytes != size_bytes
                    or expected.sha256 != sha256
                ):
                    raise RuntimeError(f"Artifact metadata mismatch: {relative_path}")
                path = safe_artifact_path(target, relative_path)
                path.parent.mkdir(parents=True, exist_ok=True)
                _lob_to_file(content, path)
                if path.stat().st_size != expected.size_bytes:
                    raise RuntimeError(f"Artifact size mismatch: {relative_path}")
                if file_sha256sum(path) != expected.sha256:
                    raise RuntimeError(f"Artifact checksum mismatch: {relative_path}")
                restored_count += 1
        if restored_count != len(manifest.files):
            raise RuntimeError(
                f"Artifact file count mismatch for {source_id}/{batch_id}"
            )
        return manifest


def durable_store_from_env() -> DurableBatchStore:
    store_type = os.environ.get("DURABLE_STORE_TYPE", "oracle").lower()
    if store_type == "oracle":
        return OracleBatchStore(OracleSettings.from_env())
    raise RuntimeError(f"Unsupported durable store type: {store_type}")


def _write_file_to_lob(blob: object, path: Path) -> tuple[int, str]:
    transfer_size = _lob_transfer_size(blob)
    offset = 1
    size_bytes = 0
    checksum = hashlib.sha256()
    blob.open()  # type: ignore[attr-defined]
    try:
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(transfer_size), b""):
                blob.write(chunk, offset)  # type: ignore[attr-defined]
                offset += len(chunk)
                size_bytes += len(chunk)
                checksum.update(chunk)
    finally:
        blob.close()  # type: ignore[attr-defined]
    return size_bytes, checksum.hexdigest()


def _lob_to_file(content: object, path: Path) -> None:
    with path.open("wb") as handle:
        if not hasattr(content, "read"):
            handle.write(content)  # type: ignore[arg-type]
            return
        transfer_size = _lob_transfer_size(content)
        offset = 1
        while chunk := content.read(offset, transfer_size):  # type: ignore[attr-defined]
            handle.write(chunk)
            offset += len(chunk)


def _lob_transfer_size(lob: object) -> int:
    target = _positive_env_int(
        "ORACLE_BLOB_TRANSFER_BYTES", DEFAULT_BLOB_TRANSFER_BYTES
    )
    oracle_chunk = int(lob.getchunksize())  # type: ignore[attr-defined]
    if oracle_chunk <= 0:
        raise RuntimeError(f"Oracle returned invalid LOB chunk size: {oracle_chunk}")
    multiplier = max(1, (target + oracle_chunk // 2) // oracle_chunk)
    return multiplier * oracle_chunk


def _returned_lob(value: object) -> object:
    if isinstance(value, list):
        if len(value) != 1:
            raise RuntimeError(f"Expected one returned BLOB, received {len(value)}")
        return value[0]
    return value


def _positive_env_int(name: str, default: int) -> int:
    value = int(os.environ.get(name, str(default)))
    if value <= 0:
        raise ValueError(f"{name} must be greater than zero")
    return value
