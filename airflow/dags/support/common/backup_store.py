from __future__ import annotations

import hashlib
import json
import os
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import quote

import oracledb
from support.common.oracle import OracleSettings, oracle_connection

DEFAULT_BLOB_TRANSFER_BYTES = 4 * 1024 * 1024
COPY_BUFFER_BYTES = 1024 * 1024


@dataclass(frozen=True)
class BackupMetadata:
    source_id: str
    backup_id: str
    size_bytes: int
    sha256: str


class BackupStore(Protocol):
    """Persistence boundary for complete database snapshot files."""

    def save(self, snapshot: Path, metadata: BackupMetadata) -> None: ...

    def restore_latest(
        self, source_id: str, destination: Path
    ) -> BackupMetadata | None: ...


def backup_store_from_env() -> BackupStore:
    store_type = os.environ.get("BACKUP_STORE", "oracle").lower()
    if store_type == "oracle":
        return OracleBackupStore()
    if store_type == "filesystem":
        root = os.environ.get("BACKUP_FILESYSTEM_ROOT")
        if not root:
            raise RuntimeError(
                "BACKUP_FILESYSTEM_ROOT is required when BACKUP_STORE=filesystem"
            )
        return FilesystemBackupStore(Path(root))
    raise ValueError(f"Unsupported BACKUP_STORE: {store_type}")


class OracleBackupStore:
    """Store snapshot files as BLOBs in the Oracle landing schema."""

    def save(self, snapshot: Path, metadata: BackupMetadata) -> None:
        settings = OracleSettings.from_env()
        with oracle_connection(settings, "landing") as connection:
            cursor = connection.cursor()
            cursor.execute(
                """
                SELECT size_bytes, sha256
                  FROM duckdb_backup
                 WHERE source_id = :source_id
                   AND backup_id = :backup_id
                """,
                source_id=metadata.source_id,
                backup_id=metadata.backup_id,
            )
            existing = cursor.fetchone()
            if existing is not None:
                _verify_existing(metadata, int(existing[0]), existing[1])
                return

            content_out = cursor.var(oracledb.DB_TYPE_BLOB)
            try:
                cursor.execute(
                    """
                    INSERT INTO duckdb_backup (
                        source_id, backup_id, content, size_bytes, sha256, created_at
                    ) VALUES (
                        :source_id, :backup_id, EMPTY_BLOB(),
                        :size_bytes, :sha256, SYSTIMESTAMP
                    )
                    RETURNING content INTO :content_out
                    """,
                    source_id=metadata.source_id,
                    backup_id=metadata.backup_id,
                    size_bytes=metadata.size_bytes,
                    sha256=metadata.sha256,
                    content_out=content_out,
                )
                uploaded_size, uploaded_sha256 = _write_file_to_lob(
                    _returned_lob(content_out.getvalue()), snapshot
                )
                _verify_snapshot(metadata, uploaded_size, uploaded_sha256)
                connection.commit()
            except Exception:
                connection.rollback()
                raise

    def restore_latest(
        self, source_id: str, destination: Path
    ) -> BackupMetadata | None:
        settings = OracleSettings.from_env()
        with oracle_connection(settings, "landing") as connection:
            cursor = connection.cursor()
            cursor.execute(
                """
                SELECT backup_id, content, size_bytes, sha256
                  FROM duckdb_backup
                 WHERE source_id = :source_id
                 ORDER BY created_at DESC, backup_id DESC
                 FETCH FIRST 1 ROW ONLY
                """,
                source_id=source_id,
            )
            row = cursor.fetchone()
            if row is None:
                return None

            backup_id, content, size_bytes, sha256 = row
            metadata = BackupMetadata(
                source_id=source_id,
                backup_id=backup_id,
                size_bytes=int(size_bytes),
                sha256=sha256,
            )
            _lob_to_file(content, destination)
            _verify_file(destination, metadata)
            return metadata


class FilesystemBackupStore:
    """Store snapshots on a local filesystem or mounted NFS share."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def save(self, snapshot: Path, metadata: BackupMetadata) -> None:
        source_directory = self._source_directory(metadata.source_id)
        source_directory.mkdir(parents=True, exist_ok=True)
        destination = self._snapshot_path(metadata)
        latest = source_directory / "latest.json"

        if destination.exists():
            _verify_file(destination, metadata)
            if not latest.exists():
                _write_json_atomic(latest, asdict(metadata))
            return

        file_descriptor, temporary_name = tempfile.mkstemp(
            prefix=".snapshot-", dir=source_directory
        )
        os.close(file_descriptor)
        temporary = Path(temporary_name)
        try:
            copied_size, copied_sha256 = _copy_file(snapshot, temporary)
            _verify_snapshot(metadata, copied_size, copied_sha256)
            os.replace(temporary, destination)
        finally:
            temporary.unlink(missing_ok=True)

        _write_json_atomic(destination.with_suffix(".json"), asdict(metadata))
        _write_json_atomic(latest, asdict(metadata))

    def restore_latest(
        self, source_id: str, destination: Path
    ) -> BackupMetadata | None:
        latest = self._source_directory(source_id) / "latest.json"
        if not latest.exists():
            return None

        metadata = _read_metadata(latest)
        if metadata.source_id != source_id:
            raise RuntimeError(
                f"Backup manifest source mismatch: {metadata.source_id}/{source_id}"
            )
        snapshot = self._snapshot_path(metadata)
        if not snapshot.is_file():
            raise RuntimeError(f"Backup snapshot does not exist: {snapshot}")
        restored_size, restored_sha256 = _copy_file(snapshot, destination)
        _verify_snapshot(metadata, restored_size, restored_sha256)
        return metadata

    def _source_directory(self, source_id: str) -> Path:
        return self.root / _path_component(source_id)

    def _snapshot_path(self, metadata: BackupMetadata) -> Path:
        name = f"{_path_component(metadata.backup_id)}.duckdb"
        return self._source_directory(metadata.source_id) / name


def file_sha256(path: Path) -> str:
    checksum = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(COPY_BUFFER_BYTES), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def _path_component(value: str) -> str:
    # The prefix keeps empty values, ".", and ".." inside the configured root.
    return f"_{quote(value, safe='')}"


def _copy_file(source: Path, destination: Path) -> tuple[int, str]:
    size_bytes = 0
    checksum = hashlib.sha256()
    with source.open("rb") as input_file, destination.open("wb") as output_file:
        for chunk in iter(lambda: input_file.read(COPY_BUFFER_BYTES), b""):
            output_file.write(chunk)
            size_bytes += len(chunk)
            checksum.update(chunk)
        output_file.flush()
        os.fsync(output_file.fileno())
    return size_bytes, checksum.hexdigest()


def _verify_file(path: Path, metadata: BackupMetadata) -> None:
    _verify_snapshot(metadata, path.stat().st_size, file_sha256(path))


def _verify_snapshot(
    metadata: BackupMetadata, actual_size: int, actual_sha256: str
) -> None:
    if actual_size != metadata.size_bytes or actual_sha256 != metadata.sha256:
        raise RuntimeError(
            "Backup content does not match its metadata: "
            f"{metadata.source_id}/{metadata.backup_id}"
        )


def _verify_existing(
    metadata: BackupMetadata, actual_size: int, actual_sha256: str
) -> None:
    if actual_size != metadata.size_bytes or actual_sha256 != metadata.sha256:
        raise RuntimeError(
            "Backup ID already contains different data: "
            f"{metadata.source_id}/{metadata.backup_id}"
        )


def _read_metadata(path: Path) -> BackupMetadata:
    try:
        value = json.loads(path.read_text())
        return BackupMetadata(
            source_id=str(value["source_id"]),
            backup_id=str(value["backup_id"]),
            size_bytes=int(value["size_bytes"]),
            sha256=str(value["sha256"]),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise RuntimeError(f"Invalid backup manifest: {path}") from error


def _write_json_atomic(path: Path, value: dict[str, Any]) -> None:
    file_descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}-", dir=path.parent, text=True
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(file_descriptor, "w") as handle:
            json.dump(value, handle, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _write_file_to_lob(blob: Any, path: Path) -> tuple[int, str]:
    transfer_size = _lob_transfer_size(blob)
    offset = 1
    size_bytes = 0
    checksum = hashlib.sha256()
    blob.open()
    try:
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(transfer_size), b""):
                blob.write(chunk, offset)
                offset += len(chunk)
                size_bytes += len(chunk)
                checksum.update(chunk)
    finally:
        blob.close()
    return size_bytes, checksum.hexdigest()


def _lob_to_file(content: Any, path: Path) -> None:
    with path.open("wb") as handle:
        if not hasattr(content, "read"):
            handle.write(content)
            return
        transfer_size = _lob_transfer_size(content)
        offset = 1
        while chunk := content.read(offset, transfer_size):
            handle.write(chunk)
            offset += len(chunk)


def _lob_transfer_size(lob: Any) -> int:
    target = int(
        os.environ.get("ORACLE_BLOB_TRANSFER_BYTES", DEFAULT_BLOB_TRANSFER_BYTES)
    )
    if target <= 0:
        raise ValueError("ORACLE_BLOB_TRANSFER_BYTES must be greater than zero")
    oracle_chunk = int(lob.getchunksize())
    if oracle_chunk <= 0:
        raise RuntimeError(f"Oracle returned invalid LOB chunk size: {oracle_chunk}")
    multiplier = max(1, (target + oracle_chunk // 2) // oracle_chunk)
    return multiplier * oracle_chunk


def _returned_lob(value: Any) -> Any:
    if isinstance(value, list):
        if len(value) != 1:
            raise RuntimeError("Oracle returned an unexpected number of LOBs")
        return value[0]
    return value
