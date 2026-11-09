from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path
from typing import Any

import duckdb
import oracledb
from support.common.oracle import OracleSettings, oracle_connection

DEFAULT_BLOB_TRANSFER_BYTES = 4 * 1024 * 1024


def backup_database(
    source_id: str, backup_id: str, database_path: str | Path
) -> dict[str, Any]:
    """Store a complete DuckDB file in Oracle landing storage."""
    path = Path(database_path)
    if not path.is_file():
        raise RuntimeError(f"DuckDB database does not exist: {path}")

    with duckdb.connect(str(path)) as database:
        database.execute("CHECKPOINT")

    size_bytes = path.stat().st_size
    sha256 = file_sha256(path)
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
            source_id=source_id,
            backup_id=backup_id,
        )
        existing = cursor.fetchone()
        if existing is not None:
            if int(existing[0]) != size_bytes or existing[1] != sha256:
                raise RuntimeError(
                    "Backup ID already contains different data: "
                    f"{source_id}/{backup_id}"
                )
            return _backup_result(source_id, backup_id, size_bytes, sha256)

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
                source_id=source_id,
                backup_id=backup_id,
                size_bytes=size_bytes,
                sha256=sha256,
                content_out=content_out,
            )
            uploaded_size, uploaded_sha256 = _write_file_to_lob(
                _returned_lob(content_out.getvalue()), path
            )
            if uploaded_size != size_bytes or uploaded_sha256 != sha256:
                raise RuntimeError(
                    f"DuckDB changed while it was being backed up: {path}"
                )
            connection.commit()
        except Exception:
            connection.rollback()
            raise

    return _backup_result(source_id, backup_id, size_bytes, sha256)


def restore_latest_if_missing(source_id: str, database_path: str | Path) -> bool:
    """Restore the newest Oracle backup only when the local database is absent."""
    path = Path(database_path)
    if path.exists():
        return False

    path.parent.mkdir(parents=True, exist_ok=True)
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
            return False

        backup_id, content, size_bytes, sha256 = row
        with tempfile.TemporaryDirectory(prefix=".restore-", dir=path.parent) as temp:
            candidate = Path(temp) / path.name
            _lob_to_file(content, candidate)
            if candidate.stat().st_size != int(size_bytes):
                raise RuntimeError(f"Restored DuckDB size mismatch for {backup_id}")
            if file_sha256(candidate) != sha256:
                raise RuntimeError(f"Restored DuckDB checksum mismatch for {backup_id}")
            with duckdb.connect(str(candidate), read_only=True) as database:
                database.execute("SELECT 1").fetchone()
            os.replace(candidate, path)
    return True


def file_sha256(path: Path) -> str:
    checksum = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def _backup_result(
    source_id: str, backup_id: str, size_bytes: int, sha256: str
) -> dict[str, Any]:
    return {
        "source_id": source_id,
        "backup_id": backup_id,
        "size_bytes": size_bytes,
        "sha256": sha256,
    }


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
