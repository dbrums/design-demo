from __future__ import annotations

import os
import tempfile
from dataclasses import asdict
from pathlib import Path
from typing import Any

import duckdb
from support.common.backup_store import (
    BackupMetadata,
    BackupStore,
    backup_store_from_env,
    file_sha256,
)


def backup_database(
    source_id: str,
    backup_id: str,
    database_path: str | Path,
    *,
    store: BackupStore | None = None,
) -> dict[str, Any]:
    """Checkpoint and durably store a complete DuckDB database file."""
    path = Path(database_path)
    if not path.is_file():
        raise RuntimeError(f"DuckDB database does not exist: {path}")

    with duckdb.connect(str(path)) as database:
        database.execute("CHECKPOINT")

    metadata = BackupMetadata(
        source_id=source_id,
        backup_id=backup_id,
        size_bytes=path.stat().st_size,
        sha256=file_sha256(path),
    )
    (store or backup_store_from_env()).save(path, metadata)
    return asdict(metadata)


def restore_latest_if_missing(
    source_id: str,
    database_path: str | Path,
    *,
    store: BackupStore | None = None,
) -> bool:
    """Restore and validate the latest backup when the local database is absent."""
    path = Path(database_path)
    if path.exists():
        return False

    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".restore-", dir=path.parent) as temp:
        candidate = Path(temp) / path.name
        metadata = (store or backup_store_from_env()).restore_latest(
            source_id, candidate
        )
        if metadata is None:
            return False
        with duckdb.connect(str(candidate), read_only=True) as database:
            database.execute("SELECT 1").fetchone()
        os.replace(candidate, path)
    return True
