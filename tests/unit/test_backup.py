import hashlib
from pathlib import Path

import duckdb
import pytest
from support.common import backup, backup_store


class FakeBlob:
    def __init__(self, content: bytes = b"", oracle_chunk_size: int = 3) -> None:
        self.content = bytearray(content)
        self.oracle_chunk_size = oracle_chunk_size
        self.write_sizes: list[int] = []
        self.read_amounts: list[int] = []
        self.open_count = 0
        self.close_count = 0

    def getchunksize(self) -> int:
        return self.oracle_chunk_size

    def open(self) -> None:
        self.open_count += 1

    def close(self) -> None:
        self.close_count += 1

    def write(self, data: bytes, offset: int = 1) -> None:
        self.write_sizes.append(len(data))
        start = offset - 1
        end = start + len(data)
        if end > len(self.content):
            self.content.extend(b"\0" * (end - len(self.content)))
        self.content[start:end] = data

    def read(self, offset: int, amount: int) -> bytes:
        self.read_amounts.append(amount)
        start = offset - 1
        return bytes(self.content[start : start + amount])


def test_file_upload_is_chunked(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("ORACLE_BLOB_TRANSFER_BYTES", "8")
    source = tmp_path / "source.bin"
    source.write_bytes(b"0123456789")
    blob = FakeBlob()

    size_bytes, sha256 = backup_store._write_file_to_lob(blob, source)

    assert bytes(blob.content) == b"0123456789"
    assert size_bytes == 10
    assert sha256 == hashlib.sha256(b"0123456789").hexdigest()
    assert blob.write_sizes == [9, 1]
    assert blob.open_count == 1
    assert blob.close_count == 1


def test_lob_download_is_chunked(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("ORACLE_BLOB_TRANSFER_BYTES", "8")
    blob = FakeBlob(b"0123456789")
    target = tmp_path / "target.bin"

    backup_store._lob_to_file(blob, target)

    assert target.read_bytes() == b"0123456789"
    assert blob.read_amounts == [9, 9, 9]


def test_transfer_size_must_be_positive(monkeypatch) -> None:
    monkeypatch.setenv("ORACLE_BLOB_TRANSFER_BYTES", "0")

    with pytest.raises(ValueError, match="must be greater than zero"):
        backup_store._lob_transfer_size(FakeBlob())


def test_single_returned_lob_is_unwrapped() -> None:
    blob = FakeBlob()

    assert backup_store._returned_lob([blob]) is blob


def test_filesystem_store_round_trip(tmp_path: Path) -> None:
    database_path = tmp_path / "source.duckdb"
    with duckdb.connect(str(database_path)) as database:
        database.execute("CREATE TABLE example AS SELECT 42 AS value")

    store = backup_store.FilesystemBackupStore(tmp_path / "backups")
    result = backup.backup_database(
        "test/source", "scheduled__2026-11-09T12:00:00", database_path, store=store
    )
    database_path.unlink()

    assert backup.restore_latest_if_missing("test/source", database_path, store=store)
    with duckdb.connect(str(database_path), read_only=True) as database:
        assert database.execute("SELECT value FROM example").fetchone() == (42,)
    assert result["source_id"] == "test/source"
    assert result["size_bytes"] == database_path.stat().st_size


def test_filesystem_store_rejects_reused_backup_id(tmp_path: Path) -> None:
    store = backup_store.FilesystemBackupStore(tmp_path / "backups")
    first = tmp_path / "first.bin"
    first.write_bytes(b"first")
    metadata = backup_store.BackupMetadata(
        source_id="test",
        backup_id="run-1",
        size_bytes=first.stat().st_size,
        sha256=backup_store.file_sha256(first),
    )
    store.save(first, metadata)

    changed = tmp_path / "changed.bin"
    changed.write_bytes(b"changed")
    changed_metadata = backup_store.BackupMetadata(
        source_id="test",
        backup_id="run-1",
        size_bytes=changed.stat().st_size,
        sha256=backup_store.file_sha256(changed),
    )
    with pytest.raises(RuntimeError, match="does not match its metadata"):
        store.save(changed, changed_metadata)


def test_filesystem_store_returns_no_backup_for_unknown_source(
    tmp_path: Path,
) -> None:
    store = backup_store.FilesystemBackupStore(tmp_path / "backups")

    assert store.restore_latest("unknown", tmp_path / "restored.bin") is None


def test_store_factory_requires_filesystem_root(monkeypatch) -> None:
    monkeypatch.setenv("BACKUP_STORE", "filesystem")
    monkeypatch.delenv("BACKUP_FILESYSTEM_ROOT", raising=False)

    with pytest.raises(RuntimeError, match="BACKUP_FILESYSTEM_ROOT"):
        backup_store.backup_store_from_env()
