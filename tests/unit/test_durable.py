import hashlib
from pathlib import Path

import pytest
from support.common import durable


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


def test_file_upload_is_chunked(tmp_path: Path, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    monkeypatch.setenv("ORACLE_BLOB_TRANSFER_BYTES", "8")
    source = tmp_path / "source.bin"
    source.write_bytes(b"0123456789")
    blob = FakeBlob()

    size_bytes, sha256 = durable._write_file_to_lob(blob, source)

    assert bytes(blob.content) == b"0123456789"
    assert size_bytes == 10
    assert sha256 == hashlib.sha256(b"0123456789").hexdigest()
    assert blob.write_sizes == [9, 1]
    assert blob.open_count == 1
    assert blob.close_count == 1


def test_lob_download_is_chunked(tmp_path: Path, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    monkeypatch.setenv("ORACLE_BLOB_TRANSFER_BYTES", "8")
    blob = FakeBlob(b"0123456789")
    target = tmp_path / "target.bin"

    durable._lob_to_file(blob, target)

    assert target.read_bytes() == b"0123456789"
    assert blob.read_amounts == [9, 9, 9]
    assert blob.open_count == 0
    assert blob.close_count == 0


def test_transfer_size_must_be_positive(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    monkeypatch.setenv("ORACLE_BLOB_TRANSFER_BYTES", "0")

    with pytest.raises(ValueError, match="must be greater than zero"):
        durable._lob_transfer_size(FakeBlob())


def test_single_returned_lob_is_unwrapped() -> None:
    blob = FakeBlob()

    assert durable._returned_lob([blob]) is blob
