from datetime import UTC, datetime

from support.common.publication import _reporting_batches


class FakeRows:
    def __init__(self, rows: list[tuple[str, ...]]) -> None:
        self.rows = rows
        self.offset = 0
        self.fetch_sizes: list[int] = []

    def fetchmany(self, size: int) -> list[tuple[str, ...]]:
        self.fetch_sizes.append(size)
        rows = self.rows[self.offset : self.offset + size]
        self.offset += len(rows)
        return rows


def test_reporting_batches_obey_row_limit() -> None:
    source = FakeRows([("a",), ("b",), ("c",), ("d",), ("e",)])

    batches = list(
        _reporting_batches(
            source,
            release_id="release",
            loaded_at=datetime(2026, 1, 1, tzinfo=UTC),
            row_limit=2,
            byte_limit=10_000,
        )
    )

    assert [len(batch) for batch in batches] == [2, 2, 1]


def test_reporting_batches_obey_estimated_byte_limit() -> None:
    source = FakeRows([("payload",), ("payload",), ("payload",)])

    batches = list(
        _reporting_batches(
            source,
            release_id="release",
            loaded_at=datetime(2026, 1, 1, tzinfo=UTC),
            row_limit=100,
            byte_limit=40,
        )
    )

    assert [len(batch) for batch in batches] == [1, 1, 1]
    assert all(size <= 100 for size in source.fetch_sizes)
