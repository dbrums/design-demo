from pathlib import Path

import duckdb
from support.common.reporting import _relations, _reporting_batches


class FakeRows:
    def __init__(self, rows: list[tuple[str, ...]]) -> None:
        self.rows = rows
        self.offset = 0

    def fetchmany(self, size: int) -> list[tuple[str, ...]]:
        rows = self.rows[self.offset : self.offset + size]
        self.offset += len(rows)
        return rows


def test_reporting_batches_obey_limits(monkeypatch) -> None:
    monkeypatch.setenv("ORACLE_REPORTING_BATCH_ROWS", "2")
    monkeypatch.setenv("ORACLE_REPORTING_BATCH_BYTES", "10")
    source = FakeRows([("aaaa",), ("bbbb",), ("cccc",), ("dddd",)])

    batches = list(_reporting_batches(source))

    assert [len(batch) for batch in batches] == [2, 2]


def test_reporting_relations_are_read_from_duckdb(tmp_path: Path) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    with duckdb.connect(str(database_path)) as connection:
        connection.execute("CREATE SCHEMA reporting")
        connection.execute(
            "CREATE TABLE reporting.summary AS SELECT 1 AS id, 'value' AS label"
        )
        relations = _relations(connection, "reporting")

    assert relations == [
        {
            "name": "summary",
            "columns": ["id", "label"],
            "oracle_types": ["NUMBER(38)", "CLOB"],
            "row_count": 1,
        }
    ]
