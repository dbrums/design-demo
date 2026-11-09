from __future__ import annotations

import os
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
from support.common.oracle import OracleSettings, oracle_connection

DEFAULT_REPORTING_BATCH_ROWS = 1_000
DEFAULT_REPORTING_BATCH_BYTES = 16 * 1024 * 1024
REPORTING_FETCH_ROWS = 100


def publish_reporting(
    database_path: str | Path, *, schema: str = "reporting"
) -> dict[str, dict[str, int]]:
    """Replace Oracle reporting tables in one transaction."""
    path = Path(database_path)
    if not path.is_file():
        raise RuntimeError(f"DuckDB database does not exist: {path}")
    schema = _identifier(schema)

    with duckdb.connect(str(path), read_only=True) as source:
        relations = _relations(source, schema)
        if not relations:
            raise RuntimeError(f"DuckDB schema {schema} contains no reporting tables")

        settings = OracleSettings.from_env()
        with oracle_connection(settings, "reporting") as target:
            cursor = target.cursor()
            for relation in relations:
                _ensure_table(cursor, relation)
            target.commit()

            results: dict[str, dict[str, int]] = {}
            try:
                for relation in relations:
                    name = relation["name"]
                    columns = relation["columns"]
                    cursor.execute(f"DELETE FROM {name}")
                    source_rows = source.execute(
                        f"SELECT {', '.join(columns)} FROM {schema}.{name}"
                    )
                    bind_names = [f":{index}" for index in range(1, len(columns) + 1)]
                    insert_sql = (
                        f"INSERT INTO {name} ({', '.join(columns)}) "
                        f"VALUES ({', '.join(bind_names)})"
                    )
                    batches = 0
                    for rows in _reporting_batches(source_rows):
                        cursor.executemany(insert_sql, rows)
                        batches += 1
                    cursor.execute(f"SELECT count(*) FROM {name}")
                    target_count = int(cursor.fetchone()[0])
                    if target_count != relation["row_count"]:
                        raise RuntimeError(
                            f"Oracle {name} row count mismatch: expected "
                            f"{relation['row_count']}, got {target_count}"
                        )
                    results[name] = {
                        "rows": target_count,
                        "batches": batches,
                    }
                target.commit()
            except Exception:
                target.rollback()
                raise
    return results


def _relations(connection: Any, schema: str) -> list[dict[str, Any]]:
    names = [
        _identifier(row[0])
        for row in connection.execute(
            """
            SELECT table_name
              FROM information_schema.tables
             WHERE table_schema = ?
               AND table_type = 'BASE TABLE'
             ORDER BY table_name
            """,
            [schema],
        ).fetchall()
    ]
    relations = []
    for name in names:
        columns = connection.execute(
            """
            SELECT column_name, data_type
              FROM information_schema.columns
             WHERE table_schema = ? AND table_name = ?
             ORDER BY ordinal_position
            """,
            [schema, name],
        ).fetchall()
        count = connection.execute(f"SELECT count(*) FROM {schema}.{name}").fetchone()[
            0
        ]
        relations.append(
            {
                "name": name,
                "columns": [_identifier(row[0]) for row in columns],
                "oracle_types": [_oracle_type(row[1]) for row in columns],
                "row_count": int(count),
            }
        )
    return relations


def _ensure_table(cursor: Any, relation: dict[str, Any]) -> None:
    name = relation["name"]
    cursor.execute(
        "SELECT object_type FROM user_objects WHERE object_name = :name",
        name=name.upper(),
    )
    existing_object = cursor.fetchone()
    if existing_object is None:
        definitions = [
            f"{column} {oracle_type}"
            for column, oracle_type in zip(
                relation["columns"], relation["oracle_types"], strict=True
            )
        ]
        cursor.execute(f"CREATE TABLE {name} ({', '.join(definitions)})")
        return
    if existing_object[0] != "TABLE":
        raise RuntimeError(
            f"Oracle object {name} is a {existing_object[0]}, not a table. "
            "Recreate the local Oracle volume to remove the legacy release views."
        )

    cursor.execute(
        "SELECT lower(column_name), data_type FROM user_tab_columns "
        "WHERE table_name = :name",
        name=name.upper(),
    )
    existing_columns = {row[0]: row[1] for row in cursor.fetchall()}
    for column, oracle_type in zip(
        relation["columns"], relation["oracle_types"], strict=True
    ):
        if column not in existing_columns:
            cursor.execute(f"ALTER TABLE {name} ADD {column} {oracle_type}")
        elif not _compatible_oracle_type(existing_columns[column], oracle_type):
            raise RuntimeError(
                f"Oracle column {name}.{column} has incompatible type "
                f"{existing_columns[column]}"
            )


def _reporting_batches(source_rows: Any) -> Iterator[list[tuple[Any, ...]]]:
    row_limit = _positive_env_int(
        "ORACLE_REPORTING_BATCH_ROWS", DEFAULT_REPORTING_BATCH_ROWS
    )
    byte_limit = _positive_env_int(
        "ORACLE_REPORTING_BATCH_BYTES", DEFAULT_REPORTING_BATCH_BYTES
    )
    batch: list[tuple[Any, ...]] = []
    batch_bytes = 0
    fetch_size = min(row_limit, REPORTING_FETCH_ROWS)

    while rows := source_rows.fetchmany(fetch_size):
        for row in rows:
            row_bytes = sum(_value_bytes(value) for value in row)
            if batch and (
                len(batch) >= row_limit or batch_bytes + row_bytes > byte_limit
            ):
                yield batch
                batch = []
                batch_bytes = 0
            batch.append(row)
            batch_bytes += row_bytes
            if len(batch) >= row_limit or batch_bytes >= byte_limit:
                yield batch
                batch = []
                batch_bytes = 0
    if batch:
        yield batch


def _oracle_type(duckdb_type: str) -> str:
    normalized = duckdb_type.upper()
    if normalized.startswith(("BIGINT", "INTEGER", "SMALLINT", "TINYINT", "HUGEINT")):
        return "NUMBER(38)"
    if normalized.startswith(("DECIMAL", "NUMERIC")):
        return "NUMBER"
    if normalized.startswith(("DOUBLE", "FLOAT", "REAL")):
        return "BINARY_DOUBLE"
    if normalized.startswith("BOOLEAN"):
        return "NUMBER(1)"
    if normalized.startswith("TIMESTAMP"):
        return "TIMESTAMP WITH TIME ZONE"
    if normalized == "DATE":
        return "DATE"
    if normalized.startswith(("BLOB", "BYTEA")):
        return "BLOB"
    if normalized.startswith(("LIST", "STRUCT", "MAP", "ARRAY", "UNION")):
        raise ValueError(f"Unsupported DuckDB reporting type: {duckdb_type}")
    return "CLOB"


def _compatible_oracle_type(existing: str, expected: str) -> bool:
    existing = existing.upper()
    expected = expected.upper()
    if existing == expected:
        return True
    if expected == "CLOB" and existing in {"CLOB", "VARCHAR2", "NVARCHAR2", "CHAR"}:
        return True
    if expected.startswith("NUMBER") and existing in {
        "NUMBER",
        "FLOAT",
        "BINARY_FLOAT",
        "BINARY_DOUBLE",
    }:
        return True
    return expected.startswith("TIMESTAMP") and existing.startswith("TIMESTAMP")


def _identifier(value: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ValueError(f"Unsafe SQL identifier: {value}")
    return value


def _value_bytes(value: Any) -> int:
    if value is None:
        return 1
    if isinstance(value, str):
        return len(value.encode("utf-8"))
    if isinstance(value, bytes | bytearray | memoryview):
        return len(value)
    return len(str(value).encode("utf-8"))


def _positive_env_int(name: str, default: int) -> int:
    value = int(os.environ.get(name, str(default)))
    if value <= 0:
        raise ValueError(f"{name} must be greater than zero")
    return value
