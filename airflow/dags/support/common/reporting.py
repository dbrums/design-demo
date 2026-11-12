from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
from support.common.oracle import OracleSettings, oracle_connection
from support.common.reporting_ddl import ReportingTable, inspect_reporting_tables

DEFAULT_REPORTING_BATCH_ROWS = 1_000


def publish_reporting(
    database_path: str | Path, *, schema: str = "reporting"
) -> dict[str, int]:
    """Replace every DuckDB reporting table in one Oracle transaction."""
    path = Path(database_path)
    if not path.is_file():
        raise RuntimeError(f"DuckDB database does not exist: {path}")

    with duckdb.connect(str(path), read_only=True) as source:
        tables = inspect_reporting_tables(source, schema)
        if not tables:
            raise RuntimeError(f"DuckDB schema {schema} contains no reporting tables")

        settings = OracleSettings.from_env()
        with oracle_connection(settings, "reporting") as target:
            cursor = target.cursor()
            _validate_oracle_schema(cursor, tables)
            try:
                results = {
                    table.name: _replace_table(source, cursor, schema, table)
                    for table in tables
                }
                target.commit()
                return results
            except Exception:
                target.rollback()
                raise


def _validate_oracle_schema(cursor: Any, tables: tuple[ReportingTable, ...]) -> None:
    for table in tables:
        cursor.execute(
            "SELECT object_type FROM user_objects WHERE object_name = :name",
            name=table.name.upper(),
        )
        existing_object = cursor.fetchone()
        if existing_object is None:
            raise RuntimeError(
                f"Oracle reporting table {table.name} does not exist. "
                "Generate and deploy its DDL with `make reporting-ddl`."
            )
        if existing_object[0] != "TABLE":
            raise RuntimeError(
                f"Oracle reporting object {table.name} is an "
                f"{existing_object[0]}, not a table"
            )

        cursor.execute(
            "SELECT lower(column_name) FROM user_tab_columns WHERE table_name = :name",
            name=table.name.upper(),
        )
        existing_columns = {row[0] for row in cursor.fetchall()}
        missing_columns = [
            column.name
            for column in table.columns
            if column.name not in existing_columns
        ]
        if missing_columns:
            missing = ", ".join(missing_columns)
            raise RuntimeError(
                f"Oracle reporting table {table.name} is missing columns: {missing}. "
                "Generate and deploy updated DDL with `make reporting-ddl`."
            )


def _replace_table(source: Any, cursor: Any, schema: str, table: ReportingTable) -> int:
    columns = [column.name for column in table.columns]
    column_list = ", ".join(columns)
    cursor.execute(f"DELETE FROM {table.name}")
    source_rows = source.execute(f"SELECT {column_list} FROM {schema}.{table.name}")
    bind_names = ", ".join(f":{index}" for index in range(1, len(columns) + 1))
    insert_sql = f"INSERT INTO {table.name} ({column_list}) VALUES ({bind_names})"
    source_count = 0
    for rows in _reporting_batches(source_rows):
        cursor.executemany(insert_sql, rows)
        source_count += len(rows)

    cursor.execute(f"SELECT count(*) FROM {table.name}")
    target_count = int(cursor.fetchone()[0])
    if target_count != source_count:
        raise RuntimeError(
            f"Oracle {table.name} row count mismatch: expected "
            f"{source_count}, got {target_count}"
        )
    return target_count


def _reporting_batches(source_rows: Any) -> Iterator[list[tuple[Any, ...]]]:
    batch_size = _positive_env_int(
        "ORACLE_REPORTING_BATCH_ROWS", DEFAULT_REPORTING_BATCH_ROWS
    )
    while rows := source_rows.fetchmany(batch_size):
        yield rows


def _positive_env_int(name: str, default: int) -> int:
    value = int(os.environ.get(name, str(default)))
    if value <= 0:
        raise ValueError(f"{name} must be greater than zero")
    return value
