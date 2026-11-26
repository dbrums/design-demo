from __future__ import annotations

import argparse
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb


@dataclass(frozen=True)
class ReportingColumn:
    name: str
    duckdb_type: str


@dataclass(frozen=True)
class ReportingTable:
    name: str
    columns: tuple[ReportingColumn, ...]


def inspect_reporting_tables(
    connection: Any, schema: str = "reporting"
) -> tuple[ReportingTable, ...]:
    """Inspect base tables for reviewable deployment DDL."""
    schema = _identifier(schema)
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
    tables = []
    for name in names:
        columns = tuple(
            ReportingColumn(_identifier(row[0]), row[1])
            for row in connection.execute(
                """
                SELECT column_name, data_type
                  FROM information_schema.columns
                 WHERE table_schema = ? AND table_name = ?
                 ORDER BY ordinal_position
                """,
                [schema, name],
            ).fetchall()
        )
        tables.append(ReportingTable(name, columns))
    return tuple(tables)


def generate_oracle_ddl(database_path: str | Path, *, schema: str = "reporting") -> str:
    """Generate Oracle CREATE TABLE statements without connecting to Oracle."""
    path = Path(database_path)
    if not path.is_file():
        raise RuntimeError(f"DuckDB database does not exist: {path}")
    with duckdb.connect(str(path), read_only=True) as connection:
        tables = inspect_reporting_tables(connection, schema)
    if not tables:
        raise RuntimeError(f"DuckDB schema {schema} contains no reporting tables")
    return "\n\n".join(_create_table_ddl(table) for table in tables) + "\n"


def _create_table_ddl(table: ReportingTable) -> str:
    definitions = ",\n".join(
        f"    {column.name} {_oracle_type(column.duckdb_type)}"
        + (
            f" CHECK ({column.name} IS JSON)"
            if column.duckdb_type.upper() == "JSON"
            else ""
        )
        for column in table.columns
    )
    return f"CREATE TABLE {table.name} (\n{definitions}\n);"


def _oracle_type(duckdb_type: str) -> str:
    normalized = duckdb_type.upper()
    if normalized == "JSON":
        return "CLOB"
    if normalized == "VARCHAR":
        # DuckDB VARCHAR is unbounded, including declarations written VARCHAR(n).
        # Do not invent a VARCHAR2 length that could reject valid source text.
        return "CLOB"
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


def _identifier(value: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ValueError(f"Unsafe SQL identifier: {value}")
    return value


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate Oracle DDL from DuckDB reporting tables"
    )
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--schema", default="reporting")
    parser.add_argument("--output", type=Path)
    arguments = parser.parse_args()

    ddl = generate_oracle_ddl(arguments.database, schema=arguments.schema)
    if arguments.output:
        arguments.output.write_text(ddl, encoding="utf-8")
    else:
        print(ddl, end="")


if __name__ == "__main__":
    main()
