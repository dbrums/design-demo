from __future__ import annotations

import argparse
import re
from collections.abc import Mapping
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
    connection: Any, schema: str = "reporting", *, table: str | None = None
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
               AND (? IS NULL OR table_name = ?)
             ORDER BY table_name
            """,
            [schema, table, table],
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
                   AND column_name <> '_last_updated_at'
                 ORDER BY ordinal_position
                """,
                [schema, name],
            ).fetchall()
        )
        tables.append(ReportingTable(name, columns))
    return tuple(tables)


def generate_oracle_ddl(
    database_path: str | Path,
    *,
    schema: str = "reporting",
    table: str | None = None,
    varchar_lengths: Mapping[str, int] | None = None,
    primary_key: tuple[str, ...] = (),
) -> str:
    """Generate Oracle CREATE TABLE statements without connecting to Oracle."""
    path = Path(database_path)
    if not path.is_file():
        raise RuntimeError(f"DuckDB database does not exist: {path}")
    if table is None and (varchar_lengths or primary_key):
        raise ValueError("Select a table when specifying lengths or a primary key")
    with duckdb.connect(str(path), read_only=True) as connection:
        tables = inspect_reporting_tables(connection, schema, table=table)
    if not tables:
        if table is not None:
            raise RuntimeError(f"DuckDB table {schema}.{table} does not exist")
        raise RuntimeError(f"DuckDB schema {schema} contains no reporting tables")
    return (
        "\n\n".join(
            _create_table_ddl(relation, varchar_lengths or {}, primary_key)
            for relation in tables
        )
        + "\n"
    )


def _create_table_ddl(
    table: ReportingTable,
    varchar_lengths: Mapping[str, int],
    primary_key: tuple[str, ...],
) -> str:
    column_types = {column.name: column.duckdb_type.upper() for column in table.columns}
    unknown = (set(varchar_lengths) | set(primary_key)) - column_types.keys()
    if unknown:
        raise ValueError(
            f"Unknown columns on {table.name}: {', '.join(sorted(unknown))}"
        )
    if len(set(primary_key)) != len(primary_key):
        raise ValueError("Primary key columns must be distinct")

    oracle_types = {name: _oracle_type(kind) for name, kind in column_types.items()}
    for name, length in varchar_lengths.items():
        if column_types[name] != "VARCHAR" or not 1 <= length <= 4000:
            raise ValueError(f"{name} must be VARCHAR with an Oracle length of 1–4000")
        oracle_types[name] = f"VARCHAR2({length} CHAR)"
    for name in primary_key:
        if oracle_types[name] in {"CLOB", "BLOB"}:
            raise ValueError(
                f"{name} needs an indexable type for an Oracle primary key"
            )

    definitions = []
    for name, kind in column_types.items():
        definition = f"    {name} {oracle_types[name]}"
        if kind == "JSON":
            definition += f" CHECK ({name} IS JSON)"
        definitions.append(definition)
    if primary_key:
        definitions.append(f"    PRIMARY KEY ({', '.join(primary_key)})")
    return f"CREATE TABLE {table.name} (\n" + ",\n".join(definitions) + "\n);"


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
    parser.add_argument("--table", help="Generate DDL for a single DuckDB table")
    parser.add_argument(
        "--varchar-length",
        action="append",
        default=[],
        metavar="COLUMN=LENGTH",
        help="Declare a VARCHAR2 length in characters. May be repeated with --table.",
    )
    parser.add_argument(
        "--primary-key", help="Comma-separated column names for --table"
    )
    parser.add_argument("--output", type=Path)
    arguments = parser.parse_args()

    lengths = {}
    try:
        for length_argument in arguments.varchar_length:
            name, length = length_argument.split("=", 1)
            if name in lengths:
                raise ValueError(f"Duplicate VARCHAR2 length for {name}")
            lengths[name] = int(length)
        ddl = generate_oracle_ddl(
            arguments.database,
            schema=arguments.schema,
            table=arguments.table,
            varchar_lengths=lengths,
            primary_key=tuple(arguments.primary_key.split(","))
            if arguments.primary_key
            else (),
        )
    except ValueError as exc:
        parser.error(str(exc))
    if arguments.output:
        arguments.output.write_text(ddl, encoding="utf-8")
    else:
        print(ddl, end="")


if __name__ == "__main__":
    main()
