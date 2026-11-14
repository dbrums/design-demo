from __future__ import annotations

import json
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
from support.common.oracle import OracleSettings, oracle_connection

from reporting_ddl import ReportingTable, inspect_reporting_tables

DEFAULT_REPORTING_BATCH_ROWS = 1_000


@dataclass(frozen=True)
class PublishedModel:
    unique_id: str
    schema: str
    name: str


def publish_reporting(
    database_path: str | Path,
    *,
    manifest_path: str | Path,
    run_results_path: str | Path,
) -> dict[str, int]:
    """Replace manifest-selected DuckDB tables in one Oracle transaction."""
    path = Path(database_path)
    if not path.is_file():
        raise RuntimeError(f"DuckDB database does not exist: {path}")

    published_models = _published_models(manifest_path, run_results_path)
    with duckdb.connect(str(path), read_only=True) as source:
        tables = _resolve_reporting_tables(source, published_models)

        settings = OracleSettings.from_env()
        with oracle_connection(settings) as target:
            cursor = target.cursor()
            _validate_oracle_schema(cursor, tables)
            try:
                results = {
                    table.name: _replace_table(
                        source,
                        cursor,
                        model.schema,
                        table,
                    )
                    for model, table in zip(published_models, tables, strict=True)
                }
                target.commit()
                return results
            except Exception:
                target.rollback()
                raise


def _published_models(
    manifest_path: str | Path, run_results_path: str | Path
) -> tuple[PublishedModel, ...]:
    manifest = _read_artifact(manifest_path, "manifest")
    run_results = _read_artifact(run_results_path, "run results")
    successful_nodes = {
        result.get("unique_id")
        for result in run_results.get("results", [])
        if result.get("status") in {"success", "pass"}
    }

    models = []
    for unique_id, node in manifest.get("nodes", {}).items():
        if node.get("resource_type") != "model":
            continue
        publish = node.get("config", {}).get("meta", {}).get("publish", {})
        if not publish.get("enabled", False):
            continue
        if publish.get("destination") != "oracle":
            continue
        if publish.get("strategy") != "replace":
            raise RuntimeError(
                f"Published model {unique_id} must use the replace strategy"
            )
        if unique_id not in successful_nodes:
            raise RuntimeError(
                f"Published model {unique_id} was not successful in this dbt run"
            )
        models.append(
            PublishedModel(
                unique_id=unique_id,
                schema=_identifier(node["schema"]),
                name=_identifier(node["alias"]),
            )
        )

    if not models:
        raise RuntimeError(
            "dbt manifest contains no models enabled for Oracle publishing"
        )
    return tuple(sorted(models, key=lambda model: (model.schema, model.name)))


def _read_artifact(path: str | Path, description: str) -> dict[str, Any]:
    artifact_path = Path(path)
    if not artifact_path.is_file():
        raise RuntimeError(
            f"dbt {description} artifact does not exist: {artifact_path}"
        )
    try:
        artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise RuntimeError(
            f"Could not read dbt {description} artifact: {artifact_path}"
        ) from error
    if not isinstance(artifact, dict):
        raise RuntimeError(f"dbt {description} artifact must contain a JSON object")
    return artifact


def _resolve_reporting_tables(
    source: Any, published_models: tuple[PublishedModel, ...]
) -> tuple[ReportingTable, ...]:
    tables_by_relation = {
        (schema, table.name): table
        for schema in {model.schema for model in published_models}
        for table in inspect_reporting_tables(source, schema)
    }
    missing = [
        f"{model.schema}.{model.name}"
        for model in published_models
        if (model.schema, model.name) not in tables_by_relation
    ]
    if missing:
        raise RuntimeError(
            "Published DuckDB tables do not exist: " + ", ".join(missing)
        )
    return tuple(
        tables_by_relation[(model.schema, model.name)] for model in published_models
    )


def _identifier(value: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ValueError(f"Unsafe SQL identifier: {value}")
    return value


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
