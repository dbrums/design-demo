from __future__ import annotations

import json
import logging
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from time import monotonic
from typing import Any

import duckdb
import oracledb
from support.common.oracle import OracleSettings, oracle_connection

DEFAULT_REPORTING_BATCH_ROWS = 1_000
LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class PublishedModel:
    unique_id: str
    schema: str
    name: str
    strategy: str = "replace"
    unique_key: tuple[str, ...] = ()
    update_columns: tuple[str, ...] | None = None


def publish_reporting(
    database_path: str | Path,
    *,
    manifest_path: str | Path,
    run_results_path: str | Path,
) -> dict[str, int]:
    """Publish opted-in dbt relations atomically; return input rows per model."""
    path = Path(database_path)
    if not path.is_file():
        raise RuntimeError(f"DuckDB database does not exist: {path}")

    published_models = _published_models(manifest_path, run_results_path)
    with duckdb.connect(str(path), read_only=True) as source:
        source.begin()
        settings = OracleSettings.from_env()
        with oracle_connection(settings) as target:
            cursor = target.cursor()
            publications = []
            for model in published_models:
                columns = _source_columns(source, model)
                target_types = _target_types(cursor, model.name, columns)
                if model.strategy == "merge":
                    _validate_merge(source, model, columns)
                publications.append((model, columns, target_types))
            try:
                results = {
                    model.name: _publish_table(
                        source, cursor, model, columns, target_types
                    )
                    for model, columns, target_types in publications
                }
                target.commit()
                LOGGER.info("Publication committed: input_rows=%s", results)
                return results
            except Exception:
                try:
                    target.rollback()
                except Exception:
                    LOGGER.exception(
                        "Rollback failed; preserving original publication error"
                    )
                raise


def _published_models(
    manifest_path: str | Path, run_results_path: str | Path
) -> tuple[PublishedModel, ...]:
    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    run_results = json.loads(Path(run_results_path).read_text(encoding="utf-8"))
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
        strategy = publish.get("strategy")
        if strategy not in {"replace", "append", "merge"}:
            raise RuntimeError(
                f"Published model {unique_id}: "
                f"unknown publication strategy {strategy!r}"
            )
        unknown = set(publish) - {
            "enabled",
            "destination",
            "strategy",
            "unique_key",
            "update_columns",
        }
        if unknown:
            raise ValueError(
                f"Published model {unique_id}: unknown settings {sorted(unknown)}"
            )
        keys = _column_names(publish.get("unique_key", []), unique_id, "unique_key")
        updates = (
            _column_names(publish["update_columns"], unique_id, "update_columns")
            if "update_columns" in publish
            else None
        )
        if strategy == "merge" and not keys:
            raise ValueError(f"Published model {unique_id}: merge requires unique_key")
        if strategy != "merge" and (keys or updates is not None):
            raise ValueError(
                f"Published model {unique_id}: merge settings require merge"
            )
        if updates is not None and set(keys) & set(updates):
            raise ValueError(f"Published model {unique_id}: cannot update merge keys")
        if unique_id not in successful_nodes:
            raise RuntimeError(
                f"Published model {unique_id} was not successful in this dbt run"
            )
        models.append(
            PublishedModel(
                unique_id=unique_id,
                schema=_identifier(node["schema"]),
                name=_identifier(node["alias"]),
                strategy=strategy,
                unique_key=keys,
                update_columns=updates,
            )
        )

    if not models:
        raise RuntimeError(
            "dbt manifest contains no models enabled for Oracle publishing"
        )
    if len({model.name for model in models}) != len(models):
        raise ValueError("Published models must have distinct Oracle target names")
    return tuple(sorted(models, key=lambda model: (model.schema, model.name)))


def _column_names(value: Any, model: str, setting: str) -> tuple[str, ...]:
    if not isinstance(value, list) or any(
        not isinstance(column, str) for column in value
    ):
        raise ValueError(
            f"Published model {model}: {setting} must be a list of columns"
        )
    for column in value:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", column):
            raise ValueError(
                f"Published model {model}: unsafe {setting} column {column!r}"
            )
    if len(set(value)) != len(value):
        raise ValueError(f"Published model {model}: duplicate columns in {setting}")
    return tuple(value)


def _source_columns(source: Any, model: PublishedModel) -> tuple[str, ...]:
    source.execute(f"SELECT * FROM {model.schema}.{model.name} LIMIT 0")
    return tuple(_identifier(column[0]) for column in source.description)


def _identifier(value: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ValueError(f"Unsafe SQL identifier: {value}")
    return value


def _target_types(cursor: Any, name: str, columns: tuple[str, ...]) -> tuple[Any, ...]:
    # Describe precisely the selected target columns; native Oracle errors handle
    # missing objects/columns. Deployment owns compatible DDL and key constraints.
    cursor.execute(f"SELECT {', '.join(columns)} FROM {name} WHERE 1 = 0")
    return tuple(column.type_code for column in cursor.description)


def _validate_merge(
    source: Any,
    model: PublishedModel,
    columns: tuple[str, ...],
) -> None:
    context = f"Published model {model.unique_id}"
    unknown = (set(model.unique_key) | set(model.update_columns or ())) - set(columns)
    if unknown:
        raise ValueError(f"{context}: unknown merge columns {sorted(unknown)}")
    relation = f"{model.schema}.{model.name}"
    # Casting scalar keys also catches empty strings/bytes, which Oracle treats
    # as null. Type/precision/collation alignment is a deployment contract.
    invalid = " OR ".join(
        f"({key} IS NULL OR CAST({key} AS VARCHAR) = '')" for key in model.unique_key
    )
    if source.execute(f"SELECT 1 FROM {relation} WHERE {invalid} LIMIT 1").fetchone():
        raise ValueError(
            f"{context}: merge keys must be non-null (including empty strings/bytes)"
        )
    keys = ", ".join(model.unique_key)
    if source.execute(
        f"SELECT 1 FROM {relation} GROUP BY {keys} HAVING count(*) > 1 LIMIT 1"
    ).fetchone():
        raise ValueError(f"{context}: duplicate incoming merge keys")


def _merge_sql(model: PublishedModel, columns: tuple[str, ...]) -> str:
    source = ", ".join(f":{i} AS {name}" for i, name in enumerate(columns, 1))
    match = " AND ".join(f"t.{key} = s.{key}" for key in model.unique_key)
    updates = model.update_columns
    if updates is None:
        updates = tuple(name for name in columns if name not in model.unique_key)
    update_sql = ""
    if updates:
        update_sql = " WHEN MATCHED THEN UPDATE SET " + ", ".join(
            f"t.{name} = s.{name}" for name in updates
        )
    return (
        f"MERGE INTO {model.name} t USING (SELECT {source} FROM dual) s ON ({match})"
        + update_sql
        + f" WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) "
        + f"VALUES ({', '.join(f's.{name}' for name in columns)})"
    )


def _publish_table(
    source: Any,
    cursor: Any,
    model: PublishedModel,
    columns: tuple[str, ...],
    target_types: tuple[Any, ...],
) -> int:
    started = monotonic()
    column_list = ", ".join(columns)
    if model.strategy == "replace":
        cursor.execute(f"DELETE FROM {model.name}")
    source_columns = ", ".join(f'"{column}"' for column in columns)
    source_rows = source.execute(
        f"SELECT {source_columns} FROM {model.schema}.{model.name}"
    )
    bind_names = ", ".join(f":{index}" for index in range(1, len(columns) + 1))
    sql = (
        _merge_sql(model, columns)
        if model.strategy == "merge"
        else f"INSERT INTO {model.name} ({column_list}) VALUES ({bind_names})"
    )
    source_count = 0
    affected_count: int | None = 0
    for rows in _reporting_batches(source_rows):
        if source_count == 0:
            cursor.setinputsizes(*target_types)
        if model.strategy == "merge":
            # In driver 26+, setinputsizes(CLOB) no longer converts strings to
            # temporary LOBs. A SELECT bind in MERGE needs actual LOB objects.
            rows = [
                tuple(
                    cursor.connection.createlob(data_type, value)
                    if value is not None
                    and data_type
                    in {
                        oracledb.DB_TYPE_CLOB,
                        oracledb.DB_TYPE_NCLOB,
                        oracledb.DB_TYPE_BLOB,
                    }
                    else value
                    for data_type, value in zip(target_types, row, strict=True)
                )
                for row in rows
            ]
        cursor.executemany(sql, rows)
        source_count += len(rows)
        if cursor.rowcount < 0:
            affected_count = None
        elif affected_count is not None:
            affected_count += cursor.rowcount

    LOGGER.info(
        "Publication strategy=%s source=%s.%s target=%s input_rows=%d "
        "affected_rows=%s duration_seconds=%.3f (transaction not yet committed)",
        model.strategy,
        model.schema,
        model.name,
        model.name,
        source_count,
        affected_count,
        monotonic() - started,
    )
    return source_count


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
