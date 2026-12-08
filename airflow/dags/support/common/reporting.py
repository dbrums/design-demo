from __future__ import annotations

import json
import logging
import os
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from time import monotonic
from typing import Any

import duckdb
import oracledb
from support.common.oracle import OracleSettings, oracle_connection

DEFAULT_REPORTING_BATCH_ROWS = 1_000
LOGGER = logging.getLogger(__name__)

type _Batch = list[tuple[Any, ...]]


@dataclass(frozen=True)
class PublishedModel:
    unique_id: str
    schema: str
    name: str
    strategy: str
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
    batch_size = _reporting_batch_size()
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
                        source, cursor, model, columns, target_types, batch_size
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
        if not isinstance(strategy, str) or strategy not in _PUBLISHERS:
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
    source.execute(f"SELECT * FROM {_duckdb_relation(model)} LIMIT 0")
    return tuple(_identifier(column[0]) for column in source.description)


def _identifier(value: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ValueError(f"Unsafe SQL identifier: {value}")
    return value


def _quote_duckdb_identifier(name: str) -> str:
    # Model and column names pass identifier validation before SQL is built.
    return f'"{name}"'


def _duckdb_relation(model: PublishedModel) -> str:
    schema = _quote_duckdb_identifier(model.schema)
    name = _quote_duckdb_identifier(model.name)
    return f"{schema}.{name}"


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
    relation = _duckdb_relation(model)
    quoted_keys = tuple(_quote_duckdb_identifier(key) for key in model.unique_key)
    # Casting scalar keys also catches empty strings/bytes, which Oracle treats
    # as null. Type/precision/collation alignment is a deployment contract.
    invalid = " OR ".join(
        f"({key} IS NULL OR CAST({key} AS VARCHAR) = '')" for key in quoted_keys
    )
    if source.execute(f"SELECT 1 FROM {relation} WHERE {invalid} LIMIT 1").fetchone():
        raise ValueError(
            f"{context}: merge keys must be non-null (including empty strings/bytes)"
        )
    keys = ", ".join(quoted_keys)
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
    batch_size: int,
) -> int:
    started = monotonic()
    batches = _reporting_batches(source, model, columns, batch_size)
    source_count, affected_count = _PUBLISHERS[model.strategy](
        batches, cursor, model, columns, target_types
    )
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


def _publish_replace(
    batches: Iterator[_Batch],
    cursor: Any,
    model: PublishedModel,
    columns: tuple[str, ...],
    target_types: tuple[Any, ...],
) -> tuple[int, int | None]:
    cursor.execute(f"DELETE FROM {model.name}")
    return _publish_append(batches, cursor, model, columns, target_types)


def _publish_append(
    batches: Iterator[_Batch],
    cursor: Any,
    model: PublishedModel,
    columns: tuple[str, ...],
    target_types: tuple[Any, ...],
) -> tuple[int, int | None]:
    column_list = ", ".join(columns)
    bind_names = ", ".join(f":{index}" for index in range(1, len(columns) + 1))
    sql = f"INSERT INTO {model.name} ({column_list}) VALUES ({bind_names})"
    return _write_batches(batches, cursor, target_types, sql)


def _publish_merge(
    batches: Iterator[_Batch],
    cursor: Any,
    model: PublishedModel,
    columns: tuple[str, ...],
    target_types: tuple[Any, ...],
) -> tuple[int, int | None]:
    lob_types = {oracledb.DB_TYPE_CLOB, oracledb.DB_TYPE_NCLOB, oracledb.DB_TYPE_BLOB}

    def prepare_batch(rows: _Batch) -> _Batch:
        # In driver 26+, setinputsizes(CLOB) no longer converts strings to
        # temporary LOBs. A SELECT bind in MERGE needs actual LOB objects.
        return [
            tuple(
                cursor.connection.createlob(data_type, value)
                if value is not None and data_type in lob_types
                else value
                for data_type, value in zip(target_types, row, strict=True)
            )
            for row in rows
        ]

    return _write_batches(
        batches,
        cursor,
        target_types,
        _merge_sql(model, columns),
        prepare_batch=prepare_batch,
    )


_PUBLISHERS = {
    "replace": _publish_replace,
    "append": _publish_append,
    "merge": _publish_merge,
}


def _write_batches(
    batches: Iterator[_Batch],
    cursor: Any,
    target_types: tuple[Any, ...],
    sql: str,
    *,
    prepare_batch: Callable[[_Batch], _Batch] | None = None,
) -> tuple[int, int | None]:
    source_count = 0
    affected_count: int | None = 0
    for rows in batches:
        if source_count == 0:
            cursor.setinputsizes(*target_types)
        if prepare_batch is not None:
            rows = prepare_batch(rows)
        cursor.executemany(sql, rows)
        source_count += len(rows)
        if cursor.rowcount < 0:
            affected_count = None
        elif affected_count is not None:
            affected_count += cursor.rowcount
    return source_count, affected_count


def _reporting_batches(
    source: Any, model: PublishedModel, columns: tuple[str, ...], batch_size: int
) -> Iterator[_Batch]:
    source_columns = ", ".join(_quote_duckdb_identifier(column) for column in columns)
    source_rows = source.execute(
        f"SELECT {source_columns} FROM {_duckdb_relation(model)}"
    )
    while rows := source_rows.fetchmany(batch_size):
        yield rows


def _reporting_batch_size() -> int:
    name = "ORACLE_REPORTING_BATCH_ROWS"
    value = int(os.environ.get(name, str(DEFAULT_REPORTING_BATCH_ROWS)))
    if value <= 0:
        raise ValueError(f"{name} must be greater than zero")
    return value
