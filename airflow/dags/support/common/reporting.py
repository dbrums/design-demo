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

from reporting_ddl import ReportingTable, inspect_reporting_tables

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


@dataclass(frozen=True)
class OracleColumn:
    data_type: str
    length: int
    scale: int | None
    collation: str | None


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
        tables = _resolve_reporting_tables(source, published_models)

        settings = OracleSettings.from_env()
        with oracle_connection(settings) as target:
            cursor = target.cursor()
            columns = _validate_oracle_schema(cursor, tables)
            for model, table, target_columns in zip(
                published_models, tables, columns, strict=True
            ):
                if model.strategy == "merge":
                    _validate_merge(source, cursor, model, table, target_columns)
            try:
                results = {
                    table.name: _publish_table(
                        source, cursor, model, table, target_columns
                    )
                    for model, table, target_columns in zip(
                        published_models, tables, columns, strict=True
                    )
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
        for table in inspect_reporting_tables(source, schema, include_views=True)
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


def _validate_oracle_schema(
    cursor: Any, tables: tuple[ReportingTable, ...]
) -> tuple[dict[str, OracleColumn], ...]:
    schemas = []
    for table in tables:
        cursor.execute(
            "SELECT object_type FROM user_objects WHERE object_name = :name "
            "AND subobject_name IS NULL",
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
            "SELECT lower(column_name), data_type, data_length, data_scale, collation "
            "FROM user_tab_columns WHERE table_name = :name",
            name=table.name.upper(),
        )
        existing_columns = {row[0]: OracleColumn(*row[1:]) for row in cursor.fetchall()}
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
        for column in table.columns:
            _bind_type(existing_columns[column.name])
        schemas.append(existing_columns)
    return tuple(schemas)


def _validate_merge(
    source: Any,
    cursor: Any,
    model: PublishedModel,
    table: ReportingTable,
    target_columns: dict[str, OracleColumn],
) -> None:
    context = f"Published model {model.unique_id}"
    columns = {column.name: column.duckdb_type for column in table.columns}
    unknown = (set(model.unique_key) | set(model.update_columns or ())) - columns.keys()
    if unknown:
        raise ValueError(f"{context}: unknown merge columns {sorted(unknown)}")
    string_keys = []
    extra_invalid = []
    for name in model.unique_key:
        target = target_columns[name]
        source_type = columns[name]
        if target.data_type in {"VARCHAR2", "NVARCHAR2"} and source_type == "VARCHAR":
            if target.collation not in {None, "BINARY", "USING_NLS_COMP"}:
                raise ValueError(
                    f"{context}: merge key {name} requires binary collation"
                )
            string_keys.append(name)
        elif target.data_type == "NUMBER" and (
            source_type.endswith("INT")
            or source_type in {"INTEGER", "UINTEGER"}
            or source_type.startswith("DECIMAL")
        ):
            scale = (
                int(source_type.split(",")[1][:-1])
                if source_type.startswith("DECIMAL")
                else 0
            )
            if target.scale is not None and scale > target.scale:
                raise ValueError(
                    f"{context}: merge key {name} would lose numeric scale"
                )
            if source_type in {"HUGEINT", "UHUGEINT"}:
                # Oracle NUMBER cannot distinguish arbitrary 39-digit integers.
                boundary = "100000000000000000000000000000000000000"
                extra_invalid.append(f"({name} >= {boundary} OR {name} <= -{boundary})")
        elif (target.data_type, source_type) in {("DATE", "DATE"), ("RAW", "BLOB")}:
            if source_type == "BLOB":
                extra_invalid.append(f"octet_length({name}) = 0")
        else:
            raise ValueError(
                f"{context}: incompatible merge key {name}: {source_type} -> "
                f"{target.data_type}; deploy a suitable scalar key (not CLOB)"
            )
    if string_keys:
        cursor.execute(
            "SELECT value FROM nls_session_parameters WHERE parameter = 'NLS_COMP'"
        )
        if cursor.fetchone()[0] != "BINARY":
            raise ValueError(f"{context}: string merge keys require NLS_COMP=BINARY")
    cursor.execute(
        "SELECT c.constraint_name, lower(k.column_name) "
        "FROM user_constraints c JOIN user_cons_columns k "
        "ON c.constraint_name = k.constraint_name AND c.table_name = k.table_name "
        "WHERE c.table_name = :name AND c.constraint_type IN ('P', 'U') "
        "AND c.status = 'ENABLED' AND c.validated = 'VALIDATED'",
        name=table.name.upper(),
    )
    constraints: dict[str, set[str]] = {}
    for constraint, column in cursor.fetchall():
        constraints.setdefault(constraint, set()).add(column)
    if set(model.unique_key) not in constraints.values():
        raise ValueError(
            f"{context}: Oracle requires a primary/unique constraint on unique_key"
        )
    relation = f"{model.schema}.{model.name}"
    invalid = " OR ".join(
        [f"{key} IS NULL" for key in model.unique_key]
        + [f"{key} = ''" for key in string_keys]
        + extra_invalid
    )
    if source.execute(f"SELECT 1 FROM {relation} WHERE {invalid} LIMIT 1").fetchone():
        raise ValueError(
            f"{context}: merge keys must be non-null (including empty strings) "
            "and exactly representable in Oracle"
        )
    keys = ", ".join(model.unique_key)
    if source.execute(
        f"SELECT 1 FROM {relation} GROUP BY {keys} HAVING count(*) > 1 LIMIT 1"
    ).fetchone():
        raise ValueError(f"{context}: duplicate incoming merge keys")


def _merge_sql(model: PublishedModel, table: ReportingTable) -> str:
    columns = [column.name for column in table.columns]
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
        f"MERGE INTO {table.name} t USING (SELECT {source} FROM dual) s ON ({match})"
        + update_sql
        + f" WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) "
        + f"VALUES ({', '.join(f's.{name}' for name in columns)})"
    )


def _bind_type(column: OracleColumn) -> Any:
    if column.data_type in {"VARCHAR2", "CHAR"}:
        return column.length
    types = {
        "NUMBER": oracledb.DB_TYPE_NUMBER,
        "FLOAT": oracledb.DB_TYPE_NUMBER,
        "CLOB": oracledb.DB_TYPE_CLOB,
        "NCLOB": oracledb.DB_TYPE_NCLOB,
        "BLOB": oracledb.DB_TYPE_BLOB,
        "RAW": oracledb.DB_TYPE_RAW,
        "NVARCHAR2": oracledb.DB_TYPE_NVARCHAR,
        "NCHAR": oracledb.DB_TYPE_NCHAR,
        "DATE": oracledb.DB_TYPE_DATE,
        "TIMESTAMP": oracledb.DB_TYPE_TIMESTAMP,
        "TIMESTAMP WITH TIME ZONE": oracledb.DB_TYPE_TIMESTAMP_TZ,
        "TIMESTAMP WITH LOCAL TIME ZONE": oracledb.DB_TYPE_TIMESTAMP_LTZ,
        "BINARY_FLOAT": oracledb.DB_TYPE_BINARY_FLOAT,
        "BINARY_DOUBLE": oracledb.DB_TYPE_BINARY_DOUBLE,
    }
    # Oracle dictionary types include timestamp precision, e.g. TIMESTAMP(6).
    data_type = re.sub(r"\(\d+\)", "", column.data_type)
    if data_type not in types:
        raise ValueError(f"Unsupported Oracle publication type: {column.data_type}")
    return types[data_type]


def _publish_table(
    source: Any,
    cursor: Any,
    model: PublishedModel,
    table: ReportingTable,
    target_columns: dict[str, OracleColumn],
) -> int:
    started = monotonic()
    columns = [column.name for column in table.columns]
    column_list = ", ".join(columns)
    if model.strategy == "replace":
        cursor.execute(f"DELETE FROM {table.name}")
    source_rows = source.execute(
        f"SELECT {column_list} FROM {model.schema}.{table.name}"
    )
    bind_names = ", ".join(f":{index}" for index in range(1, len(columns) + 1))
    sql = (
        _merge_sql(model, table)
        if model.strategy == "merge"
        else f"INSERT INTO {table.name} ({column_list}) VALUES ({bind_names})"
    )
    source_count = 0
    affected_count: int | None = 0
    for rows in _reporting_batches(source_rows):
        if source_count == 0:
            cursor.setinputsizes(
                *[_bind_type(target_columns[name]) for name in columns]
            )
        if model.strategy == "merge":
            # In driver 26+, setinputsizes(CLOB) no longer converts strings to
            # temporary LOBs. A SELECT bind in MERGE needs actual LOB objects.
            rows = [
                tuple(
                    cursor.connection.createlob(_bind_type(target_columns[name]), value)
                    if value is not None
                    and target_columns[name].data_type in {"CLOB", "NCLOB", "BLOB"}
                    else value
                    for name, value in zip(columns, row, strict=True)
                )
                for row in rows
            ]
        cursor.executemany(sql, rows)
        source_count += len(rows)
        if cursor.rowcount < 0:
            affected_count = None
        elif affected_count is not None:
            affected_count += cursor.rowcount

    if model.strategy == "replace":
        cursor.execute(f"SELECT count(*) FROM {table.name}")
        target_count = int(cursor.fetchone()[0])
        if target_count != source_count:
            raise RuntimeError(
                f"Oracle {table.name} row count mismatch: expected "
                f"{source_count}, got {target_count}"
            )
    LOGGER.info(
        "Publication strategy=%s source=%s.%s target=%s input_rows=%d "
        "affected_rows=%s duration_seconds=%.3f (transaction not yet committed)",
        model.strategy,
        model.schema,
        model.name,
        table.name,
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
