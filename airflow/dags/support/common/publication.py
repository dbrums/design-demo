from __future__ import annotations

import os
import re
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
from support.common.config import OracleSettings
from support.common.control import ReleaseRepository
from support.common.oracle import oracle_connection
from support.common.releases import read_and_verify_manifest

DEFAULT_REPORTING_BATCH_ROWS = 1_000
DEFAULT_REPORTING_BATCH_BYTES = 16 * 1024 * 1024
REPORTING_FETCH_ROWS = 100


def publish_release(manifest_path: str, *, expected_release_id: str) -> dict[str, Any]:
    """Load versioned Oracle tables from an immutable DuckDB release."""
    oracle = OracleSettings.from_env()
    release_id = expected_release_id

    with oracle_connection(oracle, "control") as connection:
        repository = ReleaseRepository(connection)
        release = repository.get(release_id)
        if release is None:
            raise RuntimeError(f"Unknown release: {release_id}")
        if release.status in {"VALIDATED", "PUBLISHED"}:
            return {
                "release_id": release_id,
                "status": release.status,
                "validation": release.validation,
            }
        manifest = read_and_verify_manifest(manifest_path, release)
        if release.status == "CREATED":
            repository.transition(release_id, "CREATED", "PUBLISHING")
        elif release.status == "FAILED" and release.failure_stage in {
            "PUBLISH",
            "VALIDATE",
        }:
            repository.transition(release_id, "FAILED", "PUBLISHING")
        elif release.status == "PUBLISHING":
            raise RuntimeError(f"Release {release_id} is already being published")
        else:
            raise RuntimeError(
                f"Release {release_id} cannot be published from {release.status}"
            )

    stage = "PUBLISH"
    try:
        validation = _load_reporting_tables(
            release_id,
            Path(manifest["release_file"]["path"]),
            manifest["relations"],
            manifest["product_id"],
            oracle,
        )
        stage = "VALIDATE"
        with oracle_connection(oracle, "control") as connection:
            release = ReleaseRepository(connection).transition(
                release_id,
                "PUBLISHING",
                "VALIDATED",
                validation=validation,
            )
        return {
            "release_id": release_id,
            "status": release.status,
            "validation": validation,
        }
    except Exception as exc:
        with oracle_connection(oracle, "control") as connection:
            ReleaseRepository(connection).fail(
                release_id,
                stage,
                str(exc),
                expected_status="PUBLISHING",
            )
        raise


def activate_release(release_id: str) -> dict[str, str]:
    """Atomically switch stable Oracle views to a validated release."""
    oracle = OracleSettings.from_env()
    with oracle_connection(oracle, "control") as connection:
        release = ReleaseRepository(connection).activate(release_id)
    return {"release_id": release.release_id, "status": release.status}


def rollback_release(release_id: str) -> dict[str, str]:
    """Explicitly reactivate a previously published reporting release."""
    oracle = OracleSettings.from_env()
    with oracle_connection(oracle, "control") as connection:
        release = ReleaseRepository(connection).reactivate(release_id)
    return {"release_id": release.release_id, "status": "REACTIVATED"}


def _load_reporting_tables(
    release_id: str,
    release_file: Path,
    relations: list[dict[str, Any]],
    product_id: str,
    oracle: OracleSettings,
) -> dict[str, Any]:
    validation: dict[str, Any] = {"relations": {}}
    batch_row_limit = _positive_env_int(
        "ORACLE_REPORTING_BATCH_ROWS", DEFAULT_REPORTING_BATCH_ROWS
    )
    batch_byte_limit = _positive_env_int(
        "ORACLE_REPORTING_BATCH_BYTES", DEFAULT_REPORTING_BATCH_BYTES
    )
    with duckdb.connect(str(release_file), read_only=True) as source:  # noqa: SIM117
        catalog_row = source.execute("SELECT current_database()").fetchone()
        assert catalog_row is not None
        release_catalog = _identifier(catalog_row[0])
        with oracle_connection(oracle, "reporting") as target:
            cursor = target.cursor()
            loaded_at = datetime.now(UTC)
            for relation in relations:
                relation_name = _identifier(relation["name"])
                target_table = _identifier(f"{relation_name}_version")
                columns = [_identifier(column) for column in relation["columns"]]
                _ensure_reporting_relation(cursor, relation, product_id)
                cursor.execute(
                    f"DELETE FROM {target_table} WHERE release_id = :release_id",
                    release_id=release_id,
                )
                source_rows = source.execute(
                    f"SELECT {', '.join(columns)} "
                    f"FROM {release_catalog}.reporting.{relation_name}"
                )
                bind_names = [f":{index}" for index in range(1, len(columns) + 3)]
                insert_sql = (
                    f"INSERT INTO {target_table} "
                    f"(release_id, loaded_at, {', '.join(columns)}) "
                    f"VALUES ({', '.join(bind_names)})"
                )
                target.commit()
                batch_count = 0
                for rows in _reporting_batches(
                    source_rows,
                    release_id=release_id,
                    loaded_at=loaded_at,
                    row_limit=batch_row_limit,
                    byte_limit=batch_byte_limit,
                ):
                    cursor.executemany(insert_sql, rows)
                    target.commit()
                    batch_count += 1
                cursor.execute(
                    f"SELECT count(*) FROM {target_table} "
                    "WHERE release_id = :release_id",
                    release_id=release_id,
                )
                target_count = cursor.fetchone()[0]
                expected_count = int(relation["row_count"])
                if target_count != expected_count:
                    raise RuntimeError(
                        f"Oracle {target_table} count mismatch: "
                        f"expected {expected_count}, got {target_count}"
                    )
                validation["relations"][relation_name] = {
                    "expected_rows": expected_count,
                    "oracle_rows": target_count,
                    "publication_batches": batch_count,
                }
            target.commit()
    validation["validated_at"] = datetime.now(UTC).isoformat()
    return validation


def _ensure_reporting_relation(
    cursor: Any, relation: dict[str, Any], product_id: str
) -> None:
    relation_name = _identifier(relation["name"])
    target_table = _identifier(f"{relation_name}_version")
    columns = [_identifier(column) for column in relation["columns"]]
    column_types = relation.get("column_types", {})
    ownership_marker = f"reporting_product:{product_id}"

    cursor.execute(
        "SELECT comments FROM user_tab_comments "
        "WHERE table_name = :view_name AND table_type = 'VIEW'",
        view_name=relation_name.upper(),
    )
    ownership_row = cursor.fetchone()
    if ownership_row is not None and ownership_row[0] != ownership_marker:
        raise RuntimeError(
            f"Reporting relation {relation_name} is not owned by {product_id}; "
            "relation names must be globally unique across products"
        )

    cursor.execute(
        "SELECT count(*) FROM user_tables WHERE table_name = :table_name",
        table_name=target_table.upper(),
    )
    if cursor.fetchone()[0] == 0:
        definitions = [
            "release_id VARCHAR2(255) NOT NULL",
            "loaded_at TIMESTAMP WITH TIME ZONE NOT NULL",
        ]
        definitions.extend(
            f"{column} {_oracle_type(column_types.get(column, 'VARCHAR'))}"
            for column in columns
        )
        cursor.execute(f"CREATE TABLE {target_table} ({', '.join(definitions)})")
    else:
        cursor.execute(
            "SELECT lower(column_name), data_type FROM user_tab_columns "
            "WHERE table_name = :table_name",
            table_name=target_table.upper(),
        )
        existing_columns = {row[0]: row[1] for row in cursor.fetchall()}
        for column in columns:
            if column not in existing_columns:
                cursor.execute(
                    f"ALTER TABLE {target_table} ADD "
                    f"{column} {_oracle_type(column_types.get(column, 'VARCHAR'))}"
                )
            elif not _compatible_oracle_type(
                existing_columns[column],
                _oracle_type(column_types.get(column, "VARCHAR")),
            ):
                raise RuntimeError(
                    f"Oracle column {target_table}.{column} has incompatible type "
                    f"{existing_columns[column]}"
                )

    cursor.execute(
        """
        SELECT count(*)
          FROM user_ind_columns
         WHERE table_name = :table_name
           AND column_name = 'RELEASE_ID'
           AND column_position = 1
        """,
        table_name=target_table.upper(),
    )
    if cursor.fetchone()[0] == 0:
        cursor.execute(
            f"CREATE INDEX {_oracle_object_name(target_table + '_release_ix')} "
            f"ON {target_table} (release_id)"
        )

    product_literal = product_id.replace("'", "''")
    cursor.execute(
        f"""
        CREATE OR REPLACE VIEW {relation_name} AS
        SELECT data.*
          FROM {target_table} data
          JOIN control.active_reporting_release active
            ON active.release_id = data.release_id
         WHERE active.product_id = '{product_literal}'
        """
    )
    marker_literal = ownership_marker.replace("'", "''")
    cursor.execute(f"COMMENT ON VIEW {relation_name} IS '{marker_literal}'")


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


def _oracle_object_name(value: str) -> str:
    if len(value) <= 128:
        return _identifier(value)
    import hashlib

    digest = hashlib.sha256(value.encode()).hexdigest()[:12]
    return _identifier(f"{value[:115]}_{digest}")


def _identifier(value: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ValueError(f"Unsafe SQL identifier: {value}")
    return value


def _reporting_batches(
    source_rows: Any,
    *,
    release_id: str,
    loaded_at: datetime,
    row_limit: int,
    byte_limit: int,
) -> Iterator[list[tuple[Any, ...]]]:
    batch: list[tuple[Any, ...]] = []
    batch_bytes = 0
    fetch_size = min(row_limit, REPORTING_FETCH_ROWS)

    while rows := source_rows.fetchmany(fetch_size):
        for source_row in rows:
            bound_row = (release_id, loaded_at, *source_row)
            row_bytes = _estimated_row_bytes(bound_row)
            if batch and (
                len(batch) >= row_limit or batch_bytes + row_bytes > byte_limit
            ):
                yield batch
                batch = []
                batch_bytes = 0
            batch.append(bound_row)
            batch_bytes += row_bytes
            if len(batch) >= row_limit or batch_bytes >= byte_limit:
                yield batch
                batch = []
                batch_bytes = 0

    if batch:
        yield batch


def _estimated_row_bytes(row: tuple[Any, ...]) -> int:
    return sum(_estimated_value_bytes(value) for value in row)


def _estimated_value_bytes(value: Any) -> int:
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
