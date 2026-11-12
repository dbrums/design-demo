from __future__ import annotations

import importlib
from pathlib import Path
from typing import Any

import dlt
import sqlalchemy as sa
from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.schema.typing import TColumnSchema
from dlt.destinations.impl.sqlalchemy.configuration import SqlalchemyCredentials
from dlt.destinations.impl.sqlalchemy.type_mapper import SqlalchemyTypeMapper
from support.common.oracle import OracleSettings


def run_ingest(
    *,
    ingest_callable: str,
    pipelines_dir: str | Path,
    dataset_name: str = "landing",
) -> str:
    """Invoke a pipeline-owned dlt source against durable Oracle landing."""
    pipelines = Path(pipelines_dir)
    pipelines.mkdir(parents=True, exist_ok=True)

    settings = OracleSettings.from_env()
    engine = _oracle_engine(settings)
    ingest = _load_callable(ingest_callable)
    try:
        destination = _sqlalchemy_destination(engine)
        result = ingest(
            destination=destination,
            dataset_name=dataset_name,
            pipelines_dir=pipelines,
        )
        if getattr(result, "has_failed_jobs", False):
            raise RuntimeError("dlt ingest completed with failed load jobs")
        return str(result)
    finally:
        engine.dispose()


def _sqlalchemy_destination(engine: sa.Engine) -> dlt.destinations.sqlalchemy:
    credentials = SqlalchemyCredentials(engine)
    # SQLAlchemy stores an Oracle service name in the URL query rather than its
    # database field, while dlt requires database to identify the physical target.
    if not credentials.database:
        service_name = engine.url.query.get("service_name")
        if not service_name:
            raise ValueError("Oracle URL does not identify a database or service")
        credentials.database = str(service_name)
    return dlt.destinations.sqlalchemy(
        credentials,
        type_mapper=OracleTypeMapper,
    )


class OracleTypeMapper(SqlalchemyTypeMapper):
    """Keep dlt's internal lookup fields comparable while preserving large text."""

    def db_type_from_text_type(
        self, column: TColumnSchema, table: PreparedTableSchema
    ) -> sa.types.TypeEngine:
        table_name = str(table.get("name") or "") if table else ""
        column_name = str(column.get("name") or "")
        large_internal_values = {
            ("_dlt_version", "schema"),
            ("_dlt_pipeline_state", "state"),
        }
        is_internal_lookup = (
            table_name.startswith("_dlt_")
            and (
                table_name,
                column_name,
            )
            not in large_internal_values
        )
        if is_internal_lookup:
            return sa.String(length=column.get("precision") or 4_000)
        return super().db_type_from_text_type(column, table)


def _oracle_engine(settings: OracleSettings) -> sa.Engine:
    user, password = settings.credentials("landing")
    url = sa.URL.create(
        "oracle+oracledb",
        username=user,
        password=password,
        host=settings.host,
        port=settings.port,
        query={"service_name": settings.service_name},
    )
    return sa.create_engine(url)


def _load_callable(reference: str) -> Any:
    module_name, separator, attribute_name = reference.partition(":")
    if not separator:
        raise ValueError(
            f"Ingest callable must use module:attribute syntax: {reference}"
        )
    ingest = getattr(importlib.import_module(module_name), attribute_name)
    if not callable(ingest):
        raise TypeError(f"Ingest entrypoint is not callable: {reference}")
    return ingest
