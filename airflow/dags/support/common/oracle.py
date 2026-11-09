from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import oracledb

if TYPE_CHECKING:
    from oracledb import Connection
    from support.common.config import OracleSettings


@contextmanager
def oracle_connection(settings: OracleSettings, role: str) -> Iterator[Connection]:
    user, password = settings.credentials(role)
    connection = oracledb.connect(
        user=user,
        password=password,
        dsn=settings.dsn,
    )
    try:
        yield connection
    finally:
        connection.close()


def lob_value(value: Any) -> Any:
    """Return a LOB's contents while leaving ordinary scalar values unchanged."""
    return value.read() if hasattr(value, "read") else value
