from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

import oracledb

if TYPE_CHECKING:
    from oracledb import Connection


@dataclass(frozen=True)
class OracleSettings:
    host: str
    port: int
    service_name: str
    reporting_password: str

    @classmethod
    def from_env(cls) -> OracleSettings:
        return cls(
            host=os.environ.get("ORACLE_HOST", "localhost"),
            port=int(os.environ.get("ORACLE_PORT", "1521")),
            service_name=os.environ.get("ORACLE_SERVICE_NAME", "FREEPDB1"),
            reporting_password=_required("ORACLE_REPORTING_PASSWORD"),
        )

    @property
    def dsn(self) -> str:
        return f"{self.host}:{self.port}/{self.service_name}"

    @property
    def credentials(self) -> tuple[str, str]:
        return "reporting", self.reporting_password


@contextmanager
def oracle_connection(settings: OracleSettings) -> Iterator[Connection]:
    user, password = settings.credentials
    connection = oracledb.connect(
        user=user,
        password=password,
        dsn=settings.dsn,
    )
    try:
        yield connection
    finally:
        connection.close()


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"{name} is required. Copy .env.example and export the Oracle settings."
        )
    return value
