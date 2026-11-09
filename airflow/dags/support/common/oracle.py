from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import oracledb

if TYPE_CHECKING:
    from oracledb import Connection


@dataclass(frozen=True)
class OracleSettings:
    host: str
    port: int
    service_name: str
    control_password: str
    landing_password: str
    reporting_password: str

    @classmethod
    def from_env(cls) -> OracleSettings:
        return cls(
            host=os.environ.get("ORACLE_HOST", "localhost"),
            port=int(os.environ.get("ORACLE_PORT", "1521")),
            service_name=os.environ.get("ORACLE_SERVICE_NAME", "FREEPDB1"),
            control_password=_required("ORACLE_CONTROL_PASSWORD"),
            landing_password=_required("ORACLE_LANDING_PASSWORD"),
            reporting_password=_required("ORACLE_REPORTING_PASSWORD"),
        )

    @property
    def dsn(self) -> str:
        return f"{self.host}:{self.port}/{self.service_name}"

    def credentials(self, role: str) -> tuple[str, str]:
        passwords = {
            "control": self.control_password,
            "landing": self.landing_password,
            "reporting": self.reporting_password,
        }
        try:
            return role, passwords[role]
        except KeyError:
            raise ValueError(f"Unknown Oracle role: {role}") from None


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


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"{name} is required. Copy .env.example and export the Oracle settings."
        )
    return value
