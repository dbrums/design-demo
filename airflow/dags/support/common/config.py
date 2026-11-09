from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class OracleSettings:
    host: str
    port: int
    service_name: str
    control_user: str
    control_password: str
    landing_user: str
    landing_password: str
    reporting_user: str
    reporting_password: str

    @classmethod
    def from_env(cls) -> OracleSettings:
        return cls(
            host=os.environ.get("ORACLE_HOST", "localhost"),
            port=int(os.environ.get("ORACLE_PORT", "1521")),
            service_name=os.environ.get("ORACLE_SERVICE_NAME", "FREEPDB1"),
            control_user="control",
            control_password=_required("ORACLE_CONTROL_PASSWORD"),
            landing_user="landing",
            landing_password=_required("ORACLE_LANDING_PASSWORD"),
            reporting_user="reporting",
            reporting_password=_required("ORACLE_REPORTING_PASSWORD"),
        )

    @property
    def dsn(self) -> str:
        return f"{self.host}:{self.port}/{self.service_name}"

    def credentials(self, role: str) -> tuple[str, str]:
        if role == "control":
            return self.control_user, self.control_password
        if role == "landing":
            return self.landing_user, self.landing_password
        if role == "reporting":
            return self.reporting_user, self.reporting_password
        raise ValueError(f"Unknown Oracle role: {role}")


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"{name} is required. Copy .env.example and export the Oracle settings."
        )
    return value
