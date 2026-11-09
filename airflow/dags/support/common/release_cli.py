from __future__ import annotations

import sys

from support.common.config import OracleSettings
from support.common.control import ReleaseRepository
from support.common.oracle import oracle_connection
from support.common.releases import mark_release_failed


def main() -> None:
    command, release_id = sys.argv[1:3]
    if command == "fail-build":
        mark_release_failed(
            release_id,
            "BUILD",
            "dbt build failed",
            expected_status="BUILDING",
        )
        return
    if command == "begin-build":
        settings = OracleSettings.from_env()
        with oracle_connection(settings, "control") as connection:
            repository = ReleaseRepository(connection)
            release = repository.get(release_id)
            if release is None:
                raise RuntimeError(f"Unknown release: {release_id}")
            if release.status == "BUILDING":
                return
            if release.status == "FAILED" and release.failure_stage in {
                "BUILD",
                "RELEASE",
            }:
                repository.transition(release_id, "FAILED", "BUILDING")
                return
            if release.status in {
                "CREATED",
                "PUBLISHING",
                "VALIDATED",
                "PUBLISHED",
            }:
                # A cleared task may succeed without rebuilding a frozen release.
                raise SystemExit(10)
            raise RuntimeError(
                f"Release {release_id} cannot begin a build from {release.status}"
            )
    raise ValueError(f"Unknown release command: {command}")


if __name__ == "__main__":
    main()
