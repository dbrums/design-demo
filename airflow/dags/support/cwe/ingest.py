from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import dlt
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import RESTAPIConfig


@dlt.source(name="cwe_api")
def cwe_source() -> Any:
    """Return the current CWE version as four ordinary dlt resources."""
    config: RESTAPIConfig = {
        "client": {
            "base_url": "https://cwe-api.mitre.org/api/v1/cwe/",
        },
        "resource_defaults": {
            "write_disposition": "replace",
            "max_table_nesting": 0,
        },
        "resources": [
            "version",
            {
                "name": "weakness",
                "endpoint": {
                    "path": "weakness/all",
                    "data_selector": "Weaknesses",
                },
            },
            {
                "name": "category",
                "endpoint": {
                    "path": "category/all",
                    "data_selector": "Categories",
                },
            },
            {
                "name": "view",
                "endpoint": {
                    "path": "view/all",
                    "data_selector": "Views",
                },
            },
        ],
    }

    yield from rest_api_resources(config)


def run_ingest(*, database_path: str | Path, pipelines_dir: str | Path) -> Any:
    """Load CWE into the supplied DuckDB using the source's native dlt settings."""
    pipeline = dlt.pipeline(
        pipeline_name="cwe_api",
        pipelines_dir=str(pipelines_dir),
        destination=dlt.destinations.duckdb(str(database_path)),
        dataset_name="raw",
    )
    return pipeline.run(cwe_source())


def main() -> None:
    parser = argparse.ArgumentParser(description="Load CWE into a local DuckDB file")
    parser.add_argument("--database", type=Path, default=Path("cwe.duckdb"))
    parser.add_argument("--pipelines-dir", type=Path, default=Path(".dlt-pipelines"))
    arguments = parser.parse_args()
    run_ingest(
        database_path=arguments.database,
        pipelines_dir=arguments.pipelines_dir,
    )


if __name__ == "__main__":
    main()
