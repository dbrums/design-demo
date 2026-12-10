from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import dlt
from dlt.common.destination.reference import TDestinationReferenceArg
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
            "write_disposition": "append",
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


def run_ingest(
    *,
    destination: TDestinationReferenceArg,
    dataset_name: str,
    pipelines_dir: str | Path,
) -> Any:
    """Append a complete CWE snapshot to the supplied dlt destination."""
    pipeline = dlt.pipeline(
        pipeline_name="cwe_api",
        pipelines_dir=str(pipelines_dir),
        destination=destination,
        dataset_name=dataset_name,
    )
    result = pipeline.run(cwe_source())
    if not getattr(result, "loads_ids", None):
        raise RuntimeError("CWE snapshot ingest completed without a load ID")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Load CWE into file landing")
    parser.add_argument("--landing-url", default="data_lake/landing")
    parser.add_argument("--dataset-name", default="cwe")
    parser.add_argument("--pipelines-dir", type=Path, default=Path("data_lake/dlt"))
    arguments = parser.parse_args()
    run_ingest(
        destination=dlt.destinations.filesystem(
            bucket_url=arguments.landing_url,
            layout=(
                "{table_name}/load_date={YYYY}-{MM}-{DD}/"
                "load_id={load_id}/{file_id}.{ext}"
            ),
        ),
        dataset_name=arguments.dataset_name,
        pipelines_dir=arguments.pipelines_dir,
    )


if __name__ == "__main__":
    main()
