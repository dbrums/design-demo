from typing import Any

import dlt
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import RESTAPIConfig


@dlt.source(name="cwe_rest_api")
def cwe_rest_api_source() -> Any:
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


def run_pipeline(database_path: str) -> None:
    pipeline = dlt.pipeline(
        pipeline_name="cwe",
        destination=dlt.destinations.duckdb(database_path),
        dataset_name="landing",
    )

    pipeline.run(cwe_rest_api_source())
