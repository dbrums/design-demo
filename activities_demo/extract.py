"""Run the deployed Activities dlt source against a developer-local data lake."""

import argparse
import json
from pathlib import Path

from support.common.ingestion import run_ingest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-lake", type=Path, required=True)
    args = parser.parse_args()
    load = run_ingest(
        ingest_callable="support.activities.ingest:run_ingest",
        landing_url=str(args.data_lake / "landing"),
        pipelines_dir=args.data_lake / "dlt",
        dataset_name="activities",
    )
    print(json.dumps(load))


if __name__ == "__main__":
    main()
