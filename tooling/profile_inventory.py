# /// script
# requires-python = ">=3.13,<3.15"
# dependencies = [
#     "duckdb==1.5.5",
#     "fg-data-profiling==4.20.0",
# ]
# ///

import argparse
from pathlib import Path

import duckdb
from data_profiling import ProfileReport

DATA_LAKE = Path(__file__).resolve().parents[1] / "data_lake"


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate inventory profiling reports")
    parser.add_argument("--database", type=Path, default=DATA_LAKE / "inventory.duckdb")
    parser.add_argument(
        "--landing-path", type=Path, default=DATA_LAKE / "landing/inventory"
    )
    parser.add_argument(
        "--output-dir", type=Path, default=DATA_LAKE / "profiling/inventory"
    )
    args = parser.parse_args()

    with duckdb.connect(str(args.database), read_only=True) as connection:
        stock = connection.sql(
            "select * from reporting.rpt_inventory_current_stock"
        ).df()
        events = connection.execute(
            """
            select *
            from read_json_auto(?, hive_partitioning=true, union_by_name=true)
            where cast(load_id as varchar) in (
                select cast(load_id as varchar)
                from read_json_auto(?, union_by_name=true)
                where status = 0
            )
            """,
            [
                str(args.landing_path / "events/load_date=*/load_id=*/*.jsonl*"),
                str(args.landing_path / "_dlt_loads/*.jsonl*"),
            ],
        ).df()

    events = events.drop(
        columns=["load_date", "load_id", "_dlt_load_id", "_dlt_id"], errors="ignore"
    )
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for name, title, data in (
        ("landed-events", "Inventory landed events", events),
        ("current-stock", "Inventory current stock", stock),
    ):
        path = args.output_dir / f"{name}.html"
        ProfileReport(data, title=title, progress_bar=False).to_file(path)
        print(f"{path} ({len(data):,} rows)")


if __name__ == "__main__":
    main()
