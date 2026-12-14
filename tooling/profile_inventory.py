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


def write_report(path: Path, title: str, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    ProfileReport(data, title=title, progress_bar=False).to_file(path)
    print(f"{path} ({len(data):,} rows)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate profiling reports")
    parser.add_argument("--database", type=Path, default=DATA_LAKE / "inventory.duckdb")
    parser.add_argument(
        "--landing-path", type=Path, default=DATA_LAKE / "landing/inventory"
    )
    parser.add_argument(
        "--output-dir", type=Path, default=DATA_LAKE / "profiling/inventory"
    )
    parser.add_argument("--jsonl", type=Path, help="Profile a prepared JSONL sample")
    parser.add_argument(
        "--relation", help="Profile a relation from the DuckDB database"
    )
    args = parser.parse_args()

    if args.relation:
        with duckdb.connect(str(args.database), read_only=True) as connection:
            sample = connection.table(args.relation).df()
        name = args.relation.rsplit(".", 1)[-1]
        write_report(args.output_dir / f"{name}.html", args.relation, sample)
        return

    if args.jsonl:
        with duckdb.connect() as connection:
            relation = connection.read_json(str(args.jsonl))
            columns = []
            for name, data_type in zip(relation.columns, relation.types, strict=True):
                column = duckdb.ColumnExpression(name)
                if data_type == duckdb.sqltypes.UUID:
                    column = column.cast("VARCHAR").alias(name)
                columns.append(column)
            sample = relation.select(*columns).df()
        write_report(
            args.output_dir / f"{args.jsonl.stem}.html", args.jsonl.stem, sample
        )
        return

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
    for name, title, data in (
        ("landed-events", "Inventory landed events", events),
        ("current-stock", "Inventory current stock", stock),
    ):
        write_report(args.output_dir / f"{name}.html", title, data)


if __name__ == "__main__":
    main()
