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


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Profile the local Activities staging table."
    )
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()

    relation = "staging.stg_activities"
    with duckdb.connect(str(args.database), read_only=True) as connection:
        sample = connection.table(relation).df()

    # fg-data-profiling assigns 64-bit correlation bins back into the column.
    sample["zone"] = sample["zone"].astype("Int64")

    args.output_dir.mkdir(parents=True, exist_ok=True)
    report = args.output_dir / "stg_activities.html"
    ProfileReport(sample, title=relation, progress_bar=False).to_file(report)
    print(f"{report} ({len(sample):,} rows)")


if __name__ == "__main__":
    main()
