# CWE reporting dbt project

This project reads append-only CWE snapshots from the attached Oracle `landing`
schema. The ephemeral `current_cwe_load` model selects the newest completed dlt load
for source validation and staging without creating a physical selector table. The
staging models materialize that snapshot in DuckDB before building the `reporting`
schema. The `cwe_reporting` selector builds and tests the complete product.

`weakness_by_abstraction.py` demonstrates a local dbt Python model: dbt passes
the `stg_weakness` relation to Pandas, Pandas builds the summary DataFrame, and
dbt-duckdb materializes the returned DataFrame as a reporting table.

From the repository root, use `make dbt-parse`, `make dbt-run`, and
`make dbt-test`. `DUCKDB_PATH` selects the DuckDB file.
