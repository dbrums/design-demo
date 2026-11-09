# CWE reporting dbt project

This project transforms the `raw` tables produced by
`support.cwe.ingest:run_ingest` into the `reporting` schema. The
`cwe_reporting` selector builds and tests the complete reporting product.

From the repository root, use `make dbt-parse`, `make dbt-run`, and
`make dbt-test`. `DUCKDB_PATH` selects the DuckDB file.
