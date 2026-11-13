# CWE reporting dbt project

This project reads append-only CWE snapshots directly from dlt's gzip JSONL filesystem
destination. `DLT_LANDING_PATH` identifies the `cwe` dataset directory on local storage,
NFS, or an S3-compatible object store.

Landing files use Hive-style `load_date` and `load_id` partitions. Airflow passes the
completed load to dbt through the `load_date` and `load_id` variables. Staging models
compile them into literal partition predicates, materialize the snapshot in DuckDB,
and then build the `reporting` schema. When variables are absent, the `selected_load`
macro queries dlt's flat `_dlt_loads` markers and selects the newest completed load.
The `cwe_reporting` selector builds and tests the complete product.

`weakness_by_abstraction.py` demonstrates a local dbt Python model: dbt passes the
`stg_weakness` relation to Pandas, Pandas builds the summary DataFrame, and dbt-duckdb
materializes the returned DataFrame as a reporting table.

From the repository root, use `make dbt-parse`, `make dbt-run`, and `make dbt-test`.
`DUCKDB_PATH` selects the DuckDB file; `CWE_LANDING_PATH` can override the dbt source
location independently of the default local landing path.
