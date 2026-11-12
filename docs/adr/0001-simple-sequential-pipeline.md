# ADR 0001: Use a simple sequential pipeline

## Status

Accepted.

## Decision

The pipeline appends immutable source loads to Oracle, uses DuckDB and dbt as a
rebuildable transformation workspace, and transactionally replaces the Oracle
reporting tables.

Airflow is the workflow control plane. The POC does not maintain its own source or
release state machines, custom load manifests, activation pointers, or automatic
rollback. Only one DAG run transforms and publishes a pipeline at a time.

Oracle landing is the durable artifact. dlt's `_dlt_load_id` and `_dlt_loads` metadata
distinguish completed packages from partial loads. dbt selects completed landing data
and materializes it locally in DuckDB.

## Consequences

The implementation is small and the pipeline-specific dlt and dbt code remain ordinary.
Oracle destination construction and reporting publication are reusable across
pipelines. DuckDB can be deleted and rebuilt from Oracle.

Landing history grows until a retention policy removes it. dbt owns the interpretation
of append, current-snapshot, merge, and deletion semantics. Reporting releases cannot
be selected or rolled back; those capabilities may be added later if production
evidence justifies their operational cost.
