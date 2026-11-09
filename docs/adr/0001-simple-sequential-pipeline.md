# ADR 0001: Use a simple sequential pipeline

## Status

Accepted.

## Decision

The pipeline runs dlt directly against one persistent DuckDB, backs up the complete
database to Oracle, runs dbt against that database, and transactionally replaces the
Oracle reporting tables.

Airflow is the workflow control plane. The POC does not maintain its own source or
release state machines, immutable local releases, manifests, activation pointers, or
automatic rollback. Only one DAG run writes a pipeline's DuckDB at a time.

The complete DuckDB is the durable artifact. It includes dlt's destination state and
schemas. Local dlt working files are not separately archived.

## Consequences

The implementation is small and the pipeline-specific dlt and dbt code remain ordinary.
Oracle backup and reporting publication are reusable across pipelines.

There is a durability window between source extraction and completion of the Oracle
backup. Reporting releases cannot be selected or rolled back. Those capabilities may be
added later if production evidence justifies their operational cost.
