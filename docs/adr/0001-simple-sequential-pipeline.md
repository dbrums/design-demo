# ADR 0001: Use a simple sequential filesystem-backed pipeline

## Status

Accepted.

## Decision

The pipeline writes dlt resource records to a filesystem destination, uses DuckDB and
dbt as a rebuildable transformation workspace, and transactionally replaces the
Oracle reporting tables.

The filesystem is the durable landing layer. It is addressed by configuration and may
be a local directory, an NFS mount, or an S3-compatible object store. Oracle is not a
landing store and is used only for reporting publication.

Airflow is the workflow control plane. The POC does not maintain its own source or
release state machines, custom manifests, activation pointers, or automatic rollback.
Only one DAG run transforms and publishes a pipeline at a time.

dlt's `_dlt_load_id` fields and filesystem `_dlt_loads` markers distinguish completed
packages from partial loads. dbt reads the landing files as external sources, selects
completed data, and materializes staging and reporting tables locally in DuckDB.
Files are partitioned by the UTC load date and load ID so DuckDB can prune unrelated
Hive partitions. Airflow passes the completed load keys into dbt, which compiles them
as literal predicates. Direct dbt runs fall back to the newest completed dlt marker.

Plain-file landing is append-oriented. Source snapshot selection, deduplication, merge,
and deletion semantics belong in dbt staging. A future pipeline may use Delta or
Iceberg when transactional landing-table behavior is justified.

## Consequences

The implementation is small and the pipeline-specific dlt and dbt code remain
ordinary. Changing from local storage to NFS requires only a path change; moving to
S3-compatible storage additionally requires storage credentials and DuckDB S3
configuration.

DuckDB can be deleted and rebuilt from landing. Landing history grows until a retention
policy removes it. The local filesystem is not resilient to host loss and should be
backed up until NFS is available.

Oracle-specific common code is limited to reporting publication and reviewed DDL
generation. Reporting releases cannot be selected or rolled back; those capabilities
may be added later if production evidence justifies their operational cost.
