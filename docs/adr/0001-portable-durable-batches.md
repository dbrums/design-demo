# ADR 0001: Portable durable batches for Class C sources

## Status

Superseded by ADR 0002. Reconstructing dlt resources from portable JSONL could
not preserve every source and destination configuration.

## Context

Class C sources cannot be reconstructed safely from the source after their data
changes or disappears. Pipeline developers should nevertheless write ordinary
dlt sources without implementing Oracle loading, checkpoints, recovery, or
DuckDB replay for every pipeline.

Oracle is the currently available durable store. Enterprise NAS/NFS or an
on-premises S3-compatible object store may replace it later.

## Decision

Common code owns the Class C lifecycle and stores a portable, immutable batch
artifact before loading DuckDB. The artifact consists of dlt-produced compressed
JSONL files plus a manifest containing source identity, batch identity, dlt
version, resource counts, checksums, and the optional source version.

The durable-storage boundary is the `DurableBatchStore` protocol. The initial
`OracleBatchStore` stores the same logical files in generic
`landing.source_batch` and `landing.source_batch_file` tables. A committed
manifest is the visibility boundary. Control state advances only after that
commit.

On the normal path, the same temporary artifact is loaded into DuckDB after the
Oracle commit and is then deleted. Oracle materialization is a recovery path,
not a second normal-path spool. Transfers and publication operate in bounded
chunks or row batches. Oracle BLOB transfers align their configured target to
the database-reported LOB chunk size. Reporting publication is constrained by
both row count and estimated encoded bytes, and dlt rotates artifact files at a
configured size target.

Pipeline-specific code owns only its dlt source, dbt project, and declarative
Airflow DAG specification. Source-specific data-quality rules belong in dbt.
Common code owns capture, restore, checkpoints, releases, publication, and
activation.

## Consequences

- Adding a source does not require Oracle or DuckDB code.
- A retry after durable commit replays Oracle without rereading the source.
- The normal path writes the temporary artifact once; a second disk write
  occurs only when recovery must materialize the Oracle copy.
- A direct development runner may load the source and run dbt solely in DuckDB,
  but it provides none of the production durability or promotion guarantees.
- Oracle stores files as BLOBs, which is acceptable for this POC but less
  efficient than object storage.
- A future NAS or S3 backend can implement `DurableBatchStore` without changing
  pipeline code or the artifact format.
