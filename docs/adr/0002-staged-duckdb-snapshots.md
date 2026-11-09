# ADR 0002: Staged DuckDB snapshots for durable Class C ingestion

## Status

Accepted for the POC.

## Context

Pipeline developers must be able to write ordinary dlt-to-DuckDB code without
knowing about Oracle backup, recovery, controls, or promotion. Every dlt setting
supported by the DuckDB destination must remain authoritative, including write
dispositions, merge strategies and keys, nesting, schema contracts, incremental
state, and resource transformations.

ADR 0001 extracted records to JSONL and later reconstructed new dlt resources.
That replay boundary necessarily substituted common-code settings for some
developer settings and could not promise equivalent dlt behavior.

Oracle is the currently available durable store. Enterprise NAS/NFS or an
on-premises S3-compatible object store may replace it later.

## Decision

Common code treats the pipeline-specific dlt entrypoint as a black box whose
only data target is a supplied DuckDB path. For each batch, common code:

1. creates an isolated candidate beside the accepted source database;
2. seeds it and the native dlt pipeline directory from the accepted state so
   append, merge, and incremental sources see their prior state;
3. invokes the developer's native dlt entrypoint against the candidate;
4. closes and checkpoints the candidate;
5. archives the native dlt pipeline directory and creates a manifest containing
   identity, source version, table counts, sizes, and SHA-256 checksums;
6. commits the candidate DuckDB, dlt state archive, and manifest to the durable
   store;
7. records the source as captured;
8. promotes the candidate database and dlt state to their accepted local paths;
   and
9. records the batch as loaded and accepted.

The candidate is never reconstructed from records by common code. On a retry
after durable commit, common code restores the committed DuckDB snapshot and
native dlt state and promotes them without rereading the source. File promotion
uses atomic renames, but the two-file pair is not transactional; acceptance
occurs only after both checksums validate, and retry reconciles a partial
promotion from the durable copy.

The existing `DurableBatchStore` boundary remains. Oracle stores the snapshot
as a chunked BLOB for the POC; another backend may store the same file directly.

## Accepted durability window

There is an explicit durability window from the beginning of source extraction
until the complete candidate DuckDB is committed to Oracle. During that window,
the source may have been read while the only copy of the candidate and dlt work
files is on local disk. A process, machine, or disk failure can therefore require
rereading the source. If the source changes before the retry, the exact attempted
batch may be unrecoverable.

This is a conscious POC tradeoff. It provides complete dlt configuration fidelity
and a simple snapshot recovery artifact, but it is not yet a zero-loss Class C
capture boundary.

## Path to native dlt package journaling

The strict Class C successor adds an in-flight durable journal without changing
the developer contract:

1. dlt extracts into its native package and pipeline state;
2. common code commits that native bundle before destination loading;
3. dlt loads the exact package into the candidate DuckDB;
4. common code commits the completed DuckDB snapshot; and
5. the temporary native-package journal is deleted or retained for audit.

Recovery can then restore the prior accepted DuckDB snapshot and replay the
native dlt package with the pinned dlt version. Common code still does not parse
records or synthesize resource hints. This closes the extraction-to-backup
window but requires phase-aware dlt orchestration and package compatibility
testing.

## Path to NAS/NFS or on-premises object storage

`DurableBatchStore` can gain another backend while pipeline code remains
unchanged.

- Enterprise NAS/NFS may provide copy-on-write clones, atomic renames, and
  filesystem snapshots, reducing the cost of creating candidate databases.
- An on-premises S3-compatible store can retain immutable DuckDB snapshots,
  manifests, and native dlt packages without Oracle BLOB overhead.
- Snapshot retention can later evolve to periodic full DuckDB checkpoints plus
  ordered native dlt packages for high-frequency incremental pipelines.

Oracle remains the final reporting layer regardless of the durable raw backend.

## Consequences

- All dlt semantics are applied by dlt's real DuckDB destination.
- Direct development and orchestrated ingestion call the same entrypoint.
- A retry after snapshot commit never rereads the source.
- Append and merge require seeding the candidate from the accepted database.
- Each accepted batch currently stores a complete DuckDB snapshot and native
  dlt state archive.
- Oracle storage and transfer costs grow with database size and retained history.
- Automatic retention is intentionally deferred until cleanup can guarantee that
  the active Class C recovery point remains protected.
- The accepted durability window must remain visible in operational documentation
  until native package journaling or already-durable candidate storage closes it.
