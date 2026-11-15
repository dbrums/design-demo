# Plan: expand the shared Oracle publisher

Status: proposed; only transactional `replace` is implemented today. This replaces
the former pipeline-recovery implementation plan. Its Phase 1 changes were reverted.

The [review follow-up plan](pipeline-review-follow-up.md) covers the preceding load
selection fix, freshness/build/docs separation, and per-task retry overrides. Complete
its publication retry override before onboarding append pipelines.

## Scope

Keep the established three-stage pattern:

```text
dlt -> filesystem/S3-compatible landing -> dbt in DuckDB -> target warehouse
```

Each pipeline owns its dlt ingest script, dbt project, and Airflow DAG. Common code
provides small orchestration helpers and a shared publisher. Do not introduce a
pipeline framework, custom dlt subclasses, generic selection resolver, capability
matrix, retry state machine, or new restrictions on dbt materializations.

Append-only landing, transform retry/replay procedures, and coordination of DuckDB
writers are authoring/operational policies. Publish-only replay continues to use the
[recovery runbook](../operations/pipeline-recovery.md); no generation guard,
publication package, control table, or run receipt is planned.

This work extends the existing Oracle implementation. Do not introduce a warehouse
adapter hierarchy before there is a second concrete warehouse requirement.

## Existing behavior to preserve

`airflow/dags/support/common/reporting.py` reads `meta.publish` from retained dbt
artifacts, selects successful opted-in models, checks existing Oracle tables/columns,
and replaces their data in one transaction. It already streams DuckDB rows with
`fetchmany()` and sends bounded batches through `executemany()`; reuse that code.
The publisher performs no DDL. CWE remains on `replace` without configuration changes.

## 1. Extend the existing publication metadata

Keep `enabled`, `destination`, and `strategy`. Add only the settings needed for merge:

```yaml
config:
  meta:
    publish:
      enabled: true
      destination: oracle
      strategy: merge
      unique_key: [customer_id]       # composite keys are allowed
      update_columns: [name, status] # optional; defaults to non-key source columns
      staging_table: customer_stage  # pre-created Oracle temporary table
```

- `replace`: existing delete/insert behavior; no merge settings required.
- `append`: insert the supplied rows; no keys or staging table required.
- `merge`: match on `unique_key`, insert missing keys, and update the declared
  non-key columns. Omitted target keys remain untouched. An explicit empty
  `update_columns` list means insert missing keys without updating matches.

Insert the model's published columns; preserve existing target values for columns
excluded from updates. Target-only columns retain their defaults/current behavior.
Reject unknown strategies, unsafe identifiers, absent merge settings, unknown
columns, and attempts to update merge keys with clear model-specific errors.

Keep configuration parsing in the current module and extend its small model data
structure. Use ordinary functions for the three strategies, not a plugin registry.

## 2. Retain replace and add straightforward append

- Share the bounded source reader and Oracle insert/bind code between strategies.
- `replace` still uses transactional `DELETE`, not runtime `TRUNCATE` or table swaps.
- `append` performs inserts only. Duplicate-key errors fail the transaction; do not
  silently skip records or claim append is idempotent.
- Preserve empty-input behavior explicitly: replace empties the selected table;
  append and merge make no target changes. Pipelines use dbt tests if empty output
  should instead prevent publication.

The supplied relation is the publication input, not an instruction to discover a
delta. An incremental dbt table often contains all accumulated rows. For append,
the project must expose just the intended batch in a publication model, using its
own SQL/vars/state. Do not add watermarks, arbitrary SQL filters, or source-history
discovery to the publisher.

## 3. Implement set-based Oracle merge

Load a pre-created Oracle global temporary staging table in bounded batches, then
execute one set-based `MERGE` per model. Do not execute a network round trip or a
separate merge statement for every row.

Use session-private staging data with `ON COMMIT DELETE ROWS`. A fresh publication
connection stages and merges in the same transaction; commit/rollback ends that
attempt's staging lifetime. These tables are temporary transfer buffers, not
publication control/audit tables. Their definitions must be deployed separately.
See [Oracle temporary tables](https://docs.oracle.com/en/database/oracle/oracle-database/19/admin/managing-tables.html).

Give each selected merge model a distinct staging table within the publication and
reject duplicate staging-table assignments before writes. `ON COMMIT DELETE ROWS`
does not clear data between models when they share one commit. Validate that staging
objects are transaction-scoped global temporary tables, not permanent tables or
session-scoped tables. Separate publication sessions can use the same definitions
because their staged data is private.

Before target DML:

- Validate all selected target/staging tables and required columns/types.
- Require unique, non-null incoming merge keys; check the staged values so Oracle
  conversion and comparison semantics are included. Project dbt tests remain the
  primary place for broader business-data quality checks.
- Require a target primary/unique key constraint on the configured merge keys.
  Deployment owns constraints and indexes; the publisher checks the key is usable.
  This is our integrity policy, not a prerequisite of Oracle's MERGE syntax.

Keep keys out of the update assignment list. Merge is source-wins for supplied
columns, not a version-aware conflict resolver. An older batch can overwrite newer
values, so chronological processing or project-specific SQL is an operational/model
concern. Oracle's rules are documented in [MERGE](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/MERGE.html).

Do not implement delete-missing synchronization, tombstone processing, or arbitrary
merge predicates in this first expansion. Missing rows do not imply deletions.

## 4. Keep schema preparation separate

Deploy staging tables, key constraints, and indexes through reviewed DDL/migrations;
the publisher never creates, alters, drops, or truncates tables at runtime. Extend
`reporting_ddl.py` only as needed to generate reviewable staging/key definitions;
do not build a schema migration engine.

Merge keys need suitable scalar types and indexes. The current CWE DDL and generic
DDL generator use CLOB for text, including IDs. Do not silently cast/truncate those
columns for joins: a pipeline adopting merge must deploy appropriate key columns
(for example, bounded VARCHAR2 or NUMBER) first. CLOB remains suitable for non-key
payloads. See [Oracle LOB restrictions](https://docs.oracle.com/en/database/oracle/oracle-database/19/adlob/working-with-LOBs.html).

Keep CWE's schema and replace strategy unchanged. Exercise merge with a separate
representative fixture rather than altering CWE merely to demonstrate the feature.

## 5. Transactions, retries, and scale

- Keep one Oracle transaction for the selected models, including mixed strategies.
  Commit once; roll back on any pre-commit failure. Do not enable autocommit,
  per-batch commits, or partial-success batch handling.
  This is the product-atomicity default, not a universal scaling requirement.
- Preserve bounded fetching and batch inserts, and tune bind types/sizes for nulls,
  long text/CLOBs, numbers, and dates. Row limits are not byte limits: benchmark
  realistic row widths. Avoid collecting a whole dataset in Python.
- Log strategy, relation/target, input rows, affected rows where available, and
  duration through normal Airflow task logs. Keep the small per-table return value;
  define it as input rows processed, not final target size. Do not invent separate
  insert/update counts if the driver supplies only an aggregate.
- Avoid whole-target row counts for append/merge. Preserve replace's count check
  initially; evaluate its cost with representative datasets.
- Keep alphabetical execution for today's independent tables. If onboarding requires
  foreign-key-related tables, add simple explicit ordering: delete replacement rows
  child-first and insert/upsert parent-first. Do not infer a dependency framework.
- Benchmark staging load and merge separately, including target indexing and Oracle
  undo/redo/temp-space needs. Batching limits client memory, not transaction size.
  Consider direct-path/bulk-loading alternatives only if measured results warrant
  their additional deployment and transaction constraints.

Use the installed driver/database versions when implementing and testing. The
[python-oracledb batch guide](https://python-oracledb.readthedocs.io/en/latest/user_guide/batch_statement.html)
and [transaction guide](https://python-oracledb.readthedocs.io/en/latest/user_guide/txn_management.html)
are implementation references, not assumptions that every newest API is installed.

Retry policy remains in the DAG/runbook, not in a new publisher policy engine:

- Replace can reapply unchanged input to restore the same table data.
- Deterministic merge can reapply unchanged input under the target's key constraints;
  triggers or other side effects require project-specific assessment.
- Plain append can duplicate rows after a successful commit whose acknowledgment
  was lost. A uniqueness violation is not automatically a successful retry. Until
  a concrete pipeline supplies a tested deduplication/recovery procedure, disable
  automatic publication retries for append and reconcile uncertain outcomes manually.
  The current common chain inherits DAG retry settings; configure those deliberately.
  Add the review plan's native per-task override before append onboarding. A mixed
  publication containing a non-idempotent append has the same retry limitation.

## Delivery and verification

1. Extend metadata parsing and dispatch; retain existing replace tests and behavior.
2. Add append and shared batch/bind handling with focused unit tests.
3. Add staging DDL support, keyed set-based merge, and real Oracle integration tests.
4. Benchmark representative large/wide datasets; document configuration examples,
   schema preparation, delta-model examples, and per-strategy recovery guidance.

Acceptance tests cover insert/update/preserved rows, composite keys, limited/empty
update lists, null/duplicate keys, Oracle key-type mismatches, empty input, multi-batch
streaming, and mixed-strategy rollback. Include readable dbt views as publication
sources rather than unnecessarily restricting inputs to table materializations;
their dependencies must remain unchanged during publication, per operational policy.
Snapshots/SCD2 can feed publication through normal dbt model references.

Use Oracle integration tests for staging isolation/cleanup, constraints, CLOB payloads,
and rollback across multiple tables. Test repeated replace/merge with unchanged input,
and demonstrate append duplication when replayed after a simulated lost commit
acknowledgment. Do not describe a commit error as proof that nothing was committed.
No new strategy ships based only on mocked Oracle SQL tests.
Include rejection of duplicate staging-table assignments and isolation between
sessions using the same temporary table definition.

## Deferred until there is a concrete requirement

Partition replacement, delete-missing synchronization, version-aware merge, keyed
append deduplication/batch replacement, direct-path loading, per-table commits,
independent historical publication snapshots, and additional warehouse backends.
Add these as targeted publisher features when needed, not a generic replay framework.
