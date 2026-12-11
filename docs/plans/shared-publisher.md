# Shared Oracle publisher

Status: implemented with transactional `replace`, `append`, and direct batched
`merge`. The follow-up review superseded the original temporary-staging proposal.
No staging tables/settings/DDL are used. CWE remains on replace, unchanged.

The [review follow-up plan](pipeline-review-follow-up.md) covers the preceding load
selection fix, freshness/build separation, docs removal, and per-task retry overrides.
Its native publication retry override is available for append pipelines.

## Scope

Keep the established three-stage pattern:

```text
dlt -> filesystem/S3-compatible landing -> dbt in DuckDB -> target warehouse
```

Each pipeline owns its dlt ingest script, dbt project, and Airflow DAG. Common code
provides small orchestration helpers and a shared publisher. Do not introduce a
pipeline framework, custom dlt subclasses, generic selection resolver, capability
matrix, retry state machine, or new restrictions on dbt materializations.

Append-only landing, transform replay, and coordination of DuckDB writers follow the
[recovery runbook](../operations/pipeline-recovery.md). Oracle stores model-level
watermarks and append-batch receipts for opted-in publications. Airflow retains
execution history and dbt artifacts.

This work extends the existing Oracle implementation. Do not introduce a warehouse
adapter hierarchy before there is a second concrete warehouse requirement.

## Existing behavior preserved

`airflow/dags/support/common/reporting.py` reads `meta.publish` from retained dbt
artifacts, selects successful opted-in models, checks existing Oracle tables/columns,
and publishes their data in one transaction. It streams DuckDB rows with
`fetchmany()` and sends bounded batches through `executemany()`; reuse that code.
The publisher performs no DDL. CWE remains on `replace` without configuration changes.
It inspects only opted-in source relations, not every table/view in their schemas.
Native dbt artifact structure is trusted; file/JSON errors propagate unchanged.

## 1. Publication metadata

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
```

- `replace`: existing delete/insert behavior; no merge settings required.
- `append`: insert the supplied rows; no merge keys required.
- `merge`: match on `unique_key`, insert missing keys, and update the declared
  non-key columns. Omitted target keys remain untouched. An explicit empty
  `update_columns` list means insert missing keys without updating matches.

Insert the model's published columns; preserve existing target values for columns
excluded from updates. Target-only columns retain their defaults/current behavior.
Unknown strategies/settings, unsafe identifiers, missing/duplicate/unknown merge
columns, and attempts to update merge keys fail explicitly. Column settings are
lists; selected model aliases must name distinct Oracle targets. Tables and readable
views can be publication inputs; the generic DDL generator still lists base tables.

Keep configuration parsing in the current module and extend its small model data
structure. Use ordinary functions for the three strategies, not a plugin registry.

## 2. Replace and straightforward append

- Share the bounded source reader and Oracle insert/bind code between strategies.
- `replace` still uses transactional `DELETE`, not runtime `TRUNCATE` or table swaps.
- `append` inserts the supplied batch. Data-table constraint errors fail the
  transaction. An existing batch receipt skips that target's insert.
- Preserve empty-input behavior explicitly: replace empties the selected table;
  append and merge make no target changes. Pipelines use dbt tests if empty output
  should instead prevent publication.

The supplied relation is the publication input, not an instruction to discover a
delta. An incremental dbt table often contains all accumulated rows. For append,
the project must expose just the intended batch in a publication model, using its
own SQL, variables, and upstream state. For merge, `use_watermark: true` restricts
the read to rows with `_last_updated_at` after Oracle's checkpoint. The publisher
advances the checkpoint with the data and leaves source-history selection to dbt.

For example, an append publication view can expose a single project-owned batch:

```sql
{{ config(materialized='view', meta={'publish': {
    'enabled': true, 'destination': 'oracle', 'strategy': 'append',
    'append_batch_id': var('publication_batch_id')
}}) }}

select event_id, occurred_at, payload
from {{ ref('event_history') }}
where source_load_id = '{{ var("publication_load_id") }}'
```

Apply the project's SQL escaping and selection conventions. Supply the same stable
`publication_batch_id` and original input selection when rebuilding the batch. The
ID must be a non-blank string of at most 256 characters, unique per target for
each logical output batch. One source file is a suitable ID only when it maps to
one reproducible output batch. Record exact input selections for multi-source
replay, and rebuild each original output batch separately to avoid overlaps.

Fresh Oracle volumes provision `reporting.publication_append_receipts`. For an
existing local volume, run the migration once from the repository root.

```bash
docker compose exec -T oracle sqlplus -s "/ as sysdba" \
  < oracle/migrations/007_create_publication_append_receipts.sql
```

The unique key on `(target_name, batch_id)` serializes concurrent publications of
the same batch. The receipt and inserts commit together, including for an empty
batch. An already committed receipt returns zero input rows for that target.

## 3. Direct batched Oracle merge

Stream bounded batches from DuckDB and call `executemany()` with a bound statement:

```sql
MERGE INTO customer t
USING (SELECT :1 AS customer_id, :2 AS name FROM dual) s
ON (t.customer_id = s.customer_id)
WHEN MATCHED THEN UPDATE SET t.name = s.name
WHEN NOT MATCHED THEN INSERT (customer_id, name)
VALUES (s.customer_id, s.name)
```

This batches client DML calls, but Oracle executes the merge per parameter set. It
is not one set-based merge over the entire dataset. No staging objects are required.

Before target DML:

- Describe each selected source and its published target columns. A zero-row Oracle
  query validates target object/column availability and supplies native driver bind
  types; missing objects/columns raise native database errors. No type-name mapping,
  data dictionary queries, or separate compatibility matrix are maintained.
- Require valid merge-column names and unique, non-null incoming keys. These checks
  scan DuckDB, including empty string/byte keys that become null in Oracle. They
  remain publisher safeguards; a target constraint alone cannot reject successive
  incoming merges of the same key. Broader business-data quality remains in dbt.

### Deployment/model contract

The publisher assumes these conditions are established by reviewed DDL, dbt models,
and pipeline-specific deployment/integration tests, not revalidated on every run:

- Target tables already exist and their columns accept the model's values. Types,
  lengths, numeric precision/scale, and timestamp precision must preserve the
  intended values, especially keys. Avoid implicit casts or rounding in merge keys.
- An enabled, validated primary/unique constraint exactly covers the declared merge
  keys, with appropriate indexes. This remains our integrity policy, not a runtime
  publisher check or a prerequisite of Oracle's MERGE syntax.
- Key equality agrees between DuckDB and Oracle: normalize keys in dbt and choose
  matching target comparison/collation/session semantics. Binary string comparisons
  are the simplest convention. For example, a case-insensitive target can collapse
  `A` and `a` even if DuckDB's duplicate check treats them as distinct.
- Replacement targets are controlled: no concurrent replacement writers or unexpected
  row-changing triggers. The publisher does not reconcile final table row counts.

There is no hardcoded key-type whitelist. Compatible DATE, RAW, TIMESTAMP, numeric,
and string keys are covered by integration tests; other combinations are a pipeline
author's responsibility to verify. Incorrect precision or equality rules can cause
incorrect matches or silent value loss, not just a clean SQL exception. Merely passing
runtime preflight is not proof that deployment satisfies this contract.

A DuckDB read transaction keeps internal relations consistent across key checks and
transfer. External-file dependencies remain subject to operational coordination;
this is not an immutable snapshot or a framework-level writer lock.

Keep keys out of the update assignment list. Merge is source-wins for supplied
columns, not a version-aware conflict resolver. An older batch can overwrite newer
values, so chronological processing or project-specific SQL is an operational/model
concern. Oracle's rules are documented in [MERGE](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/MERGE.html).

Do not implement delete-missing synchronization, tombstone processing, or arbitrary
merge predicates in this first expansion. Missing rows do not imply deletions.

## 4. Keep schema preparation separate

Deploy target tables, key constraints, and indexes through reviewed DDL/migrations;
the publisher never creates, alters, drops, or truncates tables at runtime.
`reporting_ddl.py` still generates reviewable base-table DDL; there is no schema
migration engine or staging/key-generation extension in this implementation.

Merge keys need suitable scalar types and indexes. The current CWE DDL and generic
DDL generator use CLOB for text, including IDs. Do not silently cast/truncate those
columns for joins: a pipeline adopting merge must deploy appropriate key columns
(for example, bounded VARCHAR2 or NUMBER) first. CLOB remains suitable for non-key
payloads. See [Oracle LOB restrictions](https://docs.oracle.com/en/database/oracle/oracle-database/19/adlob/working-with-LOBs.html).

Keep CWE's schema and replace strategy unchanged. Exercise merge with a separate
representative fixture rather than altering CWE merely to demonstrate the feature.

For a string merge key, deployment DDL might be:

```sql
CREATE TABLE customer (
    customer_id VARCHAR2(128) PRIMARY KEY,
    name CLOB,
    status VARCHAR2(30)
);
```

## 5. Transactions, retries, and scale

- Keep one Oracle transaction for the selected models, including mixed strategies.
  Commit once; roll back on any pre-commit failure. Do not enable autocommit,
  per-batch commits, or partial-success batch handling.
  This is the product-atomicity default, not a universal scaling requirement.
- Preserve bounded fetching and batch inserts, and tune bind types/sizes for nulls,
  long text/CLOBs, numbers, and dates. Row limits are not byte limits: benchmark
  realistic row widths. Avoid collecting a whole dataset in Python.
- Bind types come directly from `cursor.description`, including when the first batch
  contains only null values. Merge LOB payloads use explicit temporary LOB objects: driver 26.1
  no longer converts strings automatically for CLOB binds in SELECT expressions.
  This adds LOB transfer round trips/temp space, not staging tables. LOB objects and
  Python input are retained in bounded batches. See the
  [driver issue](https://github.com/oracle/python-oracledb/issues/618) and
  [LOB guide](https://python-oracledb.readthedocs.io/en/stable/user_guide/lob_data.html).
- Log strategy, relation/target, input rows, affected rows where available, and
  duration through normal Airflow task logs. Keep the small per-table return value;
  define it as input rows processed, not final target size. Do not invent separate
  insert/update counts if the driver supplies only an aggregate.
- Do not count/reconcile the whole target after any strategy, including replace.
  Successful batched DML and commit define publication success. Perform any required
  reconciliation separately; the return value always means input rows processed.
- Keep alphabetical execution for today's independent tables. If onboarding requires
  foreign-key-related tables, add simple explicit ordering: delete replacement rows
  child-first and insert/upsert parent-first. Do not infer a dependency framework.
- Benchmark transfer/merge, including target indexing and Oracle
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
- Receipt-backed append can retry the same reproducible output batch after an
  uncertain commit. A receipt for another batch has no effect on it.
- Plain append can duplicate rows after a successful commit whose acknowledgment
  was lost. A uniqueness violation is not automatically a successful retry. Until
  a concrete pipeline supplies a tested deduplication/recovery procedure, disable
  automatic publication retries for append and reconcile uncertain outcomes manually.
  Configure native per-task retries deliberately. A mixed
  publication containing a non-idempotent append has the same retry limitation.

Keep the handles returned by the keyword-argument `build_pipeline(...)` call as
`tasks`, then configure publication inside the DAG definition:

```python
tasks["publish"].retries = 0
```

## Verification

`make test-publisher` runs opt-in real Oracle integration tests using local `.env`
credentials. Start local Oracle first. Tests create/drop UUID-prefixed scratch
tables only; existing CWE tables are untouched. Default tests skip Oracle unless
`RUN_ORACLE_TESTS=1` is explicitly enabled.

Acceptance tests cover insert/update/preserved rows, composite keys, limited/empty
update lists, null/duplicate/empty keys, native missing-object/column errors, empty
input, multi-batch streaming, and mixed-strategy rollback. Include readable dbt views as publication
sources rather than unnecessarily restricting inputs to table materializations;
their dependencies must remain unchanged during publication, per operational policy.
Snapshots/SCD2 can feed publication through normal dbt model references.

Use Oracle integration tests with deployed key constraints, CLOB payloads,
and rollback across multiple tables. Test repeated replace/merge with unchanged input,
and verify both plain append duplication and receipt-backed append deduplication
after a simulated lost commit acknowledgment. A failed append rolls back its
receipt along with its data.
No new strategy ships based only on mocked Oracle SQL tests. A fixture-based dlt ->
dbt view -> Oracle smoke test uses native dbt artifacts. Tests also cover all-null
batches followed by long Unicode/decimal/date/timestamp/binary values. Zero batch
limits must fail and roll back, never silently empty a replacement target. Tests no
longer expect a generic runtime type/constraint/collation validation engine.

## Local performance baseline

Run `make benchmark-publisher` to print JSON timings for initial/repeated publication.
Override `PUBLISHER_BENCHMARK_ROWS` (default 10000) and
`PUBLISHER_BENCHMARK_BATCH_ROWS` (default 1000) for representative workloads. The
fixture uses a NUMBER primary key and CLOB payloads; append's second run supplies a
new batch, while replace/merge repeat unchanged input. Scratch tables are removed.

Pre-simplification local baseline, 2026-11-15, Oracle Free 23.26.3,
python-oracledb 26.1 thin mode (includes the former replace count/schema checks),
DuckDB 1.5.5, 10,000 rows, batch size 1000 (end-to-end seconds, including commit):

| Strategy | 64-byte initial / repeat | 8192-byte initial / repeat |
|---|---|---|
| replace | 0.470 / 0.290 | 2.641 / 2.783 |
| append | 0.228 / 0.206 | 2.451 / 2.209 |
| merge | 4.737 / 5.045 | 7.838 / 7.969 |

These synthetic local measurements are not production throughput guarantees.
Explicit merge LOB creation adds overhead even for narrow CLOBs. Measure real
indexes, network latency, row widths, undo/redo/temp space, and transaction sizes
before large-dataset onboarding. Staged/set-based merge or bulk-loading alternatives
remain possible optimizations only when their added cost is justified by measurement.

## Deferred until there is a concrete requirement

Staged/set-based merge, partition replacement, delete-missing synchronization,
version-aware merge, keyed append deduplication/batch replacement, direct-path
loading, per-table commits,
independent historical publication snapshots, and additional warehouse backends.
Add these as targeted publisher features when needed, not a generic replay framework.
