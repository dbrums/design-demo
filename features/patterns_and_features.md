> Background design notes, not an implementation checklist or additional framework
> requirements. See the [README](../README.md) for current behavior and the
> [shared publisher plan](../docs/plans/shared-publisher.md) for the active roadmap.

The design is essentially an on-premises version of a source → object-storage landing → warehouse/lakehouse transformation flow:

```text
Source
  → dlt extraction
  → durable filesystem landing
  → DuckDB external sources
  → dbt staging
  → dbt reporting
  → Oracle reporting
```

## 1. Source patterns

There are several independent characteristics to consider for each source.

| Source pattern | Landing behavior | dbt staging behavior |
|---|---|---|
| Complete snapshot | Append each snapshot as a new load | Select latest load for current state |
| Append-only events | Append new records | Incrementally append and deduplicate |
| Upsert deltas | Append change records | Incremental `merge` by business key |
| CDC with deletes | Append changes and tombstones | Apply inserts, updates, and deletes |
| Full snapshots requiring SCD2 | Preserve every snapshot | Compare successive snapshots and create validity intervals |
| Non-replayable source | Preserve every successful extraction | Rebuild from retained landing history |

These characteristics overlap. CWE, for example, is:

- a complete snapshot;
- logically non-replayable because an old CWE version disappears when the API advances;
- currently small enough that processing an entire selected snapshot is inexpensive.

### dlt developer contract

The pipeline developer writes an ordinary dlt source and does not handle storage mechanics. The CWE example uses `RESTAPIConfig` in [ingest.py](/Users/dbrumley/projects/cwe-api-dlt/airflow/dags/support/cwe/ingest.py:13), but future sources could be databases, files, APIs, generators, or other dlt-supported sources.

Common code supplies the filesystem destination in [ingestion.py](/Users/dbrumley/projects/cwe-api-dlt/airflow/dags/support/common/ingestion.py:15).

The important distinction is that landing contains the records emitted by dlt, not necessarily the exact original source bytes. For CWE, `data_selector` removes the surrounding API response envelope and lands the selected resource records.

If a source requires byte-for-byte archival, that would be a source-specific raw-capture feature. It would be separate from the normal dlt resource output and would write the data twice.

### dlt write dispositions

For durable file landing, the preferred pattern is generally `append`, even for snapshot sources:

```python
"write_disposition": "append"
```

That preserves every extraction. dbt then interprets the history.

Plain filesystem destinations have limitations:

- `append` naturally produces immutable historical files.
- `replace` removes prior files and defeats historical retention.
- `merge` effectively lands additional files; it does not provide warehouse-style transactional merging.

Therefore, current-state merge and deletion semantics belong in dbt. If that eventually becomes too cumbersome, Delta Lake or Iceberg would be a better landing-table abstraction.

## 2. Landing space

The filesystem landing layer is the durable system of record. DuckDB is rebuildable.

Current local layout:

```text
data_lake/
├── landing/cwe/       # durable source data
├── dlt/cwe_api/       # dlt pipeline working state
└── cwe.duckdb         # rebuildable transformation database
```

The storage backend can evolve without changing source code:

```text
Local filesystem → NFS mount → S3-compatible object storage
```

Moving from local storage to NFS is mostly a path change. S3-compatible storage will additionally require credentials, endpoint configuration, and DuckDB S3/httpfs configuration.

### File format

CWE currently lands gzip-compressed JSONL. This provides:

- streaming writes;
- reasonable compression;
- human-inspectable records;
- support for additive schema evolution;
- straightforward DuckDB scanning.

Parquet could be preferable for large, strongly typed tabular sources because it offers column pruning, statistics, and generally faster analytical scanning.

### Partitioning

Resource data uses Hive-style paths:

```text
<table>/
  load_date=YYYY-MM-DD/
    load_id=<dlt-load-id>/
      <file>.jsonl.gz
```

This is configured in [ingestion.py](/Users/dbrumley/projects/cwe-api-dlt/airflow/dags/support/common/ingestion.py:10).

The two partition fields have different purposes:

- `load_date` supports broad date pruning and operational retention.
- `load_id` identifies one particular dlt package.

They are ingestion metadata—not necessarily source event time or business version. Incremental sources should retain their own event timestamp, sequence, or source version as well.

### Completed-load markers

dlt writes `_dlt_loads` records after completing load packages. dbt treats a marker with `status = 0` as a completed load.

This replaces the need for a custom ingestion control table in the POC:

- If ingest fails, Airflow does not run dbt.
- Partial landing output does not become the selected completed load.
- A retry creates or completes another dlt load.
- Direct dbt runs can discover the latest completed load.

For sources requiring more elaborate reconciliation, multi-package atomicity, or cross-pipeline releases, explicit controls might eventually be justified.

## 3. DuckDB external sources

dbt does not first copy all landing history into a raw DuckDB schema. Its sources are DuckDB table functions over the landing files.

For example, [_cwe__sources.yml](/Users/dbrumley/projects/cwe-api-dlt/airflow/dags/support/cwe/dbt/models/staging/cwe/_cwe__sources.yml:3) uses:

```sql
read_json_auto(
  '<landing>/<table>/load_date=*/load_id=*/*.jsonl*',
  hive_partitioning=true,
  union_by_name=true
)
```

That makes each landing directory look like a dbt source relation.

Features include:

- `hive_partitioning=true` exposes `load_date` and `load_id` from paths.
- Literal filters allow DuckDB to skip unrelated partitions.
- `union_by_name=true` supports files with additive schema differences.
- The DuckDB database need not exist before dbt runs.

### Schema changes

Additive columns are generally straightforward:

- newer files contain the column;
- older files return `NULL`;
- `union_by_name` aligns columns.

More disruptive changes need modeling:

- renamed columns require compatibility logic;
- incompatible type changes may require `try_cast`, source-specific normalization, or version-aware models;
- removed columns must be deliberately retired from the reporting contract;
- nested-structure changes may require separate models.

The staging layer should keep explicit column lists. That prevents an unexpected source column from automatically reaching reporting.

We removed blanket casts because DuckDB already inferred the correct types. Casts should be used only for an intentional conversion or to normalize genuinely inconsistent source data.

## 4. Load selection and predicate pushdown

Airflow passes the completed load IDs from ingest into dbt as variables. The macro
in [selected_load.sql](/Users/dbrumley/projects/cwe-api-dlt/airflow/dags/support/cwe/dbt/macros/selected_load.sql:1)
compiles them into literal predicates without guessing their date partitions:

```sql
where
    source_rows.load_id in ('1794524555.932553')
```

Literal predicates give DuckDB the clearest opportunity to prune Hive partitions.

When dbt is run directly without variables, the macro queries `_dlt_loads`, finds the newest completed load, and then compiles the same literal predicate.

Other selection patterns are possible:

- One load: exact `load_date` and `load_id`
- Date range: `load_date between ...`
- Set of loads: `load_id in (...)`
- Entire history: omit the partition predicate
- Incremental processing: select loads newer than the model’s recorded high-water mark

The current macro supports exact, latest, load-ID sets, date ranges, all history,
and loads after a high-water mark. Their interpretation belongs to the dbt project.

## 5. dbt modeling layers

### Sources

Sources represent immutable landing files. Source tests can validate them before reporting models are accepted.

CWE compares each selected resource’s row count with the totals contained in the selected version response. The test is in [test_actual_versus_expected_counts.sql](/Users/dbrumley/projects/cwe-api-dlt/airflow/dags/support/cwe/dbt/tests/generic/test_actual_versus_expected_counts.sql:1).

### Staging

Staging models:

- select the required load or range;
- choose and rename source columns;
- normalize only genuinely inconsistent values;
- implement deduplication, merge, and deletion semantics;
- materialize relational tables inside DuckDB.

For CWE, staging selects one complete snapshot. Because each staging model is rebuilt, records missing from the new snapshot naturally disappear from current state.

### Reporting

Reporting models consume DuckDB staging tables rather than landing files directly. This isolates reporting logic from file layout and extraction details.

The current reporting models are simple projections, plus one Pandas dataframe model:

- SQL reporting models demonstrate conventional dbt SQL.
- [int_weakness_by_abstraction.py](/Users/dbrumley/projects/cwe-api-dlt/airflow/dags/support/cwe/dbt/models/intermediate/int_weakness_by_abstraction.py) demonstrates a dbt Python/Pandas model.

Only successful dbt models explicitly enabled through `config.meta.publish` are
published to Oracle; schema placement alone does not opt a table into publication.

## 6. Modeling different change patterns

### Full snapshots: current-state reporting

This is the current CWE pattern:

1. dlt appends a complete snapshot.
2. dbt selects one completed load.
3. staging tables are rebuilt from that snapshot.
4. reporting tables are rebuilt from staging.

Deletes require no special handling: if a key is missing from the new snapshot, it is absent from the rebuilt table.

### Append-only deltas

For immutable events:

1. Land each delta as a new partition.
2. Use a dbt incremental model.
3. Select the intended load IDs or date range, with a lookback window where needed.
4. Append records, optionally deduplicating by event ID.

Retries must be idempotent. The model should use a stable source event ID or business key—not rely solely on dlt’s load ID.

### Upsert deltas without deletes

Use an incremental dbt model with a `unique_key`:

- new keys are inserted;
- existing keys are updated;
- the newest source timestamp or sequence wins.

Landing remains append-only. The DuckDB model represents current state.

### Deltas with deletes

The source must provide deletion information, normally as:

- an operation column such as `I`, `U`, or `D`;
- a tombstone record;
- a deleted timestamp.

The incremental model applies the tombstone by deleting the current row or marking it inactive.

Without a tombstone, a delta feed cannot distinguish “unchanged” from “deleted.”

### Full snapshots with incremental processing

Full snapshot sources can still use incremental dbt models:

1. Process snapshots in order.
2. Compare each snapshot with current modeled state.
3. Insert new keys.
4. Update changed keys.
5. Delete or expire keys missing from the snapshot.

This can reduce downstream writes, but every source snapshot still normally must be scanned to identify missing records. For small CWE snapshots, rebuilding is simpler.

## 7. SCD Type 2

SCD2 can be built from either snapshots or deltas.

Typical columns are:

```text
business_key
valid_from
valid_to
is_current
record_hash
```

For full snapshots:

- new key → insert an active version;
- changed hash → close the old version and insert a new one;
- missing key → close the active version;
- unchanged key → do nothing.

For delta or CDC sources, source event timestamps and tombstones drive the same transitions.

### dbt snapshots versus incremental models

dbt snapshots provide built-in SCD2 behavior using a unique key and either:

- a source `updated_at` timestamp; or
- a check of selected columns.

However, snapshot state lives in DuckDB. Because this architecture treats DuckDB as rebuildable, a snapshot-only history would not itself be durable.

The safer patterns are:

- retain all source history in landing and build SCD2 deterministically from it; or
- use an incremental SCD2 model for normal runs while ensuring a full rebuild can reconstruct history from landing.

dbt snapshots remain useful when DuckDB persistence is operationally guaranteed or when the snapshots can be replayed in load order after rebuilding.

## 8. Retries, replays, and rebuilding

### Ingest retry

A failed ingest prevents dbt from running. The retry runs dlt again. For full snapshots, duplicate successful extracts are harmless because dbt selects one load.

For deltas, the source and staging model need stable identifiers or checkpoints so retries do not duplicate business events.

### Transform retry

Airflow can retry dbt with the same selected load IDs, including all date partitions
containing files for a resumed load. No new attempt date is attached to those IDs.

### Historical replay

A particular load can be rebuilt by passing its partition values:

```bash
--vars '{"load_selection":{"cwe":{"mode":"exact","load_date":"2026-11-12","load_id":"1794524555.932553"}}}'
```

A range or the entire history can be replayed with source-specific staging logic.

### Complete DuckDB rebuild

CWE's DuckDB file can be recreated from landing. Stateful projects must first define
how to reconstruct or restore their incremental/snapshot state:

```text
Durable landing history → dbt build → new DuckDB
```

This is why landing, rather than DuckDB, is the durable layer.

## 9. Current boundaries and future extensions

Current deliberate simplifications:

- no custom control tables;
- no landing manifest system;
- no activation/release pointer;
- no DuckDB backup;
- one DuckDB file per pipeline;
- one active DAG run per pipeline;
- plain append-oriented files;
- no automatic Oracle DDL;
- full-table Oracle publication.

Likely future extensions are:

- NFS and later S3-compatible storage;
- Parquet for larger tabular sources;
- retention and compaction policies;
- Delta/Iceberg for sources needing transactional landing merges;
- per-table incremental Oracle publication for very large reporting tables;
- deterministic SCD2 models for sources requiring reporting history.

The central principle remains: dlt captures source records into durable, backend-portable landing; dbt owns interpretation and transform state; and Oracle is the controlled consumer-facing reporting layer. Pipeline authors document retry/replay behavior rather than adding common-code enforcement for every source/model combination.
