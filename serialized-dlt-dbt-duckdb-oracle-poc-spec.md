# POC Implementation Specification: Serialized dlt + dbt + DuckDB + Oracle

> **Current implementation note:** The Class C ingestion and backup flow in this
> document is superseded for the POC by
> [ADR 0002](docs/adr/0002-staged-duckdb-snapshots.md). The implementation now
> runs pipeline-owned dlt code natively against an isolated candidate DuckDB,
> commits the complete candidate snapshot to durable storage, and promotes it
> afterward. This deliberately accepts the extraction-to-backup durability
> window documented in ADR 0002. Native dlt package journaling is the path to
> close that window; NAS/NFS or on-premises S3-compatible storage is the path
> away from Oracle BLOB durability. The current implementation also uses one
> DuckDB per pipeline rather than the shared-file writer pool described below.

## 1. Instructions to the coding agent

Build a proof of concept for the architecture described in this document. Treat the words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** as normative requirements.

Do not redesign the architecture before producing a working vertical slice. If a requirement cannot be implemented as written, document the blocker, the evidence, and the smallest proposed change before changing it.

The POC must be runnable locally with Docker Compose and ordinary command-line tooling. Airflow remains the orchestrator. Use synthetic, generic source systems; do not use names or schemas from an employer or real production environment.

## 2. Goal

Demonstrate a batch data platform with these properties:

- dlt performs source extraction and ingestion.
- DuckDB is the mutable analytical build database.
- dbt performs transformations and data-quality tests in DuckDB.
- Oracle is the durable storage layer for data that cannot safely be recovered from its source.
- Oracle is also the durable publication target for final reporting tables.
- Airflow serializes all work that can write to the shared DuckDB database.
- Successful dbt builds produce immutable, versioned DuckDB releases.
- Oracle publication reads an immutable release and activates a complete reporting version atomically.
- Every source recoverability class is implemented and tested.

The POC uses **Oracle Database Free in a Docker container**. Pin the chosen container image to an explicit version or immutable digest in `compose.yaml`; do not use an unpinned `latest` tag.

## 3. System boundaries

### 3.1 Components

| Component | Responsibility |
|---|---|
| Airflow | Scheduling, dependencies, retries, writer-pool enforcement, observability |
| dlt | Extraction, normalization where appropriate, incremental source state, destination loading |
| DuckDB build database | Mutable analytical tables used by dbt |
| dbt-duckdb | Transformations, tests, product-specific builds |
| Oracle durable landing schema | Raw durable capture and authoritative watermarks for non-recoverable data |
| Immutable DuckDB release | Read-only, versioned output of one successful product build |
| Oracle reporting schema | Durable final reporting tables and active-release state |
| Oracle control schema | Source checkpoints, release lifecycle, and active-reporting pointers |

Oracle schemas may be separate database users or logical schemas under one POC user, depending on what the container setup supports. Keep landing, reporting, and control objects clearly separated by naming or schema.

### 3.2 End-to-end flow

```mermaid
flowchart TD
    S["Synthetic sources"] --> I["Serialized dlt ingestion"]
    I --> D["Mutable DuckDB build database"]
    D --> B["Product-specific dbt build and tests"]
    B --> R["Immutable DuckDB release"]
    R --> P["Oracle work/version tables"]
    P --> A["Validated active reporting version"]
```

For non-recoverable data, Oracle also appears before DuckDB:

```mermaid
flowchart LR
    S["Non-recoverable source"] --> L["Oracle durable landing"]
    L --> W["Committed batch and watermark"]
    L --> D["DuckDB ingestion"]
```

## 4. Architectural invariants

The implementation MUST preserve the following invariants:

1. **Single DuckDB writer:** at most one Airflow task that can mutate the shared DuckDB database may run at any time.
2. **Whole-run serialization:** a source task holds the shared writer slot for its complete dlt extraction-and-load run, including network wait time. A product build holds it through dbt tests and release creation.
3. **No uncommitted acknowledgement:** a non-recoverable source cursor, offset, or acknowledgement MUST NOT advance until the corresponding raw data and authoritative watermark have committed in Oracle.
4. **Explicit build inputs:** each product build records the exact accepted source batch/version identifiers it consumed. The release must not merely mean “whatever was latest.”
5. **Test before release:** a DuckDB release is created only after the selected dbt build and required tests succeed.
6. **Immutable releases:** after creation, a release file is never modified. A retry creates or reuses a release according to an explicit idempotency rule; it does not edit a published release.
7. **Publication isolation:** Oracle publication reads only an immutable release, never the mutable build database.
8. **No partial reporting activation:** consumers see either the previous complete Oracle reporting version or the new complete version, never a mixture.
9. **Idempotent retries:** retrying a source batch, build, or publication with the same idempotency key must not create duplicate business rows or activate incomplete data.
10. **Durable audit trail:** source acceptance, build, release, validation, publication, and activation status are recorded in Oracle control tables.

## 5. Source recoverability classes

Implement all three classes using synthetic sources. The classification belongs in source configuration and must affect runtime behavior.

### 5.1 Class A: fully replayable

Definition: the complete required history can be re-read from the source at any time.

Example fixture: a paginated REST API backed by a local service that retains all records and supports `updated_at` filtering.

Required behavior:

- dlt loads directly into DuckDB.
- Incremental runs MAY use a cursor for efficiency.
- Loss of DuckDB state must be recoverable by replaying the source.
- Raw Oracle landing is not required.
- The POC must prove recovery by deleting/recreating the relevant DuckDB source tables and replaying the source.

### 5.2 Class B: limited replay window

Definition: the source can replay data only for a bounded period.

Example fixture: an API that exposes only the most recent seven days of changes.

Required behavior:

- dlt may load directly into DuckDB only while the documented recovery margin remains safe.
- Incremental extraction must use a configurable overlap, such as re-reading the previous 24 hours.
- The destination must deduplicate using a stable business key plus source update/version information.
- Configuration must include `replay_window`, `overlap`, and `minimum_recovery_margin`.
- The pipeline must fail closed if its last successful checkpoint is older than the safe replay boundary. It must not silently continue with a gap.
- The POC must test an ordinary overlapping incremental run and an expired-window failure.

If a real source cannot guarantee reconstruction within its replay window, configure it and process it as Class C.

### 5.3 Class C: non-replayable or audit-significant

Definition: records may disappear after delivery, acknowledgements may be destructive, or the raw payload must be retained for audit.

Example fixture: a queue-like API whose records are removed after acknowledgement.

Required behavior:

1. Extract a bounded batch with a stable source batch/token identifier.
2. Write the complete raw payload, ingestion metadata, and proposed next watermark to Oracle durable landing tables.
3. Commit the landing batch and authoritative watermark in one transaction, or with an equivalent recoverable protocol if payload volume requires multiple transactions.
4. Only after that commit, acknowledge the source batch or advance the external cursor.
5. Load the committed Oracle batch into DuckDB using its Oracle batch identifier.
6. Deduplicate the DuckDB load by source record identifier and/or Oracle batch identifier.

The dlt pipeline's local state or DuckDB state MUST NOT be the sole authoritative cursor for this class.

The POC must inject a failure between extraction and Oracle commit and prove that the source is not acknowledged. It must also inject a failure after Oracle commit but before DuckDB load and prove that a retry loads the already-committed batch without requesting or duplicating a new source batch.

## 6. Serialization and Airflow orchestration

### 6.1 Shared writer pool

Create an Airflow pool named `duckdb_writer` with exactly one slot. Every task that may open the shared DuckDB build database in write mode MUST use this pool.

This includes:

- every end-to-end dlt run whose destination is DuckDB;
- the Oracle-to-DuckDB load for Class C;
- dbt model execution;
- dbt tests if they may create schemas or relations;
- release-file creation when it reads/copies the mutable database in a way requiring write exclusion;
- maintenance, cleanup, schema migration, or compaction that writes to the database.

Read-only Oracle publication from an immutable release MUST NOT consume the writer slot.

Do not add code-level locks as a substitute for the Airflow pool. A small defensive file lock MAY be added to fail clearly when someone bypasses Airflow, but Airflow remains the scheduling authority.

### 6.2 Source DAG contract

Each source DAG must:

1. Resolve a unique `source_run_id` and idempotency key.
2. Acquire the `duckdb_writer` pool for the serialized task boundary.
3. Execute the class-specific ingestion protocol.
4. Validate the load at the source boundary.
5. Record an accepted source version in Oracle control tables.
6. Release the pool by ending the task.

Use one independently schedulable DAG per synthetic source, or a parameterized DAG factory that creates equivalent independent DAGs. Do not combine unrelated sources into one opaque Python function.

### 6.3 Product build DAG contract

The product build DAG must:

1. Wait until every required source has an acceptable source version.
2. Acquire the `duckdb_writer` pool.
3. Read the accepted source checkpoints while holding the pool and freeze those exact inputs into a `release_registry` row with status `BUILDING`.
4. Run a product-specific `dbt build --selector <product-selector>`.
5. Confirm all required dbt tests passed.
6. Create an immutable release and release manifest, then update the registry row to `CREATED`.
7. Release the writer pool.
8. Publish the immutable release to Oracle and move the registry through `PUBLISHING` and `VALIDATED`.
9. Atomically activate the new reporting version and mark the release `PUBLISHED`.

The input versions MUST be frozen after acquiring the writer pool. Otherwise, a source load could change DuckDB between input resolution and dbt execution, causing the recorded source versions to disagree with the data actually built.

A dbt failure must leave the previous release and active Oracle reporting version unchanged.

## 7. DuckDB layout and dbt behavior

### 7.1 Mutable build database

Use one configured DuckDB build file for the POC, for example:

```text
runtime/build/analytics.duckdb
```

Organize relations into logical schemas:

- `raw`: dlt-loaded or durable-capture-replicated records;
- `staging`: typed, renamed, flattened, and deduplicated models;
- `intermediate`: reusable joins and business logic;
- `reporting`: final tables eligible for publication.

### 7.2 dbt selection

Define a named dbt selector for each reporting product. The build DAG must use a selector instead of rebuilding the entire project by default.

Example:

```yaml
selectors:
  - name: product_example
    definition:
      method: tag
      value: product_example
      indirect_selection: eager
```

Tag final models and their required ancestors/tests consistently. The exact selector syntax may be adjusted to ensure all dependencies and tests are included.

### 7.3 Required dbt coverage

The POC must include:

- at least one nested JSON source that is normalized or flattened;
- incremental models with deterministic unique keys;
- at least one full-refresh source/table;
- a dbt seed containing static reference data;
- at least one dbt snapshot demonstrating history tracking;
- schema tests for uniqueness, non-null values, relationships, and accepted values;
- at least one custom business-rule test;
- a compatible schema-change scenario, such as adding a nullable source column;
- an incompatible schema-change scenario that fails clearly rather than silently corrupting data.

## 8. Immutable release contract

### 8.1 Release identifier

Use a stable, unique release identifier, for example:

```text
<product>_<UTC timestamp>_<build-run-id>_<git-sha>
```

Do not rely on timestamps alone for uniqueness.

### 8.2 Release contents

Store releases under a versioned directory, for example:

```text
runtime/releases/<product>/<release_id>/reporting.duckdb
runtime/releases/<product>/<release_id>/manifest.json
```

The release database should contain only the relations needed by that reporting product, unless copying the complete database is deliberately chosen and measured for the POC.

The manifest must include:

- release ID and product ID;
- creation timestamp in UTC;
- Airflow DAG/task/run identifiers;
- git commit SHA;
- dbt invocation and selector;
- dbt version and adapter version;
- dlt version and DuckDB version;
- exact source version/batch IDs;
- included relations and schemas;
- row counts and optional content checksums;
- dbt test result summary;
- release file size and SHA-256 checksum.

After the checksum is recorded, no process may modify the release file. Open it read-only during publication where supported.

## 9. Oracle data model

Use Oracle-compatible identifiers and types. Keep target-specific SQL behind repository functions or SQL templates so it is testable.

### 9.1 Minimum control tables

Implement exactly three control tables for the POC. They protect three different boundaries:

| Table | Boundary protected |
|---|---|
| `source_checkpoint` | Source to durable capture and DuckDB ingestion |
| `release_registry` | Mutable DuckDB build to immutable release and Oracle publication |
| `active_reporting_release` | Validated Oracle data to consumer-visible reporting data |

Airflow already records DAG/task attempts, dlt records load state, dbt emits build artifacts, and each immutable release has a file manifest. Do not reproduce those detailed histories in additional Oracle tables unless a POC requirement demonstrates that they are necessary.

#### 9.1.1 `source_checkpoint`

Use one row per source:

```text
source_id              primary key
recovery_class         A | B | C
cursor_value
last_batch_id
batch_status           CAPTURED | LOADED | ACCEPTED | FAILED
record_count
payload_checksum
committed_at
updated_at
error_message
```

The table answers: **What is the latest source data that was safely captured, loaded, and accepted?**

`last_batch_id` is the source version consumed by a build. For Classes A and B, it may be based on the dlt load ID or Airflow run ID. For Class C, it identifies a batch stored in Oracle durable landing tables.

Class-specific use:

- **Class A:** update the row to `ACCEPTED` after the direct DuckDB load and source-boundary validation. Oracle raw landing is unnecessary because the source is fully replayable. The checkpoint provides a consistent source-version contract and operational visibility, but it is not the recovery copy.
- **Class B:** use the last successful checkpoint timestamp and cursor to evaluate the replay-window safety margin before extraction. Fail before advancing if the checkpoint is outside the safe boundary. Update to `ACCEPTED` only after the overlapping load has been deduplicated and validated.
- **Class C:** insert the raw landing rows and update the checkpoint to `CAPTURED` in the same Oracle transaction. Only after that transaction commits may the source be acknowledged. Load the committed batch into DuckDB, validate it, and then update the checkpoint to `ACCEPTED`.

Class C state transition:

```text
Oracle raw rows + checkpoint CAPTURED commit
    → acknowledge source
    → load batch into DuckDB
    → validate
    → checkpoint ACCEPTED
```

If the process fails after Oracle commit but before DuckDB loading, the retry reads `last_batch_id` and reloads that committed Oracle batch instead of requesting new source data. If it fails after the DuckDB load but before the checkpoint update, deterministic keys and deduplication make the repeated load safe.

The POC assumes at most one in-flight batch per source. A Class C source MUST NOT capture another batch while its checkpoint is `CAPTURED` or `LOADED`. If future requirements permit concurrent batches per source, split this table into current source state and batch-history tables.

Detailed task-attempt history remains in Airflow. This table stores only the durable state required to resume correctly.

#### 9.1.2 `release_registry`

Use one row per proposed immutable reporting release:

```text
release_id             primary key
product_id
airflow_run_id
git_sha
source_versions_json   CLOB with an IS JSON constraint
file_uri
file_sha256
status                 BUILDING | CREATED | PUBLISHING |
                       VALIDATED | PUBLISHED | FAILED
failure_stage          BUILD | RELEASE | PUBLISH | VALIDATE | null
created_at
updated_at
published_at
validation_json        CLOB with an IS JSON constraint
error_message
```

The table answers: **What was built, from which exact inputs, where is its immutable artifact, and how far did publication progress?**

While holding the DuckDB writer pool, the build task reads each required `source_checkpoint` and records the accepted batch IDs in `source_versions_json`, for example:

```json
{
  "api_full_history": "api_full_history_20261107_001",
  "api_rolling_window": "api_rolling_window_20261107_004",
  "api_non_replayable": "api_non_replayable_20261107_007"
}
```

Release lifecycle:

```text
BUILDING
    → CREATED
    → PUBLISHING
    → VALIDATED
    → PUBLISHED
```

Any pre-publication stage may transition to `FAILED`. Record the stage and an error summary. Airflow remains the detailed attempt log.

State usage:

- `BUILDING`: source versions are frozen and dbt is running.
- `CREATED`: dbt and required tests succeeded; the immutable file exists; `file_uri` and `file_sha256` are populated.
- `PUBLISHING`: the publisher verified the checksum and is loading release-scoped Oracle reporting rows.
- `VALIDATED`: every reporting relation is loaded and all publication validations passed; activation may be retried without rebuilding.
- `PUBLISHED`: activation committed successfully. This means the release has been published at least once; the active pointer remains the authority for which release is currently visible.
- `FAILED`: the active release was not changed. A retry may resume from the last safe boundary after verifying and cleaning or reusing only this release's work data.

Use compare-and-set updates such as `... WHERE status = :expected_status` so duplicate or overlapping retries cannot move a release through incompatible transitions.

The registry enables idempotent behavior:

- a `CREATED` release can be published;
- a `PUBLISHING` release is inspected and its release-scoped work data is safely reused or cleaned before retry;
- a `VALIDATED` release can proceed directly to activation;
- a `PUBLISHED` release that is already the active pointer is a successful no-op;
- a checksum mismatch fails publication before Oracle reporting data is activated.

The adjacent `manifest.json` contains detailed dlt/dbt versions, relation metadata, and test results. The Oracle registry is the durable, queryable lifecycle record; it does not need to duplicate every manifest field.

#### 9.1.3 `active_reporting_release`

Use one row per reporting product:

```text
product_id             primary key
release_id             foreign key to release_registry where practical
activated_at
```

The table answers: **Which fully validated release should consumers see right now?**

Oracle reporting tables retain versioned rows identified by `release_id`. Stable consumer views join those tables to `active_reporting_release`. New release rows remain invisible while they are loaded and validated. Activation is a short transaction that changes one product pointer and marks the new registry row `PUBLISHED`.

Do not use an `is_active` flag on every release as the primary mechanism. Updating a single pointer row is easier to make atomic and avoids transient states with zero or multiple active releases.

The table also provides cheap rollback: point the product back to a previously published release while its reporting rows are still retained.

#### 9.1.4 Activation transaction

After a release reaches `VALIDATED`, perform the equivalent of the following in one Oracle transaction:

```text
upsert active_reporting_release(product_id, release_id, activated_at)
update release_registry
   set status = PUBLISHED, published_at = current_timestamp
 where release_id = :release_id and status = VALIDATED
commit
```

If the transaction fails, roll it back and leave the previous active pointer unchanged. Oracle DDL may auto-commit, so perform activation with DML against pre-created tables rather than depending on transactional table renames.

#### 9.1.5 Why the POC stops at three tables

The following information already exists elsewhere:

- DAG/task execution and retries: Airflow metadata database;
- dlt package and load state: dlt state tables;
- dbt graph, execution, and test details: `manifest.json` and `run_results.json`;
- full release contents and checksums: immutable `manifest.json` next to the release.

Add separate batch-history, relational lineage, or publication-attempt tables only if the POC proves a requirement that cannot be met from those systems. The three control tables above retain the state that must survive independently for correct recovery and activation.

### 9.2 Class C durable landing tables

Preserve both the raw payload and queryable metadata. A generic POC table may use this shape:

```text
source_id
source_record_id
source_batch_id
source_event_time
ingested_at
payload_json           CLOB with an IS JSON constraint where supported
payload_sha256
primary key (source_id, source_record_id)
```

If repeated delivery of the same source record can legitimately contain a new version, include a source version or update timestamp in the key instead of overwriting history.

## 10. Oracle publication protocol

Publication must be idempotent and must not expose partially loaded tables.

For each release:

1. Verify the release file checksum against its manifest.
2. Create or truncate release-scoped Oracle work/version tables.
3. Load every required reporting relation from the immutable DuckDB release.
4. Attach `release_id` and `loaded_at` metadata where practical.
5. Validate schemas, row counts, uniqueness, required non-null fields, relationships, and configured business rules.
6. Record the validation result in `release_registry.validation_json` and move the release to `VALIDATED`.
7. In a short Oracle transaction, switch `active_reporting_release` to the validated release and mark the registry row `PUBLISHED`.
8. Commit.

Consumers should query stable views that resolve through `active_reporting_release`, or use an equivalent synonym/view-switching mechanism with the same atomic visibility property.

Example conceptual view behavior:

```sql
select r.*
from reporting_table_versions r
join active_reporting_release a
  on a.product_id = 'product_example'
 and a.release_id = r.release_id;
```

Choose a physical-table strategy that works reliably in Oracle Free. The activation operation must be transactional or otherwise atomic from a consumer's perspective.

A retry for an already activated `release_id` must be a successful no-op after verification. A retry after a failed pre-activation load must clean or reuse only that release's work data; it must not disturb the active release.

## 11. Configuration contract

Keep environment-specific values out of source code. Provide an example configuration with placeholders:

```yaml
duckdb:
  build_path: runtime/build/analytics.duckdb
  writer_pool: duckdb_writer

oracle:
  host: oracle
  port: 1521
  service_name: FREEPDB1
  control_schema: POC_CONTROL
  landing_schema: POC_LANDING
  reporting_schema: POC_REPORTING

sources:
  api_full_history:
    recovery_class: A
    load_mode: incremental
    cursor_field: updated_at

  api_rolling_window:
    recovery_class: B
    load_mode: incremental
    cursor_field: updated_at
    replay_window: P7D
    overlap: PT24H
    minimum_recovery_margin: P2D

  api_non_replayable:
    recovery_class: C
    load_mode: incremental
    cursor_field: sequence_id
    durable_landing_required: true
```

Credentials must be passed through environment variables or Airflow connections. Commit only `.env.example`, never real secrets.

## 12. Suggested repository structure

Adapt this structure to existing repository conventions rather than forcing unnecessary rearrangement:

```text
compose.yaml
.env.example
README.md
pyproject.toml

dags/
  source_ingestion.py
  product_build.py

src/
  config/
  sources/
    class_a/
    class_b/
    class_c/
  ingestion/
    dlt_pipelines/
    durability.py
    source_versions.py
  orchestration/
  release/
    create_release.py
    manifest.py
  publication/
    oracle_loader.py
    validation.py
    activation.py
  control/
    oracle_repository.py

dbt/
  dbt_project.yml
  selectors.yml
  models/
    staging/
    intermediate/
    reporting/
  snapshots/
  seeds/
  tests/

oracle/
  init/
  migrations/

tests/
  unit/
  integration/
  failure_injection/

runtime/
  build/
  releases/
```

Do not commit generated DuckDB databases, releases, dbt build artifacts, secrets, or Oracle data files.

## 13. Observability

Emit structured logs and metrics with these dimensions where applicable:

- `source_id`
- `source_run_id`
- `source_batch_id`
- `recovery_class`
- `build_id`
- `release_id`
- `product_id`
- `airflow_run_id`

Measure at least:

- extraction duration per source;
- DuckDB load duration separately from extraction duration;
- time waiting for the `duckdb_writer` pool;
- records extracted, committed, loaded, rejected, and deduplicated;
- dbt build and test duration;
- release creation duration and file size;
- Oracle publication and activation duration;
- total source-to-report latency;
- retry count and failure stage.

The POC report must make serialized queueing visible. Do not report only total DAG duration.

## 14. Testing requirements

### 14.1 Unit tests

Cover:

- source-class configuration validation;
- replay-window and safety-margin calculations;
- idempotency-key construction;
- manifest construction and checksum validation;
- state-transition validation;
- publication validation rules;
- release immutability checks.

### 14.2 Integration tests

Run against containerized Oracle and a real DuckDB file. Cover:

- Class A initial and incremental ingestion;
- Class A full replay after DuckDB data loss;
- Class B overlap and deduplication;
- Class B expired-window fail-closed behavior;
- Class C durable landing before acknowledgement;
- Class C resume from an Oracle-committed batch;
- dbt seed, snapshot, incremental model, tests, and selector;
- immutable release generation;
- first Oracle publication;
- publication of a second release and atomic activation;
- idempotent republication of the same release;
- rollback behavior when publication validation fails.

### 14.3 Concurrency and failure-injection tests

Prove that:

- two writer tasks cannot mutate the shared DuckDB database concurrently;
- a deliberately slow extraction holds the writer pool and queues another writer task;
- Oracle publication of release N can overlap safely with ingestion/build work for release N+1;
- failure before Class C Oracle commit does not acknowledge source data;
- failure after Class C Oracle commit does not lose or duplicate source data;
- dbt test failure creates no release;
- release checksum mismatch prevents publication;
- Oracle load or validation failure leaves the previous active release unchanged.

## 15. Definition of done

The POC is complete only when all of the following are true:

- `docker compose up` starts Oracle Database Free and every required local dependency.
- Setup instructions work from a clean checkout.
- Airflow has a one-slot `duckdb_writer` pool, created automatically or by a documented bootstrap command.
- Oracle contains the three required control tables—`source_checkpoint`, `release_registry`, and `active_reporting_release`—with tested state transitions and no additional control tables unless their necessity is documented.
- All three recoverability classes run end to end.
- Class C data is demonstrably durable in Oracle before source acknowledgement.
- dbt builds a selected reporting product in DuckDB and required tests pass.
- A successful build creates an immutable DuckDB release plus complete manifest.
- Oracle publication is validated, idempotent, and atomically activated.
- The previous reporting release remains available when a later build or publication fails.
- Required failure-injection and concurrency tests pass.
- Metrics distinguish extraction, loading, queueing, transformation, release, and publication time.
- The README explains startup, teardown, normal runs, injected failures, inspection queries, and test commands.

## 16. Implementation order

Implement in this order to keep each stage demonstrable:

1. Docker Compose, Oracle health check, credentials, schemas, and migrations.
2. DuckDB build database, Airflow connection/configuration, and one-slot writer pool.
3. The three-table Oracle control repository and its state transitions.
4. One Class A source through dlt into DuckDB.
5. Minimal dbt staging/reporting models and tests.
6. Immutable release creation and manifest verification.
7. Oracle publisher, validations, and atomic activation.
8. Class B overlap, deduplication, and expired-window guard.
9. Class C durable capture, acknowledgement protocol, and resume logic.
10. Complete synthetic coverage: nested JSON, seed, snapshot, schema evolution, full refresh, and incrementals.
11. Failure injection, concurrency tests, metrics, and final documentation.

At the end of each step, leave a runnable command and an automated test proving that step works.

