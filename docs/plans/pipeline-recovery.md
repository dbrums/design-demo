# Plan: pipeline runs, failures, retries, and replays

Status: proposed implementation plan. The publication replay policy below is an
accepted operational decision; the work items are not implemented by this document.

## Scope and decisions

Apply the common contracts to every pipeline. Each pipeline supplies its own dlt
source, dbt project, and DAG configuration. CWE is the first example, not the boundary
of the shared design.

- Resource landing is append-only. Updates, deletions, deduplication, and history are
  interpreted in dbt. Extraction may use an incremental source cursor while still
  appending everything it emits to landing.
- Airflow owns execution history, task outcomes, retries, and task logs. Retain native
  dlt state and dbt artifacts rather than adding a run receipt.
- Production transforms receive a fixed selection of completed input. Selection,
  materialization, and publication strategy are independent choices.
- Stateful transforms require tested retry behavior, explicit ordering, and a recovery
  procedure. A declaration such as `incremental` or `scd2` alone proves nothing.
- Publication reads the live transformation database. Enforce the restrictions on
  publish-only replay through the [operator runbook](../operations/pipeline-recovery.md).
  Do not restore a DuckDB generation guard, query Airflow history to detect stale
  publication, or create immutable publication input in this implementation.
- Keep a pipeline's outstanding publication input unchanged until publication succeeds
  or operators explicitly abandon that publication. Later transforms cannot proceed
  while preserving the ability to publish that exact older output from live DuckDB.

## Definitions and guarantees

| Operation | Intended meaning |
|---|---|
| Automatic retry | Another attempt after task failure; reuse the same resolved input where applicable |
| Clear ingest | Resume pending dlt work if present; otherwise extract again and append a new observation |
| Transform replay | Reprocess retained landing input under an explicit model/state recovery policy |
| Publish-only replay | Reexecute publication using the existing transformed data; allowed only while that data is unchanged |
| New ingestion run | Capture source data again; it does not reproduce a historical source observation |
| Historical replay | Select retained input explicitly; define code version, initial transform state, and target |

At-least-once execution is the baseline. A process may complete a side effect and die
before Airflow records success. Retry safety must come from the stage's data semantics.
Logical dates and Airflow try numbers are execution metadata, not business versions.
Reproducibility also depends on code, variables, dependencies, reference data, and
initial state; retained load IDs and dbt JSON alone do not preserve all of those.

## Current baseline and gaps

Common code currently invokes a pipeline-owned ingest callable, returns `load_ids`
with one attempt-time `load_date`, maps `multiple_load_policy=last|all` into dbt vars,
runs freshness/build/docs in one task, and publishes opted-in models using transactional
Oracle replacement. The `all` policy means all IDs returned by ingest, not all landing
history. Broader selection macros currently live in the CWE project.

The missing generic guarantees are append enforcement, a partition-safe ingest result,
no-data handling, frozen dynamic selection, state-aware recovery, resource-scoped
concurrency, and retry-safe merge/append publication. A full dbt build can partially
update DuckDB before failure. Its JSON artifacts do not freeze those relation contents.

## Phase 1: ingest contract and durable recovery

Work primarily in `support/common/ingestion.py`, pipeline-owned ingest entrypoints,
and their unit/integration tests.

1. Validate resource dispositions before any extraction/load side effects. Require
   `append`, including dynamically created resources/tables; reject `replace`, `merge`,
   and destructive refresh options. Adapt the entrypoint contract if the current
   opaque callable prevents common code from performing that validation. Do not check
   only after landing has already been modified.
2. Require a stable pipeline identity and durable working directory scoped to pipeline
   and environment. Preserve pending packages, schemas, and source cursor state across
   retries. Serialize access to a shared working directory. Explicitly retain strict
   failed-job behavior and verify it against the installed dlt version.
3. Replace the single-date return value with completed load identities plus optional
   verified partition metadata. Keep IDs as opaque strings. Determine partition paths
   from actual package/file metadata or inventory, not the current attempt clock or an
   assumption that completion `inserted_at` equals the data partition date. Test a
   package resumed across UTC midnight before choosing the final layout/resolver.
4. Distinguish no new package from a completed empty package. Add a per-pipeline
   no-data policy: skip downstream, fail, or explicitly rebuild a selected existing
   input. Never interpret no new input as permission to empty Oracle.
5. Document the crash-after-completion window: another extraction may append duplicate
   business observations. Preserve them in landing; project models must interpret them.
   A new delta source must not silently lose records that were completed before a lost
   XCom. Prefer bounded discovery of unconsumed completed loads for those pipelines.
6. Keep incomplete packages invisible to transform. Completion is per dlt package;
   multiple packages do not automatically constitute one coherent business snapshot.
   Pipelines requiring a multi-package unit must supply a completeness rule before
   their input becomes eligible.

Acceptance: reject destructive dispositions before writes; resume a partial package
without deleting history; correctly resolve cross-day loads; distinguish no-data and
valid empty data; demonstrate recovery after successful load but lost task response.

## Phase 2: resolve selection once

Add a successful `resolve_selection` task between ingestion and transform. Historical
replay can bypass ingestion and feed this task an explicit selection request. A new
replay request gets a new DAG run; clearing the resolver deliberately resolves again
and requires clearing dependent tasks as well.

| Request | Resolution contract |
|---|---|
| Current ingest | Select all or an explicitly ordered subset of returned completed packages |
| Exact / explicit IDs | Verify existence, completion, required resources, and partition locations |
| Latest | Resolve one eligible snapshot/unit using a declared ordering and deterministic tie-breaker |
| All | Freeze the eligible completed-load inventory visible at resolution |
| Date range | Define ingestion-date versus event-date meaning, then freeze eligible IDs |
| After | Resolve eligible unconsumed loads with both lower and upper boundaries |

Use a completed-ID set initially. A cutoff alone can miss an older package completed
late; support a compact boundary only after proving the ordering and late-completion
rules. Do not compare opaque load IDs as timestamps or derive business order from
their returned list position. Keep ingestion time, completion time, and source order
as separate fields.

Pass the resolved selection through XCom to transform and reuse it on transform
retries. For large inventories use an immutable selection file and pass its location;
this is execution input, not a run receipt. Keep selection storage outside the
directory reserved for dbt-generated artifacts. A deployment must make referenced
files available on every eligible worker.

Freshness is policy, not completeness. Make freshness mode-aware: current ingestion
can require recent source arrival; an explicit historical replay validates completion
and retention without failing solely because selected data is old. A newer global
completion marker must not make a missing selected resource acceptable.

Acceptance: new/late loads appearing between retries do not change transform input;
replayed ranges stay fixed; missing or incomplete requested input fails explicitly;
historical replay works without contacting the source or defeating completeness checks.

## Phase 3: transform state, ordering, and concurrency

Keep materializations, keys, delete handling, and source-specific ordering in the dbt
project. Common configuration identifies mutable resources, required selectors/tests,
freshness policy, and supported replay operations. Mixed-materialization graphs inherit
the strictest stateful recovery requirements of their selected nodes.

| Model pattern | Retry requirement | Historical recovery |
|---|---|---|
| Table / full rebuild | Deterministic complete selector against fixed input | Rebuild in isolation; verify before replacing live state |
| View / ephemeral | Materialize the publication result or guarantee unchanged dependencies throughout publication | Rebuild dependencies before publishing; views over live landing do not freeze data |
| Incremental upsert | Deterministic non-null key, unique incoming rows, safe update/delete semantics | Apply only supported batches/order, or rebuild from the full required input |
| Incremental append | Stable event identity plus proven deduplication/reprocessing behavior | Repeated input must not duplicate events; reject retry-unsafe models |
| Partition replacement | Replace complete declared partitions atomically where supported | Rebuild affected complete partitions, including late data |
| SCD2 / dbt snapshot | Deterministic versions, declared timestamps, ordered input, explicit delete policy | Use a tested ordered reconstruction or restore persistent history |

Tasks that write a given DuckDB and publication tasks that read it share a resource
pool with one slot. dlt working-state writers and publishers sharing Oracle targets
also need resource-scoped serialization. Provision and verify these pools at deployment;
use distinct identities per environment. A pool prevents simultaneous managed tasks,
but does not hold the database between tasks or retries and does not order business
events. Backfills and manual commands must follow the same resource/runbook rules.

Retain `max_active_runs=1` for the normal live flow. Explicitly serialize backfills and
require operators to stop later writes during recovery. After retries are exhausted a
failed DAG run no longer protects live DuckDB from a new run. Manual dbt work should
use a separate database by default; production maintenance requires a quiesced pipeline.

For stateful models:

- Test retries after some models have committed and after a data test fails. Rerunning
  only failed dbt nodes can leave a graph with incompatible state; default to the full
  required build selector until a narrower recovery is proven.
- Track consumption per stateful model or atomic model group. Advance a checkpoint
  with the corresponding data change; do not advance one global checkpoint before
  the whole graph succeeds. Handle late arrivals and tombstones explicitly.
- Treat snapshot/check-strategy execution timestamps, source timestamps, and historical
  effective timestamps separately. Passing many historical snapshots to one dbt
  snapshot execution does not reconstruct their successive states.
- Do not assume `--full-refresh` resets dbt snapshots. Reconstruction needs a defined
  ordered algorithm with stable historical timestamps or a backup/restore procedure.
- Classify DuckDB as rebuildable only when a tested reconstruction exists and sufficient
  landing history/reference data are retained. Otherwise back up its stateful history.

Separate catalog generation into a task with its own output/log directory so its
failure does not rerun the mutating build or overwrite authoritative build artifacts.
Specify whether docs failure affects the overall DAG status; publication depends on
build/tests, not catalog success. Serialize catalog access if it reads live DuckDB,
and document that a delayed catalog may describe later data unless rebuilt in isolation.

Acceptance: retrying each supported pattern with fixed input preserves the expected
rows and validity ranges; late/out-of-order cases behave as declared; failed tests
block publication; docs-only retry does not execute the build; recovery has no
dependency on a worker's ephemeral filesystem.

## Phase 4: publication strategy contracts

Extend `config.meta.publish` in project models and parse/validate it in
`support/common/reporting.py`. Validate every selected model and target before DML.
Keep schemas/migrations outside the publisher. Test against the installed Oracle and
DuckDB versions; generic dbt strategy names are not evidence of adapter support.

| Strategy | Required semantics | Repeat/ambiguous-commit handling |
|---|---|---|
| Replace | Full selected relation, intentional empty-output policy, explicit table dependency order | Delete/insert in one transaction; reapply unchanged input |
| Merge | Unique non-null business key, duplicate-source rejection, explicit update columns and source-version policy | Repeat assigns deterministic values; older versions cannot overwrite newer state |
| Append | Stable event/version identity or stable batch identity, target uniqueness, conflict behavior | Already-applied data is a verified no-op, or replace the identified batch transactionally |

Define whether publication consumes a full current relation, complete partitions, or
a delta. An incremental dbt table usually contains accumulated state; reading the
whole table as an append batch would republish prior rows. Select delta rows explicitly
from the resolved batch when that is the intended contract.

For merge, missing input keys do not imply deletion unless the input is a complete
snapshot of the declared scope. Tombstones and delete-missing synchronization are
separate explicit policies. For append, a unique constraint alone prevents duplicates
but does not make a retry successful: verify existing payloads and implement the
no-op/conflict policy. Derive batch identity from logical input/transform identity,
not an Airflow try number or a newly generated UUID per attempt.

Use one Oracle transaction per declared publication unit and no intermediate batch
commits. Support explicit dependency ordering, including delete/insert order for
related replacement tables, or reject unsupported foreign-key arrangements. Exclude
non-idempotent triggers, external side effects, and generated values from retry-safe
claims unless separately handled. Reject unsafe configurations before writes.

Treat loss of a commit acknowledgment as an unknown outcome. A later successful
rollback call does not prove the previous commit failed. Application-level idempotency
must cover a worker dying after commit but before Airflow success. Transaction Guard
may be evaluated later for supported deployment/driver combinations; it is not a
substitute for stable identities across independent Airflow attempts.

Acceptance: verify replace, keyed merge, and append replay after a simulated successful
commit with a lost acknowledgment; reject null/duplicate keys; roll back the complete
unit on mid-table failure; test deletion scope, empty results, stale versions, and
foreign-key ordering against Oracle.

## Phase 5: replay entrypoints, retention, and recovery tests

1. Expose normal ingestion and explicit transform replay as distinct run modes. A
   source that cannot fetch history uses landing for replays. Never silently resolve a
   missing historical load to latest. Deploy the existing CWE selection as the default
   while adapting it to the new common contract.
2. Capture nonsecret resolved input, code/bundle revision, dbt args, artifact location,
   and publication strategy in task logs/native artifacts where practical. Preserve
   every attempt's logs and outputs; XCom is communication rather than permanent audit
   history. Document limits when Airflow history or code/dependencies have expired.
3. Define separate retention for landing, dlt pending/loaded packages, dbt artifacts,
   logs, and state backups. Protect outstanding/replay-referenced input. Do not purge
   pending packages as routine cleanup; quarantine partial/aborted files and investigate
   them without making their data eligible. Legal retention deletion is a separate
   controlled operation from append-only ingestion.
4. Add small non-CWE fixtures: a changing full snapshot, overlapping events/deltas with
   tombstones, and ordered SCD2 input. Use these to prove shared behavior independently
   of CWE's source and schema.

| Failure boundary | Recovery assertion |
|---|---|
| Partial extraction/normalization | Resume or reextract under source contract; no incomplete input selected |
| Some landing jobs finish | Resume pending package; no premature completion acceptance |
| dlt completion before task response | Retry may append another observation; delta processing misses no completed input |
| UTC rollover during pending package | Exact selection finds actual partitions |
| No-data vs valid empty snapshot | Skip or intentional replacement according to policy |
| New load after selection | Automatic transform retry uses identical resolved input |
| Partial dbt graph/test failure | Replay converges without duplicates or corrupted history; no publication |
| dbt succeeds before task response | Stateful retry remains safe and artifacts are attempt-specific |
| Catalog failure | Retry catalog without rerunning transformation |
| Oracle partial DML | Complete publication unit rolls back |
| Oracle commit before acknowledgment/task response | Idempotent retry converges or confirms existing data |
| New run after exhausted publication retries | Runbook requires resolving or abandoning outstanding publication first |
| Old publish after later DuckDB writes | Documented unsupported operator action; no claim of runtime rejection |
| Stateful historical replay | Isolated reconstruction or proven ordered replay; live state is not regressed |

## Delivery sequence and boundaries

Implement phases 1 and 2 first, then concurrency and catalog separation from phase 3.
Keep transactional replace working throughout. Add incremental and SCD2 fixture
support with their recovery tests before claiming those capabilities. Implement merge
and append separately, each with its own idempotency tests. Complete replay controls
and retention/runbooks alongside the capabilities they protect.

The plan deliberately defers immutable publication input, generation guards, custom
run receipts, publication control tables, and automatic historical rollback. If later
requirements include independent historical publication or transforming through Oracle
outages, revisit immutable input as an explicit architectural change. Retained output
alone would still need publication ordering rules to prevent old data replacing newer
Oracle data.

## References

- [dlt failure recovery and pending packages](https://dlthub.com/docs/running-in-production/running)
- [dbt incremental models and unique keys](https://docs.getdbt.com/docs/build/incremental-models)
- [dbt snapshots, timestamps, and full-refresh behavior](https://docs.getdbt.com/docs/build/snapshots)
- [Airflow backfill concurrency and ordering](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html)
- [Oracle commit-outcome uncertainty and Transaction Guard](https://docs.oracle.com/en/database/oracle/oracle-database/26/adfns/transaction-guard.html)
