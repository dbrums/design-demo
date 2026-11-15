# Plan: address the pipeline design review

Status: section 1 implemented; sections 2-5 remain proposed. It complements the
[shared publisher plan](shared-publisher.md), which owns append/merge development.

Keep normal dlt scripts, dbt projects, and Airflow tasks. Make targeted correctness
and orchestration changes, not a pipeline framework. Append-only landing and
historical replay/concurrency restrictions remain documented policies. Do not add
custom dlt subclasses, a generic selection resolver, run receipts, generation guards,
or immutable publication packages.

## 1. Fix load selection across retries and date partitions

Implemented with Airflow policy tests and isolated dbt/DuckDB fixture tests. Existing
landing files, dlt state, and runtime layout are unchanged.

Addresses review finding 1. Work in `support/common/airflow_tasks.py`, the CWE
`selected_load` macro, and focused tests.

- For the existing `last` policy, pass `mode: load_ids` containing the last returned
  load ID. Rename the ingestion policy `all` to `all_returned`: it selects all IDs
  returned by that ingestion, not all landing history. Accept only `last` and
  `all_returned`; reject the old `all` spelling without a compatibility alias.
  Do not claim that list position establishes business chronology for other sources.
- Keep dbt's separate `load_selection: {mode: all}` unchanged: that means all retained
  landing history with successful completion markers. An ingestion-return policy
  and a dbt input-selection mode are different settings, despite the old shared name.
- Stop attaching the retry attempt's current date to an existing load's identity.
  The ingest result's current `load_date` can remain for compatibility, but must not
  be used as authoritative partition metadata.
- Change CWE's direct-run `latest` macro to return the selected completed load ID,
  without treating the completion timestamp's date as the data partition date.
- Keep explicit `exact` date/ID selection for callers that actually know the paths.
  Keep completed-load filtering and literal load-ID predicates in dbt.
- Do not move or rewrite existing landing files, dlt state, or retained artifacts.
  Any later improvement to dlt's date-layout configuration is separate from this fix
  and must remain compatible with existing paths.

Acceptance: fixtures with one load spread across two UTC date partitions, and a load
completed on a later date, return all selected rows. Incomplete loads are excluded.
Cover Airflow `last|all_returned`, rejection of the old `all` spelling, direct
dbt `latest`, and full-history `mode: all`, with no partition inventory service or
private dlt package inspection.

## 2. Separate freshness, build, and documentation tasks

Addresses review finding 2 and the agreed freshness/build separation. Keep the
existing `ingest`, `transform`, and `publish` task IDs so their history remains
recognizable; `transform` will run only `dbt build`, including its tests.

For normal CWE runs, the intended task order is:

```text
ingest -> freshness -> transform (dbt build) -> publish -> docs
```

- Freshness is an optional, pipeline-configured prerequisite. When enabled as a
  gate, a failed check blocks build/publication; build retries do not rerun freshness.
  Disabling it omits the task/dependency rather than skipping the rest of the DAG.
- Keep CWE's marker selector and thresholds in its project/DAG configuration, not
  as requirements for every pipeline. Historical processing can omit recency checks
  deliberately. Marker freshness measures recent ingestion, not necessarily source
  event/business freshness, and is a point-in-time check rather than a lasting lease.
- Keep dbt model execution, seeds/snapshots as selected, and data tests together in
  `dbt build`; do not recreate dbt's graph or test scheduling in Python.
- Run optional docs after successful publication to avoid concurrent processes
  opening the shared DuckDB. Retain normal success dependencies: a docs task must
  not mask an upstream failure by using an unconditional success-producing leaf.
  In build-only replay, docs follow the successful build instead; an intentionally
  omitted publication must not accidentally skip docs or hide a failed build.
- Give freshness and docs their own retries and task-attempt logs/artifacts. Retain
  existing `transform_try_<n>/artifacts/` build paths and their XCom contract. Add
  sibling `freshness_try_<n>` and `docs_try_<n>` directories under the existing dbt
  run path; do not migrate old directories or overwrite the build's manifest/results.
- Docs must use the intended build's selection/configuration. Choose compilation
  or build-manifest reuse according to the installed dbt command's requirements;
  do not run docs against a shared, overwritten `target/` directory.

A docs failure fails that task/DAG but does not undo or invalidate an already
committed publication. Retry docs alone while the intended workspace is unchanged;
otherwise generate docs for the current validated build. Do not clear publish or
transform merely to fix documentation.

Acceptance: demonstrate that freshness failure prevents build/publication, build
retry does not rerun freshness, and docs retry does not rebuild or republish. Test
task graphs with freshness/docs omitted and artifact isolation across attempts.

## 3. Remove snapshot assumptions from the reusable boundary

Addresses review finding 3. Keep CWE's behavior explicit while allowing other DAGs
to use ordinary dlt/dbt features.

- Common ingestion should return an empty `load_ids` list for a successful no-package
  outcome rather than unconditionally failing. Continue surfacing failed jobs.
  Preserve CWE's expectation of a completed snapshot in its own ingest entrypoint.
- A pipeline with legitimate no-data runs chooses its downstream behavior in its
  DAG, using native Airflow branching/short-circuiting or its own task wiring. Do
  not add shared `skip|fail|reuse` policies or silently select old/latest data.
  No-package and a completed package containing zero rows are different outcomes.
- Make the existing stage functions/decorators reusable independently; keep the
  convenience chain optional. A project can supply its own DAG and still call the
  common publisher without adopting CWE's task builder.
- Expose small explicit options for dbt target, optional freshness/docs, and normal
  dbt vars/selection. Keep CWE's existing selector/target as its configured defaults.
  More specialized CLI workflows belong in pipeline-owned tasks, not a custom
  command/configuration language or dynamically evaluated shell templates.
- Retain `multiple_load_policy=last|all_returned` as a convenience for current-ingest
  selection, not a mandatory strategy. Pipeline-owned SQL/vars may select retained
  input, bounded deltas, or history and use normal incremental/snapshot models.

Acceptance: CWE still rejects a missing snapshot; a small incremental-source fixture
can complete with no new package without publishing empty replacement tables.
Demonstrate explicit historical vars, a non-default dbt target, and an omitted
freshness check without invoking a resolver or performing a new extraction.

### One DAG with normal and replay modes

Use one DAG per pipeline with a small native Airflow branch, not a second replay DAG
or a generic replay engine. Reuse the build/publish task definitions and artifact
layout. The pipeline owns how its selection maps to SQL and how its state is rebuilt.

| Mode | Input and execution |
|---|---|
| Normal (default) | Ingest, optional freshness, build from returned loads, publish, optional docs |
| Replay | Skip ingest and recency checks; build from explicit retained input; optionally publish; optional docs |

Expose explicit run parameters through the pipeline's DAG. A manual full-history
rebuild could request:

```json
{
  "run_mode": "replay",
  "load_selection": {"mode": "all"},
  "publish": false
}
```

- Scheduled runs use normal mode. Manual runs default to normal but may explicitly
  request replay. Operator-created backfills may also request replay where the
  pipeline supports meaningful time partitions; do not reject all backfill replays.
  Reject an explicit replay request on a scheduled run with a small context check.
- Replay requires explicit input selection, such as retained load IDs, a date range,
  or `mode: all`; do not fall back to the current ingestion or implicit `latest`.
  Publication defaults off for replay and requires an intentional opt-in.
- Full-history selection is not itself a reconstruction algorithm. Each project
  documents initial state, code/vars, ordering, and whether it needs a clean/isolated
  DuckDB, a full refresh, or chronological batch processing. Do not automatically
  apply `--full-refresh` to every replay or assume it resets snapshot/SCD2 state.
- CWE's current single-snapshot product is not an all-history model. Demonstrate
  full-history rebuilding with an appropriate fixture/project, not by feeding every
  CWE snapshot into models whose keys assume one snapshot. Validate declared input
  expectations through project tests and documentation, not a capability matrix.
- Serialize ordinary runs of this DAG with `max_active_runs=1`. Coordinate backfills
  and external writers operationally; their concurrency is not covered by that
  setting alone. Hold other writes through any intended publication. For `mode: all`,
  keep the selected landing history unchanged during rebuild/retries or use explicit
  fixed input IDs. No shared resolver or durable selection registry is introduced.

### Native backfill where intervals have meaning

Use Airflow backfill for calendar-partition reprocessing, such as rebuilding each
day in a historical month. The pipeline must define its timetable/data intervals and
map each interval to the intended retained data, distinguishing business/event time
from landing ingestion time. Backfill creates runs; it does not implement that mapping
or automatically bypass extraction. Each run processes its own interval, not all
history again. Ad hoc load-ID selection and a whole-history rebuild remain manual
replay requests rather than artificially scheduled backfills.

CWE currently has `schedule=None`; do not add an artificial schedule merely to use
backfill. For future stateful interval pipelines, document chronological execution
and initial-state requirements, set backfill concurrency explicitly, and coordinate
normal runs. A backfill's active-run limit is independent of the DAG's limit.

Acceptance: test manual normal/replay runs, replay without ingestion/freshness,
publication default-off and explicit opt-in, and failure/skip propagation through
both branches. Test `mode: all` against a history-aware fixture and an explicit-load
replay against CWE. A separate time-partitioned fixture verifies interval-specific
backfill selection without re-extraction; CWE must not imply native backfill support.

## 4. Make per-task retry settings usable before append ships

Addresses review finding 4. Add a small task-override argument to the convenience
builder and apply ordinary Airflow decorator/operator overrides. For example:

```python
build_pipeline(
    PIPELINE_SPEC,
    dags_directory=DAGS_DIR,
    task_overrides={"publish": {"retries": 0}},
)
```

Do not inspect strategy metadata to create an automatic retry policy engine. A DAG
author chooses retries, with the following documented default guidance:

- Keep existing CWE replace retries while live input is unchanged.
- Disable automatic publication retries for plain append unless the project has a
  tested deduplication/reconciliation procedure. Mixed-strategy publication is also
  non-repeatable if it contains a non-idempotent append.
- Disabling retries does not resolve a lost commit acknowledgment; inspect/reconcile
  the outcome before any manual rerun. A uniqueness error is not a success signal.
- Transform retries remain the project's responsibility for incremental/SCD2 state.

Acceptance: the generated publish task has zero retries while ingest/transform keep
their DAG defaults. A docs-only retry cannot call publication again. Document the
override alongside the append example before enabling append in a real pipeline.

## 5. Specify merge staging ownership and implementation defaults

Addresses review finding 5 in the [publisher plan](shared-publisher.md).

- Use a distinct pre-created transaction-scoped staging table for each selected
  merge model within a publication. Reject duplicate staging-table assignments
  before writes. Do not rely on `ON COMMIT DELETE ROWS` to clear between models:
  all models share one commit. Separate sessions can use the same table definition.
- Validate that configured staging objects have the expected temporary/transaction
  lifetime, required columns, and key-compatible types; do not accept a permanent
  table as if it provided session isolation.
- Treat target key constraints as our integrity policy, not an Oracle SQL syntax
  requirement. Keep runtime DDL out of publication.
- Retain staged set-based merge as the chosen large-dataset implementation, and one
  transaction across selected models as the atomicity default. Benchmark actual
  data widths, indexing, and transaction/temp-space costs; these choices are not
  universal mandates derived from the reference examples.

Acceptance: real Oracle tests cover two merge models in one transaction, rejection
of accidental staging reuse, isolation between sessions, cleanup after transaction
end, and rollback of earlier model changes when a later model fails. Keep mocked
tests for SQL/configuration logic, not as proof of transaction behavior.

## Delivery order and completion

1. Ship section 1 as a small correctness fix, independent of publisher expansion.
2. Implement sections 2-4 together so task separation, per-task retries, pipeline
   options, normal/replay branching, and artifact paths have one coherent interface.
   Preserve current CWE data semantics and explicitly document its additional task
   IDs. Include the `all_returned` migration and the manual/full-history and native
   interval-backfill examples appropriate to each pipeline.
3. Implement the shared publisher plan; the retry override is required before append
   onboarding, and section 5's staging rules are required before merge onboarding.
4. Update the README, CWE dbt README, and recovery runbook when behavior actually
   changes. Include one fixture-based dlt -> dbt -> Oracle smoke test, command/task
   retry tests, and the publisher plan's representative performance measurements.

Existing runtime data is preserved throughout. Historical publish-only replay remains
operationally restricted to unchanged live input; none of this work makes retained
dbt JSON an immutable snapshot or promises generic exactly-once execution.

## References and limits

- [DuckDB/dbt example](https://duckdb.org/2025/04/04/dbt-duckdb): native sources/models
  and PostgreSQL publication, not validation of our Oracle implementation.
- [dlt Airflow integration](https://dlthub.com/docs/walkthroughs/deploy-a-pipeline/deploy-with-airflow-composer)
  and [recovery](https://dlthub.com/docs/running-in-production/running): use existing
  lifecycle/retry mechanisms; do not copy isolated-worker settings while assuming
  durable local pending-package recovery remains unchanged.
- [Airflow task guidance](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html#creating-a-task)
  and [dbt build](https://docs.getdbt.com/reference/commands/build): repeatable task
  authoring and dbt-owned execution/testing, not a custom policy engine.
- [Airflow backfill](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html):
  schedule-based historical runs and independently configured backfill concurrency,
  not automatic replay of a source's retained load history.
- [Community implementation](https://github.com/Ddscully/dlt-dbt-duckdb-evidence):
  fixture-based CI is useful precedent; its DuckLake/Dagster/publication choices
  differ from this repository's append-only files and Oracle target.
