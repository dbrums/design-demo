# Plan: address the pipeline design review

Status: sections 1-5 implemented. It complements the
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
- Keep dbt's separate `load_selection: {cwe: {mode: all}}`: that means all retained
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

## 2. Separate required freshness from build; remove docs from the DAG

Implemented with independent freshness/build commands and attempt directories.

Keep the existing `ingest`, `transform`, and `publish` task IDs. Add `freshness` as
a separate prerequisite for normal runs; `transform` runs only `dbt build` and its
selected tests, seeds, and snapshots. The intended normal flow is:

```text
ingest -> freshness -> transform (dbt build) -> publish
```

- Run `dbt source freshness` for configured sources, without a hardcoded CWE marker
  selector or an optional-freshness flag. Source definitions in each dbt project
  determine which checks run and their warning/error thresholds. With no freshness
  configured, no checks execute; test that this succeeds under our warning settings.
- A freshness error blocks build/publication. Build retries do not rerun freshness.
  Marker freshness measures recent ingestion, not necessarily business/event recency,
  and remains a point-in-time check rather than a lasting guarantee.
- Historical replay intentionally uses retained input and bypasses the normal-run
  recency gate. Its input validity is assessed by project tests and replay procedures,
  not by pretending old data should have a recent ingestion timestamp.
- Remove `dbt docs generate` from the task chain entirely. Publication needs the
  build's `manifest.json` and `run_results.json`, not the generated catalog. Generate
  a documentation site separately when someone needs it; do not add a docs task,
  optional-docs flag, or docs retry path to this work.
- Keep dbt's own build/test dependency semantics; do not recreate its graph in Python.
  A failing build/test must still prevent publication, including through replay
  branching. Do not use an unconditional success-producing leaf to mask failures.
- Give freshness its own attempt-scoped artifacts/logs under `freshness_try_<n>`.
  Preserve `transform_try_<n>/artifacts/` and the existing build-path XCom contract.
  Do not overwrite build artifacts, migrate old directories, or delete old catalogs.

Acceptance: freshness failure prevents publication; build retry does not rerun
freshness; projects without freshness checks succeed; no docs command/task executes.
Verify artifact isolation and that publication still consumes the successful build.

## 3. Support explicit replay and legitimate no-new-data runs

Implemented with native Airflow branching/short-circuit tasks. `route` validates
run configuration before ingestion; `select_input` joins the paths after normal
freshness and skips downstream work on no package; `should_publish` runs only after
a successful build. `publish` remains the only leaf, so upstream failures cannot be
hidden by an unconditional success task. Projects own selection-mode validation.

Keep this limited to concrete needs. Do not turn the task helper into an independently
composable task library or add generic policy/command APIs.

### Successful ingestion with no new package

An incremental source can find no changes and return no load IDs without an error.
This was verified with the installed dlt version: the first run loaded a record; the
next run against the unchanged source returned no load IDs.

- Let common ingestion return an empty `load_ids` list after a successful no-package
  run; continue surfacing failed jobs. CWE may enforce its own expectation that a
  complete snapshot produces a load package in its pipeline-owned entrypoint.
- For a legitimate no-new-data normal run, log the outcome, still run the normal
  freshness check, and skip build/publication using native Airflow control flow.
  A configured freshness error can still fail the run. Do not silently reuse old
  input or publish an empty replacement table.
- A completed package containing zero rows is different from no package. Do not
  automatically skip a valid empty snapshot; project tests decide whether it is
  acceptable. Do not introduce a shared `skip|fail|reuse` policy matrix.

### One DAG with normal and replay modes

Use one DAG per pipeline and a small native branch. Reuse the existing build/publish
tasks and artifact paths. Keep ordinary dbt vars/selection and a configurable dbt
target rather than hardcoding `dev`; defer any broader task-library restructuring.

| Mode | Input and execution |
|---|---|
| Normal (default) | Ingest, required freshness, build from returned loads, publish |
| Replay | Skip ingestion/recency checks; build from explicit retained input; optionally publish |

Normal ingestion keeps `multiple_load_policy=last|all_returned`. Replay supplies an
explicit dbt selection instead. A manual full-history request could be:

```json
{
  "run_mode": "replay",
  "load_selection": {"cwe": {"mode": "all"}},
  "publish": false
}
```

- Scheduled runs use normal mode. Manual UI/CLI/API runs default to normal and may
  explicitly request replay. Reject an explicit replay request on a scheduled run.
  Native backfill integration is deferred, not a promised generic feature.
- Require replay selection: retained IDs, a date range, or `mode: all`. Do not fall
  back to ingestion or implicit `latest`. Publication defaults off for replay and
  requires an intentional opt-in.
- Full-history selection is not a rebuild algorithm. Each project documents initial
  state, ordering, code/vars, and whether it needs a clean/isolated DuckDB, a full
  refresh, or chronological processing. Do not automatically add `--full-refresh`
  to every replay or assume that it resets snapshot/SCD2 state.
- CWE's current product assumes one snapshot. Use a history-aware fixture to test
  `mode: all`, rather than forcing every CWE snapshot into those models. Validate
  project expectations through dbt tests and documentation, not a capability matrix.
- Use `max_active_runs=1` for ordinary runs and coordinate external writers
  operationally. Preserve live input through any intended publication. Keep selected
  landing history unchanged during all-history rebuild/retries or choose explicit
  fixed IDs. No resolver, registry, or custom concurrency guard is introduced.

### Defer backfill-specific work

No current pipeline requires one run per historical calendar partition. CWE has
`schedule=None`; do not invent a schedule, backfill API, or interval-test project.
Manual replay covers retained load IDs, arbitrary ranges, and whole-history rebuilds.

If a later daily/monthly pipeline needs partition reprocessing, use native Airflow
backfill then. That project must map its intervals to actual retained data and assess
state/order requirements. Backfill concurrency is independent of the DAG's limit,
so normal runs and external writers would still require operational coordination.

Acceptance: CWE rejects a missing snapshot; a no-new-data incremental fixture runs
freshness without building or publishing empty data. Test normal/replay branching,
explicit historical vars, a non-default dbt target, publication default-off/opt-in,
and failure/skip propagation. Verify explicit-load CWE replay and full-history
selection against a suitable fixture without new extraction. No backfill-specific
implementation or tests are required now.

## 4. Make per-task retry settings usable before append ships

Implemented using native operator settings. The standard composition now lives in
`support/common/pipeline.py`, separate from reusable tasks, and returns task handles.
Unspecified settings inherit normal DAG defaults.

Addresses review finding 4. Configure the returned operators directly, or use
ordinary `.override()` when composing the reusable tasks yourself. Keep the handles
returned by the keyword-argument `build_pipeline(...)` call as `tasks`, then:

```python
tasks["publish"].retries = 0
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
their DAG defaults. Freshness has independent retry settings. Document the override
alongside the append example before enabling append in a real pipeline.

## 5. Start with direct batched merge into Oracle

Implemented with real Oracle integration tests and local narrow/wide benchmarks.
The shared publisher guide records key/bind requirements and the measured LOB costs.
Subsequent simplification uses native column descriptions and checks only selected
relations. Type/precision/collation compatibility and target key constraints are
deployment/model policy; merge input duplicate/null checks remain in the publisher.
There is no runtime compatibility matrix or whole-target count reconciliation.

This decision supersedes the temporary-staging-table approach in the older
[shared publisher plan](shared-publisher.md). It is a publisher implementation detail,
not a new pipeline stage.

- Stream bounded batches from DuckDB and call `cursor.executemany()` with a bound
  Oracle `MERGE`, using a source expression such as
  `USING (SELECT :id AS id, :name AS name FROM dual)`. This avoids a separate Python
  `execute()`/network round trip for every row, but still executes the merge for
  each parameter set; it is not one set-based merge over the entire dataset.
- Reuse the current bounded reader, connection, and transaction handling. No staging
  table, staging metadata, staging DDL, or staging ownership/cleanup code is required.
- Validate declared keys/columns and reject null/duplicate incoming keys. Use suitable
  scalar target key types and indexes. Target key constraints are our integrity
  policy, not a prerequisite imposed by Oracle's MERGE syntax. Deploy target DDL
  separately; the publisher does not create or migrate schemas at runtime.
- Keep one Oracle transaction across selected models as the atomicity default.
  Commit once and roll back pre-commit failures. Repeating a deterministic merge
  with unchanged input can restore the same table data; append and ambiguous commit
  outcomes still require the retry rules in section 4 and the recovery runbook.
- Benchmark representative data volumes, row widths, indexing, and transaction costs.
  Direct batched merge is not guaranteed to outperform a staged set-based merge.
  Introduce staging only if measured results justify its extra schema/code costs.

Acceptance: real Oracle tests cover insert/update/unchanged rows, multiple batches,
keys and bind types, repeating unchanged input, mixed strategies, and rollback across
models. Keep focused mocks for SQL/configuration checks, not as proof of actual
transaction behavior. There are no staging isolation/cleanup requirements in this
initial implementation.

## Delivery order and completion

1. Completed: section 1's correctness fix, independent of publisher expansion.
2. Completed: sections 2-4 separate required normal-run freshness from build, remove
   docs generation from the DAG, add explicit replay/no-new-data control flow, and
   expose per-task retries. Preserve current CWE semantics and build artifact paths.
   Document manual explicit-load/full-history replay and the no-new-data outcome;
   do not add optional task switches or backfill-specific machinery.
3. Completed: shared publisher replace/append/direct batched merge, with the retry
   override already available. Section 5's direct merge replaces staging tables.
4. Completed: README, CWE dbt README, recovery runbook, fixture-based dlt -> dbt view
   -> Oracle smoke test, task/retry tests, real Oracle strategy/rollback/commit-outcome
   tests, and local narrow/wide measurements. Production workloads still need their
   own representative benchmarks and operational recovery procedures.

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
  a native option for a future time-partitioned pipeline, deferred from this work.
- [python-oracledb batch execution](https://python-oracledb.readthedocs.io/en/stable/user_guide/batch_statement.html)
  and [cursor API](https://python-oracledb.readthedocs.io/en/stable/api_manual/cursor.html#Cursor.executemany):
  bounded array-bound DML can avoid per-row client round trips without staging tables.
- [Community implementation](https://github.com/Ddscully/dlt-dbt-duckdb-evidence):
  fixture-based CI is useful precedent; its DuckLake/Dagster/publication choices
  differ from this repository's append-only files and Oracle target.
