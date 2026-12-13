# Pipeline recovery runbook

This runbook applies to pipelines using a mutable DuckDB database as live publication
input. Each pipeline keeps an ordinary dlt ingest script, dbt project, and DAG; its
author documents the retry/replay behavior appropriate to its sources and models.
These are operational policies, not a common-code enforcement framework.

## Choose a reporting workflow

| Workflow | Normal publication | Recovery |
| --- | --- | --- |
| Full build and `replace` | Rebuild from complete upstream state and replace the Oracle target in one transaction. This is the default when a source change can affect many output rows. | Retry the same validated snapshot while its DuckDB output is current, or publish a newer complete rebuild. A rebuild can incorporate late data and remove rows absent from the report. |
| Incremental build and watermarked `merge` | dbt recomputes affected rows and stamps actual changes with `_last_updated_at`. Oracle merges rows after its last committed checkpoint. | A later successful publication catches outstanding rows after an Oracle failure. Replay landed input if dbt missed it. Business ordering decides whether late events change current state. Use an explicit delete mechanism or full replacement for hard deletes. |
| Reproducible output batch and `append` | dbt exposes just the batch to insert and supplies a stable output batch ID. Oracle commits the insert and its receipt together. | Replay the failed batch with the same ID. A committed receipt makes a retry skip the insert, including after a lost commit acknowledgement. Late data can produce a new output batch. |

Ingestion can be incremental in all three workflows. Full reporting builds still
need complete upstream state, even when the last landed load contains only deltas.
See the [publisher guide](../plans/shared-publisher.md) for configuration and DDL.

Sections 1-4 of the [review follow-up plan](../plans/pipeline-review-follow-up.md) are
implemented: partition-date selection fixes, required normal-run freshness separate
from build, no DAG docs generation, manual replay/no-new-data handling, and per-task
retry overrides. Section 5's direct batched merge is implemented too, without the
older staging-table proposal. CWE's replace strategy/schema are unchanged.

## Freshness, documentation, and no new input

The normal stage flow is `ingest -> freshness -> transform (dbt build) -> publish`,
with native branch/short-circuit tasks for replay, input, and publication decisions.
Freshness is a required step on normal runs; each dbt project's source configuration
determines which checks execute. With no configured freshness checks, the command
has nothing to check and succeeds with default warning settings. Do not promote the
no-checks warning to an error if relying on that behavior. A configured freshness
error blocks build/publication. Retrying build does not rerun freshness.

`dbt docs generate` is removed from the DAG, not moved into another task.
Generate a documentation site separately if needed. Keep retained build manifests,
run results, freshness results, and logs; do not delete existing catalogs. Freshness
and build retain independent `freshness_try_<n>`/`transform_try_<n>` artifacts and logs
under `data_lake/dbt/<dag_id>/<sanitized-run-id>/`.
For deployments moving from `runtime/`, update any configured paths and rebuild
before publishing a run whose stored artifact path points to the old directory.

An incremental source finding nothing new is not necessarily a failure. After
successful ingestion with no package, the task logs that outcome, runs normal
freshness, and skips build/publication. CWE separately requires a snapshot package.
A completed empty snapshot is different: its load ID identifies actual input that
may legitimately produce empty target tables, subject to project tests. Neither case
should silently fall back to a different/latest load.

## Publication replay policy

Retry or clear `publish` alone only while the database still contains the unchanged
output of that run's successful transform and required tests. Confirm that no later
transform attempt, manual dbt/SQL command, restore, or other writer has touched the
database. A later failed transform counts as a possible change.

This restriction is enforced operationally. The publisher does not detect a mismatch
between retained dbt artifacts and live DuckDB contents. If unchanged input cannot be
established, do not run publish alone.

During automatic retries, keep later runs, backfills, and manual writers from changing
the database. After retries are exhausted, a later validated full snapshot or a
watermarked merge can publish. A later watermarked merge includes outstanding changes
already present in DuckDB. Recover a missed append batch separately from retained
input. Pause the pipeline if recovery depends on preserving the current DuckDB
contents. Check active tasks and writers before maintenance.

An Airflow pool, when provisioned, prevents simultaneous tasks; it does not reserve
DuckDB for a run between tasks. `max_active_runs=1` also does not cover manual writers
or independently configured backfills. Operators must coordinate those activities.

## Responding to a publication failure

1. Check the failing task's logs, selected artifact directory, and the last successful
   transform. Check actual execution order, including failed attempts and manual work;
   do not infer database contents from a DAG's logical date.
2. Hold later writes if recovery depends on the current DuckDB contents. For a
   watermarked model, a later successful build can publish the outstanding changes.
3. Establish whether input is unchanged. If it is, repair the target/configuration issue
   and retry publish using the existing artifact path. Confirm the publication strategy
   is retry-safe, including an uncertain prior commit outcome.
4. If input changed or its identity is uncertain, do not retry publish alone. Recover
   transform and publication together under the model's recovery rules. For a complete
   table rebuild this normally means rebuilding the required graph from explicit
   retained input, rerunning required tests, and then publishing. Do not invoke ingest
   merely to recreate input that already exists in landing.
5. For incremental/SCD2 graphs, do not blindly clear an old transform against live
   state. Use the project's tested reconstruction/restore process in an isolated
   database, or explicitly abandon the old publication and publish a validated newer
   state. If no such recovery exists, stop rather than guessing.
6. Confirm target results, record the recovery/abandonment in normal operational notes,
   then resume scheduled runs. Publishing an older snapshot over newer Oracle contents
   is an intentional rollback and requires a separate operational decision.

## Ingest and transform recovery

- Preserve the dlt working directory across retries. Inspect/resume pending packages;
  do not delete working state to make an error disappear. Escalate terminal data errors
  rather than repeatedly retrying them unchanged.
- Build only from completed loads. If a dbt build failed after ingestion completed,
  replay the retained load IDs and rerun the required tests. A subsequent run covers
  the missed input when its selection includes it or it rebuilds from complete state.
- Distinguish a late event inside a selected file from a file that appears behind the
  extraction cursor. Apply the model's business ordering to late events. Discover or
  explicitly backfill files the cursor skipped, then replay their completed load IDs.
- Clearing ingest can perform another source extraction. Append-only landing may then
  contain the same business observations in different completed loads. Source fetching
  and replaying historical landing are distinct actions.
- Retry transform with its original input selection when available. The current
  helper passes ingest-returned IDs using `multiple_load_policy=last|all_returned`;
  `all_returned` means all IDs returned by ingest, not all landing history. The
  ingestion policy `all` is not accepted. Other pipelines may
  supply their own dbt vars/selectors without a generic selection-resolution task.
- The ingest result retains its attempt-start `load_date` for compatibility, but
  Airflow's load selection and direct dbt `latest` now use load IDs without that
  date. New landing directories use each package's persisted UTC creation date,
  unchanged across retries/resumption. Existing files are preserved, so legacy
  loads written with the attempt-date override can still span date partitions.
  When supplying manual `exact` selections, inspect actual landing paths rather
  than guessing a partition from completion time; use `load_ids` across all dates.
- Rebuild the required dbt selector and rerun required tests after a partial table
  build. Stateful models require their own proven retry procedure. Never mark a failed
  transform successful solely to release publication.
- Historical replay must identify retained input, intended code/configuration, initial
  state, and publication target. Do not use unresolved `latest` for historical recovery.
- Use an isolated DuckDB for exploratory/manual builds. Writing to production DuckDB
  invalidates the operational basis for replaying any earlier publication.

## Historical replay and backfills

Supply explicit selections through the dbt CLI/Make commands or the DAG's manual
replay configuration. Do not clear ingest as a substitute for replay; it may extract
again. Manual UI/CLI/API runs without replay configuration still perform normal
ingestion. Scheduled runs cannot request replay.

Manual replay bypasses ingestion and the normal source-recency gate, builds from
explicit retained input, and publishes after a successful dbt build by default.
Assess historical input using project tests and the documented reconstruction
procedure. Set `"publish": false` for a build-only replay when you want to inspect
the output in DuckDB first.

In a configured Airflow environment, this CWE replay builds and tests a retained
snapshot with publication disabled.

```bash
airflow dags trigger cwe_ingest --conf \
  '{"run_mode":"replay","load_selection":{"cwe":{"mode":"load_ids","load_ids":["123.456"]}},"publish":false}'
```

To publish the replay, omit the flag or set `"publish": true`. A history-aware
pipeline can select `mode: all` for its source.
Missing selection or `mode: latest` is rejected before extraction. Each dbt project
validates the fields/meaning of its explicit selection. The builder accepts the
project's `dbt_target`, `dbt_vars`, and optional `dbt_selector`; replay does not reset
the configured DuckDB or automatically add `--full-refresh`.

- `multiple_load_policy=all_returned` means loads returned by one ingestion.
- `load_selection: {cwe: {mode: all}}` means all retained, completed CWE landing history.
  Hold that history unchanged during rebuild/retries or use fixed load IDs.
- Date modes match actual landing directories, resolve completed IDs, and process
  whole loads. Selections do not exclude previously transformed loads. Each pipeline
  owns its processing window and recovery procedure; replay explicit load IDs or a
  wider date range when missed loads fall outside the normal window. Repeated input
  must be safe for the consuming models.
- Selections are keyed by dbt source name. Normal runs replace only the builder's
  `ingest_source` entry; other configured selections remain intact. Replay overrides
  the supplied source entries, preserving unspecified configured entries.
- Pipeline authors document supported load-selection modes and the ranges required
  for recovery. Inventory replays include every completed load from the first load
  being replayed through the latest completed load at replay setup. See the
  [inventory load-selection policy](../../airflow/dags/support/inventory/README.md#load-selection-and-replay).
- For multi-source builds, retain the exact source selections and resource object
  keys needed to reproduce the output. Use that provenance to recover the dbt build.
  Publication checkpoints and receipts track reporting targets and output batches.
- `{mode: lookback, days: N}` selects package dates from the dbt invocation's UTC date minus
  N days through today, inclusive. `days=0` selects today. A later retry can move
  the window; use fixed date ranges/load IDs for reproducible recovery.
- Selecting all history does not automatically reconstruct incremental/SCD2 state.
  Follow the project's initial-state, ordering, and rebuild/restore procedure. Do
  not blindly add `--full-refresh` or publish old results over newer Oracle data.
- CWE's current reporting models assume one snapshot. Use explicit load IDs for
  that product; whole-history models must define their own interpretation.

Backfill-specific integration is deferred until a pipeline actually processes
calendar partitions. Manual replay covers today's retained-load/history needs; do
not invent a schedule for CWE (`schedule=None`). If a future pipeline uses native
Airflow backfill, its author must map run intervals to retained input and coordinate
normal runs, ordering, and the independently configured backfill concurrency.

## Publication guarantees and limits

Transactional replace retries with unchanged input converge to the same table data.
It does not preserve historical Oracle contents or provide an audit of every committed
state. Treat an error during commit as an unknown outcome until verified or safely
reapplied; Airflow task failure alone does not prove Oracle rolled back.

For merge, incoming DuckDB rows are sent in bounded batches directly
to an Oracle `MERGE` through `executemany()`, without a temporary staging table.
Keep all selected model writes in one transaction by default; batching does not
mean committing each batch. Commit once after success and roll back pre-commit
failures. Use suitable keys and indexes, and unique, non-null incoming keys.

Reapplying a plain merge with older values can overwrite newer values. Coordinate
ordering and assess target triggers in the project's runbook. With `use_watermark`,
the next successful publication sends outstanding current-state rows, including
after an uncertain prior commit. Serialize DuckDB writers and reseed explicitly
when restoring an older database or an empty target. Missing source keys leave
existing Oracle rows in place.

For retry-safe append, use `meta.publish.append_batch_id`. Rebuild the same logical
output batch with the same ID when replaying. Publish each batch separately when
replaying multiple batches. A new ID is for a new, nonoverlapping output batch.

Plain append inserts exactly the supplied rows; it does not discover deltas or
deduplicate retries. A project publishing an accumulated incremental table must first
expose its intended batch in dbt. Disable automatic publication retries unless the
project has a tested deduplication/recovery procedure; a uniqueness error alone is
not proof that every row from a previous attempt was published successfully.

Use ordinary per-task settings in any DAG adopting non-idempotent append. Keep
the handles returned by its keyword-argument `build_pipeline(...)` call as `tasks`,
then configure publication before leaving the DAG definition:

```python
tasks["publish"].retries = 0
```

Other tasks retain their DAG defaults; freshness can be overridden independently.
CWE's existing replace retry default is unchanged. Incremental/SCD2 transform retry
safety remains a project responsibility. Custom DAGs can instead import the tasks
directly from `support.common.airflow_tasks` and configure `.override(retries=0)`
before task creation. Keep the required success dependencies when changing wiring
or trigger rules. Disabling automatic retries is not commit reconciliation:
inspect an uncertain outcome before a manual retry.

Merge preflight validates configured columns and input key uniqueness/nullability,
including empty string/byte keys. Zero-row target queries check selected objects
and columns and supply native bind types. Detected errors block all target DML.

Deployment owns compatible types/precision, enabled/validated target primary/unique
constraints, indexes, and matching key equality/collation semantics; these are not
revalidated by the publisher. Normalize/cast keys in dbt and verify the contract in
pipeline-specific deployment/integration tests. A precision or equality mismatch
can silently lose values or match the wrong rows, even if runtime preflight passes.
There is no runtime key-type whitelist. Broader data quality remains in dbt tests.

Empty source behavior differs: replace clears the table; append/merge leave it
unchanged. A zero return value means zero input rows, not an empty Oracle table.
The publisher does not discover a delta or delete keys missing from a merge batch.
Do not add per-batch commits to work around transaction-space errors; size/tune the
publication or design an explicit different transaction boundary first.

Replace assumes controlled targets without concurrent replacement writers or
unexpected row-changing triggers. No strategy performs a final whole-target count
check. Successful DML/commit is the success criterion; any required reconciliation
is a separate operational check. Native file/JSON/Oracle errors are not wrapped in
custom artifact/schema exceptions.

Artifacts and logs support investigation but cannot reconstruct published rows without
appropriate landing history, code, dependencies, reference data, and transform state.
If these requirements cannot be met, independent historical publication replay remains
unsupported until immutable publication input or another explicit recovery design is
introduced.
