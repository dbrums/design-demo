# Pipeline recovery runbook

This runbook applies to pipelines using a mutable DuckDB database as live publication
input. Each pipeline keeps an ordinary dlt ingest script, dbt project, and DAG; its
author documents the retry/replay behavior appropriate to its sources and models.
These are operational policies, not a common-code enforcement framework.

The current publisher implements transactional replacement only. See the
[shared publisher plan](../plans/shared-publisher.md) for proposed append/merge support;
those strategies will have different retry behavior.

Section 1 of the [review follow-up plan](../plans/pipeline-review-follow-up.md) fixes
partition-date assumptions. The remaining sections propose separate freshness/build/
docs tasks and per-task retry overrides. The current transform task still runs all
three dbt commands; independent retries are not implemented yet.

## Publication replay policy

Retry or clear `publish` alone only while the database still contains the unchanged
output of that run's successful transform and required tests. Confirm that no later
transform attempt, manual dbt/SQL command, restore, or other writer has touched the
database. A later failed transform counts as a possible change.

This restriction is enforced operationally. The publisher does not detect a mismatch
between retained dbt artifacts and live DuckDB contents. If unchanged input cannot be
established, do not run publish alone.

During automatic retries, keep later runs, backfills, and manual writers from changing
the database. After all retries are exhausted, a failed DAG run no longer blocks new
runs. Pause the pipeline before another run writes if the failed publication must
remain recoverable. Pausing stops future scheduling; it does not cancel work already
running, so check active tasks and writers as well.

An Airflow pool, when provisioned, prevents simultaneous tasks; it does not reserve
DuckDB for a run between tasks. `max_active_runs=1` also does not cover manual writers
or independently configured backfills. Operators must coordinate those activities.

## Responding to a publication failure

1. Check the failing task's logs, selected artifact directory, and the last successful
   transform. Check actual execution order, including failed attempts and manual work;
   do not infer database contents from a DAG's logical date.
2. Hold later writes while deciding whether to recover or abandon this publication.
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
  date. This includes files across date partitions for resumed loads. When supplying
  manual `exact` selections, inspect actual landing paths rather than guessing
  a partition from completion time; use `load_ids` to select across all dates.
- Rebuild the required dbt selector and rerun required tests after a partial table
  build. Stateful models require their own proven retry procedure. Never mark a failed
  transform successful solely to release publication.
- Historical replay must identify retained input, intended code/configuration, initial
  state, and publication target. Do not use unresolved `latest` for historical recovery.
- Use an isolated DuckDB for exploratory/manual builds. Writing to production DuckDB
  invalidates the operational basis for replaying any earlier publication.

## Publication guarantees and limits

Transactional replace retries with unchanged input converge to the same table data.
It does not preserve historical Oracle contents or provide an audit of every committed
state. Treat an error during commit as an unknown outcome until verified or safely
reapplied; Airflow task failure alone does not prove Oracle rolled back.

When merge is added, reapplying unchanged deterministic input can converge on the
same table data, but an old batch can overwrite newer values. Coordinate ordering
and assess target triggers/side effects in the project's runbook. Missing source
keys will not imply deletion in the initial merge implementation.

Plain append will insert exactly the supplied rows; it will not discover deltas or
deduplicate retries. A project publishing an accumulated incremental table must first
expose its intended batch in dbt. Disable automatic publication retries unless the
project has a tested deduplication/recovery procedure; a uniqueness error alone is
not proof that every row from a previous attempt was published successfully.

Artifacts and logs support investigation but cannot reconstruct published rows without
appropriate landing history, code, dependencies, reference data, and transform state.
If these requirements cannot be met, independent historical publication replay remains
unsupported until immutable publication input or another explicit recovery design is
introduced.
