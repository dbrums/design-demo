# Learning activity demo implementation plan

Build the [learning activity walkthrough](../../demo-walkthrough.md) as one
Airflow pipeline using prepared JSONL files, dlt, the local data lake, dbt on
DuckDB, and the shared Oracle publisher. Invoke drives preparation and the live
steps. The PostgreSQL replicas and dashboard shown in the walkthrough are
story context. The live demo starts at the local source folder and ends at
Oracle queries.

Review each phase at its checkpoint before starting the next one.

## Phase 1. Publish successful replays by default

- Update `_run_options` in the shared Airflow pipeline builder so an omitted
  `publish` flag enables publication for valid manual replays. Keep explicit
  `publish: false` available for build-only runs.
- Reuse the existing dependency on a successful dbt build. Keep manual replay
  validation, explicit per-source load selection, and routing around ingest
  and source freshness. Required audit failures must still block publication.
- Update the shared replay tests for omitted, true, and false values. Cover
  failed replay builds and normal-run behavior. Review checked-in replay
  examples and invocations for ones intended to be build-only. Set
  `publish: false` explicitly in those cases and update the README and recovery
  runbook to describe the shared default.

**Review checkpoint** — The Airflow tests pass. A valid replay with the flag
omitted reaches the publisher after a successful build. An explicit false value
skips publication, and a failed dbt audit blocks it.

Phase 1 passed this checkpoint in the shared Airflow test suite. The checked-in
build-only replay examples explicitly set `publish: false`.

[Shared pipeline builder](../../airflow/dags/support/common/pipeline.py) ·
[Airflow tests](../../tests/unit/test_airflow_tasks.py) ·
[Recovery runbook](../operations/pipeline-recovery.md#historical-replay-and-backfills)

## Phase 2. Prepare the fixtures and wire local ingestion

- Add Invoke to the locked development dependencies and put the collection in
  `demo_tasks.py`. Add `prepare`, `reset`, and `run --step=NNNN` around the same
  activities DAG used throughout the walkthrough. Use the locked project and
  Airflow environments for their respective commands.
- Generate deterministic numbered JSONL fixtures under
  `data_lake/demo/activities/fixtures/`. Keep the walkthrough's GUIDs, scores,
  and UTC timestamps fixed. Give each normal batch 1,000 rows, including 500
  per zone. Fill the remaining rows with valid type and subtype pairs and
  varied scores and completion times. Batch 1 contains Fall and Winter,
  Batch 2 contains the correction and offline upload, and Batch 3 contains the
  cross-zone GUID collision. Prepare Batch 4 variants and the profiling sample
  separately.
- Have each live step copy only its prepared file into `activities_source_data/`
  under the original filename. Publish the complete file to that folder in
  one rename so dlt sees a complete batch. Use the existing filename-cursor
  pattern to land JSONL in `data_lake/landing/activities/` and select all load
  IDs returned by the ingest run.
- Have Invoke wait for the exact Airflow run and report its dbt artifact
  paths. Copy the dlt load IDs from the run's `ingest` task log, including
  Batch 3 when ingestion succeeds and the audit fails. Pass those IDs
  explicitly to the replay commands.
- Isolate the demo's dlt state, DuckDB file, Oracle tables and publication
  checkpoints, and Airflow run artifacts. Reset the demo's working state and
  initial model configuration between rehearsals while keeping the prepared
  fixtures available.

**Review checkpoint** — Preparation produces the same fixtures on repeat.
Release two files in order and verify their landing files, completed-load
markers, and IDs in the ingest logs. A repeated ingest of those filenames
returns no new load. Reset restores the demo's starting state for another run.

Verified with local Airflow. Batches 1 and 2 each landed 1,000 rows with
a distinct completed dlt load ID. Repeating either filename returned
an empty load list. A timed-out invocation resumed the same Airflow run.
Reset preserved all 32 prepared files, and Batch 1 loaded again afterward.
At this checkpoint the Activities DAG ran ingestion only.

[Invoke collection](../../demo_tasks.py) ·
[Filesystem ingest pattern](../../airflow/dags/support/inventory/ingest.py) ·
[Shared ingestion](../../airflow/dags/support/common/ingestion.py)

## Phase 3. Build the activities models and publish Batches 1 and 2

- Scaffold the activities dbt project with Copier. Connect it to `cyber_dbt`,
  the completed-load setup, and the activities reporting selection. Declare
  the source columns and add dbt checks for valid type and subtype pairs, the
  0.0–100.0 score range, and the expected timestamp ordering.
- Apply the initial Winter filter before merging current state. Deduplicate
  selected activity versions at `(zone, activity_id)` and use
  `merge_update_condition` to update a matched row only when the incoming
  source `updated_at` is newer. Keep `completed_at` as the reporting date.
- Preserve the zone and GUID in the internal current-state model. Initially
  expose the GUID as the reporting key, and audit that key against the
  combined DuckDB state before the reporting merge can hide a collision.
  Deploy the initial Oracle table with a matching key and column types.
- Use the shared Oracle publisher and its watermark for the activity output.
  Stamp accepted DuckDB inserts and updates with a fresh UTC
  `_last_updated_at`. The source `updated_at` orders activity versions, and the
  internal timestamp identifies changes for Oracle publication.
- Add the `scaffold`, `profile`, and `conventions` Invoke tasks. Run Testgen and
  fg-data-profiling on the prepared ordinary data. Rehearse a missing Oracle
  merge key and the restored configuration with dbt-bouncer.

**Review checkpoint** — Batch 1 lands both windows and publishes Winter scores
for both zones, including Quiz 1 at 70.0 and Quiz 2 at 80.0. Batch 2 updates
Quiz 1 to 85.0 and inserts Quiz 3 at 95.0 under Monday's completion date.
Walk one row from the source JSONL and dlt receipt through DuckDB to Oracle.

Verified with local Airflow, DuckDB, and Oracle. Batch 1 landed 251 Fall and
749 Winter activities. Oracle received the Winter rows, including Quiz 1 at
70.0 and Quiz 2 at 80.0. Batch 2 sent 1,000 changed rows through the Oracle
watermark, bringing the total to 1,748. Quiz 1 changed to 85.0, and Quiz 3
published at 95.0 under January 11, its original UTC completion date.
Reset cleared the Activities Oracle rows and checkpoint, and a fresh run of
both batches restored the same results.

DuckDB merges by zone and GUID in `int_activities_current`. The reporting
table projects the combined state and carries forward the internal row
timestamps. Its GUID uniqueness test runs before the Oracle merge. A separate
dbt test run confirmed that replaying Batch 1 preserves the corrected score
and that a cross-zone GUID collision fails the reporting audit.

The Copier, Testgen, fg-data-profiling, and dbt-bouncer demonstrations ran on
scratch data. Testgen suggested GUID uniqueness and a score range of 0–100.
The GUID suggestion reflects the ordinary sample. The grading rules set the
score limits and the valid type and subtype pairs. dbt-bouncer rejected the
missing Oracle merge key and passed all 97 checks after it was restored.

[Shared dbt package](../../airflow/dags/support/common/dbt/README.md) ·
[Oracle publisher](../../airflow/dags/support/common/reporting.py) ·
[Profiling and Testgen examples](../../airflow/dags/support/inventory/README.md#testgen-review)

## Phase 4. Recover from the GUID collision and add Fall results

- Release Batch 3. Require the expected cross-zone GUID audit failure and
  verify that Oracle still has the Batch 2 results. Preserve Batch 3's
  completed load for recovery.
- Derive one reporting key from `(zone, activity_id)`, assert its uniqueness
  and presence, and deploy a clean Oracle target under the revised key.
  Use a distinct target alias so its publication checkpoint starts clean.
- While the demo DAG is idle, prepare a fresh DuckDB file for the same
  pipeline. The shared replay selection identifies landed inputs, so the
  recovery task prepares the empty database and points the demo build at it
  explicitly. Pass the completed dlt load IDs for Batches 1–3 to `replay`
  with the Winter filter in place and publish to the revised Oracle target.
- Remove the Winter filter and run `replay-stale` against the rebuilt DuckDB.
  Pass only the load ID for Batch 1, which contains the Fall records. Its older
  Winter score must reach the merge, where `merge_update_condition` protects the
  newer row. The newly inserted Fall row gets a fresh publication timestamp
  and the same run publishes it to Oracle.
- Prepare the filter and key changes as versioned demo model configurations.
  Apply them between completed runs and let reset restore the initial version.
  The common DAG currently takes its database path, dbt target, and selector
  at construction, so verify any demo configuration switch before triggering
  the next run.

**Review checkpoint** — Batch 3 fails the intended audit. Recovery publishes
Quiz 1 at 85.0, Quiz 2 at 80.0, Quiz 3 at 95.0, and Quiz 4 at 60.0. Quizzes 1
and 4 retain distinct zone keys. The Batch 1 replay adds the Fall quiz at 76.0
and leaves Quiz 1 at 85.0 in Oracle.

Verified end to end in isolated Airflow, DuckDB, and Oracle instances. The
original Oracle table retained its 1,748 Batch 2 rows and checkpoint after
the Batch 3 audit failed. The full replay read all three completed loads and
published 2,748 Winter rows to `rpt_activities_by_zone`, including both rows
that share a GUID. The Batch 1 replay published 251 Fall rows. Quiz 1 stayed
at 85.0 and kept its DuckDB publication timestamp. The revised Oracle table
finished with 2,999 rows. Reset restored the initial model and cleared both
Oracle targets and watermarks while keeping all 32 prepared files.

[Walkthrough recovery scenes](../../demo-walkthrough.md#3-batch-3-fails-the-cross-zone-id-audit) ·
[Revised Oracle target migration](../../oracle/migrations/009_create_activities_by_zone.sql) ·
[Oracle integration tests](../../tests/integration/test_publisher_oracle.py)

## Phase 5. Add and publish the Python aggregate

- Add the analysts' Python aggregation as an intermediate dbt model that
  references the existing activity reporting model. Use a contracted SQL
  reporting model over the aggregate and deploy its Oracle table.
- Enable the aggregate for publication and include it and the activity
  reporting model in the dbt selection. The publisher requires every model
  opted into publication to have succeeded in that run.
- Replay Batches 1–3 with both testing windows in scope. Point the audience
  to the notebook logic in the Python model and query the aggregate in Oracle.

**Review checkpoint** — dbt-bouncer accepts the lineage. One replay builds and
publishes the activity and aggregate outputs from the retained data.

Verified with an isolated Airflow and Oracle rehearsal. `replay --with-aggregate`
built the activity detail, the Python aggregate, and the contracted reporting
table from the three completed loads. dbt-bouncer passed all 153 checks with
both outputs enabled. Oracle received nine summary rows covering 251 Fall and
2,748 Winter activities. The published counts and averages matched a SQL
aggregation of the Oracle detail. The activity publisher sent zero detail
rows because the replay did not change them. The summary uses replace
publication to reflect the complete current set of groups on each build.

[Score summary migration](../../oracle/migrations/010_create_activity_score_summary.sql) ·
[dbt-bouncer configuration](../../dbt-bouncer.yml)

## Phase 6. Demonstrate Elementary with Batch 4

- Start with the score-distribution case. Evaluate the pinned Elementary
  package on the project's DuckDB stack, using the existing pilot's fixed
  evaluation-time approach. Run the warning alongside the activity and
  aggregate models selected for publication.
- Expose the successful load completion timestamps on the activity source
  relation by joining the landed JSONL to `_dlt_loads` on load ID. Use one
  staging model to keep each `(zone, activity_id, updated_at)` once, with its
  earliest successful arrival. Project the `cyber_dbt` selected-load predicate
  as a flag. A version qualifies for the current-state merge when any copy
  came from a selected load. Elementary reads all retained versions. Verify
  the staging source, version key, and selector with dbt-bouncer. Build daily
  lag and correction summaries as SQL models included in the anomaly build.
- Prepare 21 days of completed history with approximately 500 activities per
  zone per day and realistic variation in the monitored metrics. Seed that
  history into the demo anomaly workspace. Keep actual dlt completion markers
  for load eligibility and source freshness. In the anomaly workspace, map
  the known baseline load IDs and the single new Batch 4 delivery to their
  prepared arrival times. Evaluate Elementary at a fixed date after Batch 4.
  Confirm the same baseline and detection day on repeat runs.
- Implement the `anomaly --case=...` task from the cases below. Stage one case
  at a time. The variants share `batch-0004.jsonl`, so restore the prepared
  anomaly workspace and its dlt cursor, history, and Oracle targets before
  switching cases.

| Case | Signal to verify |
| --- | --- |
| `score` | Zone 2 quiz A has a spike in the percentage of zeros. Its row count is normal and every score is in range. |
| `volume` | Zone 2 contributes zero rows and the total drops from about 1,000 to 500 even though the overall source is fresh. |
| `lag` | Zone 2's daily 95th percentile time from source update to first landing rises while the total count stays near normal. |
| `mix` | Practice C drops and quiz A rises in the affected zone while the total count stays near normal. |
| `corrections` | The share of newly landed versions that revise an already-seen activity jumps. |

**Review checkpoint** — The score case warns, required tests pass, and Oracle
publication succeeds. Rehearse the other documented cases from the same
baseline. A retry or replay preserves first-arrival counts and the baseline.

Verified in isolated Airflow and Oracle with Elementary 0.26.1. Each case
landed the same 21 baseline days, raised its expected warning for February 5,
2027, passed the required tests, and published the activity detail and score
summary to the anomaly-only Oracle targets. dbt-bouncer passed all 209 checks.

| Case | Observed in the rehearsal |
| --- | --- |
| Score | Zone 2 quiz A reached 100% zero scores against a 2.5% baseline. |
| Volume | Arrivals fell from an average of 1,000 to 500. |
| Lag | Zone 2's daily 95th-percentile lag rose from about 0.82 hours to 5.97 hours. |
| Mix | Zone 2 quiz A rose to 231 against an average of about 127, and practice C fell to zero. Elementary flagged quiz A. |
| Corrections | Zone 2's correction share reached 60% against a 2.67% baseline. |

Replaying only the completed corrections load left the dlt completion markers,
daily arrival counts, and stored Elementary warning unchanged. Redelivering an
activity version under a new load ID also preserved its first arrival in the
model regression test.

[Anomaly Oracle targets migration](../../oracle/migrations/011_create_activities_anomaly_targets.sql) ·
[Existing Elementary pilot](../../tooling/inventory_anomaly/run.py)

## Phase 7. Rehearse on the demo server

- Verify Python 3.13 or newer, uv, Bash, both locked environments, dbt package
  installation, and the profiling environment. Confirm Airflow access, DAG
  discovery, and that workers can read the same demo paths. Check Oracle
  connectivity, grants, demo tables, and publication checkpoint DDL. Start or
  connect to the services using their CLIs or Invoke tasks and rehearse with
  dependencies already installed.
- Run the Airflow unit tests in the Airflow environment and the generator,
  dlt, and model tests in the project environment. Run the opt-in Oracle
  integration tests against scratch targets and confirm the dbt-bouncer
  checks and the intended audit failure.
- Rehearse from `prepare` and `reset`. Capture the run IDs, required test
  results, warning output, and Oracle queries used during the demo. Reset the
  demo state and repeat with the same prepared files.

| Rehearsal step | Expected result |
| --- | --- |
| Batch 1 | Copier, profiling, and dbt-bouncer demos work. Both zones publish Winter results. |
| Batch 2 | Quiz 1 updates to 85.0 and Quiz 3 lands late with its original completion date. |
| Batch 3 and key repair | The audit blocks publication. A full replay publishes both activities sharing the GUID under distinct keys. |
| Targeted replay | Batch 1 adds Fall in Oracle and Quiz 1 stays at 85.0. |
| Python handoff | Reprocessing Batches 1–3 publishes the aggregate. |
| Batch 4 | Elementary raises the selected warning and the normal publication completes. |

**Review checkpoint** — The full sequence runs on the server using Invoke and
the prepared fixtures. Each replay uses retained completed loads and publishes
after the required tests pass.
