# Learning activity demo implementation plan

Build the [learning activity walkthrough](../../demo-walkthrough.md) as one
Airflow pipeline using prepared JSONL files, dlt, the local data lake, dbt on
DuckDB, and the shared Oracle publisher. Invoke prepares files and tables.
Before the demo, the presenter runs Copier, the local pipeline, and the
profilers. Live, the presenter shows the saved reports, demonstrates a
dbt-bouncer failure, and runs Airflow. The PostgreSQL replicas and dashboard
shown in the walkthrough are story context. The live pipeline starts at the
local source folder and ends at Oracle queries.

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
  `activities_demo/tasks.py`. Use `prepare` to generate fixtures, `release --step=NNNN`
  to release each batch, and `install-ingest` to copy the dlt source. The
  presenter triggers the same DAG manually and uses the locked environments.
- Generate deterministic numbered JSONL fixtures under
  `activities_demo/fixtures/`. Keep the walkthrough's GUIDs, scores,
  and UTC timestamps fixed. Give each normal batch 1,000 rows, including 500
  per zone. Fill the remaining rows with valid type and subtype pairs and
  varied scores and completion times. Use November 30, 2026 UTC as the last
  Fall completion date and December 1 as the start of Winter. Batch 1
  contains Fall and Winter,
  Batch 2 contains the correction and offline upload, and Batch 3 contains the
  cross-zone GUID collision. Keep Batch 4 variants and Elementary's supplemental
  history beside the numbered batches.
- Have each live step copy only its prepared file into `activities_source_data/`
  under the original filename. Publish the complete file to that folder in
  one rename so dlt sees a complete batch. Use the existing filename-cursor
  pattern to land JSONL in `data_lake/landing/activities/` and select all load
  IDs returned by the ingest run.
- Inspect the exact Airflow run and its dbt artifacts. Copy the dlt load IDs
  from its `ingest` task log, including
  Batch 3 when ingestion succeeds and the audit fails. Pass those IDs
  explicitly to the replay commands.
- Isolate the demo's dlt state, DuckDB file, Oracle tables and publication
  checkpoints, and Airflow run artifacts. Reset the demo's working state and
  generated dbt project between rehearsals while keeping the prepared fixtures
  available.

**Review checkpoint** — Preparation produces the same fixtures on repeat.
Release two files in order and verify their landing files, completed-load
markers, and IDs in the ingest logs. A repeated ingest of those filenames
returns no new load. Reset restores the demo's starting state for another run.

Verified with local Airflow. Batches 1 and 2 each landed 1,000 rows with
a distinct completed dlt load ID. Repeating either filename returned
an empty load list. A timed-out invocation resumed the same Airflow run.
Reset preserved all 32 prepared files, and Batch 1 loaded again afterward.
At this checkpoint the Activities DAG ran ingestion only.

[Invoke collection](../../activities_demo/tasks.py) ·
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
- Run dlt against Batch 1 after installing the ingest module. Use
  `setup-local-duckdb` to create the developer database and run the prepared
  SQL in DuckDB to build `raw.activities` from the completed loads. Keep the
  developer's data and dbt artifacts under `data_lake_local/`. Run Copier
  directly and use `install-models` to populate the dbt project in
  `airflow/dags/support/activities/`, the same path used by Airflow.
  Build `staging.stg_activities` from the same landed files and run Testgen
  and fg-data-profiling on that relation. Use `install-tests` to add the reviewed
  data tests before the demo. Live, show the saved reports, remove and restore
  the Oracle merge key for the dbt-bouncer demonstration, then run
  `create-initial-table`.

**Review checkpoint** — Batch 1 lands both windows and publishes Winter scores
for both zones, including Quiz 1 at 70.0 and Quiz 2 at 80.0. Batch 2 updates
Quiz 1 to 85.0 and inserts Quiz 3 at 95.0 under Tuesday's completion date.
Walk one row from the source JSONL and dlt receipt through DuckDB to Oracle.

Verified with local Airflow, DuckDB, and Oracle. Batch 1 landed 251 Fall and
749 Winter activities. Oracle received the Winter rows, including Quiz 1 at
70.0 and Quiz 2 at 80.0. Batch 2 sent 1,000 changed rows through the Oracle
watermark, bringing the total to 1,748. Quiz 1 changed to 85.0, and Quiz 3
published at 95.0 under its original UTC completion date.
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
- While the demo DAG is idle, archive its original DuckDB file so the same
  pipeline can start with a fresh database at its configured path. Pass the
  completed dlt load IDs for Batches 1–3 to a manual Airflow replay with the
  Winter filter in place and publish to the revised Oracle target.
- Run `include-fall` and trigger a manual replay against the rebuilt DuckDB.
  Pass only the load ID for Batch 1, which contains the Fall records. Its older
  Winter score must reach the merge, where `merge_update_condition` protects the
  newer row. The newly inserted Fall row gets a fresh publication timestamp
  and the same run publishes it to Oracle.
- Let Invoke update the generated rehearsal project between completed runs.
  The Airflow deployment keeps the same project path, database path, and
  selector name throughout. Reset archives the project for a new Copier run.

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
[Revised Oracle target migration](../../activities_demo/oracle_migrations/009_create_activities_by_zone.sql) ·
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

Verified with an isolated Airflow and Oracle rehearsal. Adding the Python
model and triggering a replay built the activity detail, the Python aggregate, and the contracted reporting
table from the three completed loads. dbt-bouncer passed all 153 checks with
both outputs enabled. Oracle received summary rows covering 251 Fall and
2,748 Winter activities. The published counts and averages matched a SQL
aggregation of the Oracle detail. The activity publisher sent zero detail
rows because the replay did not change them. The summary uses replace
publication to reflect the complete current set of groups on each build.

[Score summary migration](../../activities_demo/oracle_migrations/010_create_activity_score_summary.sql) ·
[dbt-bouncer configuration](../../dbt-bouncer.yml)

## Phase 6. Demonstrate Elementary with Batch 4

- Keep Elementary's three staging tests in the checked-in project and add
  them to the demo project with `install-elementary`. Run them alongside
  the activity and score summary models. Register both
  reporting models with the Learning Analytics dashboard exposure.
- Use dlt's actual load completions for load eligibility and freshness. Keep
  each `(zone, activity_id, updated_at)` version once in staging with its
  earliest successful arrival. Elementary groups the versions by their
  upstream update day. Any copy from a selected load qualifies a version for
  the current-state merge.
- Prepare 21 supplemental days from January 5–25, 2027, with about 500 activities
  per zone per day in `activities_demo/fixtures/baseline/`. Batch 4 is dated
  January 26. The pinned Elementary release defaults
  to seven training buckets. The supplemental history supplies a 14-day
  training window with the detection day held out.
- Run `install-elementary --case=...` to add the dependency and configure
  Elementary's evaluation date. Release the baseline and chosen variant
  together, then trigger a normal Airflow run in the existing deployment.
  The baseline and Batch 4 become part of the existing reporting tables.

| Case | Signal to verify |
| --- | --- |
| `score` | Zone 2 quiz A has a spike in the percentage of zeros. Its row count is normal and every score is in range. |
| `volume` | Zone 2 contributes zero rows and the total drops from about 1,000 to 500 even though the overall source is fresh. |
| `mix` | Practice C drops and quiz A rises in the affected zone while the total count stays near normal. |

**Review checkpoint** — Each case raises its expected warning, the required
tests pass, and Oracle updates both existing reporting tables.
Redelivery of an already-landed version preserves its first successful arrival
and leaves the daily counts intact.

All three January cases raised their expected warnings in dbt. In the score
case, the zone 2 quiz A zero-score rate reached 100% against a 2.9% baseline.
The earlier Airflow and Oracle rehearsal published 24,999 activities after
the score warning. The model regression test covers completed redelivery.

[Live walkthrough](../../demo-walkthrough.md#install-elementary-and-run-batch-4)

## Phase 7. Rehearse on the demo server

- Verify Python 3.13 or newer, uv, Bash, both locked environments, dbt package
  installation, and the profiling environment. Confirm Airflow access, DAG
  discovery, and that workers can read the same demo paths. Connect to the
  existing Oracle service as the demo `reporting` user. Verify that Invoke can
  create the Activities targets and the publication watermark table, then
  rehearse with dependencies already installed.
- Run the Airflow unit tests in the Airflow environment and the generator,
  dlt, and model tests in the project environment. Run the opt-in Oracle
  integration tests against scratch targets and confirm the dbt-bouncer
  checks and the intended audit failure.
- Rehearse from `prepare` and `reset`. Capture the run IDs, required test
  results, warning output, and Oracle queries used during the demo. Reset the
  demo state and repeat with the same prepared files.

| Rehearsal step | Expected result |
| --- | --- |
| Batch 1 | Show the saved profiles and the missing merge key failure. Both zones publish Winter results. |
| Batch 2 | Quiz 1 updates to 85.0 and Quiz 3 lands late with its original completion date. |
| Batch 3 and key repair | The audit blocks publication. A full replay publishes both activities sharing the GUID under distinct keys. |
| Targeted replay | Batch 1 adds Fall in Oracle and Quiz 1 stays at 85.0. |
| Python handoff | Reprocessing Batches 1–3 publishes the aggregate. |
| Batch 4 | Elementary raises the selected warning and the normal publication completes. |

**Review checkpoint** — The full sequence runs on the server using Invoke and
the prepared fixtures. Each replay uses retained completed loads and publishes
after the required tests pass.
