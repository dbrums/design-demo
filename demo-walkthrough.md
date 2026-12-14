# Demo walkthrough for a learning activity dashboard

An EdTech company runs an app where students complete activities such as
quizzes and practice exercises. Its Learning Analytics team wants a dashboard
with the latest score for each activity. Zones 1 and 2 are both in scope from
the first run. Learning Analytics starts with Winter results and later asks
to compare them with Fall. A score belongs to the day the student completed
the activity, even if the tablet uploads it later or a teacher corrects it.

## Architecture in the story

```mermaid
flowchart TB
    subgraph upstream["Learning platform"]
        app["Students complete activities and teachers correct scores"]
        app --> zone1[("Zone 1 PostgreSQL primary")]
        app --> zone2[("Zone 2 PostgreSQL primary")]
        zone1 --> zone1_read[("Zone 1 read replica")]
        zone2 --> zone2_read[("Zone 2 read replica")]
    end

    subgraph pipeline["One Airflow reporting pipeline"]
        ingest["dlt extracts new and updated activities"]
        ingest --> lake[("Data lake retains JSONL")]
        lake --> dbt["dbt builds and tests in DuckDB"]
        dbt -->|Required tests pass| publish["Python publisher merges changes"]
        publish --> oracle[("Oracle reporting tables")]
    end

    zone1_read --> ingest
    zone2_read --> ingest
    oracle --> dashboard["Learning Analytics dashboard"]
```

In the story, the app scores each quiz and saves the activity in the zone's
PostgreSQL primary. Reporting would read from the zone replicas to keep that
workload off the databases serving students and teachers. Learning Analytics
would use the Oracle tables to power its dashboard.

## What runs in the demo

```mermaid
flowchart LR
    generate["Python generator run during preparation"] --> fixtures["Prepared JSONL batches"]
    fixtures -->|Copy batches for this step| files["Local source folder"]
    files --> dlt["dlt filesystem source"]
    dlt --> lake[("Local JSONL data lake")]
    lake --> dbt["dbt builds and tests in DuckDB"]
    dbt -->|Required tests pass| publish["Python Oracle publisher"]
    publish --> oracle[("Oracle tables")]
    oracle --> verify["SQL queries"]
```

A Python script generates all the numbered JSONL batches ahead of time and
stores them in `activities_demo/fixtures/`. Rehearse with those
files and reuse them for the live demo. Steps that ingest new data copy their
batches, such as `batch-0001.jsonl`, into `activities_source_data/` under their
original filenames. The rows stand in for what the replicas would expose in
that run.
One Airflow pipeline uses dlt to read new files by filename and land the
records under `data_lake/landing/activities/` on the local filesystem. Landed
batches are immutable. Replay reads the original files from their completed
loads in the lake.

DuckDB uses `updated_at` to keep the latest activity within each zone. dbt tests
the combined state before the Python publisher sends changes to Oracle. The
live walkthrough queries Oracle to show the records and averages that
Learning Analytics would see in the dashboard.

Manual replays publish to Oracle by default after a successful dbt build
and required tests. Set `publish: false` for a build-only replay.
[Shared pipeline builder](airflow/dags/support/common/pipeline.py)

## Activity schema

| Field | Meaning |
| --- | --- |
| `activity_id` | GUID identifying the activity. The reporting team initially assumes it is globally unique. The collision reveals that uniqueness is guaranteed within each zone. |
| `zone` | Integer zone identifier, either `1` or `2`. |
| `activity_type` | Either `quiz` or `practice`. |
| `activity_subtype` | String code. Quizzes use `A` or `B`, and practice activities use `C` or `D`. |
| `testing_window` | Fall through November 30, 2026 UTC and Winter from December 1, 2026 UTC, based on `completed_at`. A score correction keeps the original window. Batch 1 has both windows. All later source files contain only Winter rows. |
| `score` | Floating-point score from 0.0 through 100.0. |
| `completed_at` | When the student completed the activity. |
| `loaded_at` | When the activity was first saved in PostgreSQL. |
| `updated_at` | When the activity was last saved in PostgreSQL. It starts at `loaded_at` and advances when the record is updated. |

The generated timestamps represent what the app and PostgreSQL would record.
The student finishes the activity before PostgreSQL saves it, so
`completed_at` is earlier than `loaded_at` or equal at the recorded precision.
An online upload normally leaves a short gap. Quiz 3 has a 21-hour gap because
the tablet held the answers until it could reconnect. The dbt models group
scores by completion date. The data lake's completion record supplies a
separate landing time for monitoring.

## The source changes we'll follow

The first batch combines archived Fall results and new Winter results.
These are its three focus records, in order Quiz 1, Quiz 2, and the Fall quiz.
All focus records are quizzes of subtype `A`.

```jsonl
{"activity_id":"331a0944-56a2-5a77-9687-b96f5d950cb7","zone":1,"activity_type":"quiz","activity_subtype":"A","testing_window":"Winter","score":70.0,"completed_at":"2026-12-01T09:00:00Z","loaded_at":"2026-12-01T09:00:00Z","updated_at":"2026-12-01T09:00:00Z"}
{"activity_id":"b8b8eb61-3375-5ec3-9154-ee382f083baf","zone":2,"activity_type":"quiz","activity_subtype":"A","testing_window":"Winter","score":80.0,"completed_at":"2026-12-01T09:05:00Z","loaded_at":"2026-12-01T09:05:00Z","updated_at":"2026-12-01T09:05:00Z"}
{"activity_id":"e45b704d-a4c2-52dc-88b5-e3a21e08b4c4","zone":1,"activity_type":"quiz","activity_subtype":"A","testing_window":"Fall","score":76.0,"completed_at":"2026-11-30T10:00:00Z","loaded_at":"2026-12-01T09:10:00Z","updated_at":"2026-12-01T09:10:00Z"}
```

Quiz 3 uses GUID `82d9170b-2d7c-5e76-8ffb-8dd1a99799dd`. Quiz 4 is a
different activity that shares Quiz 1's GUID. The example in Batch 4 uses
GUID `543b807d-06b5-50ef-9e5d-c87a9ee5e0c9`. Times are UTC. November and December dates
are in 2026, and January dates are in 2027.

| Step | Batch(es) processed | Zone | Activity | Window | Score | Completed | Loaded | Updated | Issue or change introduced |
| --- | --- | --- | --- | --- | ---: | --- | --- | --- | --- |
| 1 | `batch-0001.jsonl` | 1 | Quiz 1 | Winter | 70.0 | Dec 1, 09:00 | Dec 1, 09:00 | Dec 1, 09:00 | First successful load. |
| 1 | `batch-0001.jsonl` | 2 | Quiz 2 | Winter | 80.0 | Dec 1, 09:05 | Dec 1, 09:05 | Dec 1, 09:05 | Zone 2 is active from the start. |
| 1 | `batch-0001.jsonl` | 1 | Fall quiz | Fall | 76.0 | Nov 30, 10:00 | Dec 1, 09:10 | Dec 1, 09:10 | Lands in JSONL. The Winter-only model filters it out. |
| 2 | `batch-0002.jsonl` | 1 | Quiz 1 | Winter | 85.0 | Dec 1, 09:00 | Dec 1, 09:00 | Dec 2, 09:00 | Routine score correction. |
| 2 | `batch-0002.jsonl` | 1 | Quiz 3 | Winter | 95.0 | Dec 1, 15:00 | Dec 2, 12:00 | Dec 2, 12:00 | Late upload from an offline tablet. |
| 3 | `batch-0003.jsonl` | 2 | Quiz 4 | Winter | 60.0 | Dec 1, 11:00 | Dec 3, 09:00 | Dec 3, 09:00 | Legacy import reuses Quiz 1's GUID. |
| 5 | `batch-0004.jsonl` | 2 | Example new quiz | Winter | 0.0 | Jan 26, 09:00 | Jan 26, 09:00 | Jan 26, 09:00 | In the score anomaly case, a scoring bug turns 80.0 into 0.0. |

| Replay | Retained source batches processed |
| --- | --- |
| After Batch 3, rebuild and publish with the corrected key and the Winter-only filter | Batches 1–3. |
| After the rebuild, publish Fall results and check the merge condition | Batch 1 only. |
| Step 4, publish the Python aggregate | Batches 1–3. |

Each normal batch has 1,000 records, with 500 per zone including the focus
records. Fill the rest with ordinary activities using unique GUIDs, all four
valid type and subtype pairs, and varied scores and completion times. Use
the staging rows from Batch 1 for Testgen and fg-data-profiling. Land Batch 1
through dlt in the developer's local lake, inspect it in DuckDB, then build
`staging.stg_activities` from the same landing files.
Filter the live activity queries to the focus GUIDs.

## Walkthrough

### 1. Batch 1 publishes Winter scores for both zones

Mention that Copier scaffolded the dbt project. Open the saved Batch 1
profiling report and Testgen suggestions. Point out the score range and the
suggestion that `activity_id` is unique. The grading rules define the score
range, and the sample supports the team's initial assumption about GUIDs.
[Profiling report](activities_demo/profiling/stg_activities.html) · [Testgen suggestions](activities_demo/profiling/testgen.yml)

Temporarily remove `unique_key: [activity_pk]` from the reporting YAML and
run dbt-bouncer. Show the Oracle merge key error, then restore the line.

Learning Analytics asks for Winter results, so dbt filters to
`testing_window = 'Winter'`. Create the Oracle target with Invoke and
trigger the DAG in Airflow. Follow Quiz 1 from the local source file through
dlt to the retained JSONL and its completion record in the data lake. Show
that the Fall quiz is in landing. In the Airflow run, open the `ingest` task
log and copy the `load_ids` value from `Done. Returned value was:`. Open the
DuckDB result and dbt test output, then query Oracle for the Winter results,
**Quiz 1 at 70.0 and Quiz 2 at 80.0**.

### 2. Batch 2 corrects a score and adds a late upload

On Wednesday, a teacher fixes Quiz 1's score. The same batch includes Quiz 3,
which a student downloaded while connected and finished at 15:00 UTC Tuesday
with no internet access. The app saved the answers and completion time on
the tablet. When it reconnected at 12:00 UTC Wednesday, the app uploaded the
answers and PostgreSQL saved the activity. Moodle's mobile app supports this
pattern for eligible quizzes. [Moodle offline quiz attempts](https://docs.moodle.org/404/en/Quiz_offline_attempts)

Copy in batch `0002` and show the incremental dbt build and Oracle merge.
Oracle updates Quiz 1 to **85.0** and inserts Quiz 3 at **95.0**. Quiz 3
appears under Tuesday's completion date, 21 hours before its Wednesday
`loaded_at`. Copy Batch 2's dlt load ID from its `ingest` task log.

Run this query in DuckDB and in Oracle to show the reporting date and the
later upload time for Quiz 3.

```sql
select zone, score, activity_date, completed_at, loaded_at
from reporting.rpt_activities
where activity_id = '82d9170b-2d7c-5e76-8ffb-8dd1a99799dd';
```

### 3. Batch 3 fails the cross-zone ID audit

The initial source contract promised global activity IDs, so the Oracle model
used `activity_id` as its reporting key. An importer gives legacy activities
stable GUIDs derived from their old record numbers. Zone 2 imports Quiz 4,
whose old record number matches Quiz 1's in zone 1. The importer uses the same
rule in both zones, so two different activities get the same GUID. The source
team confirms that each zone guarantees uniqueness only within its own database.

Copy in batch `0003`. The new batch looks unique on its own. The dbt audit
checks the combined current records in DuckDB and flags both rows before the
Oracle merge. Show where the run stopped and query Oracle for the last
validated scores. Copy Batch 3's dlt load ID from the successful `ingest`
task in the failed run. This is the write–audit–publish example.

Derive the reporting key from `(zone, activity_id)` and keep the required
uniqueness and non-null tests. Run `demo repair-key` to deploy the corrected
SQL, archive the old DuckDB database, and create a clean Oracle table with
its own publication watermark. Trigger a manual replay in `all` mode to read
the completed loads for Batches 1–3. Oracle publishes to `reporting.rpt_activities_by_zone`
after the required tests pass.

Query Oracle for **Quiz 1 at 85.0, Quiz 2 at 80.0, Quiz 3 at 95.0, and Quiz 4
at 60.0**. Point out the two zones for the shared GUID and the retained load
IDs used in the rebuild. This query works in both DuckDB and Oracle.

```sql
select zone, activity_id, activity_pk, score, testing_window
from reporting.rpt_activities_by_zone
where activity_id in (
    '331a0944-56a2-5a77-9687-b96f5d950cb7',
    'b8b8eb61-3375-5ec3-9154-ee382f083baf',
    '82d9170b-2d7c-5e76-8ffb-8dd1a99799dd',
    'e45b704d-a4c2-52dc-88b5-e3a21e08b4c4'
)
order by activity_id, zone;
```

### Replay Batch 1 to add the Fall results

After the full rebuild, Learning Analytics asks to compare Fall and Winter.
Run `demo include-fall` to remove the Winter filter. Batch 1 is the only
load with Fall records. Trigger a manual replay with just that load ID against
the rebuilt DuckDB database and publish to the same Oracle table.

| Incoming from Batch 1 | Current DuckDB before replay | Result with the merge condition |
| --- | --- | --- |
| Fall quiz at 76.0 | No matching activity | Inserts the Fall quiz at 76.0. |
| Winter Quiz 1 at 70.0 with Tuesday's `updated_at` | Quiz 1 at 85.0 with Wednesday's `updated_at` | The row matches. The condition `incoming.updated_at > stored.updated_at` is false, so the score stays at 85.0. |

Query Oracle to show the Fall quiz at **76.0** and Quiz 1 at **85.0**. Explain
how DuckDB's `merge_update_condition` keeps the newer score.

### 4. Add the Python aggregate and publish

Learning Analytics hands over its notebook. Open the dbt Python model and
show how its pandas `groupby` counts activities and averages their current
scores by UTC completion date, zone, and testing window. The SQL reporting
model applies the publication contract over that result.
[Python model](activities_demo/dbt_models/models/intermediate/int_activity_score_summary.py)

Open the dashboard exposure in the dbt project to show that Learning
Analytics owns the dashboard and that it depends on both reporting models.
[Dashboard exposure](activities_demo/dbt_models/models/reporting/_reporting__exposures.yml)

Run `demo install-aggregate` to add the Python model, its reporting model
and tests, and the Oracle summary table. Trigger another manual replay in
`all` mode while only Batches 1–3 are in landing.

Query the published summary in Oracle.

```sql
select activity_date, zone, testing_window, activity_count, average_score
from reporting.rpt_activity_score_summary
order by activity_date, zone, testing_window;
```

### 5. Batch 4 triggers an Elementary warning

Run `demo install-elementary --case=score`. Invoke installs Elementary in
the existing dbt project and releases the 21 supplemental days together with
the selected `batch-0004.jsonl`. Trigger a normal run in the same Airflow DAG.
The supplemental days become part of the existing Oracle reporting tables.
dlt records when the files actually landed for freshness, and Elementary
groups versions by their upstream `updated_at` day.

The dbt project sets Elementary's evaluation time to January 27, 2027, the
day after the fixture's anomaly date. Choose the variant before releasing
Batch 4. The released JSONL files are immutable, so start a fresh rehearsal
to show a different variant.

Three daily batches give only two training buckets when the detection day is
held out. Elementary defaults to seven training buckets. The supplemental
files let the demo use a 14-day training window at that default.
[Elementary defaults](https://github.com/elementary-data/dbt-data-reliability/blob/0.26.1/macros/edr/system/system_utils/get_config_var.sql)

The score batch is fresh, the row count looks normal, and the scores pass
the required range test. In the Airflow `transform` task, look for
`activities_zero_score_spike`. The `publish` task still succeeds. Query
`reporting.rpt_activities_by_zone` and `reporting.rpt_activity_score_summary`
for January 26 in Oracle to show what was published. The stored Elementary
result is in the same `data_lake/activities.duckdb` used by the earlier runs.

```sql
select bucket_start, value as zero_percent, average as baseline_zero_percent
from dbt_test__audit.activities_zero_score_spike;
```

| Case | What happens upstream | What to show |
| --- | --- | --- |
| **`score`** | A scoring release in zone 2 drops the fractional part before converting scores to a percentage. A student with 8 correct answers out of 10 receives 0.0 instead of 80.0. | Compare score distributions for zone 2 quiz A before and after the release. The same number of records arrive and every score is in range. Show the jump in zero scores that triggers Elementary's `zero_percent` warning and the drop in the analysts' average. |
| **`volume`** | The zone 2 replica was paused during maintenance and left paused. The primary keeps saving activities and the replica still serves queries against its older data. | Copy in the prepared batch with only zone 1's 500 rows. Overall freshness passes while Elementary flags the drop from about 1,000 to 500. Show the held-back zone 2 records in the prepared fixtures. |
| **`mix`** | A release labels practice subtype C as quiz subtype A. Both type and subtype pairs are valid and the total number of activities stays steady. | Show the counts by `activity_type` and `activity_subtype` within the affected zone. Elementary's dimension anomaly test catches the shift, and Learning Analytics can see why the quiz A average moved. |

Run these checks as warnings. The earlier ID audit stopped publication when
the reporting key was invalid.

## Prepare before the demo

Run from the repository root. Use an existing Oracle service with a dedicated
`reporting` user for the demo and a fresh local rehearsal workspace. The
account needs permission to connect and create tables in its own schema, plus
quota on its tablespace. Use the same Oracle connection settings for Invoke
and Airflow. Put them in `.env` using the values for your demo service.

```dotenv
ORACLE_HOST=your-oracle-host
ORACLE_PORT=1521
ORACLE_SERVICE_NAME=your-oracle-service
ORACLE_REPORTING_PASSWORD=your-reporting-password
```

Install the two uv environments before the demo.

```sh
uv sync --locked
uv sync --project airflow --locked
```

Use these settings in the demo terminal and the terminal that starts Airflow.
Copier and Invoke build the dbt project in `airflow/dags/support/activities/`
alongside the dlt module. Use that same code from your terminal and Airflow.
Airflow uses `data_lake/` as the production lake. The developer's landing
files, dlt state, DuckDB database, dbt logs, and dbt artifacts live under
`data_lake_local/`. Demo tasks, fixtures, and prepared code live under
`activities_demo/`.

```sh
export ACTIVITIES_WORKSPACE="$PWD"
export DEMO="$PWD/activities_demo"
export ACTIVITIES_DBT_PROJECT_DIR="$PWD/airflow/dags/support/activities/dbt"
export ACTIVITIES_SOURCE_DATA_DIR="$ACTIVITIES_WORKSPACE/activities_source_data"
export PYTHONPATH="$PWD/airflow/dags${PYTHONPATH:+:$PYTHONPATH}"
export AIRFLOW_HOME="$DEMO/.airflow-home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

demo() { uv run --locked --env-file .env python -m invoke -r activities_demo -c tasks "$@"; }
af() { uv run --project airflow --locked --env-file .env airflow "$@"; }
```

### Prepare Batch 1 and the developer lake

```sh
demo prepare
demo release --step=0001
demo install-ingest

export DEV_LAKE="$ACTIVITIES_WORKSPACE/data_lake_local"
uv run --locked python -m activities_demo.extract --data-lake "$DEV_LAKE"
find "$DEV_LAKE/landing/activities" -type f
```

The developer lake has its own cursor. During the demo, Airflow starts with
the production cursor and extracts Batch 1. For a rehearsal check, run the
optional inspection script to confirm that the developer lake contains 500
rows per zone.
[Inspection SQL](activities_demo/inspect_landing.sql)

```sh
demo setup-local-duckdb
duckdb -bail "$DEV_LAKE/activities.duckdb" < activities_demo/inspect_landing.sql
```

### Scaffold the dbt project and add Activities models

```sh
uv run --locked copier copy --defaults \
  -d project_name=activities -d source_name=activities \
  -d resource_name=activities -d resource_key=activity_id \
  templates/dbt-project "$ACTIVITIES_DBT_PROJECT_DIR"

demo install-models
```

Inspect the dbt project after Copier and again after `install-models`. Invoke
reads the prepared model files from `activities_demo/dbt_models/` and
adds them to the generated project.

### Save the profiling reports and verify dbt-bouncer

Use the existing Batch 1 landing files and developer DuckDB. dbt builds staging
from the landed JSONL, and both profiling tools read `staging.stg_activities`.
Keep both reports open for the live demo. The last two commands verify that
the project passes the manifest checks before you edit the reporting YAML.

```sh
dbt_dev() (
  export DUCKDB_PATH="$DEV_LAKE/activities.duckdb"
  export DLT_LANDING_PATH="$DEV_LAKE/landing/activities"
  uv run --locked dbt --log-path "$DEV_LAKE/dbt/logs" "$@" \
    --profiles-dir "$ACTIVITIES_DBT_PROJECT_DIR" --target-path "$DEV_LAKE/dbt/target"
)

uv run --locked dbt --log-path "$DEV_LAKE/dbt/logs" deps --project-dir "$ACTIVITIES_DBT_PROJECT_DIR"
dbt_dev run --project-dir "$ACTIVITIES_DBT_PROJECT_DIR" --select +stg_activities

uv run --locked dbt --log-path "$DEV_LAKE/dbt/logs" deps --project-dir activities_demo/dbt_profile
mkdir -p "$DEMO/profiling" && dbt_dev compile --quiet --project-dir activities_demo/dbt_profile \
  --inline "{% do testgen.get_test_suggestions(api.Relation.create(schema='staging', identifier='stg_activities', type='table'), tests=['uniqueness', 'accepted_values', 'range', 'string_length']) %}" \
  > "$DEMO/profiling/testgen.yml"
uv run --locked --script activities_demo/profile_staging.py \
  --database "$DEV_LAKE/activities.duckdb" \
  --output-dir "$DEMO/profiling"

demo install-tests
dbt_dev parse --project-dir "$ACTIVITIES_DBT_PROJECT_DIR"
DBT_PROJECT_DIR="$DEV_LAKE/dbt" uv run --locked dbt-bouncer run --only manifest_checks
```

Start `af standalone` in the Airflow terminal and sign in before the demo.

## Commands for the live demo

### Show the saved reports and the missing merge key check

Mention Copier and show the [HTML report](activities_demo/profiling/stg_activities.html)
and [Testgen suggestions](activities_demo/profiling/testgen.yml). In
`$ACTIVITIES_DBT_PROJECT_DIR/models/reporting/_reporting__models.yml`, remove
`unique_key: [activity_pk]` under `meta.publish` for `rpt_activities`. Run:

```sh
dbt_dev parse --project-dir "$ACTIVITIES_DBT_PROJECT_DIR"
DBT_PROJECT_DIR="$DEV_LAKE/dbt" uv run --locked dbt-bouncer run --only manifest_checks
```

Show the `Oracle merge requires meta.publish.unique_key` error and restore
the line before triggering Batch 1.

### Create the initial Oracle table and run Batches 1–3

Invoke connects as `reporting`. `create-initial-table` creates the initial
GUID-keyed target and creates the shared `publication_watermarks` table if
needed. `repair-key` creates the zone-keyed target and `install-aggregate`
creates the summary table at their respective steps. Existing tables are
reused. For a fresh run on a previously used demo schema, see `reset --oracle`
below.

```sh
demo create-initial-table
```

In the demo terminal, unpause the Activities DAG if needed and trigger each
run after the previous one finishes.

```sh
af dags unpause activities_ingest
af dags trigger activities_ingest --run-id activities-batch-1
# After Batch 1 succeeds and you inspect its output:
demo release --step=0002
af dags trigger activities_ingest --run-id activities-batch-2
# After Batch 2 succeeds and you inspect its output:
demo release --step=0003
af dags trigger activities_ingest --run-id activities-batch-3
```

You can also trigger from the Airflow UI. Save Batch 1's load IDs from its
successful `ingest` task log for the targeted Fall replay. Set `BATCH1_LOAD_IDS`
to the comma-separated list in the demo shell. Wait for Batch 3's failed
uniqueness audit before applying the repair.

On a reused rehearsal, dlt may already have landed a released filename. An
empty `load_ids` list means Airflow has no new package to build or publish.
Use the existing completed load ID to replay that batch. For a fresh
extraction from Batch 1, reset the rehearsal before preparing and releasing
the batches again.

### Replay the repaired history, add Fall, and publish the Python aggregate

```sh
ALL_LOADS='{"run_mode":"replay","load_selection":{"activities":{"mode":"all"}}}'
demo repair-key
af dags trigger activities_ingest --run-id activities-rebuild \
  --conf "$ALL_LOADS"

# After the rebuild publishes:
demo include-fall
af dags trigger activities_ingest --run-id activities-fall \
  --conf "$(demo replay-conf --load-ids="$BATCH1_LOAD_IDS")"

# After the Fall replay publishes:
demo install-aggregate
af dags trigger activities_ingest --run-id activities-python \
  --conf "$ALL_LOADS"
```

For the Airflow UI, paste the `ALL_LOADS` JSON for either full replay. For the
Fall replay, print its JSON with `demo replay-conf --load-ids="$BATCH1_LOAD_IDS"`.
`all` includes every retained, completed Activities load, so run the full
replays before landing Batch 4 and the Elementary training history. Replay
publishes automatically after the build and required tests pass.

### Install Elementary and run Batch 4

```sh
demo install-elementary --case=score
af dags trigger activities_ingest --run-id activities-batch-4
```

Inspect the warning in `transform` and confirm that `publish` succeeds.
Available alternatives are `--case=volume` and `--case=mix`. To repeat with
the same local workspace and set of Airflow run IDs, use a fresh Airflow
metadata database. `demo reset --oracle` archives the generated dbt project,
preserves the fixtures, clears local released data and DuckDB state, and drops
the three Activities targets in the configured demo Oracle schema. Reset
while both DuckDB and the DAG are idle. You can also reset a fresh local
workspace before starting Airflow for the first time.
