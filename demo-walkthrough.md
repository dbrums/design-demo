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
| `testing_window` | Either `Fall` or `Winter`. An activity keeps its original window through score corrections. Batch 1 has both windows. All later source files contain only Winter rows. |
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
{"activity_id":"331a0944-56a2-5a77-9687-b96f5d950cb7","zone":1,"activity_type":"quiz","activity_subtype":"A","testing_window":"Winter","score":70.0,"completed_at":"2027-01-11T09:00:00Z","loaded_at":"2027-01-11T09:00:00Z","updated_at":"2027-01-11T09:00:00Z"}
{"activity_id":"b8b8eb61-3375-5ec3-9154-ee382f083baf","zone":2,"activity_type":"quiz","activity_subtype":"A","testing_window":"Winter","score":80.0,"completed_at":"2027-01-11T09:05:00Z","loaded_at":"2027-01-11T09:05:00Z","updated_at":"2027-01-11T09:05:00Z"}
{"activity_id":"e45b704d-a4c2-52dc-88b5-e3a21e08b4c4","zone":1,"activity_type":"quiz","activity_subtype":"A","testing_window":"Fall","score":76.0,"completed_at":"2026-10-19T10:00:00Z","loaded_at":"2027-01-11T09:10:00Z","updated_at":"2027-01-11T09:10:00Z"}
```

Quiz 3 uses GUID `82d9170b-2d7c-5e76-8ffb-8dd1a99799dd`. Quiz 4 is a
different activity that shares Quiz 1's GUID. The example in Batch 4 uses
GUID `543b807d-06b5-50ef-9e5d-c87a9ee5e0c9`. Times are UTC. October dates
are in 2026 and January and February dates are in 2027.

| Step | Batch(es) processed | Zone | Activity | Window | Score | Completed | Loaded | Updated | Issue or change introduced |
| --- | --- | --- | --- | --- | ---: | --- | --- | --- | --- |
| 1 | `batch-0001.jsonl` | 1 | Quiz 1 | Winter | 70.0 | Jan 11, 09:00 | Jan 11, 09:00 | Jan 11, 09:00 | First successful load. |
| 1 | `batch-0001.jsonl` | 2 | Quiz 2 | Winter | 80.0 | Jan 11, 09:05 | Jan 11, 09:05 | Jan 11, 09:05 | Zone 2 is active from the start. |
| 1 | `batch-0001.jsonl` | 1 | Fall quiz | Fall | 76.0 | Oct 19, 10:00 | Jan 11, 09:10 | Jan 11, 09:10 | Lands in JSONL. The Winter-only model filters it out. |
| 2 | `batch-0002.jsonl` | 1 | Quiz 1 | Winter | 85.0 | Jan 11, 09:00 | Jan 11, 09:00 | Jan 12, 09:00 | Routine score correction. |
| 2 | `batch-0002.jsonl` | 1 | Quiz 3 | Winter | 95.0 | Jan 11, 15:00 | Jan 12, 12:00 | Jan 12, 12:00 | Late upload from an offline tablet. |
| 3 | `batch-0003.jsonl` | 2 | Quiz 4 | Winter | 60.0 | Jan 8, 11:00 | Jan 13, 09:00 | Jan 13, 09:00 | Legacy import reuses Quiz 1's GUID. |
| 5 | `batch-0004.jsonl` | 2 | Example new quiz | Winter | 0.0 | Feb 5, 09:00 | Feb 5, 09:00 | Feb 5, 09:00 | In the score anomaly case, a scoring bug turns 80.0 into 0.0. |

| Replay | Retained source batches processed |
| --- | --- |
| After Batch 3, rebuild and publish with the corrected key and the Winter-only filter | Batches 1–3. |
| After the rebuild, publish Fall results and check the merge condition | Batch 1 only. |
| Step 4, publish the Python aggregate | Batches 1–3. |

Each normal batch has 1,000 records, with 500 per zone including the focus
records. Fill the rest with ordinary activities using unique GUIDs, all four
valid type and subtype pairs, and varied scores and completion times. Use
the staging rows from Batches 1–3 for Testgen and fg-data-profiling. The
profiling task lands those batches through dlt and builds
`staging.stg_activities` in a separate developer-local DuckDB database.
Filter the live activity queries to the focus GUIDs.

## Walkthrough

### 1. Batch 1 publishes Winter scores for both zones

Scaffold the dbt project with Copier and point out how it selects completed
loads. Open the fg-data-profiling report on the generated activities and
review a Testgen suggestion. The grading rules support checking for scores
from 0.0 to 100.0, even if the sample has a narrower range. Use dbt-bouncer to
show what happens if we omit the Oracle merge key from the model configuration.
Restore it before running the pipeline.

Learning Analytics asks for Winter results, so dbt filters to
`testing_window = 'Winter'`. On Monday, copy batch `0001` into the source
folder and run the pipeline. Follow Quiz 1 from the local source file through
dlt to the retained JSONL and its completion record in the data lake. Show
that the Fall quiz is in landing. In the Airflow run, open the `ingest` task
log and copy the `load_ids` value from `Done. Returned value was:`. Open the
DuckDB result and dbt test output, then query Oracle for the Winter results,
**Quiz 1 at 70.0 and Quiz 2 at 80.0**.

### 2. Batch 2 corrects a score and adds a late upload

On Tuesday, a teacher fixes Quiz 1's score. The same batch includes Quiz 3,
which a student downloaded while connected and finished at 15:00 UTC Monday
with no internet access. The app saved the answers and completion time on
the tablet. When it reconnected at 12:00 UTC Tuesday, the app uploaded the
answers and PostgreSQL saved the activity. Moodle's mobile app supports this
pattern for eligible quizzes. [Moodle offline quiz attempts](https://docs.moodle.org/404/en/Quiz_offline_attempts)

Copy in batch `0002` and show the incremental dbt build and Oracle merge.
Oracle updates Quiz 1 to **85.0** and inserts Quiz 3 at **95.0**. Quiz 3
appears under Monday's completion date, 21 hours before its Tuesday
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

Derive the reporting key from `(zone, activity_id)`. Add required tests for
the new key's uniqueness and non-null values. Point the demo pipeline at a
fresh DuckDB file and a clean Oracle table under the new key. Pass the three
dlt load IDs to `replay`, including the completed load from the failed run.
Invoke checks the dlt completion markers and sends the supplied IDs to dbt.
The task deploys the corrected SQL into the rehearsal project, archives the
original DuckDB file, and rebuilds at the configured database path. The
required tests pass before publication to `reporting.rpt_activities_by_zone`.

```sh
uv run --locked invoke -c demo_tasks replay \
  --load-ids="$BATCH1_LOAD_ID,$BATCH2_LOAD_ID,$BATCH3_LOAD_ID"
```

Set the three shell variables above to the actual IDs copied from each
`ingest` log, without the surrounding brackets. If an ingest returned more
than one ID, include each one in the comma-separated list.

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
`replay-stale` deploys the SQL without the Winter filter and keeps the revised
key and `testing_window` column. Batch 1 is the only load with Fall records. Pass its
dlt load ID to replay it alone against the rebuilt demo DuckDB and publish
the result to the same Oracle table.

```sh
uv run --locked invoke -c demo_tasks replay-stale --load-id="$BATCH1_LOAD_ID"
```

| Incoming from Batch 1 | Current DuckDB before replay | Result with the merge condition |
| --- | --- | --- |
| Fall quiz at 76.0 | No matching activity | Inserts the Fall quiz at 76.0. |
| Winter Quiz 1 at 70.0 with Monday's `updated_at` | Quiz 1 at 85.0 with Tuesday's `updated_at` | The row matches. The condition `incoming.updated_at > stored.updated_at` is false, so the score stays at 85.0. |

Query Oracle to show the Fall quiz at **76.0** and Quiz 1 at **85.0**. Explain
how DuckDB's `merge_update_condition` keeps the newer score.

### 4. Add the Python aggregate and publish

Learning Analytics hands over its notebook. Open the dbt Python model and
show how its pandas `groupby` counts activities and averages their current
scores by UTC completion date, zone, and testing window. The SQL reporting
model applies the publication contract over that result.
[Python model](airflow/dags/support/activities/dbt/models/intermediate/int_activity_score_summary.py)

Open the dashboard exposure in the dbt project to show that Learning
Analytics owns the dashboard and that it depends on both reporting models.
[Dashboard exposure](airflow/dags/support/activities/dbt/models/reporting/_reporting__exposures.yml)

Reprocess the same Batches 1–3 to build the detail and summary together.
Use the same load IDs from the recovery replay.

```sh
uv run --locked invoke -c demo_tasks replay --with-aggregate \
  --load-ids="$BATCH1_LOAD_ID,$BATCH2_LOAD_ID,$BATCH3_LOAD_ID"
```

Query the published summary in Oracle.

```sql
select activity_date, zone, testing_window, activity_count, average_score
from reporting.rpt_activity_score_summary
order by activity_date, zone, testing_window;
```

### 5. Batch 4 triggers an Elementary warning

Start with the score distribution case.

```sh
uv run --locked --env-file .env invoke -c demo_tasks anomaly --case=score
```

Use the separate monitoring workspace described below. Invoke stages the
21 supplemental days from `activities_demo/fixtures/baseline/` alongside the
selected `batch-0004.jsonl`, then runs the same DAG. dlt records the actual
completion time for freshness. Elementary groups the delivered versions by
their upstream `updated_at` day. The monitoring project sets Elementary's
evaluation time to February 6, 2027 using its standard configuration. Each
case starts with a clean monitoring database, dlt cursor, and Oracle targets.

Three daily batches give only two training buckets when the detection day is
held out. Elementary defaults to seven training buckets. The supplemental
files let the demo use a 14-day training window at that default.
[Elementary defaults](https://github.com/elementary-data/dbt-data-reliability/blob/0.26.1/macros/edr/system/system_utils/get_config_var.sql)

The score batch is fresh, the row count looks normal, and the scores pass
the required range test. In the Airflow `transform` task, look for
`activities_zero_score_spike`. The `publish` task still succeeds. Query
`reporting.rpt_activities_anomaly` and `reporting.rpt_activity_score_anomaly`
in Oracle to show what was published. The stored Elementary result is in the
monitoring workspace's `data_lake/activities.duckdb`.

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

## Step through the demo with Invoke

Run the commands from the repository root. The implemented steps cover the
three numbered batches, both recovery replays, the Python handoff, and the
Elementary rehearsal.

For a local rehearsal, install both locked environments and start Airflow in
its own terminal.

```sh
uv sync --locked
uv sync --project airflow --locked
uv run --locked dbt deps --project-dir airflow/dags/support/activities/dbt
uv run --locked dbt deps --project-dir tooling/activities_demo/dbt_profile
export ACTIVITIES_WORKSPACE="$PWD"
export ACTIVITIES_DBT_PROJECT_DIR="$ACTIVITIES_WORKSPACE/activities_demo/project"
uv run --locked invoke -c demo_tasks prepare
export AIRFLOW_HOME="$PWD/airflow/.airflow-home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
uv run --project airflow --locked --env-file .env airflow standalone
```

Start the local Oracle service with `docker compose up -d oracle`. Fresh
volumes create the Activities tables, including the two anomaly targets. For
an existing volume, apply each migration once if its tables are missing. The
publication watermarks table must already exist.
[Initial table migration](oracle/migrations/008_create_activities.sql) ·
[Revised table migration](oracle/migrations/009_create_activities_by_zone.sql) ·
[Score summary migration](oracle/migrations/010_create_activity_score_summary.sql) ·
[Anomaly targets migration](oracle/migrations/011_create_activities_anomaly_targets.sql)

```sh
docker compose exec -T oracle sqlplus -s '/ as sysdba' \
  < oracle/migrations/008_create_activities.sql
docker compose exec -T oracle sqlplus -s '/ as sysdba' \
  < oracle/migrations/009_create_activities_by_zone.sql
docker compose exec -T oracle sqlplus -s '/ as sysdba' \
  < oracle/migrations/010_create_activity_score_summary.sql
docker compose exec -T oracle sqlplus -s '/ as sysdba' \
  < oracle/migrations/011_create_activities_anomaly_targets.sql
```

Use the same Airflow configuration, `ACTIVITIES_WORKSPACE`, and
`ACTIVITIES_DBT_PROJECT_DIR` in the terminal running Invoke. The DAG defaults
to the checked-in dbt project. The deployment above points it at a rehearsal
copy whose SQL and configuration Invoke updates between completed runs.
List the tasks with `uv run --locked invoke -c demo_tasks --list`.

For monitoring, stop the main instance and start the same DAG with these
settings in both terminals. The fixture directory points to the batches
already prepared for the main rehearsal.

```sh
export ACTIVITIES_WORKSPACE="$PWD/activities_demo/monitoring"
export ACTIVITIES_DBT_PROJECT_DIR="$ACTIVITIES_WORKSPACE/activities_demo/project"
export ACTIVITIES_FIXTURES_DIR="$PWD/activities_demo/fixtures"
export AIRFLOW_HOME="$ACTIVITIES_WORKSPACE/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
```

Run `uv run --locked invoke -c demo_tasks prepare` and start Airflow using
the same `standalone` command above. Run the `anomaly` commands with the
monitoring deployment active.

`prepare` writes the fixtures under `activities_demo/fixtures/` by default.
`run` releases one file to `activities_source_data/` and waits for its exact
Airflow run. Land the files in numerical order. If waiting times out, run the
same command to resume waiting. Open each exact run's `ingest` task log for
the dlt load IDs. Repeating a successfully landed file produces an empty
load list there. If only Oracle publication fails, retry the failed publish task
in that Airflow run to reuse its completed dbt build. Airflow audits the
combined DuckDB state before merging changed rows into Oracle. Invoke writes
the run result under `activities_demo/state/runs/`. DuckDB and dbt artifacts
are in `data_lake/`. `profile` writes `stg_activities.html` and `testgen.yml`
under `activities_demo/profiling/`.
For Batch 3, Invoke checks that Airflow marked the run failed and that the
reporting GUID test was the only failed dbt check. Other failures still stop
the rehearsal.

Use a dedicated Oracle demo database when running independent rehearsals.
Each `ACTIVITIES_WORKSPACE` has its own local paths, and every workspace uses
the same Activities tables and detail watermarks within the configured
Oracle database.
Use `reset --oracle` with the demo Oracle credentials for a fresh rehearsal
after publishing. It clears the Activities tables and detail checkpoints,
removes the released files, landing data, and DuckDB files for the active
workspace, and restores the initial GUID and Winter-only model.
Prepared fixtures remain available for reuse.
[Invoke collection](demo_tasks.py)

| Command | What to do or show |
| --- | --- |
| `uv run --locked invoke -c demo_tasks prepare` | Generate the numbered batches, the Elementary baseline, and the Batch 4 variants. Deploy the initial rehearsal project. |
| `uv run --locked --env-file .env invoke -c demo_tasks reset --oracle` | Clear the demo source, dlt state, landing area, DuckDB, and Activities Oracle data and watermark. Reuse the prepared fixtures. |
| `uv run --locked invoke -c demo_tasks scaffold` | Show the Copier scaffold in a scratch directory. |
| `uv run --locked invoke -c demo_tasks profile` | Open the fg-data-profiling report and review Testgen's suggestions. |
| `uv run --locked invoke -c demo_tasks conventions` | Show the missing merge-key failure with dbt-bouncer, restore the key, and rerun. |
| `uv run --locked invoke -c demo_tasks run --step=0001` | Copy in Batch 1 and run through Oracle. Repeat with `--step=0002` to show the late upload and score correction. |
| `uv run --locked invoke -c demo_tasks run --step=0003` | Copy in Batch 3, show the expected key audit failure in Airflow, and query `reporting.rpt_activities` for the Batch 2 results. |
| `uv run --locked invoke -c demo_tasks replay --load-ids="$BATCH1_LOAD_ID,$BATCH2_LOAD_ID,$BATCH3_LOAD_ID"` | Switch to the zone key, rebuild from Batches 1–3 with the Winter-only filter, and query `reporting.rpt_activities_by_zone`. |
| `uv run --locked invoke -c demo_tasks replay-stale --load-id="$BATCH1_LOAD_ID"` | Include both windows and replay Batch 1 against the rebuilt DuckDB. Query the revised table for the Fall quiz at 76.0 and Quiz 1 at 85.0. |
| `uv run --locked invoke -c demo_tasks replay --with-aggregate --load-ids="$BATCH1_LOAD_ID,$BATCH2_LOAD_ID,$BATCH3_LOAD_ID"` | Enable the Python model, replay Batches 1–3 with both windows, and publish the detail and score summary. The summary stays enabled for later runs until reset. |
| `uv run --locked --env-file .env invoke -c demo_tasks anomaly --case=score` | In the monitoring deployment, load the baseline and the selected Batch 4. The other cases are `volume` and `mix`. |

The monitoring fixtures contain 21 upstream update days with roughly 500
versions per zone each day. Staging keeps each
`(zone, activity_id, updated_at)` version once, so a redelivery of the same
version leaves the daily counts intact.
