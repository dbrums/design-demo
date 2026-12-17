# Demo

## Narrative: Recap

- Learning Analytics needs **one current score per activity** for zones 1 and 2. The first release covers Winter.
- Scores are reported by **UTC completion date**. A late upload or a teacher’s correction still belongs to the day the student finished the activity.
- Each zone has a read-only PostgreSQL replica so reporting can read without adding work to the primary. Prepared JSONL files stand in for those extracts during the demo. We check the published results in Oracle. [Demo background](demo.md)

```mermaid
flowchart LR
    source["Prepared source batches"] --> dlt
    subgraph airflow["One Airflow pipeline"]
        dlt["dlt reads new files"] --> lake[("Data lake retains JSONL")]
        lake --> build["dbt builds and tests in DuckDB"]
        build -->|Required tests pass| publish["Python publisher"]
    end
    publish --> oracle[("Oracle reporting tables")]
```

## Development

| Tool | What it does | What we’ll show |
| --- | --- | --- |
| **Copier** | Generates project files from a reusable template using inputs such as the project and source names. | A starter dbt project with the team’s standard directories, settings, and example models. |
| **fg-data-profiling** | Inspects the actual rows in a table and generates an HTML report with column types, missing values, and distributions. | The score distribution and missing-value counts in the Batch 1 staging table. |
| **Testgen** | Profiles a table and suggests dbt tests, such as uniqueness, accepted values, or a numeric range. We review the suggestions before adding tests. | The suggestion to test whether `activity_id` is unique in the data we receive. |
| **dbt docs** | Turns the project’s model definitions and descriptions into browsable documentation and a diagram of which models depend on one another. | How to trace the reporting table back through the current activity and staging models to the landed source. |
| **dbt-bouncer** | Checks the project’s conventions against dbt’s manifest, including required reporting configuration. | The check fails when we remove `meta.publish.unique_key` from the reporting model. We restore the key before starting Airflow. |

## Batch 1: The Initial Load

### Write the source batch

Airflow runs the pipeline and tracks each task. dlt handles ingestion. It tracks the last source filename processed, writes new records as gzipped JSONL, and records completed loads in `_dlt_loads`. A replay can use those same landed records.

We use **Hive partitioning** in the landing area. A Hive-partitioned layout puts partition values in `key=value` folder names. Here, dlt groups files first by `load_date` and then by `load_id`.

```text
data_lake/landing/activities/activities/load_date=<date>/load_id=<id>/*.jsonl*
```

DuckDB reads those folder values as columns. A scan can filter by `load_date`, `load_id`, or both, and skip whole files outside the matching folders. This is called **file partition pruning**. `load_date` is the landing date and can include multiple loads. The activity’s reporting date comes from `completed_at`. [DuckDB Hive partitioning](https://duckdb.org/docs/stable/data/partitioning/hive_partitioning)

#### An Aside on Parquet

Apache Parquet is a file format designed for analytics. JSONL stores one complete record per line. Parquet divides a table into groups of rows and stores each column separately within a group. For an activity batch, scores are stored together, zone values are stored together, and so on. Grouping similar values also helps with compression. [Apache Parquet overview](https://parquet.apache.org/docs/overview/)

DuckDB can read just `zone` and `score` if those are the only columns a query uses (**projection pushdown**). For a filter like `score >= 90`, it can also skip a group of rows if the file records that its maximum score is below 90 (**predicate pushdown**). [DuckDB Parquet scans](https://duckdb.org/docs/lts/data/parquet/overview)

This makes for much more performant ingestion, particularly whend data is getting transferred over a network. So, long story short, if you are supporting analytical workflows and you have any choice over the source file format, **choose Parquet**.

### Build and audit in DuckDB

DuckDB executes the queries and stores the model tables. `dbt build` follows model dependencies from staging to intermediate to reporting and runs data tests as their inputs become available. An error in a required test can block downstream models and prevents the pipeline from publishing. [dbt build](https://docs.getdbt.com/reference/commands/build)

### Publish validated models to Oracle

dbt writes JSON files called **artifacts** during the build. The Python publisher reads two of them to decide what can go to Oracle.

| dbt artifact | What it records | What the publisher uses it for |
| --- | --- | --- |
| `manifest.json` | dbt’s map of the project, including models, sources, tests, dependencies, and configuration. | Identifies models opted into Oracle publication and reads their target names and `meta.publish` settings, including the strategy and any merge key. |
| `run_results.json` | The outcome of this build, with statuses and timings for its models and tests. | Confirms that the opted-in models built successfully and checks the run for results that would block publication. |

[dbt manifest](https://docs.getdbt.com/reference/artifacts/manifest-json) · [dbt run results](https://docs.getdbt.com/reference/artifacts/run-results-json)

Batch 1 lands 1,000 rows. Oracle’s `reporting.rpt_activities` receives 749 Winter rows from both zones. The table below shows all three examples from Batch 1 which we'll return to throughout the demo.

| `zone` | `activity_id` | `testing_window` | `completed_at` | Landed `score` | Oracle `score` |
| ---: | --- | --- | --- | ---: | ---: |
| 1 | `331a0944-56a2-5a77-9687-b96f5d950cb7` | Winter | 2026-12-01 09:00 | 70.0 | 70.0 |
| 2 | `b8b8eb61-3375-5ec3-9154-ee382f083baf` | Winter | 2026-12-01 09:05 | 80.0 | 80.0 |
| 1 | `e45b704d-a4c2-52dc-88b5-e3a21e08b4c4` | Fall | 2026-11-30 10:00 | 76.0 | Not published to Oracle |

## Batch 2: Handle a correction and a late upload

A teacher corrects a score on December 2, and a tablet uploads a different quiz 21 hours after the student finished it offline. The first activity gets updated, and the second gets inserted.

| `zone` | `activity_id` | `completed_at` | `loaded_at` | `updated_at` | `score` |
| ---: | --- | --- | --- | --- | ---: |
| 1 | `331a0944-56a2-5a77-9687-b96f5d950cb7` | 2026-12-01 09:00 | 2026-12-01 09:00 | 2026-12-02 09:00 | 85.0 |
| 1 | `82d9170b-2d7c-5e76-8ffb-8dd1a99799dd` | 2026-12-01 15:00 | 2026-12-02 12:00 | 2026-12-02 12:00 | 95.0 |

dbt merges accepted activity versions into the current DuckDB table. The publisher uses a checkpoint/watermark in Oracle and the model’s internal `_last_updated_at` to find rows changed since the last successful publication. Oracle `MERGE` matches them by the configured key. It updates matching rows and inserts new keys. The source’s `updated_at` orders versions, while the internal timestamp tracks changes accepted by dbt.

## Batch 3: Catch a cross-zone collision and replay history

Recall that we were originally told that `activity_id` was unique across all zones. However, a new quiz from zone 2 arrives in Batch 3 with the same ID as the zone 1 quiz whose score was corrected in Batch 2. The upstream team checks and confirms that its ID generator can only guarantee uniqueness *within a zone*, not globally.

A uniqueness test on Batch 3’s load partition would pass because each ID appears once there. The full reporting table in DuckDB also includes the current activities from earlier loads. Running the same test across that table reveals two activities from different loads sharing a reporting key. The failed test blocks publication to Oracle.

We derive the reporting key from **zone and activity ID** and replay all completed loads for Batches 1–3. The rebuilt model passes the uniqueness test and publishes both rows to `reporting.rpt_activities_by_zone` with distinct reporting keys.

| `zone` | `activity_id` | `activity_pk` | `score` |
| ---: | --- | --- | ---: |
| 1 | `331a0944-56a2-5a77-9687-b96f5d950cb7` | `eacdc33d191aaf0445ab8faf9674df09` | 85.0 |
| 2 | `331a0944-56a2-5a77-9687-b96f5d950cb7` | `165e4b8e6fb4a1272b82a6ec58d7493f` | 60.0 |

## Add Fall records through selective replay

Learning Analytics now wants to include the fall testing window. After a brief analysis, it's determined that only a single batch, Batch 1, contains activities both windows---all other batches have activities exclusively from the Winter testing period. We remove the Winter filter and replay that batch because it holds all the Fall records.

However, the Batch 3 rebuild has already applied the Batch 2 correction. During the targeted replay, dbt inserts the Fall row and keeps the Winter correction because its `updated_at` is newer. This behavior is configured through a `merge_update_condition`.

| `zone` | `activity_id` | `testing_window` | `completed_at` | Batch 1 `score` | Oracle `score` after Batch 3 rebuild | Oracle `score` after targeted replay |
| ---: | --- | --- | --- | ---: | ---: | ---: |
| 1 | `e45b704d-a4c2-52dc-88b5-e3a21e08b4c4` | Fall | 2026-11-30 10:00 | 76.0 | — | 76.0 |
| 1 | `331a0944-56a2-5a77-9687-b96f5d950cb7` | Winter | 2026-12-01 09:00 | 70.0 | 85.0 | 85.0 |

## Integrate a Python model

Learning Analytics hands over Python code that counts activities and averages their current scores by completion date, zone, and testing window. We put that calculation in a dbt Python model that reads the activity detail. A SQL reporting model defines the summary’s columns and types, and the dashboard’s lineage shows its dependency on both reporting models.

We replay Batches 1–3 and check the new `reporting.rpt_activity_score_summary` table in Oracle.

## Batch 4: Detect anomalous events

A scoring release in zone 2 drops the fractional part before converting quiz A results to percentages. The two scores below use the same eight correct answers out of ten.

| `zone` | `activity_id` | `activity_type` | `activity_subtype` | `completed_at` | `score` with prior logic | `score` after release |
| ---: | --- | --- | --- | --- | ---: | ---: |
| 2 | `543b807d-06b5-50ef-9e5d-c87a9ee5e0c9` | quiz | A | 2027-01-26 09:00 | 80.0 | 0.0 |

**Elementary** adds monitoring tests to dbt. Its anomaly tests compare measurements such as row counts or the percentage of zero values with a baseline from recent data. In this demo, Elementary uses `updated_at` to group staging rows by day and tracks the share of zero scores for each zone, activity type, and subtype. It uses a 14-day training window to establish the baseline, with the day being checked held out. [Elementary anomaly tests](https://www.elementary-data.com/post/anomaly-detection-tests-a-comprehensive-guide)

For zone 2 quiz A, the percentage of zero scores rises from about **2.9% to 100%** on January 26. In Airflow, look for the `activities_zero_score_spike` warning in the dbt build.
