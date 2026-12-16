# Demo Narrative

## What Is This?

I put together a little narrative to motivate the ideas and features I'll show off during the demo. I had originally planned to just use the reworked CWE pipeline, but I found that too constraining. So, I created a story around a fictional EdTech company and generated synthetic data instead.

The story might be a *bit* contrived, but the problems introduced are real and based on issues I ran into while at my last role---hence, the fictionalized EdTech company.

## The Narrative

An EdTech company runs an app where students can complete various activities. The Learning Analytics team wants a new dashboard with the latest score for each activity for the current (Winter) term. They expect the final reporting data to be loaded into their Oracle database.

### Upstream Data Flow

The company splits its apps into zones, which roughly correspond to georaphical regions. Upon submission, the app grades the activity and then uploads the data to a primary PostgreSQL database in the same zone. Each primary database has a corresponding read-only replica. Consumers read from the replicas to take the workload off the databases serving students and teachers.

```mermaid
flowchart TB
    subgraph upstream["Learning platform"]
        app1["Zone 1 App"]
        app2["Zone 2 App"]
        app1 --> zone1[("Zone 1 PostgreSQL primary")]
        app2 --> zone2[("Zone 2 PostgreSQL primary")]
        zone1 --> zone1_read[("Zone 1 read replica")]
        zone2 --> zone2_read[("Zone 2 read replica")]
    end
    consumer["Consumer"]
    zone1_read --> consumer
    zone2_read --> consumer
```

Note that
- Activities can be downloaded, completed offline, and then uploaded once back online. Consequently, activities can be *late arriving*---i.e., there can be significant latency betweeen the time an activity is completed and the time it is loaded into the database.
- Teachers and admins can make modifications to activities in which case the app will update the existing records in the database.

### Activitites Schema

Activities have the following schema:

| Field | Meaning |
| --- | --- |
| `activity_id` | GUID identifying the activity. |
| `zone` | Integer zone identifier, either `1` or `2`. |
| `activity_type` | Either `quiz` or `practice`. |
| `activity_subtype` | String code. Quizzes should use `A` or `B` while practice activities should use `C` or `D`. |
| `testing_window` | String identifying the testing window (e.g., `Fall` or `Winter`) |
| `score` | Floating-point score from 0.0 through 100.0. |
| `completed_at` | When the student completed the activity. |
| `loaded_at` | When the activity was first saved in PostgreSQL. |
| `updated_at` | When the activity was last saved in PostgreSQL. It starts at `loaded_at` and advances when the record is updated. |

## The Implementation

We will attack the problem with the data lake + write-audit-publish design using dlt, DuckDB, dbt, and (limited) custom Python code.

```mermaid
flowchart TB
    upstream["Learning platform"]

    subgraph pipeline["One Airflow reporting pipeline"]
        ingest["dlt extracts new and updated activities"]
        ingest --> lake[("Data lake retains JSONL")]
        lake --> dbt["dbt builds and tests in DuckDB"]
        dbt -->|Required tests pass| publish["Python publisher merges changes"]
        publish --> oracle[("Oracle reporting tables")]
    end

    upstream --> ingest
    oracle --> dashboard["Learning Analytics dashboard"]
```

## What To Expect for the Demo

The purpose of the demo is twofold: (1) Impart a basic, high-level understanding of the design and above implementation, and (2) show off some of the useful features this particular implementation affords us. To that end, we will

- quickly initialize a project with the copier Python package
- profile data with the fg-data-profiling Python package and testgen dbt package and generate dbt test suggestions
- enforce dbt project conventions via the dbt-bouncer Python package
- view dbt project lineage
- walk through a complete Airflow pipeline run to get a high-level understanding of how
  - dlt extracts and loads data in the data lake
  - the data lake is structured to optimize ingest into DuckDB
  - dbt runs and tests models
  - the dbt artifacts and metadata drive publishing into Oracle
  - the publisher handles incremental loading into Oracle
- handle late-arriving data
- leverage historical replay to apply changes to previously processed data
- use selective replay to reprocess a single partition
- incorporate Python models into the dbt project
- make use of the elementary dbt package for anomaly detection

This is a lot of ground to cover, and given that only Dom and myself have experience with dbt, this will **not** be a deep dive into the code. The emphasis will be on *what* the tools do, not *how* they work.
