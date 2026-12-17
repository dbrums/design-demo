
I shared demo.md with the team already and asked them to review ahead of the meeting. I will have the entire demo ready up until the first batch is run.

## Demo

Recap:
- Briefly recap the story

First steps:
- Project initialization
  - Explain what Copier is and then demo usage
- Explore the data and generate source/model configuration (schema, descriptions, tests)
  - Explain what fg-data-profiling and testgen are and then demo their usage
- Data lineage
  - Explain dbt docs and show project lineage
- Enforcing project conventions
  - Explain what dbt-bouncer is and demo its usage

First batch run:
- walk through first batch Airflow pipeline run to get a high-level understanding of how
  - dlt extracts and loads data in the data lake
    - this should be very quick
  - the data lake is structured to optimize ingest into DuckDB
    - explain file partition pruning
    - consider explaining the benefits of Parquet (predicat and projection pushdown)
      - This could just be a table showing the performance benefits comparing Parquet vs, say, JSON
  - dbt runs and tests models
    - explain how each model is built and then tested in Dag order
  - the dbt artifacts and metadata drive publishing into Oracle
    - Explain dbt artfifacts, particular, manifest.json and run_results.json
    - Show the metadata that is driving publishing and the successful model run results

Since the target table will be empty, I will hold explaining the merge mechanics until the second run.

Second batch run:
- Scenario: Late-arriving data
  - Explain how late-arriving data are handled
- Merge mechanics
  - Explain how the publisher handled merged into Oracle

Scenarios:
- activity_id is not actually globally unique but only unqiue per zone
  - We need to update the logic to account for this and then trigger a historical reply
- analytics team wants to see the latest activity across ALL terms, not just winter
  - We need to update the logic and then trigger a selective replay as only one partition is affected
- analytics team develops a model in Python that they materialized as a table in the database
  - Show how dbt supports Python models
- analytics team has noticed some irregularities with regards to the data after a new update to app logic. it turns out that there is a bug. they want to know how we could have caught this quicker
  - Introduce the elementary package and in particular anomaly detection
