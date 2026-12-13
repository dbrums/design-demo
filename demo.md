
Narrative:
- We are data engineers at an EdTech company. We want to model the following:
  - Students complete activities on our platform.
  - Activity data is ultimately pushed down to transactional databases. The databases store data for a particular zone, which roughly translate to geographical regions across the world. (Zone data is maintained separately, and we won't worry about it for this demo.)
  - Occassionally corrections need to be applied to activity records.
  - Activity records have the following schema in the tranasactional databases:
    - `activity_id`: the globally (i.e., cross-zone) unique identifier for the activity
    - `zone`: the zone to which the activity belongs
    - `activity_type` and `activity_subtype`: the type/subtype of activity completed
    - `score`: the numerical score
    - `created_at`: timestamp for when the activity was created
    - `updated_at`: timestamp for when the activity was updated
  - Activity records from each zone can be consumed incrementally via a REST API (using updated_at)
  - Because of various upstream issues, late-arriving activities are a possibility
    - Note: This needs to be fleshed out more
  - We need to ingest and transform the data for downtream reporting
  - The downstream reports only care about the most recent state of the activity data

Demo:
- Project initialization via copier
- Profiling of data via testgen and fg-data-profiling
- CI checks via dbt-bouncer (include some failed checks)
- Run successful builds (at least two batches to show incremental processing and merging behavior)
  - Trace data movement through and basic components of each component: dlt, data lake, DuckDB, dbt, publisher, Oracle
  - In particular, highligh incremental mechanics:
    - dbt incremental model
    - Late-arriving data through dbt's `merge_update_condition`
    - Oracle merge publishing mode

Pre-Narrative Demo:
- Run one more batch but fail
  - Reason: An upstream bug causes `activity_id` to not be unique across zones.
Narrative:
- It turns out that `activity_id` is not actually unique across zones. The upstream team can only guarantee uniqueness with zones.
- So, we need to create a surrogate key off `activity_id` and `zone` and update our testing
  - Explain that this is one reason to prefer persisting data in DuckDB---we can test the full dataset instead of individual partitions

Demo:
- Create surrogate key and update testing
- Historical replay
  - Call out that we could perform audit of the new vs old data. Not shown in demo.

Narrative:
- Downstream analysts have built an aggregate of the activity data using Python

Demo:
- Incorporate the Python model into the project
  - Use this as another example why we would want to persist data in DuckDB---we can't build aggregates off single partitions

Narrative:
- Multiple customers complain that they haven't received new data for a couple of days
- After an investigation, it's determined that upstream performance issues can cause an entire zone(s) to not upsert data into the transactional databases for exteneded periods of time
- We need to add anomaly detection

Demo:
- Add anomaly detection via elementary tests
- Show that they catch anomalies

End of demo
