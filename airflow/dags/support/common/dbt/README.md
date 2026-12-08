# cyber_dbt

This local dbt package shares load selection for dlt datasets queried with DuckDB.
Add it as a local dependency in the consumer's `packages.yml` and run `dbt deps`.
From the CWE project the relative path is `../../common/dbt`.

Enable the state model and name the environment variable containing each source's
dataset landing path in the consumer's `dbt_project.yml`:

```yaml
vars:
  load_selection:
    example: {mode: latest}
  cyber_dbt:
    landing_path_env_vars:
      example: EXAMPLE_LANDING_PATH

models:
  cyber_dbt:
    selected_loads:
      +enabled: true
```

Each listed dbt source must declare an `_dlt_loads` table with `load_id`,
`status`, and `inserted_at` columns. The date-based selection modes expect dlt data
files under `<dataset>/<table>/load_date=<date>/load_id=<id>/*.jsonl*`.

The model materializes a table in the configured `pipeline_state` schema. The
consumer's schema naming macro determines the physical schema name. Staging models
can filter landing rows using `cyber_dbt.selected_load_predicate('example', 'landed')`,
which also declares a dependency on the packaged state model. Consumers using
tag-based selectors should apply their tag to the package model.

To opt in to quote-aware contract inserts on dbt-duckdb 1.11, define a root
`get_column_names` macro that returns `{{ cyber_dbt.get_column_names() }}`.
