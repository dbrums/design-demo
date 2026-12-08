Use a dbt package for shared executable dbt code. Use a template only to scaffold each new pipeline. They solve different problems and work well together.

| Concern | Template | dbt package |
|---|---|---|
| Initial project structure | Excellent | Not intended for this |
| Shared macros and generic tests | Copies them | Reuses them directly |
| Propagating fixes | Requires regenerating or manual merges | Upgrade the dependency |
| Pipeline customization | Easy | Requires parameters/configuration |
| Versioning shared behavior | Weak | Explicit and lockable |

dbt packages are specifically designed to share macros, generic tests, and models across projects. `dbt deps` also produces a lock file for reproducible dependency versions. [dbt package documentation](https://docs.getdbt.com/docs/build/packages), [dbt deps documentation](https://docs.getdbt.com/reference/commands/deps)

This repository uses a local package named `cyber_dbt`:

```text
airflow/dags/support/
├── common/
│   ├── airflow_tasks.py
│   ├── pipeline.py
│   ├── ingestion.py
│   └── dbt/                    # cyber_dbt package
│       ├── dbt_project.yml
│       ├── macros/
│       │   ├── get_column_names.sql
│       │   └── selected_load.sql
│       └── models/
│           └── selected_loads.sql
├── cwe/
│   ├── ingest.py
│   └── dbt/
└── future_pipeline/
    ├── ingest.py
    └── dbt/
```

Each project would declare the shared package in `packages.yml`:

```yaml
packages:
  - local: ../../common/dbt
```

A local package is supported for monorepos, though dbt notes that packages nested under the consuming project are the most portable arrangement. If this code later moves across repositories, publish it as a pinned Git package instead. [Local dbt packages](https://docs.getdbt.com/docs/build/packages#local-packages)

Each consumer enables `selected_loads` and configures its source names and landing
paths in `vars.cyber_dbt.landing_path_env_vars`. Its staging models call
`cyber_dbt.selected_load_predicate('cwe', 'relation_alias')`. CWE keeps its own
source declarations and expected-count test because the test reads the CWE
`version` table.

A small Cookiecutter/Copier template would still be useful for creating the whole pipeline bundle:

```text
main/<pipeline>/<pipeline>_ingest.py
support/<pipeline>/ingest.py
support/<pipeline>/dbt/dbt_project.yml
support/<pipeline>/dbt/packages.yml
support/<pipeline>/dbt/models/sources.yml
support/<pipeline>/dbt/selectors.yml
```

The template should contain dependency wiring and placeholders, not copies of shared macros or tests. Otherwise those copies will drift.

Add a lightweight pipeline template once a second production consumer reveals
which project structure is common.
