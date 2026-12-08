Use a dbt package for shared executable dbt code. Use a template only to scaffold each new pipeline. They solve different problems and work well together.

| Concern | Template | dbt package |
|---|---|---|
| Initial project structure | Excellent | Not intended for this |
| Shared macros and generic tests | Copies them | Reuses them directly |
| Propagating fixes | Requires regenerating or manual merges | Upgrade the dependency |
| Pipeline customization | Easy | Requires parameters/configuration |
| Versioning shared behavior | Weak | Explicit and lockable |

dbt packages are specifically designed to share macros, generic tests, and models across projects. `dbt deps` also produces a lock file for reproducible dependency versions. [dbt package documentation](https://docs.getdbt.com/docs/build/packages), [dbt deps documentation](https://docs.getdbt.com/reference/commands/deps)

For this repository, I would introduce something like:

```text
airflow/dags/support/
├── common/
│   ├── airflow_tasks.py
│   ├── pipeline.py
│   ├── ingestion.py
│   └── dbt_common/             # shared dbt package
│       ├── dbt_project.yml
│       ├── macros/
│       │   └── selected_load.sql
│       └── tests/generic/
│           └── actual_versus_expected_counts.sql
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
  - local: ../../common/dbt_common
```

A local package is supported for monorepos, though dbt notes that packages nested under the consuming project are the most portable arrangement. If this code later moves across repositories, publish it as a pinned Git package instead. [Local dbt packages](https://docs.getdbt.com/docs/build/packages#local-packages)

The current shared candidates need some parameterization first. In particular:

- `selected_load.sql` now accepts dbt source names and landing paths explicitly;
  each project's `selected_loads` model wires its source-specific resolver calls.
- `test_actual_versus_expected_counts` hardcodes the `cwe` source and `version` table.
- Shared macros should accept source names or relations, or read names from package-scoped vars.
- Package macros should be invoked through their namespace where practical, such as `common_dlt.selected_load_predicate('cwe', 'relation_alias')`.
- Pipeline-specific models, source declarations, and expected-count semantics should stay in each project.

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

So my recommendation is:

1. Extract reusable macros and generic tests into an internal dbt package.
2. Parameterize them so they do not know about CWE.
3. Add a lightweight pipeline template later, once a second pipeline reveals which project structure is genuinely common.
4. Pin or lock the package dependency in every project.
