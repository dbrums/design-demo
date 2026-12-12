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

## Scaffold a dbt project

`make setup` installs Copier and dbt-bouncer with the development dependencies.
Generate a project from the repository root:

```bash
uv run copier copy --defaults \
  -d project_name=example -d source_name=my_source \
  templates/dbt-project airflow/dags/support/example/dbt
```

Use the `airflow/dags/support/<project>/dbt` layout so the relative dependency on
`cyber_dbt` resolves. The template accepts `warn_after_hours` and
`error_after_hours` answers for `_dlt_loads`. The project name drives the dbt
project, profile, and selector. The source name drives source references and
the folder beneath `models/staging/`. Set `resource_name` to the landed dlt table
and `resource_key` to its identifier column. They default to `events` and
`event_id`. The resource name configures the source relation and its landing path.
The scaffold projects the identifier as `event_pk`. Replace the example models
with models named for your actual input and reporting grain.
The scaffold includes the root schema-naming and DuckDB column-quoting macros.

Put each source's staging models, `_<source>__sources.yml`, and
`_stg_<source>__models.yml` together in `models/staging/<source>/`. The intermediate
and reporting layers each have a `_<layer>__models.yml` at the layer root. Model
prefixes are `stg_`, `int_`, and `rpt_`.

Validate the project's manifest from the repository root:

```bash
make dbt-conventions DBT_PROJECT_DIR=airflow/dags/support/example/dbt \
  DUCKDB_PATH="$PWD/data_lake/example.duckdb" \
  CWE_LANDING_PATH="$PWD/data_lake/landing/example"
```

`make dbt-conventions` installs local packages, runs `dbt parse`, and validates
the project with dbt-bouncer. It also runs from `make check` and `make ci`.
Each model declares one integer or string `<entity>_pk` column and tests it with
`unique` and `not_null`. For an ephemeral intermediate with no standalone row grain, record
the reason in the model's `config.meta.dbt-bouncer` and add
`check_model_primary_key` to its `skip_checks` list.

Staging models read one business source. Models staging dlt data also use
`cyber_dbt.selected_load_predicate` to select completed loads. Python models
belong in intermediate. Reporting models use SQL with enforced contracts, and
Oracle merge publications use the declared primary key.

Run the [scaffold smoke test](../tests/unit/test_dbt_scaffold.py) with
`uv run pytest -q tests/unit/test_dbt_scaffold.py`. The test generates a scratch
project with different project, source, and resource names. It builds from a
custom identifier field and checks that a missing merge key and a misnamed
source YAML fail the convention gate.

## dlt and Airflow scaffolding decision

| Concern | CWE | Inventory |
| --- | --- | --- |
| dlt extraction | Four REST API resources capture a complete snapshot. Ingest requires a load ID. | One filesystem resource appends new JSONL batches behind a filename cursor. Ingest can return no new load. |
| Input selection | The DAG selects the last load returned by ingest. | The DAG selects every returned load. |
| Reporting | A complete snapshot replaces the Oracle tables. | A stock merge publishes changes after Oracle's last successful checkpoint. |

Copier generates the common dbt structure. Both pipelines already reuse
`support.common.ingestion.run_ingest` for landing and `build_pipeline` for
Airflow task dependencies, replay, and retries. Keep each source's extractor
and DAG configuration in its project so an author chooses the cursor, load
policy, and publication strategy explicitly. See the
[CWE DAG](../airflow/dags/main/cwe/cwe_ingest.py) and
[inventory DAG](../airflow/dags/main/inventory/inventory_ingest.py) for examples.
