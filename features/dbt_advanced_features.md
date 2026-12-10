> Historical feature discussion, not the current implementation plan. Contracts,
> manifest-driven publication, artifact retention, and freshness are now implemented.
> See the [README](../README.md) for current behavior and the
> [shared publisher plan](../docs/plans/shared-publisher.md) for planned work.
> The audit-table/run-record suggestion below was not adopted; Airflow and native
> dbt artifacts remain the execution records, not proof of current warehouse data.

Yes. The highest-value addition would be to make dbt metadata part of the publishing contract, rather than adding metadata only for documentation.

## Recommended now

### 1. Metadata-driven publication

The publisher currently exports every table found in DuckDB’s `reporting` schema. That is simple, but it makes schema placement an implicit publishing instruction.

Mark publishable models explicitly:

```yaml
models:
  - name: weakness
    description: Current CWE weaknesses published to Oracle.
    config:
      meta:
        publish:
          enabled: true
          destination: oracle
          table: weakness
          strategy: replace
        owner: security_data
        data_classification: public
```

After `dbt build`, `meta` is available in `target/manifest.json`. The publisher could:

1. Read the manifest.
2. Select successful models with `meta.publish.enabled`.
3. Resolve their DuckDB relations.
4. Publish only those relations.
5. Continue inspecting the actual DuckDB schema for safety.

This would replace the convention “everything in `reporting` gets published” with an explicit model-level contract. dbt compiles arbitrary `meta` values into its manifest and documentation. [dbt `meta` documentation](https://docs.getdbt.com/reference/resource-configs/meta)

Keep pipeline-wide operational details in the DAG configuration and builder arguments. Use model metadata for model-specific behavior. For example, Oracle credentials belong outside dbt, while whether `weakness` is publishable belongs on the model.

### 2. Contracts on published models

Published tables are external interfaces consumed by Oracle, making them strong candidates for enforced dbt contracts:

```yaml
models:
  - name: weakness
    config:
      contract:
        enforced: true
      meta:
        publish:
          enabled: true
          destination: oracle
    columns:
      - name: id
        data_type: integer
        constraints:
          - type: not_null

      - name: name
        data_type: varchar
        constraints:
          - type: not_null
```

Contracts catch column removal, renaming, and incompatible type changes before publication. Tests continue to validate data content; contracts validate result shape. dbt specifically recommends contracts for models used by external systems. [Model contracts](https://docs.getdbt.com/docs/mesh/govern/model-contracts)

This would also improve `reporting_ddl.py`: contracts can describe the intended interface, while DuckDB inspection confirms the actual materialized interface.

Published SQL models should use explicit column lists rather than:

```sql
select * from {{ ref('stg_weakness') }}
```

Otherwise an upstream column can accidentally become part of the Oracle API.

### 3. Preserve and use dbt artifacts

Airflow should retain at least:

- `manifest.json`: graph, relations, contracts, tags, and metadata.
- `run_results.json`: execution status and timing.
- `catalog.json`: actual relation and column metadata, if `dbt docs generate` is run.
- Freshness artifacts if freshness is introduced.

These could be stored under a run-specific artifact location rather than overwritten in `target/`. They provide enough information to answer:

- What exactly was built and published?
- Which version of each model produced the Oracle tables?
- How long did each model and test take?
- What contract and metadata were active?
- Which load IDs were selected?

dbt artifacts are explicitly intended for documentation, state comparison, freshness, and operational analysis. [dbt artifacts](https://docs.getdbt.com/reference/artifacts/dbt-artifacts), [run results](https://docs.getdbt.com/reference/artifacts/run-results-json)

I would also write the selected dlt load IDs into an Airflow run record or publication audit table. They are runtime metadata, so they do not naturally belong in the static dbt manifest.

## Recommended as more pipelines appear

### 4. Exposures for Oracle and downstream applications

Define the Oracle reporting product—or the application consuming it—as an exposure:

```yaml
exposures:
  - name: oracle_cwe_reporting
    type: application
    maturity: high
    description: CWE reporting tables published to Oracle.
    depends_on:
      - ref('rpt_weakness')
      - ref('rpt_category')
      - ref('rpt_classification_view')
      - ref('rpt_version_summary')
    owner:
      name: Security Data
      email: security-data@example.com
```

This makes the downstream dependency and owner visible in lineage. Exposures are intended to represent applications, dashboards, and other consumers outside dbt. [dbt exposures](https://docs.getdbt.com/docs/build/exposures)

### 5. Standard metadata vocabulary

Define a small, documented schema for metadata across projects. For example:

```yaml
config:
  meta:
    owner: security_data
    data_product: cwe
    data_classification: public
    publish:
      enabled: true
      destination: oracle
      table: weakness
      strategy: replace
    sla:
      maximum_age_hours: 24
```

Avoid letting every project invent keys. Validate the vocabulary in CI by reading `manifest.json`.

Only add fields that something consumes:

- Publisher consumes `publish`.
- Catalog or alerting consumes `owner`.
- Security checks consume `data_classification`.
- Monitoring consumes `sla`.

Unused metadata inevitably becomes stale.

### 6. Model groups and access

Once projects contain more internal layers, define a group and make staging models private while treating reporting models as public interfaces.

Conceptually:

```yaml
groups:
  - name: cwe
    owner:
      name: Security Data
      email: security-data@example.com
```

```yaml
models:
  cwe_project:
    staging:
      +group: cwe
      +access: private
    reporting:
      +group: cwe
      +access: public
```

Groups establish ownership, while access modifiers prevent downstream models from depending on implementation details. This becomes more useful with multiple teams or cross-project references; dbt cautions that adopting governance too early can create maintenance overhead. [Model groups and access](https://docs.getdbt.com/docs/mesh/govern/model-access)

### 7. State-aware CI

Persist the production manifest and run pull-request checks with:

```bash
dbt build --select state:modified+ --defer --state path/to/production-artifacts
```

That tests changed models and downstream dependents without rebuilding the entire project. It is valuable for CI, but not for the scheduled ingestion run: state selection detects code/configuration changes, not newly landed rows. [State selection](https://docs.getdbt.com/reference/node-selection/methods), [dbt CI guidance](https://docs.getdbt.com/guides/set-up-ci)

## Useful only when requirements emerge

- **Source freshness:** Add it when pipelines have actual freshness SLAs. For CWE’s manually triggered snapshot pipeline, freshness may not currently express anything useful. If scheduled, `_dlt_loads.inserted_at` could become the freshness signal. `dbt build` does not run freshness checks automatically. [Source freshness](https://docs.getdbt.com/docs/deploy/source-freshness)
- **Model versions:** Introduce them when a contracted public model needs a breaking schema change while old consumers remain active.
- **Snapshots:** Probably unnecessary here because dlt already preserves immutable source snapshots.
- **Incremental models:** Useful only when full snapshot rebuilding becomes expensive; they would add complexity to the load-selection semantics.
- **Semantic models and metrics:** Worthwhile once BI consumers need governed definitions such as “weakness count by abstraction.” They are probably premature while Oracle tables remain the primary product.

My suggested order would be:

1. Contracts and explicit reporting column lists.
2. A standardized `meta.publish` schema.
3. Manifest-driven publication and artifact retention.
4. Exposures and ownership metadata.
5. State-aware CI.
6. Groups, access, model versions, and freshness as scale demands them.
