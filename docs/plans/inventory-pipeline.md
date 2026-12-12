# Inventory pipeline and tooling plan

Add a second pipeline named `inventory` to exercise incremental extraction and
modeling, replay, and Oracle merge publishing. Review each phase at its checkpoint
before starting the next one.

## Phase 1. Scaffold a project and check its conventions

- Build a Copier template for a dbt project with a local `cyber_dbt` dependency,
  a shared dlt landing-file pattern, `_dlt_loads` freshness, a reporting selector,
  and an example publishable model.
- Add dbt-bouncer checks for model layers, per-source staging directories,
  publication metadata, typed output columns, contracts where supported, and
  explicit merge keys.
- Track the existing CWE nested-JSON preservation failure separately from the new
  checks. See the [known limitation](../../airflow/dags/support/cwe/dbt/README.md).

**Review checkpoint** — Generate a scratch project. Confirm that `dbt deps`,
`dbt parse`, and dbt-bouncer succeed, then remove a required publication setting
and confirm that dbt-bouncer rejects the manifest.

See the [scaffold commands](../../features/dbt_project_and_templates.md#scaffold-a-dbt-project)
for the developer workflow and the smoke test.

## Phase 2. Generate and land inventory data

- Create `inventory` with the template. Generate deterministic, numbered JSONL
  batches in `inventory_source_data/`. Give each event a stable `event_id`,
  `warehouse_id`, `sku`, absolute `quantity_on_hand`, and UTC `occurred_at`.
  Track arrival order separately so the generator can deliver late events.
- Append new batches through dlt to `data_lake/landing/inventory`. Give inventory
  its own dlt state and DuckDB file. Select all completed packages returned by
  the ingestion run.

**Review checkpoint** — Generate and ingest two batches. Inspect the partition
paths and completed-load markers. Repeating ingestion with the same source files
should produce no new package.

See the [inventory fixture workflow](../../airflow/dags/support/inventory/README.md)
for the generator, ingestion, and completed-load selection commands.

## Phase 3. Prove incremental behavior in DuckDB

- Use `cyber_dbt` to stage records from selected completed loads. Deduplicate
  observations per `(warehouse_id, sku)` using `occurred_at` and event ID.
- Incrementally merge staged rows by `stock_pk`. Compare staged and stored
  observations to keep only the newest row per key in DuckDB.
- Run Codegen against built DuckDB relations for a first draft of the publishable
  model's YAML. Review the contract before publishing.

**Review checkpoint** — Batch 1 sets A to 10 and B to 5. Batch 2 sets A to 12 and
adds C at 7. Batch 3 delivers an older value for A and a duplicate event. The
final state is A=12, B=5, C=7, with the same result after a full rebuild.

See the [inventory modeling workflow](../../airflow/dags/support/inventory/README.md#current-stock)
for the merge, stock tie-breaker, and rebuild command.

## Phase 4. Publish to Oracle and test recovery

- Publish current stock rows newer than Oracle's last successful checkpoint.
  Use an enforced contract and `meta.publish.strategy: merge` with `stock_pk` as
  the merge key. Deploy the Oracle primary key and checkpoint table through
  reviewed DDL.
- Extend the existing DDL generator where the actual target exposes gaps,
  including explicit lengths for bounded text keys.
- Wire the project into the shared Airflow pipeline. Document same-batch
  publication retries, rebuilds from retained loads, and explicit Oracle reseeding.

**Review checkpoint** — An isolated Oracle test verifies inserts, updates,
unchanged keys, late events, recovery across batches, replay, and reseeding.
A no-new-data run skips publication.

See the [inventory publication and recovery guide](../../airflow/dags/support/inventory/README.md#publish-to-oracle)
for deployment DDL, the Airflow DAG, same-batch retries, and a full reseed.

## Phase 5. Evaluate generated tests and refine the template

- Run Testgen on representative batches and review the proposed tests. Use native
  dbt tests for transformation rules and evaluate `dbt_utils` for checks such as
  composite uniqueness. Use `dbt-audit-helper` if a refactor needs relation
  comparisons.
- Compare the CWE and inventory projects before deciding which dlt and Airflow
  boilerplate to add to Copier.

**Review checkpoint** — Review accepted and rejected test suggestions. Generate
another scratch project and confirm it installs, parses, and passes conventions.

See the [inventory Testgen review](../../airflow/dags/support/inventory/README.md#testgen-review)
for the results and the [scaffolding decision](../../features/dbt_project_and_templates.md#dlt-and-airflow-scaffolding-decision)
for the CWE and inventory comparison.

## Phase 6. Pilot anomaly detection

Generate a longer history of completed batches and omit one warehouse from the
final batch to simulate a drop in event volume.
Pilot a warning-only Elementary check on the pinned DuckDB stack. Keep retries
and replays out of its historical baseline.

**Review checkpoint** — Verify that Elementary flags the planted anomaly and
that replay does not change the baseline. Decide whether to keep the dependency.

The [inventory volume pilot](../../airflow/dags/support/inventory/README.md#elementary-volume-anomaly-pilot)
flagged the 55-event batch with a missing warehouse. The training counts and
warning threshold stayed the same after a repeat build, redelivery of a
completed batch, and a reporting replay of five completed loads.
Keep Elementary pinned in the opt-in pilot while evaluating real arrival
history for a scheduled check.
