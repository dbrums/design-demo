# Data Pipeline Design Management Brief

## Executive summary

Standardize pipeline implementation while retaining Airflow and Oracle. Replace
repeated custom Python plumbing with dlt for ingestion, dbt with DuckDB for
transformation and testing, and a small shared Oracle publisher.

The change addresses inconsistent implementation practices, sparse validation, and
limited code testing. Expected benefits are easier maintenance, faster development,
stronger data quality, and clearer recovery procedures. Each pipeline retains its
own source logic, business rules, and workflow: this is a common pattern, not a new
internal execution framework.

A working CWE reference implementation exists. Adopt it through a production pilot
and measured migration, not a wholesale rewrite. Performance, correctness, and
operational readiness must be demonstrated for each new workload.

## Architecture

```mermaid
flowchart LR
    sources["Source systems"] --> ingest
    subgraph workflow["Airflow schedules, coordinates and monitors"]
        ingest["dlt<br/>Extract"] --> landing["Landing<br/>Retain inputs"]
        landing --> transform["dbt + DuckDB<br/>Validate and transform"]
        transform --> publish["Shared publisher"]
    end
    publish --> oracle["Oracle<br/>Reporting"]
```

- **dlt collects data** into append-only landing files on a filesystem or
  S3-compatible object store. Completed-load markers keep unfinished loads out of
  transformation. Retained inputs support reprocessing without extracting again.
  Append-only storage is a team policy, not a guarantee against modification.
- **dbt defines transformations and data rules; DuckDB executes them.** A model is
  a named transformation producing a table or view. Projects can select specific
  loads, date/lookback windows, or retained history, with different selections per
  source. Incremental and history-preserving models remain project-owned choices.
- **Quality checks gate delivery.** Normal runs check configured source freshness,
  then build models and run data tests. Required failures block publication. Model
  metadata records ownership, expected columns, tests, and publication settings.
- **The publisher delivers opted-in models to Oracle:** replace complete tables,
  append supplied batches, or merge by inserting/updating rows matched by key. Rows
  transfer in batches, with selected tables committed in one Oracle transaction.
  Target tables, constraints, and indexes are deployed separately.

Airflow remains responsible for dependencies, retries, status, and logs. Its reusable
tasks also support workflows outside the standard sequence. Manual replay bypasses
extraction and current-source freshness checks and publishes after required checks
pass. Operators can request a build-only replay to review the rebuilt results first.

## Benefits over the existing approach

| Management priority | Expected improvement |
| --- | --- |
| Maintenance and consistency | Less duplicated processing code; shared fixes have one maintenance point; standard layouts and reviewable SQL reduce dependence on individual authors. |
| Development speed | Templates and configuration helpers reduce setup; reusable components avoid repeated implementation; retained and sample inputs shorten testing cycles. |
| Data quality and integrity | Repeatable checks for keys, missing values, relationships, and business totals; freshness checks and SQL output contracts; required failures stop delivery. Planned anomaly tests detect unusual patterns beyond fixed rules. |
| Reliability and recovery | Separate stages make failures easier to locate; completed-load filtering avoids partial inputs; retained landing supports replay; transactional publication groups warehouse changes. |
| Flexibility | Pipeline-owned logic supports different sources, processing windows, and modeling approaches. Replace, append, and merge avoid forcing every dataset into full refresh. |
| Transparency and ownership | Model dependencies, descriptions, ownership, tests, and publishing decisions are visible in version control. Airflow logs and dbt build records support investigation and handover. |
| Cost and operational efficiency | Preserve existing Airflow, Oracle, and downstream investments. Reduce custom-code upkeep without requiring another hosted platform. Actual savings must include storage, compute, testing, and ongoing tool maintenance. |

## Current capabilities and planned additions

The reference implementation includes reusable Airflow tasks, retained landing,
source-specific selection, dbt tests and freshness checks, and transactional Oracle
replace/append/merge. Python tests, Oracle integration/benchmark commands, and local
SQLFluff tooling also exist. This is not yet qualification for every production
dataset or the team's deployment environment.

The following additions extend the pattern. Continuous integration (CI) runs
automated checks on proposed code changes.

| Addition | Purpose |
| --- | --- |
| Shared local dbt package | Maintain reusable models, macros, and tests centrally rather than copying them into projects. |
| Cookiecutter or Copier | Generate the team's standard dlt/dbt project structure, examples, test setup, and runbook. |
| dbt-bouncer in CI | Automatically enforce agreed documentation, ownership, testing, and project conventions when code changes. |
| Elementary | Add richer data tests and anomaly detection, using retained metrics and tuned historical baselines. |
| SQLFluff in required CI checks | Extend existing local dbt-aware SQL linting into consistent team enforcement. |
| Configuration and profiling helpers | Generate source/model definitions, column lists, suggested tests, and publication settings for developer review. |

These controls are complementary: code tests check implementation behavior,
convention checks enforce project standards, and data tests check actual results.
Generated suggestions and statistical alerts still require business judgment.

## Limitations and how to address them

- **Scale needs validation.** DuckDB uses its execution host's resources, and batched
  publication still creates one potentially large Oracle transaction. Benchmark
  representative volumes, indexes, and payloads on the actual Oracle environment.
  Consider bulk-loading or execution changes only where measurements justify them.
- **Retries are not automatically safe.** Append can duplicate rows, old merges can
  overwrite newer values, and a lost commit acknowledgement can leave the outcome
  uncertain. Require appropriate keys, retry settings, and tested recovery procedures;
  there is no end-to-end exactly-once guarantee.
- **Historical replay has boundaries.** DuckDB and Oracle contents change; dbt build
  records do not preserve their data. Publish-only replay requires unchanged inputs,
  otherwise restore or rebuild first. This is enforced operationally for now.
  Immutable snapshots are a future option if independent historical replay is needed.
- **Stateful and multi-source transformations need deliberate rules.** Processing
  windows can miss exceptionally late loads; source changes may require rebuilding
  older joined results. Incremental/history models need safe ordering and state
  backup or reconstruction. Coordinate all DuckDB writers and document exceptions.
- **Checks provide defined coverage, not universal correctness.** Unconfigured
  freshness checks do nothing; fresh data can still be incomplete. Anomaly detection
  needs representative history and tuning. Begin with advisory alerts, retaining
  business reconciliation and named ownership.
- **Production operations remain work.** Establish durable storage and worker
  placement, secrets/access controls, sensitive-data retention, alerts, and tested
  backups. Validate Oracle types and constraints. Full audit history, automatic
  warehouse rollback, and enterprise-wide lineage are not included; add them only
  against a defined requirement.

## Rollout

1. **Select and baseline a pilot.** Inventory risk, volume, and update patterns;
   assign engineering, data-owner, and DBA/operations responsibilities. Agree
   freshness, reconciliation, recovery, and performance acceptance criteria.
2. **Prepare production foundations.** Configure storage, access, monitoring, target
   schemas, and backups. Qualify dependencies and Oracle compatibility. Require
   relevant Python, SQL, and integration checks in CI.
   Introduce a minimal template, shared package, and convention rules.
3. **Validate alongside the legacy pipeline.** Use equivalent inputs and isolated
   Oracle targets. Reconcile outputs, test failures and recovery, benchmark realistic
   volumes, and obtain data-owner sign-off before cutover.
4. **Cut over in small waves.** Keep one production writer and a tested fallback.
   Observe normal operating cycles before expanding. Qualify merge, multi-source,
   and stateful workloads explicitly rather than assuming the first pilot covers them.
5. **Extend and maintain.** Introduce Elementary with historical baselines and
   advisory alerts, improve scaffolding/helpers, and regression-test shared changes.
   Expand according to demonstrated value and risk.

Provide capacity for shared maintenance and team training as well as migration.
Measure onboarding/change lead time, escaped defects, stale deliveries, recovery
time, support effort, and resource costs against the pilot baseline. Set targets
from evidence rather than assumed percentage savings.
