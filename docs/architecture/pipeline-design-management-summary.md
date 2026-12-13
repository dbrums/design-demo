# Data Pipeline Modernization Management Summary

## Executive summary

The proposed design standardizes how teams build, validate, and operate data
pipelines while retaining Airflow for orchestration and Oracle for delivery to
existing consumers. It replaces much of the repeated custom Python plumbing with
established tools: **dlt for extraction and landing, dbt with DuckDB for
transformation and data testing, and a small shared publisher for Oracle**.

The central change is separation of responsibilities. Extracted data is retained
before transformation, business rules become reviewable SQL models, validation
becomes part of the normal execution path, and warehouse publication follows a
consistent implementation. Each pipeline still owns its source logic, models, and
Airflow workflow; this is a reusable pattern, not a new internal execution framework.

The expected benefits are lower maintenance effort, faster project startup, fewer
inconsistent implementations, stronger data quality controls, and more practical
recovery from failures. Planned shared dbt components, project templates, automated
convention checks, configuration helpers, and anomaly detection extend these
benefits. They are not all implemented today, and improvements in delivery time,
incident rates, and cost must be measured rather than assumed.

A working reference implementation exists for CWE. Shared Oracle publication already
supports replacement, append, and merge. Production adoption should proceed through
a controlled pilot, validation against existing outputs, and incremental migration.
Large-data performance, operational recovery, security, and Oracle environment
compatibility are release gates, not assumptions. The recommendation is to adopt
the pattern progressively, with named owners and measurable acceptance criteria,
rather than replace the existing pipeline estate in one project.

## Why change the current approach

The existing environment already has two assets worth preserving: Airflow provides
an established orchestration platform, and Oracle serves existing applications and
reporting. The main problem is how pipelines are implemented between those endpoints.

| Current practice | Consequence | Proposed direction |
| --- | --- | --- |
| Large, pipeline-specific Python implementations | Changes require understanding both business rules and extensive processing code | Keep source-specific Python, express suitable transformations in dbt, and reuse publication code |
| Shared modules adopted inconsistently | Similar problems have different implementations and failure behavior | Provide a standard starting point, shared components, and automated checks |
| Sparse and inconsistent validation | Successful execution can still deliver incorrect data | Make freshness, data tests, and output structure checks part of delivery |
| Little Python testing | Refactoring and shared changes carry avoidable regression risk | Test custom Python and orchestration, and test data transformations with controlled inputs |
| Mostly ETL with some ELT into Oracle | Processing approaches vary by project | Use a clear default pattern while allowing justified exceptions |

This is not a proposal to rewrite every transformation in SQL or prohibit existing
dlt/dbt features. It establishes a default approach and minimum engineering
standards. Pipelines with unusual requirements can use the same reusable tasks
without adopting the standard task sequence.

## Architecture and key decisions

### Runtime architecture

```mermaid
flowchart TB
    airflow["Airflow<br/>Schedules, dependencies, retries and task logs"]
    sources["Source systems<br/>APIs, files and databases"]
    ingest["dlt ingestion<br/>Pipeline-owned extraction"]
    landing["Durable landing area<br/>Append-only extracted data and completed-load markers"]
    freshness["Source freshness check<br/>Check configured age thresholds"]
    transform["dbt running in DuckDB<br/>Select inputs, transform and run required data tests"]
    publisher["Shared Oracle publisher<br/>Replace, append or merge"]
    oracle["Oracle reporting tables"]
    consumers["Existing applications and reporting"]
    evidence["Retained execution evidence<br/>Airflow logs and dbt build records and logs"]

    sources --> ingest --> landing --> transform --> publisher --> oracle --> consumers
    landing -. "Completion metadata" .-> freshness
    freshness -. "Must pass before normal build" .-> transform
    airflow -. "Orchestrates" .-> ingest
    airflow -.-> freshness
    airflow -.-> transform
    airflow -.-> publisher
    airflow -.-> evidence
    transform -.-> evidence
```

Solid arrows show data movement. Dashed arrows show orchestration, validation, or
execution evidence. These are separate stages, not one transaction spanning all
systems. A normal run extracts and lands data, checks freshness, builds and tests
the selected models, and then publishes the approved outputs.

**Airflow remains the operational control point.** Teams retain familiar scheduling,
dependencies, retries, manual execution, task status, and logs. General-purpose tasks
can be assembled into the standard flow or a pipeline-specific workflow. Separate
Python environments isolate Airflow dependencies from ingestion/transformation tools.

**dlt handles ingestion, not business transformation.** Each project owns an ordinary
dlt ingestion script. The standard approach retains extracted observations in
compressed files with load identifiers and completion metadata. Append-only means
keeping earlier extracts rather than replacing them with each new extract. It is a
team policy, not a storage-level guarantee against deletion or modification.
dlt's filesystem destination supports local and remote storage;
production S3-compatible access also requires the appropriate credentials and reader
configuration. See the [dlt filesystem destination](https://dlthub.com/docs/dlt-ecosystem/destinations/filesystem).

**Landing separates collection from processing.** Retained inputs allow teams to fix
transformation logic and reprocess data without calling the source again. This
reprocessing of previously landed inputs is called replay. It is
particularly useful when extraction is expensive, the source is unavailable, or the
source no longer exposes an earlier observation. Replay remains limited by what was
actually extracted and retained. Landing is not a copy of every historical source
state or a backup of the target warehouse.

**dbt owns transformations and data rules; DuckDB executes them.** A SQL model is a
named transformation that produces a table or view. Developers define staging and
reporting models, dependencies, tests, and metadata in a conventional dbt project.
DuckDB provides the SQL processing workspace without requiring another
always-running database service for each pipeline. SQL is the default for suitable
transformations; Python remains available where appropriate. The current CWE project
primarily rebuilds tables, but the pattern does not prohibit incremental models or
history-preserving models.

**Metadata connects the model to its operating rules.** Alongside SQL, developers
record descriptions, ownership, expected columns, tests, and publication settings
in configuration files. This information supports validation, documentation, and
consistent delivery decisions without scattering them through Python code.

**Input selection belongs to each source and model.** Transformations use completed
loads, not partially landed packages. A project can select specific load IDs, a date
range, a recent lookback window, or all retained completed history. Different sources
can use different windows within one transformation. Repeated windows still require
appropriate deduplication or update logic, and an unusually late load may require an
explicit replay. Selecting all inputs does not by itself reconstruct historical
business states correctly.

The standard Airflow workflow also supports manually triggered replay. It skips
extraction and current-source freshness checks because the input is deliberately
historical. A successful replay publishes to Oracle by default. Operators can
request a build-only replay to review the rebuilt results in DuckDB.

**Freshness and correctness are separate checks.** Standard normal runs execute the
freshness step before the build. Each project must configure meaningful source
thresholds: sources without configured freshness checks are not checked. The build
then executes the selected transformations and data tests. Required failures prevent
downstream publication; warning-only tests do not. Documentation generation is kept
out of the runtime dependency chain and can run separately when needed. See
[dbt build behavior](https://docs.getdbt.com/reference/commands/build).

**Oracle remains the delivery layer.** Models explicitly opt in to publication using
dbt metadata. The shared publisher validates basic publication configuration and
streams rows in batches rather than holding the entire dataset in Python memory.
The selected tables are written in one Oracle transaction, with a single commit.
Target schemas, constraints, and indexes are prepared through reviewed database
definition scripts (DDL), not created or changed automatically by pipeline execution.

| Publication option | Business meaning | Important condition |
| --- | --- | --- |
| Replace | Deliver a complete new version of the selected table | Input must represent the intended complete output; empty input clears the table |
| Append | Add the supplied rows without changing existing rows | Models must supply only the intended batch; repeating publication can duplicate data |
| Merge | Insert new keys and update matching keys | Requires suitable keys and target constraints; absent source rows are not deleted and old input can overwrite newer values |

### Development and quality lifecycle

The target development lifecycle adds standardization before deployment as well as
validation during execution. Continuous integration (CI) runs automated checks when
code changes are proposed. Items marked **planned** are rollout work, not current
production capabilities.

```mermaid
flowchart TB
    template["Planned project template<br/>Standard directories, configuration, tests and runbook"]
    project["Pipeline-owned code<br/>dlt source, dbt models and Airflow workflow"]
    package["Planned shared local dbt package<br/>Reusable macros, models and tests"]
    helpers["Planned configuration helpers<br/>Columns, profiling and suggested tests"]
    review["Code review and target CI gates<br/>Python tests, SQLFluff, dbt-bouncer and fixture builds"]
    deploy["Controlled deployment<br/>Versioned code and reviewed Oracle DDL"]
    runtime["Runtime quality gates<br/>Freshness, required data tests and publication checks"]
    anomalies["Planned Elementary tests<br/>Historical baselines and anomaly detection"]
    owner["Named data owner<br/>Approve rules, investigate alerts and tune thresholds"]

    template --> project
    package --> project
    helpers --> project
    project --> review --> deploy --> runtime
    anomalies --> runtime
    runtime --> owner
    owner -. "Improve rules and models" .-> project
```

The lifecycle addresses a weakness of relying on shared modules alone: developers
need a consistent starting point, shared improvements, and checks that keep projects
aligned after they diverge. Business owners still decide what correct data means.

## What exists and what is planned

“Implemented” below means present in this reference implementation, not certified
for every production workload or already deployed at work.

| Capability | Current position | Next step |
| --- | --- | --- |
| Airflow tasks and standard composition | Implemented, with independent ingest, dbt, and publish tasks | Qualify deployment, resource coordination, and alerting in the work environment |
| Landing and input selection | Implemented for CWE, including completed-load filtering and source-specific selections | Establish storage, retention, access, and per-project replay policies |
| dbt validation and metadata | CWE has key/null checks, count reconciliation tests, SQL output contracts, ownership metadata, and freshness thresholds | Define minimum standards and business-specific rules for new projects |
| Shared Oracle publisher | Replace, append, and merge implemented | Validate actual Oracle versions, schema contracts, retry procedures, and representative volumes |
| Python and integration testing | Automated tests and opt-in Oracle integration/benchmark commands exist | Make relevant checks required in the team's CI and release process |
| SQLFluff with dbt support | Already configured in local tooling | Adopt agreed lint rules and required CI enforcement |
| Shared local dbt package | Planned; reusable dbt logic currently lives in the CWE project | Extract genuinely reusable models, macros, and tests into an importable local package |
| Cookiecutter or Copier template | Planned | Select one tool and provide the standard project layout, examples, test setup, and runbook |
| dbt-bouncer | Planned | Enforce agreed documentation, metadata, test, and project-structure conventions in CI |
| Elementary data tests | Planned | Add richer checks and anomaly detection after compatibility validation and baseline collection |
| Configuration and profiling helpers | Planned | Generate source/model YAML and reviewed suggestions for tests and publication settings |

The planned additions have distinct roles:

- **Shared dbt package:** reusable models, tests, and macros (reusable SQL-generating
  functions) stay in one maintained location instead of being copied into every
  project. Packages are dbt's native reuse mechanism; local
  packages fit projects maintained together in a repository. Shared changes require
  regression testing across consumers. See [dbt packages](https://docs.getdbt.com/docs/build/packages).
- **Project template:** a new project starts with the team's directories, dependency
  setup, examples, tests, and operational documentation. Templates create the initial
  structure; the shared package delivers ongoing reusable behavior. Choose either
  [Cookiecutter](https://cookiecutter.readthedocs.io/en/stable/) or
  [Copier](https://copier.readthedocs.io/en/stable/), rather than maintain both.
- **dbt-bouncer:** project metadata checks make conventions enforceable rather than
  advisory. Examples include required ownership, descriptions, and tests. It does
  not prove business correctness. Its checks use dbt artifacts; generate any additional
  required catalog artifacts in CI or a separate job, not by making documentation
  generation a prerequisite for every data delivery. See [dbt-bouncer](https://godatadriven.github.io/dbt-bouncer/stable/faq/).
- **Elementary:** anomaly tests can flag unusual volumes, missing-value rates, or
  other shifts that fixed rules may miss. The upstream package includes DuckDB
  support, but selected tests and pinned dependency versions still need local
  qualification. See [Elementary tests](https://docs.elementary-data.com/data-tests/introduction)
  and its [DuckDB support change](https://github.com/elementary-data/dbt-data-reliability/pull/935).
- **SQLFluff:** a dbt-aware SQL linter provides consistent formatting and rule checks
  for templated SQL. It complements tests rather than checking data correctness.
  See the [dbt templater](https://docs.sqlfluff.com/en/stable/configuration/templating/dbt.html).
- **Configuration helpers:** tools such as [dbt-codegen](https://github.com/dbt-labs/dbt-codegen)
  can generate source/model definitions and column lists. Profiling and small
  team-specific helpers can suggest tests and publication configuration. Developers
  must review suggestions: observed uniqueness is not proof of a permanent business
  key, and discovered columns should not automatically become approved outputs.

## Benefits compared with the existing approach

### Maintenance and consistency

- **Less repeated infrastructure code.** Extraction mechanics, model dependencies,
  test execution, and warehouse writes have defined owners. Developers spend less
  time maintaining separate implementations of the same processing steps.
- **Shared fixes have a clear delivery path.** Publication fixes apply through the
  shared publisher; reusable SQL fixes will apply through the shared dbt package.
  Templates and CI checks reduce subsequent drift.
- **Smaller changes are easier to review.** A business-rule change can often be
  reviewed as a model or test change, separately from connection and batching code.
- **Lower dependence on individual authors.** Familiar project layouts, named
  models, tests, and recovery procedures make handover more practical.

### Development speed and onboarding

- **Faster project startup.** Planned scaffolding and YAML helpers remove repeated
  setup work without generating a large custom application.
- **Quicker feedback.** Developers can test Python behavior and build models against
  retained or fixture inputs before waiting for a full production extraction.
- **Broader participation.** SQL-oriented analysts and data engineers can review
  transformation logic and contribute tests without navigating extensive Python
  processing code. Training in dbt and the team's standards is still necessary.
- **Focused extension points.** New projects supply their own source logic, model
  graph, and publication choices while reusing the parts that are genuinely common.

### Data quality and business trust

- **Checks become routine.** Key uniqueness, required values, relationships,
  reconciliation totals, and project-specific business rules can be implemented as
  repeatable data tests. See [dbt data tests](https://docs.getdbt.com/docs/build/data-tests).
- **Errors can be stopped before publication.** Required freshness and build checks
  provide an explicit delivery gate rather than relying on a Python task merely
  finishing without an exception.
- **Output structure becomes deliberate.** SQL model contracts can verify declared
  column names and types before a model is delivered. They complement, rather than
  replace, value-level tests and Oracle constraints. See [model contracts](https://docs.getdbt.com/docs/mesh/govern/model-contracts).
- **Unexpected patterns become detectable.** Planned anomaly tests add coverage for
  unusual behavior that nobody encoded as a fixed threshold. Useful alerts require
  representative history, comparable time windows, tuning, and an owner response.
- **Quality requirements become reviewable assets.** Rules live alongside models in
  version control, making changes visible and reusable rather than scattered through
  imperative processing code.

### Reliability and recoverability

- **Extraction and transformation can recover independently.** Retained landing
  data supports investigation and reprocessing without repeatedly burdening sources.
- **Incomplete loads are excluded.** Completion markers distinguish eligible input
  from files belonging to unfinished packages.
- **Warehouse changes are grouped.** One Oracle transaction covers the selected
  publication, preventing a normal pre-commit error from leaving only some of those
  table changes committed. This is not an end-to-end transaction across the pipeline.
- **Failure boundaries are clearer.** Separate ingestion, freshness, build, and
  publication tasks help identify whether a failure concerns collection, staleness,
  transformation, validation, or delivery.
- **Recovery is explicit rather than improvised.** Each project documents what can
  safely be retried, replayed, or rebuilt, and tests the important failure paths.

### Flexibility and reuse

- **Different source update patterns fit the same architecture.** Full snapshots,
  incremental observations, and multiple-source joins can use project-specific SQL
  and selection windows.
- **Publication need not be full replacement.** Existing append and merge options
  support use cases where replacing the entire target is undesirable.
- **Business modeling remains flexible.** Projects can use tables, views,
  incremental models, or history-preserving designs where the chosen adapter supports
  them. Stateful models need their own retry and reconstruction procedures.
- **Storage is configurable.** The pattern can use filesystem or S3-compatible
  landing, subject to deployment configuration and performance qualification.
- **Exceptions remain possible.** Teams can assemble the tasks differently instead
  of expanding a mandatory framework every time a new requirement appears.

### Transparency and ownership

- **Dependencies are visible.** dbt expresses relationships between sources and
  models, while Airflow shows operational task dependencies. This improves impact
  analysis, though it is not complete enterprise-wide or row-level lineage.
- **Delivery decisions are visible in metadata.** Ownership, descriptions, tests,
  and publication settings can be reviewed together with the models they govern.
- **Investigations use standard evidence.** Airflow logs and retained dbt artifacts
  show execution outcomes and model/test details. Retention and access policies are
  needed for that evidence to remain useful.
- **A green run has a clearer meaning.** Success means configured checks and
  publication completed, not that every possible business defect has been ruled out.

### Cost and operational efficiency

- **Existing investments remain useful.** Airflow, Oracle, and downstream consumers
  stay in place; adoption does not require an immediate warehouse migration.
- **Transformation compute is separately managed.** DuckDB performs model processing
  outside Oracle. This can reduce Oracle processing for existing ELT pipelines, but
  does not imply a saving over Python ETL that already runs elsewhere. Net costs must
  include compute, storage, network, testing, and Oracle delivery/query resources.
- **No additional hosted platform is required by the core pattern.** Optional managed
  services can be evaluated separately rather than bundled into adoption.
- **Engineering effort can shift toward business logic.** The intended return comes
  primarily from less custom plumbing, fewer regressions, and faster diagnosis.
  The new tools still require upgrades, compatibility testing, and support ownership.

## Limitations and responses

### Production deployment and scale need qualification

The reference implementation does not establish a performance ceiling for all future
datasets. DuckDB uses the resources of its execution host in this design, and broad
file scans, many small files, large joins, and Python models can become expensive.
Local file paths also do not automatically work across distributed Airflow workers.

Before production, choose durable landing, artifact storage, and dlt working-state
locations; establish worker placement and DuckDB ownership; and benchmark realistic
volumes and row widths. S3-compatible deployment needs explicit DuckDB access
configuration. If measured workloads outgrow this setup, consider file-layout
improvements, a different execution backend, or a different table format before
building custom scheduling or storage machinery.

### Batched publication is not unlimited bulk loading

The publisher bounds client memory, but all selected writes still form one Oracle
transaction. Large replacements or merges increase transaction-space and database
recovery-log demands. Merge sends rows in batches, but Oracle still processes them
individually rather than comparing a whole staged batch in one operation. Large
JSON/text payloads can add transfer overhead.

Benchmark publication on the actual Oracle version, with representative keys,
indexes, volumes, and payloads. Add staging or alternative bulk loading only if
measurements justify the added complexity. Tables with foreign-key ordering
requirements need explicit handling before onboarding; the current default targets
independent reporting tables.

### Retrying is not automatically safe for every strategy

There is no global exactly-once guarantee. Ingestion can produce another observation
after a worker fails between completing a load and reporting success. A lost Oracle
commit acknowledgement can leave publication outcome uncertain. Repeating append
can duplicate rows, and replaying an old merge can overwrite newer values.

Each pipeline must define keys, ordering, retry settings, and reconciliation actions
appropriate to its publication strategy. Disable automatic append retries unless a
tested repeat-safe procedure exists; disabling retries does not resolve an uncertain
commit. This follows Airflow's emphasis on repeatable tasks and specific input
partitions, not a new custom retry engine. See [Airflow best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html).

### Mutable workspaces limit historical replay

DuckDB outputs and Oracle targets change over time. dbt artifacts are machine-readable
records of models, tests, and execution results, not copies of the transformed data.
A failed dbt build can also leave some models changed even though Airflow correctly
blocks publication.

Publish-only replay is therefore permitted operationally only while the intended
successful DuckDB output and its dependencies remain unchanged. After later writes,
operators must restore or rebuild the intended input before publishing. There is
currently no automated guard or retained publication snapshot. Independent replay of
old publications would require immutable inputs, such as per-run data snapshots,
with additional storage and retention cost. That is an option if a business need
emerges, not a prerequisite for initial adoption.

### History and multiple sources require business-specific logic

Incremental models and slowly changing dimensions that preserve prior versions are
not prohibited, but they cannot all share one generic rebuild procedure. They may
depend on previous state, processing order, effective dates, and deletion semantics.
Their state must be backed up or reconstructable from retained inputs.

Similarly, source-specific windows are useful but do not guarantee synchronization:
an outage or delayed completion can exceed the window, and a changed reference
source may require recalculating older joined results. Package-date windows are not
business-event-date windows. Each project needs a tested model strategy, source
readiness expectations, and a documented exception/replay procedure.

Coordinate all writers to a DuckDB workspace, including manual commands and other
Airflow workflows. The normal workflow concurrency setting alone does not cover
every writer. The current design addresses these risks through ownership,
scheduling, and runbooks, not a general-purpose policy framework.

### Quality tools do not replace business understanding

Freshness measures configured age, not completeness. Contracts check structure, not
meaning. Convention checks verify project practices, not whether a financial or
operational result is correct. Required test coverage depends on what teams define;
an unconfigured check provides no protection.

Planned anomaly detection needs persistent metric history and tuning, can generate
false alarms, and can miss real issues. Begin with advisory alerts, compare like-for-
like batches or time periods, and promote only trusted checks to delivery blockers.
Business reconciliation and sign-off remain necessary for important datasets.

### Governance and operations remain explicit responsibilities

The design does not currently provide an enterprise audit store, historical Oracle
state reconstruction, automatic warehouse rollback, or complete cross-system
lineage. Airflow and dbt evidence support diagnosis, but cannot prove the exact target
contents at every past instant. Add target history, snapshots, or a lineage/audit
service only when a defined operational or regulatory requirement calls for it.

Production also needs secrets management, least-privilege access, encryption,
monitoring and alert routing, backup/restore tests, and retention policies. Landing,
logs, profiling results, and failed-test samples may contain sensitive data. Their
access and retention must reflect source classifications. Confirm Oracle type and
key compatibility during deployment; JSON payloads use large text columns (CLOBs)
with JSON validation constraints for a 19c-compatible approach, not a requirement
for native JSON columns. See [Oracle 19c JSON storage](https://docs.oracle.com/en/database/oracle/oracle-database/19/adjsn/overview-of-storage-and-management-of-JSON-data.html).

## Rollout strategy

Roll out in gated phases rather than a fixed calendar. A stable pilot may enter
production before every productivity enhancement is complete, but security,
correctness, and recovery requirements are not optional.

### Phase 1 Establish the baseline and operating model

Inventory candidate pipelines by business criticality, volume, update pattern,
source availability, sensitive data, and recovery requirements. Record current
onboarding effort, incident rates, runtimes, and operational effort so later benefits
can be measured. Choose a bounded pilot with accessible business validation; CWE is
the reference example, not proof of fit for every workload.

Assign a technical platform owner, pipeline/data owners, and DBA/operations contacts.
Agree delivery timeliness, required checks, supported replay procedures, retention,
and escalation expectations.

**Exit gate:** an approved pilot, named owners, baseline measures, and written
acceptance criteria, including business reconciliation and recovery requirements.

### Phase 2 Prepare a production ready pilot

Configure durable storage, credentials, execution placement, isolation, monitoring,
and backup/restore. Qualify dependency versions, review package licensing and security,
and validate the actual Oracle environment. Deploy reviewed target DDL and verify
keys, constraints, types, and indexes.

Connect existing Python, lint, and dbt checks to the team's CI. Require relevant
custom-code tests and controlled-input transformation tests; include Oracle
integration tests for publication behavior. Add a small dbt-bouncer ruleset for
agreed metadata and quality conventions. Establish meaningful freshness thresholds
and required business tests rather than accepting empty configuration.

Create a minimal Cookiecutter or Copier template and start extracting genuinely
shared dbt logic into a local package. Keep these small and evolve them from real
pipeline needs. A full developer-tooling roadmap need not delay pilot validation.

**Exit gate:** the pilot can deploy consistently, detect deliberately introduced
quality failures, and recover through a tested runbook using the intended production
storage and Oracle setup.

### Phase 3 Validate alongside the existing pipeline

Run the new implementation against equivalent inputs and publish to isolated
validation tables or a separate schema. Do not allow old and new pipelines to write
the same production targets simultaneously. Where possible, compare the same source
snapshot so extraction timing does not masquerade as a transformation defect.

Reconcile totals, business keys, duplicates, required values, important aggregates,
and representative records with the legacy outputs. Document intentional corrections
to legacy behavior rather than treating the old pipeline as infallible. Exercise
failures during ingestion, partial builds, validation, and publication, including
the response to an uncertain commit. Benchmark representative production volumes.

**Exit gate:** data-owner sign-off, acceptable runtime/resource use, working alerts,
and a recovery exercise performed by someone other than the original developer.

### Phase 4 Cut over and expand in small waves

Cut over one production writer at a time. Retain a tested fallback procedure and,
where needed, target backups or another recoverable known-good state. Reverting code
does not automatically reverse data already written to Oracle.

Observe an agreed period covering normal operating cycles before migrating similar
pipelines. Then deliberately qualify a more demanding case, such as incremental
input with merge or a multi-source transformation. Treat stateful history models as
a separate qualification exercise rather than assuming a snapshot pilot covers them.

Use adoption feedback to improve the shared package, template, and configuration
helpers. Roll convention enforcement into older projects progressively instead of
blocking all work on pre-existing violations.

**Exit gate for each wave:** validated outputs, trained support coverage, stable
operations, and demonstrated fit for that wave's data and publication semantics.

### Phase 5 Add anomaly detection and sustain the pattern

Introduce selected Elementary tests, retain their metric history, and collect a
representative baseline. Start with advisory alerts and tune for seasonality,
selection windows, and planned source changes. Only high-confidence checks should
become blocking requirements, with a named owner and response procedure.

Maintain a tested dependency set and run shared-component regression tests against
consuming projects. Review measured performance and incident trends before adding
more infrastructure. Migrate remaining pipelines according to value and risk, not
merely to achieve tool uniformity.

**Exit gate:** the team can operate and evolve the pattern routinely, and measured
results support further migration rather than relying on assumed benefits.

## Ownership investment and success measures

The rollout needs protected engineering capacity for shared tooling and production
qualification, not just time to convert individual pipelines. The main ongoing
responsibilities are:

| Owner | Responsibility |
| --- | --- |
| Platform maintainers | Shared tasks/publisher, dbt package, templates, CI conventions, dependency upgrades, and regression testing |
| Pipeline engineers | Source logic, transformations, tests, safe retry/replay behavior, performance, and project runbooks |
| Data or business owners | Definitions, reconciliation rules, acceptable freshness, anomaly interpretation, and output sign-off |
| DBAs and operations/security partners | Target DDL/indexes, access controls, storage and transaction capacity, backups, monitoring, and incident support |

A lightweight scorecard should compare results with the baseline from Phase 1:

- Time to deliver a new pipeline and time to make an ordinary business-rule change.
- Escaped data defects, stale deliveries, change-related failures, and recovery time.
- Coverage of critical outputs by agreed tests, reconciliation, and freshness checks.
- Manual intervention and support effort per pipeline.
- Runtime, compute, storage, and Oracle publication cost at representative volumes.
- For anomaly detection, useful detections versus false alarms and response time.

Set targets after collecting baseline and pilot evidence. No percentage saving or
delivery acceleration is assumed. The management decision is to sponsor a bounded,
measurable modernization that keeps existing operational platforms and gradually
replaces inconsistent implementation practices.

## Technical follow up

For implementation detail, see the [repository overview](../../README.md),
[architecture decision](../adr/0001-simple-sequential-pipeline.md),
[recovery runbook](../operations/pipeline-recovery.md), and
[shared publisher design](../plans/shared-publisher.md).
