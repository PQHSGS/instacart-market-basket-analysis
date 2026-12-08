# Documentation index

Start with the [project overview](../README.md) for architecture and a first
synthetic dashboard run. Use [project status](progress.md) to distinguish
implemented features, historical observations, and acceptance still required.

## Project and requirements

| Document | Purpose |
|---|---|
| [Proposal](Proposal.md) | Repository requirements baseline. Its relationship to the latest revised proposal and course identifier needs confirmation; implementation status is separate. |
| [Project status](progress.md) | Capabilities, configuration boundaries, unfinished work, and validation limits. |

## Architecture and technical contracts

| Document | Purpose |
|---|---|
| [Implementation and design ledger](implementation-ledger.md) | Cross-module data, publication, recovery and isolation decisions. It contains active contracts despite its historical title. |
| [Module 3 contracts](module3-contracts.md) | Kafka schema, synthetic event time, windows, finalized bundles, checkpoints, and telemetry. |
| [Module 4 specification](module4-plan.md) | ALS, graph, evaluation, Mongo publication, Hybrid, API/UI and acceptance contracts. |

The Module 4 specification retains its established filename for references in
the requirements baseline and generated reports. Completed schedules and work
breakdowns have been removed; the acceptance checklist remains prospective.

## Development and operations

| Document | Purpose |
|---|---|
| [Coding conventions](coding-conventions.md) | Human-facing Python/PySpark, testing, and reproducibility guidance. |
| [Docker guide](docker.md) | Image targets, persistent versus disposable environments, Module 1–4 commands, indexes, experiments, and scoped cleanup. |
| [Kubernetes guide](kubernetes.md) | Run identity, prerequisites, lock preparation, rendering, execution, evidence collection, and separate teardown. Runtime acceptance remains pending. |

## Testing and acceptance

| Document | Purpose |
|---|---|
| [Docker validation commands](docker.md#validation-commands) | Repository fixtures, UI tests, API validation, and packaged runtime checks. |
| [Acceptance guide](acceptance.md) | Offline selection, service prerequisites, fixture/full-data acceptance procedures, and evidence requirements. Its dated source-review appendix is historical. |

A configured workflow, offline rendering pass, or historical acceptance result
is not a successful hosted or live run of the current source.

## Evidence and proof artifacts available here

The full `docs/evidence/` archive is absent from this checkout. Bounded curated receipts and live verification proofs are retained in [`docs/assets/`](assets/):

| Artifact | Recorded scope |
|---|---|
| [Batch analytics](assets/analytics.json) | Full batch product, department, and order aggregates. |
| [Batch benchmark receipt](assets/current-hardening-2026-10-03.json) | Single-host data, generation, and join/partition/cache timing scope. |
| [ALS evaluation](assets/evaluation.json) | Official-train cohorts and baseline comparisons. |
| [2 GiB Pandas vs. Spark proof](assets/pandas_vs_spark.json) | `6,024,719`-row co-purchase pair stress comparison (`Pandas OOM exit 137 at 14.8s` vs `Spark completed in 191.2s`). |
| [Kubernetes auto-revive probe](assets/k8s_resilience.json) | Measured live Pod kill recovery latencies in Minikube (`spark-worker` & `module4d-api`). |
| [Hybrid responsiveness receipt](assets/c8a-receipt.json) | Controlled synthetic ranking response receipt. |
| [Streaming demonstration receipt](assets/c8b-receipt.json) | Bounded event/bundle reconciliation receipt. |
