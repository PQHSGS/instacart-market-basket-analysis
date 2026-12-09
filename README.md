# Instacart market basket analysis

A Big Data Storage and Processing project that combines historical purchase analytics with replayed Kafka event-time trends, GraphFrames co-purchase centrality, ALS collaborative filtering, and a unified two-stage Spark MLlib LogisticRegression ranker (`unified_logreg`) — served through FastAPI and an air-gapped 3-tab Web Control Room on Docker Compose and Kubernetes.

Start with the synthetic dashboard below, then use the
[documentation index](docs/README.md) for module operations and acceptance.
The [project status](docs/progress.md) separates implemented capabilities,
historical results, and verification still required.

## Architecture

The project follows Lambda Architecture: a batch layer computes historical
analytics and recommendation inputs, a speed layer computes event-time trends,
and a serving layer exposes versioned results.

```mermaid
flowchart LR
  source["Six Instacart CSV tables"] --> m1["Module 1: validate, clean, synthesize"]
  m1 --> hdfs[("HDFS: Apache Iceberg ACID Lakehouse")]
  hdfs --> m2["Module 2: batch analytics"]
  hdfs --> ab["Modules 4A/4B: ALS and co-purchase graph"]
  m1 --> kafka[("Kafka: purchase-event replay")]
  kafka --> m3["Module 3: Structured Streaming"]
  m2 --> mongo[("MongoDB: analytics and versioned snapshots")]
  ab --> mongo
  m3 -->|"opt-in finalized trend bundles"| mongo
  mongo --> hybrid["Module 4C: Hybrid serving"]
  hybrid --> mongo
  mongo --> api["Module 4D: FastAPI + Web Control Room"]
```

| Module | Responsibility |
|---|---|
| **1 — Ingestion and storage** | Validate and clean six related source tables, generate sorted replay events, commit ACID Apache Iceberg tables (`lakehouse.instacart.*`) on HDFS, and publish keyed purchase events to Kafka. |
| **2 — Batch analytics** | Compute prior-history product, department, user and time-pattern analytics; publish MongoDB metrics and Iceberg `lakehouse.instacart.user_features`; verify Spark join, partition-pruning, and executor scaling. |
| **3 — Speed layer** | Validate and deduplicate Kafka `"purchase"` / `"cancel"` events within watermarked RocksDB state (`+1` / `-1` floored at `0`), quarantine poison events to Kafka DLQ (`instacart.events.dlq`), sync/compact Iceberg `live_events` (`Append -> MERGE DELETE -> rewrite_data_files`), and publish immutable SHA-256 trend bundles. |
| **4A — ALS & Unified Ranker** | Fit implicit-feedback ALS (`strength_log`) from prior interactions, unite candidates (`History ∪ ALS ∪ 1-Hop Graph ∪ Popularity`), consume Iceberg `user_features` into a 10-feature vectorized Spark MLlib LogisticRegression ranker (`unified_logreg`), and run a 5-arm Hybrid weight sensitivity sweep. |
| **4B — Product graph** | Build prior-basket co-purchase relationships, weighted degree, GraphFrames PageRank, and Top-8 `top_neighbors` per vertex while retaining isolated catalog products. |
| **4C — Hybrid** | Read ready batch generations and eligible immutable trend bundles at an explicit cutoff, rank warm and cold-start (`cold_user_trend_only`) candidates on demand, and promote versioned snapshots in MongoDB. |
| **4D — API & Web Control Room** | Expose bounded read/trigger/DLQ/Iceberg endpoints and serve the self-contained 3-workspace HTML/CSS/JS Control Room at `/`. |

Module 2 commits `lakehouse.instacart.user_features` to Apache Iceberg; Module 4's Stage-2 ranker consumes those user behavior priors during full inference while computing matching features solely on `split["training"]` during holdout fit to preserve strict leak-free evaluation.
Module 3 also writes mutable `realtime_trending` rows. Hybrid and the trends
API consume the separate immutable `realtime_trending_windows` bundles, whose
publication must be explicitly enabled.

## Dataset and source relationships

The input is the public **Instacart Market Basket Analysis** dataset:
`orders.csv`, `order_products__prior.csv`, `order_products__train.csv`,
`products.csv`, `aisles.csv`, and `departments.csv`. Order-product facts join
to orders by `order_id` and to the catalog by `product_id`; the catalog refers
to aisle and department dimensions. Prices, revenue, clicks, and views are
outside this dataset.

The dataset has no absolute purchase timestamps. Generated timestamps are
**Synthetic event time for replay simulation**. The ordinary feed includes
both prior and train purchases and omits `eval_set` from Kafka messages, so
an event-time cutoff does not make it safe for official-train evaluation.
Batch analytics, ALS fitting, and graph construction use prior interactions;
official train baskets are evaluation truth.

See the [requirements baseline](docs/Proposal.md#4-dataset) and
[Module 3 contracts](docs/module3-contracts.md) for schemas and provenance.

## Run it

All Control Room views run on a single URL: **`http://127.0.0.1:18000/`**. Pick either mode below:

### Option A — Full Live Stack (HDFS + Kafka + Spark Streaming + Unified Ranker + Web UI)
Requires cleaned Instacart Parquet (`data/clean/`) and Docker Compose. Spins up Kafka (4 partitions + `instacart.events.dlq`), HDFS (`HadoopCatalog` Apache Iceberg warehouse), Spark Master + 2 Workers (`2 × 2c × 3584m` capacity; batch `2 × 2c × 2816m` executors, streaming `2 × 1c × 768m` RocksDB + 2 free cores for live parallel benchmarks), MongoDB (`1.5 GiB` WiredTiger cache), the unified `206,209`-shopper (`3.42M` orders / `32.4M` prior rows / `49,688`-product GraphFrames) dataset, continuous Spark Structured Streaming, and the 3-Workspace Web Control Room with live Kafka scenario triggers enabled:

```bash
python scripts/dashboard/demo.py live-up
# Open http://127.0.0.1:18000/

# When finished:
python scripts/dashboard/demo.py live-down
```

### Option B — Fast Synthetic Fixture UI (~30s, no dataset/Kafka/Spark required)
Starts an isolated MongoDB (`tmpfs`) + FastAPI Web Control Room populated with verified synthetic fixture snapshots and saved benchmark receipts:

```bash
python scripts/dashboard/demo.py up
# Open http://127.0.0.1:18000/

# Stop and discard disposable data:
python scripts/dashboard/demo.py down RUN_ID
```

The [Docker guide](docs/docker.md) owns image builds, dependency environments,
full-data preparation, module commands, and cleanup boundaries. Core Spark
validation uses Spark 3.5.5 and Java 17; API and browser dependencies have
separate manifests. The root Compose project uses persistent HDFS and MongoDB
volumes. Review their ownership before starting or stopping it; do not prune
shared resources to clean up a demo.

The [Kubernetes guide](docs/kubernetes.md) describes a separate run-scoped
serving tier, distributed Spark cluster (`spark-master` + 2 `spark-worker`
Pods), processing Jobs, acceptance checks, and explicit teardown. Compose runs a
standalone Spark master and 2 Spark workers on one host. These development topologies
do not establish multi-host fault tolerance or production capacity.

## Configuration and scoring

[`config/pipeline.yaml`](config/pipeline.yaml) is the **Single Source of Truth** for synthesis, batch analytics (`min_support`), ALS/Ranker/Graph/Hybrid hyperparameters, streaming windows/RocksDB/worker sizing, and the canonical `profiles.full` execution profile.

| Consumer | Effective configuration |
|---|---|
| Module 1, 2, 3, and 4 CLIs | Load defaults directly from `config/pipeline.yaml` (`from_pipeline_config` / `from_pipeline_yaml`), with explicit CLI flags and environment variables taking precedence. |
| Module 4 ALS & Ranker tuning | [`tuning.py`](src/module4/tuning.py), [`ranker.py`](src/module4/ranker.py), and [`cli.py`](src/module4/cli.py) load `models.als` (`strength_log`, `als_blocks=16`, `shuffle_partitions=24`, `pilot_users=5000`, `max_trials=1`) and `models.ranker` (`max_iter=20`, `reg_param=0.05`, `max_train_users=15000`) from `config/pipeline.yaml`. |
| Hybrid serving CLI & Live API | Uses `HybridRankingConfig.from_pipeline_config()` from `config/pipeline.yaml` (default `alpha=0.5`, `beta=0.2`, `gamma=0.3`, `output_top_k=20`) with global catalog PageRank bounds. |
| Kubernetes tasks | [`config.py`](scripts/k8s/config.py) loads operational settings, synthesis/model/streaming parameters, 4-partition Kafka topology, capacity reserves (`6` CPU / `8 GiB` RAM / `40 GiB` disk), and timeouts from `config/pipeline.yaml`. |

Streaming defaults live in [`config/pipeline.yaml`](config/pipeline.yaml) (loaded by `Config.from_pipeline_config()`): 30-minute short counts within 120-minute
windows, a five-minute slide, a ten-minute watermark, and a ten-second trigger.
Results are finalized-window rankings, not an open-window leaderboard.

The default Hybrid CLI blends normalized ALS, PageRank, and Trend scores using `(alpha, beta, gamma)`. Missing-source
and cold-user rules determine the effective blend and candidate set. See [Hybrid contracts](docs/module4-plan.md#module4c-spec).

Kubernetes task-level receipt reuse follows `execution.resume_policy` (`enabled` or `disabled`).
This does not provide automatic coordinator recovery or prove checkpoint
compatibility. See [configuration and recovery limits](docs/progress.md#configuration-and-recovery-boundaries).

## Testing and current limits

Use the [Docker validation commands](docs/docker.md#validation-commands) for
repository fixtures, separate UI tests, and isolated API/MongoDB validation.
The [acceptance guide](docs/acceptance.md#phase-1) records the host offline
selection and exclusions; service-backed tests require their designated
isolated environment. Dashboard UI tests and offline Kubernetes fixtures
remain independently runnable.

Local regression and fixture checks have passed, but live integration,
browser acceptance, Kubernetes B2/B3/B4, full-data processing, checkpoint
recovery, and executor-layout experiments still need fresh evidence for the
selected source. Historical benchmarks and cached package checks do not close
those gates. Historical ALS Recall@10 trailed personal frequency; the
synthetic Hybrid demonstrations do not establish recommendation quality.
See [status and limitations](docs/progress.md).

## Repository layout

| Location | Purpose |
|---|---|
| [`src/common/`](src/common/) | Shared runtime, validation, provenance, and Spark helpers. |
| [`src/module1/`](src/module1/), [`src/module2/`](src/module2/), [`src/module3/`](src/module3/) | Ingestion, batch, and streaming packages. |
| [`src/module4/`](src/module4/) | ALS, evaluation, graph, tuning, and publication; `hybrid/` and `dashboard/` own serving and presentation. |
| [`scripts/`](scripts/) | Module 2/3/4 Compose wrappers, dashboard tools, experiment harnesses, and Kubernetes orchestration. |
| [`deploy/`](deploy/) | Dashboard dependency manifests, isolated demo Compose, and Kubernetes assets. |
| [`tests/`](tests/), [`.github/workflows/`](.github/workflows/) | Offline fixtures, integration/UI tests, packaging, and acceptance workflows. |

<a id="module4-package-paths"></a>

Canonical imports include `src.module4.hybrid.service` and
`src.module4.dashboard.api`; the ASGI app is `src.module4.dashboard.api:app`.
The [documentation index](docs/README.md) links the detailed contracts and
operator guides.

## Requirements baseline

[`docs/Proposal.md`](docs/Proposal.md) is the repository requirements baseline;
its header uses IT4931, while the current coursework context identifies
IT4043E. No authoritative revised proposal is included here. Confirm the course
identifier and approved version before changing that baseline. Existing
runtime identifiers remain unchanged.

Bronze/Silver/Quarantine storage layers, distributed cleaning/ETL, and DuckDB
comparisons are not implemented. Revised-scope requirements need to be
reconciled with the authoritative proposal rather than marked complete from
this implementation.
