# Instacart Market Basket Recommendation System

A distributed **Lambda + Apache Iceberg Lakehouse** big-data pipeline combining Spark batch analytics, Apache Iceberg `1.12.0` ACID tables on HDFS, Kafka + Spark Structured Streaming (`RocksDB`), ALS collaborative filtering, full-catalog GraphFrames PageRank, and a two-stage Spark MLlib LogisticRegression ranker (`unified_logreg`) — served through FastAPI and an air-gapped 3-scenario Web Demo Console.

For experiment boundaries and operator steps, see [docs/module4_demo_runbook.md](docs/module4_demo_runbook.md); operational guides and schemas are indexed in [docs/README.md](docs/README.md).

## Architecture

```
Six Instacart CSVs ─▶ Module 1 (Clean Parquet + 33.8M Events)
                         ├──▶ HDFS Apache Iceberg (lakehouse.instacart.*)
                         │       ├──▶ Module 2: Batch KPIs + user_features (Iceberg)
                         │       └──▶ Module 4: ALS + GraphFrames + 10-Feature Ranker ──▶ MongoDB
                         └──▶ Kafka (4 partitions + instacart.events.dlq)
                                 ├──▶ Module 3: RocksDB Signed Windows (+/-1) ──────────▶ MongoDB
                                 └──▶ Iceberg live_events (Append → MERGE Delete → Compact)
                                                                                         │
FastAPI + 3-Scenario Demo Console (:18000) ◀──────────────────────────────────────────────────┘
```

| Layer / Module | Scope & Key Design |
|---|---|
| **Module 1 — Ingestion & Lakehouse** | Validates and cleans 6 source tables (`3.42M` orders, `32.43M` prior rows, `1.38M` train rows, `49,688` products), synthesizes sorted event-time replay data, and commits partitioned Apache Iceberg `1.12.0` tables (`HadoopCatalog`). |
| **Module 2 — Batch Analytics & Feature Store** | Computes prior product, department, user, and hour-of-day analytics; publishes MongoDB KPIs and Iceberg `lakehouse.instacart.user_features`; benchmarks BroadcastHashJoin vs. SortMergeJoin, Iceberg partition pruning (`BatchScan`), and executor scaling. |
| **Module 3 — Speed Layer & Live Lakehouse** | Deduplicates Kafka events by `event_id` in RocksDB watermarked state, supports signed `"purchase"` / `"cancel"` events (`+1` / `-1` floored at `0`), routes poison payloads to Kafka `instacart.events.dlq`, syncs/compacts Iceberg `live_events` (`Append → MERGE INTO DELETE → rewrite_data_files + expire_snapshots`), and writes SHA-256 `realtime_trending_windows` bundles. |
| **Module 4A/B/C/D — ML, Graph & Control Room** | Fits implicit ALS (`rank=32`, `strength_log`) + GraphFrames PageRank; trains a 10-feature Spark MLlib LogisticRegression ranker (`unified_logreg`, consuming Iceberg `user_features` cleanly without holdout leakage); evaluates `reordered` vs. `new_to_user` discovery + 5-arm hybrid weight sensitivity; serves warm and `cold_user_trend_only` shoppers through indexed MongoDB reads and FastAPI with per-request latency measurements (`/`). |

## Quick Start

> Demo truth boundary: this project runs on one shared 4-core Spark Standalone cluster (single VM/Codespace). Streaming and ad-hoc Spark jobs contend for resources; the dashboard exposes admission/ownership state instead of implying isolated parallel Spark execution. See `docs/module4_demo_runbook.md`.

All demo scenarios run on **`http://127.0.0.1:18000/`** (see `docs/module4_demo_runbook.md` for the claims/proof flow):

### Full Live Stack (HDFS + Iceberg + Kafka + Spark Streaming + ML/Graph + Web UI)
Requires cleaned Instacart Parquet (`data/clean/`) and Docker Compose (`4` Spark cores across `2` workers `× 3584m`; batch `2 × 2c × 2304m`, streaming `2 × 1c × 768m`):

```bash
python scripts/dashboard/demo.py live-up
# Open http://127.0.0.1:18000/

python scripts/dashboard/demo.py live-down
```

### Fast Synthetic Fixture UI (~30s, isolated MongoDB + API)
```bash
python scripts/dashboard/demo.py up
# Open http://127.0.0.1:18000/

python scripts/dashboard/demo.py down RUN_ID
```

## Single Source of Truth (`config/pipeline.yaml`)

All dataset, resource, model, streaming, and hybrid ablation knobs live in [`config/pipeline.yaml`](config/pipeline.yaml):
- `profiles.full`: `executor_memory="2304m"`, `driver_memory="1536m"`, `total_cores=4`, `shuffle_partitions=24`, `als_blocks=16`
- `models.als` & `models.ranker`: `rank=32`, `alpha=10.0`, `strength_col="strength_log"`, `max_iter=20`, `reg_param=0.05`, `max_train_users=15000`
- `models.hybrid`: default `(alpha=0.5, beta=0.2, gamma=0.3)`, `output_top_k=20`, and 5-arm `ablation_weights` Pareto sweep
- `streaming` & `streaming.live`: `30s/120s` live windows (`10s` slide, `30s` watermark, `5s` trigger), `instacart.events.dlq`, `spark_total_cores=2`, `spark_executor_memory="768m"`
- `storage.iceberg`: `HadoopCatalog` (`lakehouse.instacart.*`), `live_events` compaction & snapshot retention

## Repository Layout

| Path | Purpose |
|---|---|
| [`config/pipeline.yaml`](config/pipeline.yaml) | Canonical configuration across all modules |
| [`src/common/`](src/common/) | Runtime, validation, MongoDB, and Spark/Iceberg session utilities |
| [`src/module1/`](src/module1/), [`src/module2/`](src/module2/), [`src/module3/`](src/module3/) | Ingestion/Iceberg commit, batch analytics, and Kafka streaming/compaction |
| [`src/module4/`](src/module4/) | ALS, GraphFrames, 10-feature Stage-2 Ranker, hybrid serving, and FastAPI Control Room |
| [`scripts/`](scripts/) | Live Compose orchestration, dashboard validation, and Kubernetes automation |
| [`deploy/`](deploy/) & [`docs/`](docs/) | Kubernetes/Compose assets, pruned documentation, and curated evidence receipts |
| [`tests/`](tests/) | Offline unit, API, Iceberg, Spark, and MongoDB verification suites |
