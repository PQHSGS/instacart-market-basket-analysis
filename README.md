# Instacart Market Basket Recommendation System

A distributed **Lambda + Apache Iceberg Lakehouse** big-data pipeline combining Spark batch analytics, Apache Iceberg `1.12.0` ACID tables on HDFS, Kafka + Spark Structured Streaming (`RocksDB`), ALS collaborative filtering, full-catalog GraphFrames PageRank, and a two-stage Spark MLlib LogisticRegression ranker (`unified_logreg`) — served through FastAPI and a 3-tab Web Control Room.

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
FastAPI + 3-Tab Web Control Room (:18000) ◀─────────────────────────────────────────┘
```

| Layer / Module | Scope & Key Design |
|---|---|
| **Module 1 — Ingestion & Lakehouse** | Validates and cleans 6 source tables (`3.42M` orders, `32.43M` prior rows, `1.38M` train rows, `49,688` products), synthesizes sorted event-time replay data (`206,209` users), and commits partitioned Apache Iceberg `1.12.0` tables (`HadoopCatalog`). |
| **Module 2 — Batch Analytics & Feature Store** | Computes prior product, department, user, and hour-of-day analytics; publishes MongoDB KPIs and Iceberg `lakehouse.instacart.user_features`; benchmarks BroadcastHashJoin vs. SortMergeJoin, Iceberg partition pruning (`BatchScan`), and executor scaling. |
| **Module 3 — Speed Layer & Live Lakehouse** | Deduplicates Kafka events by `event_id` in RocksDB watermarked state, supports signed `"purchase"` / `"cancel"` events (`+1` / `-1` floored at `0`), routes poison payloads to Kafka `instacart.events.dlq`, incrementally syncs/compacts Iceberg `live_events` (`terminal order-line MERGE → rewrite_data_files + expire_snapshots`), and writes SHA-256 `realtime_trending_windows` bundles. |
| **Module 4A/B/C/D — ML, Graph & Control Room** | Fits implicit ALS (`rank=32`, `strength_log`) + GraphFrames PageRank; trains a 10-feature Spark MLlib LogisticRegression ranker (`unified_logreg`, consuming Iceberg `user_features` cleanly without holdout leakage); evaluates `reordered` vs. `new_to_user` discovery + 5-arm hybrid weight sensitivity; serves warm and `cold_user_trend_only` shoppers through indexed MongoDB reads and FastAPI (`/`). |

## Quick Start

> **Shared-Cluster Truth Boundary:** Local/Codespace runs share one 4-core Spark Standalone cluster (`2` workers `× 3584m`; batch `2 × 2c × 1920m`, streaming `2 × 1c × 768m`). Heavy actions (`engine_benchmark`, `checkpoint_recovery`, `stress_wave`) use explicit admission control and surface live cluster state rather than implying isolated parallel Spark execution.

### 1. Full Live Stack (HDFS + Iceberg + Kafka + Spark Streaming + ML/Graph + Web UI)
Requires cleaned Instacart Parquet (`data/clean/`) and Docker Compose:
```bash
python3 scripts/dashboard/demo.py live-up
# Open http://127.0.0.1:18000/  (add --rebuild to force fresh HDFS staging + Module 2/4 rebuild)

python3 scripts/dashboard/demo.py live-down
```

`live-up` reuses the last successful batch when its artifacts and MongoDB readiness are present. Use `--rebuild` after changing cleaned inputs, schemas, or batch/model logic; regenerate the synthesized feed when changing its generation settings.

### 2. Fast Synthetic Fixture UI (~30s, isolated MongoDB + API)
```bash
python3 scripts/dashboard/demo.py up
# Open http://127.0.0.1:18000/

python3 scripts/dashboard/demo.py down <RUN_ID>
```

### 3. One-Command Kubernetes (Minikube) Acceptance
Runs the 7-pod infra stack (`namenode`, `datanode`, `kafka`, `mongodb`, `spark-master`, `2 × spark-worker`) and all 6 sequential Kubernetes Jobs (`step_input` → `step_module1` → `step_module2` → `step_module4` → `step_replay` → `step_hybrid`) in fixture mode, then tears down cleanly:
```bash
bash scripts/k8s/minikube_demo.sh --mode fixture
```

## 3-Tab Web Control Room Runbook

1. **`A · Batch efficiency`**
   - Inspects recorded batch/join/Iceberg/executor-scaling telemetry (wall time, bytes read, shuffle, spill, GC, task skew) and live WebHDFS Iceberg snapshots (`Sync & Compact Iceberg` runs `terminal order-line MERGE → rewrite_data_files + expire_snapshots` explicitly on demand).
   - Optional sequential **Spark vs. Pandas** benchmark runs both engines on the same join/aggregation under the configured sampled RSS budget (`2048 MiB`), reporting Spark driver + whole-worker RSS alongside single-process Pandas RSS.
2. **`B · Streaming resilience`**
   - **600-record data-quality wave** & **400-record purchase/cancel wave**: proves schema validation + DLQ routing (`instacart.events.dlq`), RocksDB `event_id` deduplication, and signed `+1/-1` cancellation adjustments on matching logical event timestamps.
   - **Overload and catch-up (`12,000` base records at a planned `2,000` base records/s, plus `240` duplicate copies)**: reports confirmed Kafka ACKs (including partial failures), actual wire rate, per-partition backlog and state removals separately. Drained offsets do not establish state eviction or sustained processing capacity.
   - **Docker checkpoint recovery check**: seeds unique IDs, stops the explicitly owned `instacart-stream-live` container, queues replayed IDs + new events, and verifies query-ID continuity, partition fences, and duplicate suppression after restart (disabled on read-only/Kubernetes deployments).
3. **`C · Serving freshness`**
   - Loads a published warm user or **Cold User (`999999999`)** (`cold_user_trend_only`), triggers a `+1,000` target-product rush, waits for watermark finalization, and displays the live before/after Top-K rank diff with stacked `alpha | beta | gamma` score contributions plus supporting GraphFrames product context.

## Streaming & Lakehouse Contracts

- **Kafka Topics:** `instacart-purchase-events` (`4` partitions) and `instacart.events.dlq` (`1` partition).
- **Event Payload:** includes `event_id`, order/user/product IDs, `event_type` (`"purchase"` or `"cancel"`), catalog fields, `event_time_epoch_ms`, `event_time_iso`, and `ingestion_time_epoch_ms`. Quantity is not modeled. Both stream acceptance and DLQ selection use the same native Spark parser; quarantine sends require broker acknowledgements and may be redelivered after replay.
- **Live Streaming Windows (`streaming.live`):** `30s` / `120s` sliding windows, `10s` slide, `30s` watermark, `5s` trigger, `max_offsets_per_trigger: 3000`.
- **Incremental Iceberg Sync:** `lakehouse.instacart.live_events` stores one terminal state per `(order_id, product_id)`. A retained cancellation tombstone prevents replayed or late purchases from resurrecting a line; active purchases satisfy `event_type = 'purchase'`. Complete per-partition Kafka fences, including empty partitions, are stored in table properties. Table merge and offset metadata are separate commits; retries converge through the idempotent merge. `live-up` resets only this derived live table and its offsets with the recreated Kafka topic, even when reusing batch artifacts. `iceberg-reset` explicitly resets this state; historical batch tables are preserved.

## Single Source of Truth (`config/pipeline.yaml`)

All dataset, resource, model, streaming, and dashboard knobs live in [`config/pipeline.yaml`](config/pipeline.yaml):
- `profiles.full`: `executor_memory="1920m"`, `driver_memory="1536m"`, `total_cores=4`, `shuffle_partitions=24`, `als_blocks=16`
- `models.als` & `models.ranker`: `rank=32`, `alpha=10.0`, `strength_col="strength_log"`, `max_iter=20`, `reg_param=0.05`, `max_train_users=15000`
- `models.hybrid`: default `(alpha=0.5, beta=0.2, gamma=0.3)`, `output_top_k=20`, and 5-arm `ablation_weights` sweep
- `streaming` & `streaming.live`: `30s/120s` live windows (`10s` slide, `30s` watermark, `5s` trigger, `max_offsets_per_trigger=3000`), `instacart.events.dlq`, `spark_total_cores=2`, `spark_executor_memory="768m"`
- `dashboard.{recovery,stress,serving,engine_benchmark}`: demo budgets, wave sizes, and timeouts
- `storage.iceberg`: `HadoopCatalog` (`lakehouse.instacart.*`), `live_events` compaction & snapshot retention

## Repository Layout

| Path | Purpose |
|---|---|
| [`config/pipeline.yaml`](config/pipeline.yaml) | Canonical configuration across all modules and dashboard |
| [`src/common/`](src/common/) | Runtime, validation, MongoDB, and Spark/Iceberg session utilities |
| [`src/module1/`](src/module1/), [`src/module2/`](src/module2/), [`src/module3/`](src/module3/) | Ingestion/Iceberg commit, batch analytics, and Kafka streaming/compaction |
| [`src/module4/`](src/module4/) | ALS, GraphFrames, 10-feature Stage-2 Ranker, hybrid serving, and FastAPI Control Room |
| [`scripts/`](scripts/) | Live Compose orchestration, Playwright E2E, and Kubernetes automation |
| [`deploy/`](deploy/) | Kubernetes manifests (`deploy/k8s/`) and dashboard Compose/requirements |
| [`docs/`](docs/) | Presentation/report guides (`PresentationFlow.md`, `ReportFlow.md`, `Proposal.md`, `Guidelines.md`), LaTeX sources (`docs/latex/`), and curated evidence receipts (`docs/assets/`) |
| [`tests/`](tests/) | Offline unit, API, Iceberg, Spark, and MongoDB verification suites |
