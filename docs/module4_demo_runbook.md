# Module 4 Demo Runbook (Truthful Shared-Cluster)

## Goal
Present a defensible big-data demo on one VM: real Spark/HDFS/Kafka/Mongo integration, streaming correctness, controlled failure recovery, and live serving. Do **not** claim isolated parallel Spark compute on a single 4-core Standalone cluster.

## Resource contract (SSOT: `config/pipeline.yaml`)
- Spark Standalone: 2 workers × 2 cores = **4 cores total**.
- Streaming job reserves **2 cores** (`streaming.spark_total_cores=2`).
- Ad-hoc Spark jobs are **cluster-exclusive** (engine benchmark rerun, checkpoint recovery drill, lakehouse maintenance).
- Kafka scenario & stress triggers are **producer-only** (parallel-safe; do not consume Spark cores).
- `/api/v1/benchmark/engines` runs Pandas and Spark sequentially under the configured RSS budget and timeout, pausing the owned `module3` container before running Spark, restarting it in cleanup, and separating Spark JVM startup from query execution time.
- Admission checks and action launch share `exclusive_launch_lock` in the single API process.

## Scenarios
### Scenario A — Batch & Lakehouse Evidence
- Precomputed full-scale artifacts (Catalyst plans, Spark stage telemetry including Spill/GC/Skew, ML workload evaluation).
- Live WebHDFS Apache Iceberg table inspector + incremental `/api/v1/lakehouse/maintain` (`MERGE INSERT` + `MERGE DELETE` + `rewrite_data_files` + `expire_snapshots`).
- Controlled rerun (`/api/v1/benchmark/engines`): sequential capacity & reconciliation check under equal sampled RSS limits.

### Scenario B — Streaming Correctness & Recovery Drill
- Three focused Kafka triggers: **Chaos / Veracity Wave (600)**, **Purchase / Cancel Retraction (400)**, and async **Sustained Stress Wave (`/api/v1/stream/stress`, 12,000 events @ ~2,000 ev/s)** exercising `max_offsets_per_trigger: 3000` backpressure and RocksDB watermark eviction.
- **Checkpoint Recovery Drill (`/api/v1/cluster/checkpoint-recovery`):** stops `instacart-stream-live`, buffers 500 events in Kafka while offline, restarts on the exact same RocksDB/WAL checkpoint, and reconciles `0 lost offsets`.

### Scenario C — Serving Inspector
- Self-contained Before → Rush → After flow: select a warm user (or 1-click Cold User `#999999999`) + mid-rank target product, trigger **Inject Live Rush (+1,000 → Kafka)** inside Tab 3, watch the inline watermark countdown, and inspect the rank jump with stacked `α / β / γ` contribution bars and unchanged `model_version`.

## Operator flow
1. `python3 scripts/dashboard/demo.py live-up` (Codespace). Wait for health.
2. Open `/` and confirm Ops bar shows workers/apps/cores and admission states.
3. Run Scenario B trigger (small count) and confirm dispatch + metrics/DLQ movement.
4. Run Scenario A as evidence view; rerun only as controlled exclusive action.
5. Run recovery drill only when impact is acceptable; verify worker/executor evidence.
6. Use Scenario C for warm/cold user inspection.

## Evidence to capture
- `/health`, `/api/v1/control-plane`, `/api/v1/cluster/status`
- trigger response (`events_sent`, dup/late/poison counts)
- streaming metrics / DLQ / trend window
- checkpoint recovery response (`evidence.lost_offsets == 0`, `checkpoint_resumed`, `batch_id_before/after`)
- serving response (`mode`, `query_latency_ms`, `model_version`, `trend_available`)
