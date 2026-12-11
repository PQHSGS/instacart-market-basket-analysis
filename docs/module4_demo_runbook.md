# Module 4 Demo Runbook (Truthful Shared-Cluster)

## Goal
Present a defensible big-data demo on one VM: real Spark/HDFS/Kafka/Mongo integration, streaming correctness, and controlled failure recovery. Do **not** claim isolated parallel Spark compute on a single 4-core Standalone cluster.

## Resource contract (SSOT: `config/pipeline.yaml`)
- Spark Standalone: 2 workers × 2 cores = **4 cores total**.
- Streaming job reserves **2 cores** (`streaming.spark_total_cores=2`).
- Ad-hoc Spark jobs are **cluster-exclusive** (benchmark rerun, worker recovery drill, lakehouse maintenance).
- Kafka scenario triggers are **producer-only** (parallel-safe; do not consume Spark cores).

## Scenarios
### Scenario A — Batch & Lakehouse Evidence
- Default: show precomputed artifacts/evidence (run IDs, metrics, snapshots).
- Controlled rerun (`/api/v1/benchmark/parallel`): explicit action; may contend with streaming on shared cores. Use only when cluster owner is understood.

### Scenario B — Streaming Correctness & Recovery Drill
- Trigger known scenario (`/api/v1/stream/trigger`) and observe reconciliation signals (sent, duplicates, DLQ, watermark/window/batch metrics).
- Worker recovery drill (`/api/v1/cluster/worker-failover`): captures worker loss, executor placement before/after, recovery. 
- **Honest limit:** Spark Standalone may relaunch executors on survivors; it does **not** auto-rebalance healthy executors onto a returned worker.

### Scenario C — Serving Inspector
- `/api/v1/hybrid/serve/{user_id}` returns live Mongo-backed merge/read result (batch+graph+trend). Shows mode/path, latency, model/graph versions, score decomposition.
- Not a claim of Spark retraining on request.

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
- failover drill response (`evidence.placement_*`, workers before/after)
- serving response (`mode`, `query_latency_ms`, `model_version`, `trend_available`)
