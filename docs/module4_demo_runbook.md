# Dashboard demo runbook

Recommendations supply the workload. Lead with processing efficiency, streaming correctness and recovery, then demonstrate how fresh results reach serving.

## A · Batch efficiency

1. Read the recorded run identity and source scope. Compare equivalent join/filter outputs using wall time, bytes read and shuffle; task telemetry adds spill and GC context.
2. Inspect current Iceberg snapshots. Sync and compaction are explicit cluster actions, not automatic effects of opening the tab.
3. Optionally run Pandas and Spark sequentially on the same join/aggregation. Both receive the configured sampled RSS budget and deadline. Spark reports driver plus whole-worker memory, including worker overhead. Sampling can overshoot; CPU allocation is not equalized. Compare timing only when both engines finish and aggregate checks match.

Ranking evaluation is a supporting, collapsed workload-quality check. Recorded results and live metadata have different observation times.

## B · Streaming resilience

1. Send the **600-record data-quality wave** or **400-record purchase/cancel wave**. Paired purchases and cancellations have identical logical event timestamps and distinct event IDs, so their window memberships match.
2. Inspect completed-batch session counters: consumed = valid + invalid; compare invalid rows with DLQ deliveries. Counters reset with the query process. They are not a ledger of this injection alone.
3. Inspect the finalized trend window and its timestamp. An old visible window does not prove a new wave was included. Kafka acknowledgements and offset drain do not finalize event-time windows.
4. Run stress separately. The configured base event count and rate come from `config/pipeline.yaml`; duplicate records are additional Kafka deliveries. Observe actual acknowledged rate, each partition's offset backlog, completed batches and sampled state removals. A timeout remains incomplete. Zero removals means eviction was not observed, even when backlog drains.
5. The Docker-only recovery check seeds unique IDs, waits for a completed batch, stops the explicitly owned stream, then queues replayed IDs plus new events. It checks the same Spark query identity, each acknowledged partition fence and aggregate duplicate suppression after restart. This supplies evidence of retained deduplication state; it does not audit finalized product output or establish exactly-once delivery. Watermark expiry or other producers can affect the check. Run it on a controlled topic. Kubernetes and read-only deployments leave this control unavailable.

The live Kafka source is bounded by `streaming.live.max_offsets_per_trigger`. The engine experiment and recovery check share admission control. Avoid concurrent manual producers when interpreting a deterministic check.

## C · Serving freshness

1. Load a published user or try an unseen user. The API reads live MongoDB sources and ranks candidates for that request.
2. Choose a target and use the single burst action. The page captures the baseline and holds shopper/mode/weight controls steady during observation.
3. Compare actual batch versions, trend window timestamps and target ranks. Success requires a newer trend window and a target with a trend contribution. Rank lift is not guaranteed and the comparison does not establish causality. A timeout says the update was not observed; it never invents an unchanged model or updated window.

Graph exploration supplies supporting batch context. It does not execute GraphFrames per request. Source-read/ranking latency is one API observation, not a percentile or a retraining benchmark.

## Runtime and evidence

- Settings and budgets: `config/pipeline.yaml`, under `dashboard` and `streaming.live`.
- Shared cluster: two Spark workers, four total cores. Heavy actions are admitted by one API process; this does not provide a multi-replica lease.
- Recovery interrupts only the configured owned Docker stream and attempts a restart in cleanup, including after failure.
- Keep the running Kubernetes job unchanged while preparing dashboard updates. Updating the API image is separate from pipeline execution; no data reload or checkpoint migration is required for these dashboard changes.
- Capture source/run identity, observation time, resource budget, acknowledged offsets, completed-batch counters and actual before/after serving responses. Distinguish missing measurements from zero.
