# Instacart Big-Data Project Rules

*(Universal coding, simplification, zero-redundancy, zero-fallback, and verification invariants live in global `GEMINI.md`.)*

## 1. Single Source of Truth (`config/pipeline.yaml`)
- All pipeline hyperparameters, stage limits, resource reservations, and model weights belong in `config/pipeline.yaml`.
- Do not add CLI overrides or secondary defaults duplicating `config/pipeline.yaml` unless runtime overriding is explicitly required by CI/experiments.

## 2. Canonical Stage Naming & Clean Artifacts
- Maintain canonical Kubernetes/pipeline step names (`step_input`, `step_module1`, `step_module2`, `step_module4`, `step_replay`, `step_hybrid`); avoid arbitrary aliases (`step_module3`, `input_stage`).
- Keep generated run artifacts and identifiers simple (avoid pointless `-v1` / `_v1` suffixes or duplicate per-run JSON dumps unconsumed by the dashboard or validators).

## 3. Target Containers & Kubernetes Portability
- Target standard Linux containers and Kubernetes (`Dockerfile`, `compose.yaml`, `deploy/k8s/`); never branch production or orchestration logic on laptop OS/host quirks (e.g., WSL2 disk probing or `os.name != "nt"` workarounds). Use standard telemetry (`shutil.disk_usage`).

## 4. Big-Data Architecture, Spark Staging & Faithfulness
- **Project Purpose**: Recommendation algorithms supply a realistic workload for demonstrating big-data engineering. Prioritize scale, processing efficiency, fault tolerance, recovery, and reproducible evidence; keep ML quality checks as workload correctness criteria.
- **Data Engineering over ML Tuning**: Prioritize distributed ingestion, dirty/late/duplicate streaming watermarks, scalable feature engineering, and leakage-free chronological splits over offline ML hyperparameter optimization.
- **Unified Full-Scale Pipeline**: Target the unified `206,209`-user / `33.8M`-row architecture without driver-side full-table `.collect()` bottlenecks or arbitrary micro-subsets.
- **HDFS Parquet Staging Instead of `.rdd` `DISK_ONLY`**: Never persist wide Spark DataFrames with `.rdd` `DISK_ONLY`. Break long Catalyst lineages across stages with `stage_parquet()`, keep narrow shared intermediates bounded in `MEMORY_AND_DISK` with explicit `.unpersist()`, and repartition (`edge_partitions`) before GraphFrames PageRank.
- **Preflight Before HDFS / Docker Staging**: Validate all 6 cleaned `.parquet` footers and synthesized `events.parquet` before slow HDFS uploads or container orchestration.
- **Clean-Slate State Hygiene**: Purge stale HDFS staging/checkpoints, local results, and leftover Docker volumes/containers whenever data schemas or pipeline logic change.

## 5. Live Control Room & Fair Benchmarks
- **Systems Evidence First**: Organize the demo around distributed batch efficiency, streaming correctness and recovery, and serving freshness under load. Recommendation relevance and graph exploration support that story; every performance or robustness claim must identify its measured scope and limitations.
- **Real Compute on Live State**: Tab 3 and streaming triggers must execute `rank_hybrid_recommendations` and live Spark Streaming micro-batches against live MongoDB/Kafka state—never static caches disguised as live compute.
- **Comparable Engine Benchmarks**: Run Spark vs. Pandas benchmarks under equal memory limits and report total distributed footprint (`Driver + Executor` RSS) alongside single-process Pandas RSS.
- **Verify Wiring Before Trusting Configs**: Never cite a YAML key, docstring, or UI label as active behavior without tracing its actual callers (e.g., `max_offsets_per_trigger` wiring, DLQ↔Spark schema parity, window-timestamp alignment, K8s namespace parity).
- **Self-Contained Tabs & Systems Proof Over Theater**: Every Control Room tab must prove its own thesis without cross-tab hopping or guesswork. Pair small deterministic correctness proofs (`400`/`600`) with rate-controlled stress/backpressure + RocksDB state eviction and stateful checkpoint recovery rather than cosmetic worker kills.

## 6. Repo Test & Docs Discipline
- During batched edits run `ruff check .` plus targeted affected tests; run full `pytest -q` before pushing.
- Keep [README.md](file:///D:/Code/BigData/Project/README.md) and `docs/` pruned and aligned with current code (`unified_logreg`, `profiles.full`, `streaming.live`, standalone Spark on K8s).

## 7. Remote Codespace Execution
- Keep operational details out of `AGENTS.md`: load the workspace skill [codespace-ops](.agents/skills/codespace-ops/SKILL.md) whenever executing commands, debugging failures, or launching full-scale pipeline runs against a remote GitHub Codespace.
