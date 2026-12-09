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
- **Data Engineering over ML Tuning**: Prioritize distributed ingestion, dirty/late/duplicate streaming watermarks, scalable feature engineering, and leakage-free chronological splits over offline ML hyperparameter optimization.
- **Unified Full-Scale Pipeline**: Target the unified `206,209`-user / `33.8M`-row architecture without driver-side full-table `.collect()` bottlenecks or arbitrary micro-subsets.
- **HDFS Parquet Staging Instead of `.rdd` `DISK_ONLY`**: Never persist wide Spark DataFrames with `.rdd` `DISK_ONLY`. Break long Catalyst lineages across stages with `stage_parquet()`, keep narrow shared intermediates bounded in `MEMORY_AND_DISK` with explicit `.unpersist()`, and repartition (`edge_partitions`) before GraphFrames PageRank.
- **Preflight Before HDFS / Docker Staging**: Validate all 6 cleaned `.parquet` footers and synthesized `events.parquet` before slow HDFS uploads or container orchestration.
- **Clean-Slate State Hygiene**: Purge stale HDFS staging/checkpoints, local results, and leftover Docker volumes/containers whenever data schemas or pipeline logic change.

## 5. Live Control Room & Fair Benchmarks
- **Real Compute on Live State**: Tab 3 and streaming triggers must execute `rank_hybrid_recommendations` and live Spark Streaming micro-batches against live MongoDB/Kafka state—never static caches disguised as live compute.
- **Comparable Engine Benchmarks**: Run Spark vs. Pandas benchmarks under equal memory limits and report total distributed footprint (`Driver + Executor` RSS) alongside single-process Pandas RSS.

## 6. Repo Test & Docs Discipline
- During batched edits run `ruff check .` plus targeted affected tests; run full `pytest -q` before pushing.
- Keep [README.md](file:///D:/Code/BigData/Project/README.md) and `docs/` pruned and aligned with current code (`unified_logreg`, `profiles.full`, `streaming.live`, standalone Spark on K8s).

## 7. Remote Codespace Execution
- When driving a GitHub Codespace from Windows, `gh` may reside at `C:\Program Files\GitHub CLI\gh.exe` outside non-interactive `PATH`. Discover instances with `gh codespace list` and run remote scripts via `& "C:\Program Files\GitHub CLI\gh.exe" codespace ssh -c <name> -- ('echo {0} | base64 -d > /tmp/cs.sh && bash /tmp/cs.sh' -f $b64)` (writing to `/tmp/cs.sh` prevents `docker compose exec -T` or other subcommands from draining `base64 -d | bash` stdin, single-quoting in PowerShell avoids `$()` expansion, and omitting extra `-o` SSH options after `--` avoids relay errors).
- Always start long pipeline orchestrations (`python3 scripts/dashboard/demo.py live-up --rebuild`) in a fresh detached `tmux` session via `tmux kill-session -t build 2>/dev/null || true; tmux new-session -d -s build '<cmd>; exec bash'` tee'd to `/tmp/live-up.log` with an exit marker (`/tmp/live-up.rc`); never use `tmux send-keys` for multi-word commands (SSH PTYs can drop leading characters). Always verify `/tmp/live-up.log` shows a fresh run rather than an earlier timestamp.
- Before running full-scale synthesis or HDFS staging remotely, verify `df -h /workspaces` has headroom and purge corrupted/stale `data/synthesized/latest`, `results/module*/live`, or leftover `.tar.gz` archives once `data/clean/*.parquet` integrity is confirmed.
- Codespace interactive agent CLIs (`agy`, `opencode`) live under `~/.local/bin` and `~/.opencode/bin`; inspect `AGENTS.md` and `/workspaces/instacart-market-basket-analysis` before launching concurrent jobs so extra processes do not starve Spark/Kafka/MongoDB memory.
