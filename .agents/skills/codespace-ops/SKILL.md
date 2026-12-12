---
name: codespace-ops
description: >-
  Run commands, deploy updates, manage detached tmux pipeline runs, and troubleshoot
  the Instacart Big-Data Docker/Spark stack on a remote GitHub Codespace from Windows
  via GitHub CLI (`gh codespace ssh`). Use whenever operating on a GitHub Codespace,
  diagnosing remote pipeline failures, or launching full-scale `live-up` builds remotely.
---

# Remote Codespace Operations

Use this runbook when driving a GitHub Codespace from a Windows host without losing
background Spark/Docker runs or hitting PowerShell, SSH, or PTY quoting pitfalls.

## 1. Pre-Flight & Discovery (Windows -> Codespace)

1. Resolve `gh` (on Windows it often sits outside non-interactive `PATH`):
   ```powershell
   $ghCmd = Get-Command gh -ErrorAction SilentlyContinue
   $gh = if ($ghCmd) { $ghCmd.Source } else { "C:\Program Files\GitHub CLI\gh.exe" }
   & $gh auth status
   & $gh codespace list
   ```
2. Verify `gh codespace list` reports the target codespace as `Available` and note its exact `-c <name>`.
3. If `gh codespace ssh` fails with connection refused, the image lacks an active SSH server. For one-off recovery, start `openssh-server` in the Codespace terminal; permanently, GitHub's official mechanism is adding `"ghcr.io/devcontainers/features/sshd:1": {}` to `.devcontainer/devcontainer.json`.

## 2. Reliable Remote Command Execution

Encode multi-line Bash scripts as LF UTF-8 base64 and **write to a remote script file before executing**:

```powershell
$remote = @'
set -euo pipefail
cd /workspaces/instacart-market-basket-analysis
# commands here (including docker compose exec -T ...)
'@ -replace "`r`n","`n"
$b64 = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($remote))
& "C:\Program Files\GitHub CLI\gh.exe" codespace ssh -c <name> -- ('echo {0} | base64 -d > /tmp/cs.sh && bash /tmp/cs.sh' -f $b64)
```

**Why this exact form:**
- Never run inline double-quoted PowerShell strings containing Linux redirections (`2>/dev/null`) or `$()` through `gh codespace ssh -- "..."`; PowerShell parses them locally before SSH invokes Bash.
- Writing `/tmp/cs.sh` prevents `docker compose exec -T` or `docker compose run` from draining `base64 -d | bash` stdin and silently skipping trailing lines.
- Single-quoting `('echo {0} ...' -f $b64)` stops PowerShell from expanding `$()` inside the remote string.
- Omitting extra `-o ...` OpenSSH flags after `--` avoids relay `Connection to UNKNOWN port -1` errors in `gh codespace ssh`.

## 3. Long Pipeline Runs in `tmux`

Never use `tmux send-keys` for multi-word commands (SSH PTYs can drop leading characters such as `c` in `cd`). Always start a fresh detached session:

```bash
rm -rf results/module2/live results/module4/live /tmp/live-up.log /tmp/live-up.rc
tmux kill-session -t build 2>/dev/null || true
tmux new-session -d -s build 'cd /workspaces/instacart-market-basket-analysis && (python3 scripts/dashboard/demo.py live-up --rebuild 2>&1 | tee /tmp/live-up.log; echo ${PIPESTATUS[0]} > /tmp/live-up.rc); exec bash'
```

**Immediately validate the launch** (never assume it started):
1. Check `tmux capture-pane -pt build -S -15` (confirm no `command not found` typo).
2. Check `stat -c '%y %n' /tmp/live-up.log /tmp/live-up.rc` and `tail -n 15 /tmp/live-up.log` to verify the timestamp is from the current run, not an earlier failure.
3. Wait across multi-minute stages using the agent `schedule` tool rather than shell `sleep`.
4. **Prevent GitHub Codespaces 30-minute idle auto-suspend**: Background Docker/Spark CPU inside `tmux` does **not** reset GitHub's idle clock. Schedule periodic short `gh codespace ssh` status checks every **10–15 minutes** during long batch runs, or raise `Default idle timeout` in GitHub Settings -> Codespaces.

## 4. State, Disk & CLI Hygiene

- Before full `33.8M`-row synthesis or HDFS staging, inspect `nproc`, `free -h`, and `df -h /workspaces` (typical Codespace: `4 vCPU`, `15 GiB RAM`, `0 swap`, `32 GB` disk).
- Verify all 6 curated files in `data/clean/*.parquet` (`orders`, `order_products__prior`, `order_products__train`, `products`, `aisles`, `departments`) pass PyArrow metadata checks, then purge any stale/corrupted `data/synthesized/latest`, Docker root-owned `results/module*/live` (`sudo rm -rf results/module2/live results/module4/live`), and temporary `.tar.gz` archives.
- Keep local workspace tests that skip on missing Windows `pyspark` (Spark/Iceberg/ranking/API container paths) verified inside `spark-master` whenever batch, streaming, schema, or ranking boundaries change:
  ```bash
  docker compose exec -T spark-master python3 -m pytest -q /workspace/tests/<suite>.py
  ```
- Remote interactive agent CLIs live at `~/.local/bin/agy` and `~/.opencode/bin/opencode`. Avoid heavy concurrent jobs inside the Codespace while Spark batch/streaming containers are active.
- Always pass `-T` to `docker compose run` / `docker compose exec` inside remote scripts so stdin is never drained.
- When launching `instacart-module4d-api:live` manually, use `uvicorn src.module4.dashboard.api:create_app --factory` with `MODULE4D_KAFKA_BOOTSTRAP=kafka:29092` (not `MODULE4D_KAFKA_BOOTSTRAP_SERVERS`).
- When running Playwright E2E (`instacart-systems-browser:latest`), pass `--network host` with `MODULE4D_BROWSER_UI_URL=http://127.0.0.1:8000` and `MODULE4D_BROWSER_API_URL=http://127.0.0.1:8000`.
- When building `--target k8s-runner` or `--target pipeline`, always pass `--build-arg MODULE4_COMMIT="$(git rev-parse HEAD)"`.
- When running all MongoDB integration suites (`tests/*mongo*.py`), attach `--network-alias d1a-mongo --network-alias d1b-mongo` to the isolated `mongo:7.0.16` container and set `D1A_MONGODB_TEST_URI` / `D1B_MONGODB_TEST_URI` accordingly.
