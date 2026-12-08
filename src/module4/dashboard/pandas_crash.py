"""Controlled live 2 GiB single-node Pandas OOM stress runner for Control Room demos."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from typing import Any

MEMORY_LIMIT_MIB = 2048
_LIMIT_BYTES = MEMORY_LIMIT_MIB * 1024 * 1024
_TIMEOUT_SECONDS = 35.0

_PANDAS_WORKLOAD_SCRIPT = """
import os, sys, time
try:
    import resource
    limit = int(os.environ.get("PANDAS_DATA_LIMIT_BYTES", str(2 * 1024 ** 3)))
    resource.setrlimit(resource.RLIMIT_DATA, (limit, limit))
except Exception:
    pass

import pandas as pd

def rss_mib():
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return 0.0

t0 = time.monotonic()
parquet_path = sys.argv[1]
print(f"[{time.monotonic()-t0:.2f}s] Loading {parquet_path} in single-node Pandas (2 GiB cap)...", flush=True)
df = pd.read_parquet(parquet_path, columns=["order_id", "product_id"])
print(f"[{time.monotonic()-t0:.2f}s] Loaded {len(df):,} rows into DataFrame | RSS={rss_mib():.0f} MiB", flush=True)
print(f"[{time.monotonic()-t0:.2f}s] Executing single-node co-purchase self-join df.merge(df, on='order_id')...", flush=True)
pairs = df.merge(df, on="order_id", suffixes=("_a", "_b"))
print(f"[{time.monotonic()-t0:.2f}s] Unexpectedly completed {len(pairs):,} pairs | RSS={rss_mib():.0f} MiB", flush=True)
""".strip()


def _proc_rss_mib(pid: int) -> float | None:
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return round(int(line.split()[1]) / 1024.0, 1)
    except OSError:
        return None
    return None


@dataclass
class _CrashRunnerState:
    status: str = "idle"
    started_at: float | None = None
    elapsed_seconds: float = 0.0
    current_rss_mib: float = 0.0
    peak_rss_mib: float = 0.0
    exit_code: int | None = None
    error_summary: str | None = None
    rss_samples: list[dict[str, float]] = field(default_factory=list)
    logs: deque[str] = field(default_factory=lambda: deque(maxlen=40))
    process: subprocess.Popen[str] | None = None


class PandasCrashRunner:
    """Manage a single bounded Pandas self-join subprocess against real cleaned Parquet."""

    def __init__(self, app_root: Path) -> None:
        self._app_root = app_root
        self._lock = threading.Lock()
        self._state = _CrashRunnerState()

    def _prior_parquet(self) -> Path:
        return self._app_root / "data" / "clean" / "order_products__prior.parquet"

    def _snapshot_locked(self) -> dict[str, Any]:
        parquet_exists = self._prior_parquet().is_file()
        status = self._state.status
        if status == "idle" and not parquet_exists:
            status = "unavailable"
        return {
            "status": status,
            "dataset_available": parquet_exists,
            "memory_limit_mib": MEMORY_LIMIT_MIB,
            "elapsed_seconds": round(self._state.elapsed_seconds, 2),
            "current_rss_mib": round(self._state.current_rss_mib, 1),
            "peak_rss_mib": round(self._state.peak_rss_mib, 1),
            "exit_code": self._state.exit_code,
            "error_summary": self._state.error_summary,
            "rss_samples": list(self._state.rss_samples),
            "logs": list(self._state.logs),
        }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def start(self) -> dict[str, Any]:
        parquet = self._prior_parquet()
        if not parquet.is_file():
            raise FileNotFoundError(
                f"Full cleaned dataset not found at {parquet}; run live-up / full clean data to execute the live 2 GiB crash."
            )
        proc: subprocess.Popen[str] | None = None
        with self._lock:
            if self._state.status == "running" and self._state.process is not None:
                return self._snapshot_locked()
            self._state = _CrashRunnerState(status="running", started_at=time.monotonic())
            self._state.logs.append(f"[0.00s] Spawning isolated Pandas worker capped at {MEMORY_LIMIT_MIB} MiB RAM...")
            env = {
                **os.environ,
                "OMP_NUM_THREADS": "1",
                "OPENBLAS_NUM_THREADS": "1",
                "MALLOC_ARENA_MAX": "2",
                "PANDAS_DATA_LIMIT_BYTES": str(_LIMIT_BYTES),
            }
            proc = subprocess.Popen(
                [sys.executable, "-c", _PANDAS_WORKLOAD_SCRIPT, str(parquet)],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=env,
            )
            self._state.process = proc
            snap = self._snapshot_locked()

        threading.Thread(target=self._read_output, args=(proc,), daemon=True).start()
        threading.Thread(target=self._monitor_rss, args=(proc,), daemon=True).start()
        return snap

    def _read_output(self, proc: subprocess.Popen[str]) -> None:
        if proc.stdout is None:
            return
        for raw_line in proc.stdout:
            line = raw_line.rstrip()
            if not line:
                continue
            with self._lock:
                self._state.logs.append(line)

    def _monitor_rss(self, proc: subprocess.Popen[str]) -> None:
        while proc.poll() is None:
            now = time.monotonic()
            rss = _proc_rss_mib(proc.pid)
            with self._lock:
                elapsed = max(0.0, now - (self._state.started_at or now))
                self._state.elapsed_seconds = elapsed
                if rss is not None:
                    self._state.current_rss_mib = rss
                    self._state.peak_rss_mib = max(self._state.peak_rss_mib, rss)
                    self._state.rss_samples.append({"t": round(elapsed, 2), "rss_mib": rss})
                    if rss > MEMORY_LIMIT_MIB:
                        self._state.logs.append(
                            f"[{elapsed:.2f}s] Process RSS {rss:.0f} MiB exceeded {MEMORY_LIMIT_MIB} MiB limit -> SIGKILL (137)"
                        )
                        proc.kill()
                        break
                if elapsed > _TIMEOUT_SECONDS:
                    self._state.logs.append(f"[{elapsed:.2f}s] Timed out after {_TIMEOUT_SECONDS:.0f}s -> SIGKILL")
                    proc.kill()
                    break
            time.sleep(0.2)

        exit_code = proc.wait()
        now = time.monotonic()
        with self._lock:
            self._state.elapsed_seconds = max(0.0, now - (self._state.started_at or now))
            self._state.exit_code = exit_code
            self._state.process = None
            if exit_code == 0:
                self._state.status = "completed"
                self._state.error_summary = None
            else:
                self._state.status = "crashed"
                tail = list(self._state.logs)
                mem_line = next(
                    (ln for ln in reversed(tail) if "MemoryError" in ln or "SIGKILL" in ln or "ABORT" in ln),
                    None,
                )
                self._state.error_summary = mem_line or f"Pandas crashed with exit code {exit_code} at {self._state.peak_rss_mib:.0f} MiB RSS"
