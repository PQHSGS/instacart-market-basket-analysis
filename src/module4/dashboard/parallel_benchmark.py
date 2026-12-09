"""Controlled parallel benchmark runner: single-node Pandas vs Spark under identical 2 GiB RAM."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from typing import Any

MEMORY_LIMIT_MIB = 2048
_PANDAS_LIMIT_BYTES = MEMORY_LIMIT_MIB * 1024 * 1024
_PANDAS_TIMEOUT_S = 60.0
_SPARK_TIMEOUT_S = 180.0
_WORKER_SERVICES = ("spark-worker", "spark-worker-2")
_DOCKER_SOCKET = "/var/run/docker.sock"

_PANDAS_SCRIPT = """
import os, sys, time
try:
    import resource
    limit = int(os.environ.get("PANDAS_DATA_LIMIT_BYTES", str(2 * 1024 ** 3)))
    resource.setrlimit(resource.RLIMIT_DATA, (limit, limit))
except Exception:
    pass

import pandas as pd

prior_path, orders_path = sys.argv[1], sys.argv[2]
t0 = time.monotonic()
print(f"[{time.monotonic()-t0:.2f}s] Loading 32.43M prior + 3.42M orders in single-node Pandas...", flush=True)
prior = pd.read_parquet(prior_path, columns=["order_id", "product_id", "reordered"])
orders = pd.read_parquet(orders_path, columns=["order_id", "user_id"])
print(f"[{time.monotonic()-t0:.2f}s] Loaded {len(prior):,} prior + {len(orders):,} orders | Merging on order_id...", flush=True)
merged = prior.merge(orders, on="order_id")
up = merged.groupby(["user_id", "product_id"], as_index=False).agg(
    purchase_count=("order_id", "count"),
    reorder_sum=("reordered", "sum"),
)
print(f"[{time.monotonic()-t0:.2f}s] Completed {len(up):,} user-product pairs", flush=True)
""".strip()

_SPARK_SCRIPT = """
import os, socket, sys, time
from pyspark.sql import SparkSession, functions as F

prior_path, orders_path, master = sys.argv[1], sys.argv[2], sys.argv[3]
t0 = time.monotonic()
print(f"[{time.monotonic()-t0:.2f}s] Starting Spark ({master}, 512m Driver + 2x640m Executors within 2.0 GiB ceiling)...", flush=True)
builder = (
    SparkSession.builder.master(master)
    .appName("live-parallel-benchmark")
    .config("spark.driver.memory", "512m")
    .config("spark.sql.shuffle.partitions", "32")
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
    .config("spark.ui.enabled", "false")
)
if master.startswith("spark://"):
    builder = (
        builder.config("spark.executor.memory", "640m")
        .config("spark.cores.max", "2")
        .config("spark.executor.cores", "1")
        .config("spark.driver.host", socket.gethostname())
    )
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
print(f"[{time.monotonic()-t0:.2f}s] Session ready. Scanning 32.43M prior + 3.42M orders Parquet...", flush=True)
prior = spark.read.parquet(prior_path).select("order_id", "product_id", "reordered")
orders = spark.read.parquet(orders_path).select("order_id", "user_id")
up = prior.join(orders, "order_id").groupBy("user_id", "product_id").agg(
    F.count("*").alias("purchase_count"),
    F.sum(F.col("reordered").cast("int")).alias("reorder_sum"),
)
pair_count = up.count()
print(f"[{time.monotonic()-t0:.2f}s] Completed cleanly: {pair_count:,} user-product pairs materialized!", flush=True)
spark.stop()
""".strip()


def _proc_tree_rss_mib(root_pid: int) -> float | None:
    """Sum resident memory across root_pid and its descendant processes (captures Spark's Driver JVM)."""
    children: dict[int, list[int]] = {}
    rss_by_pid: dict[int, float] = {}
    try:
        entries = os.listdir("/proc")
    except OSError:
        return None
    for entry in entries:
        if not entry.isdigit():
            continue
        pid = int(entry)
        try:
            with open(f"/proc/{pid}/status", encoding="utf-8") as fh:
                ppid: int | None = None
                rss_kb: int | None = None
                for line in fh:
                    if line.startswith("PPid:"):
                        ppid = int(line.split()[1])
                    elif line.startswith("VmRSS:"):
                        rss_kb = int(line.split()[1])
                if ppid is not None:
                    children.setdefault(ppid, []).append(pid)
                if rss_kb is not None:
                    rss_by_pid[pid] = rss_kb / 1024.0
        except (OSError, ValueError):
            continue
    if root_pid not in rss_by_pid:
        return None
    total = 0.0
    stack = [root_pid]
    visited: set[int] = set()
    while stack:
        cur = stack.pop()
        if cur in visited:
            continue
        visited.add(cur)
        total += rss_by_pid.get(cur, 0.0)
        stack.extend(children.get(cur, ()))
    return round(total, 1)


class _UnixHTTPConnection(http.client.HTTPConnection):
    """Stdlib Unix-socket HTTP client for reading live Spark Worker container RSS deltas."""

    def __init__(self, socket_path: str, timeout: float = 2.0) -> None:
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


def _docker_api(path: str) -> Any | None:
    if not (hasattr(socket, "AF_UNIX") and Path(_DOCKER_SOCKET).exists()):
        return None
    conn = _UnixHTTPConnection(_DOCKER_SOCKET, timeout=2.0)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        if resp.status != 200:
            return None
        raw = resp.read()
        return json.loads(raw.decode("utf-8")) if raw else None
    except Exception:
        return None
    finally:
        conn.close()


def _worker_container_ids() -> list[str]:
    items = _docker_api("/containers/json")
    if not isinstance(items, list):
        return []
    ids: list[str] = []
    for item in items:
        labels = item.get("Labels") or {}
        if labels.get("com.docker.compose.service") in _WORKER_SERVICES:
            ids.append(str(item["Id"]))
    return ids


def _worker_anon_rss_mib(container_ids: list[str]) -> float:
    total_bytes = 0
    for cid in container_ids:
        payload = _docker_api(f"/containers/{cid}/stats?stream=false&one-shot=true")
        if not isinstance(payload, dict):
            continue
        mem = payload.get("memory_stats") or {}
        stats = mem.get("stats") or {}
        anon = stats.get("anon")
        if anon is None:
            anon = stats.get("rss")
        if anon is not None:
            total_bytes += int(anon)
        else:
            usage = int(mem.get("usage") or 0)
            cache = int(stats.get("inactive_file") or stats.get("cache") or 0)
            total_bytes += max(0, usage - cache)
    return round(total_bytes / (1024.0 * 1024.0), 1)


@dataclass
class _EngineState:
    status: str = "idle"
    started_at: float | None = None
    elapsed_seconds: float = 0.0
    current_rss_mib: float = 0.0
    peak_rss_mib: float = 0.0
    driver_rss_mib: float | None = None
    executor_rss_mib: float | None = None
    exit_code: int | None = None
    summary: str | None = None
    rss_samples: list[dict[str, float]] = field(default_factory=list)
    logs: deque[str] = field(default_factory=lambda: deque(maxlen=40))
    process: subprocess.Popen[str] | None = None


class ParallelBenchmarkRunner:
    """Execute Pandas (2 GiB) and Spark (2 GiB) concurrently on the exact same 32.4M-row join+groupby."""

    def __init__(self, app_root: Path, spark_master: str = "local[2]") -> None:
        self._app_root = app_root
        self._spark_master = spark_master
        self._lock = threading.Lock()
        self._pandas = _EngineState()
        self._spark = _EngineState()

    def _data_paths(self) -> tuple[Path, Path]:
        clean = self._app_root / "data" / "clean"
        return clean / "order_products__prior.parquet", clean / "orders.parquet"

    def _engine_dict(self, eng: _EngineState, available: bool) -> dict[str, Any]:
        status = "unavailable" if eng.status == "idle" and not available else eng.status
        return {
            "status": status,
            "elapsed_seconds": round(eng.elapsed_seconds, 2),
            "current_rss_mib": round(eng.current_rss_mib, 1),
            "peak_rss_mib": round(eng.peak_rss_mib, 1),
            "driver_rss_mib": round(eng.driver_rss_mib, 1) if eng.driver_rss_mib is not None else None,
            "executor_rss_mib": round(eng.executor_rss_mib, 1) if eng.executor_rss_mib is not None else None,
            "exit_code": eng.exit_code,
            "summary": eng.summary,
            "rss_samples": list(eng.rss_samples),
            "logs": list(eng.logs),
        }

    def _snapshot_locked(self) -> dict[str, Any]:
        prior, orders = self._data_paths()
        available = prior.is_file() and orders.is_file()
        running = self._pandas.status == "running" or self._spark.status == "running"
        return {
            "running": running,
            "dataset_available": available,
            "memory_limit_mib": MEMORY_LIMIT_MIB,
            "spark_master": self._spark_master,
            "workload": "32.43M prior JOIN 3.42M orders -> groupBy(user_id, product_id)",
            "pandas": self._engine_dict(self._pandas, available),
            "spark": self._engine_dict(self._spark, available),
        }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def start(self) -> dict[str, Any]:
        prior, orders = self._data_paths()
        if not (prior.is_file() and orders.is_file()):
            raise FileNotFoundError(
                f"Full cleaned Parquet files not found under {self._app_root / 'data' / 'clean'}."
            )
        worker_ids = _worker_container_ids() if str(self._spark_master).startswith("spark://") else []
        worker_baseline_mib = _worker_anon_rss_mib(worker_ids) if worker_ids else 0.0
        with self._lock:
            if self._pandas.status == "running" or self._spark.status == "running":
                return self._snapshot_locked()
            now = time.monotonic()
            self._pandas = _EngineState(status="running", started_at=now)
            self._pandas.logs.append(f"[0.00s] Launching single-node Pandas (cap {MEMORY_LIMIT_MIB} MiB)...")
            self._spark = _EngineState(status="running", started_at=now, driver_rss_mib=0.0, executor_rss_mib=0.0)
            self._spark.logs.append(
                f"[0.00s] Launching Spark ({self._spark_master}, cap {MEMORY_LIMIT_MIB} MiB; {len(worker_ids)} worker containers tracked)..."
            )

            pd_env = {
                **os.environ,
                "OMP_NUM_THREADS": "1",
                "OPENBLAS_NUM_THREADS": "1",
                "MALLOC_ARENA_MAX": "2",
                "PANDAS_DATA_LIMIT_BYTES": str(_PANDAS_LIMIT_BYTES),
            }
            sp_env = {**os.environ, "SPARK_LOCAL_IP": socket.gethostname()}
            p_pd = subprocess.Popen(
                [sys.executable, "-c", _PANDAS_SCRIPT, str(prior), str(orders)],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=pd_env,
            )
            p_sp = subprocess.Popen(
                [sys.executable, "-c", _SPARK_SCRIPT, str(prior), str(orders), self._spark_master],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=sp_env,
            )
            self._pandas.process = p_pd
            self._spark.process = p_sp
            snap = self._snapshot_locked()

        for engine_name, proc, enforce_rss, timeout_s, w_ids, w_base in (
            ("pandas", p_pd, True, _PANDAS_TIMEOUT_S, [], 0.0),
            ("spark", p_sp, False, _SPARK_TIMEOUT_S, worker_ids, worker_baseline_mib),
        ):
            reader = threading.Thread(target=self._read_output, args=(engine_name, proc), daemon=True)
            reader.start()
            threading.Thread(
                target=self._monitor_proc,
                args=(engine_name, proc, reader, enforce_rss, timeout_s, w_ids, w_base),
                daemon=True,
            ).start()
        return snap

    def _state_for(self, name: str) -> _EngineState:
        return self._pandas if name == "pandas" else self._spark

    def _read_output(self, name: str, proc: subprocess.Popen[str]) -> None:
        if proc.stdout is None:
            return
        for raw_line in proc.stdout:
            line = raw_line.rstrip()
            if not line:
                continue
            with self._lock:
                self._state_for(name).logs.append(line)

    def _monitor_proc(
        self,
        name: str,
        proc: subprocess.Popen[str],
        reader: threading.Thread,
        enforce_rss_kill: bool,
        timeout_s: float,
        worker_ids: list[str],
        worker_baseline_mib: float,
    ) -> None:
        while proc.poll() is None:
            now = time.monotonic()
            proc_rss = _proc_tree_rss_mib(proc.pid)
            exec_rss_delta = max(0.0, _worker_anon_rss_mib(worker_ids) - worker_baseline_mib) if worker_ids else 0.0
            with self._lock:
                st = self._state_for(name)
                elapsed = max(0.0, now - (st.started_at or now))
                st.elapsed_seconds = elapsed
                if proc_rss is not None:
                    total_rss = round(proc_rss + exec_rss_delta, 1)
                    st.current_rss_mib = total_rss
                    st.peak_rss_mib = max(st.peak_rss_mib, total_rss)
                    if name == "spark":
                        st.driver_rss_mib = round(proc_rss, 1)
                        st.executor_rss_mib = round(exec_rss_delta, 1)
                    st.rss_samples.append({"t": round(elapsed, 2), "rss_mib": total_rss})
                    if enforce_rss_kill and total_rss > MEMORY_LIMIT_MIB:
                        st.logs.append(
                            f"[{elapsed:.2f}s] Process RSS {total_rss:.0f} MiB exceeded {MEMORY_LIMIT_MIB} MiB limit -> SIGKILL (137)"
                        )
                        proc.kill()
                        break
                if elapsed > timeout_s:
                    st.logs.append(f"[{elapsed:.2f}s] Timed out after {timeout_s:.0f}s -> SIGKILL")
                    proc.kill()
                    break
            time.sleep(0.35 if worker_ids else 0.25)

        exit_code = proc.wait()
        reader.join(timeout=1.5)
        now = time.monotonic()
        with self._lock:
            st = self._state_for(name)
            st.elapsed_seconds = max(0.0, now - (st.started_at or now))
            st.exit_code = exit_code
            st.process = None
            tail = list(st.logs)
            if exit_code == 0:
                st.status = "completed"
                done_line = next((ln for ln in reversed(tail) if "Completed" in ln), None)
                st.summary = done_line or f"Completed cleanly in {st.elapsed_seconds:.2f}s"
            else:
                st.status = "crashed"
                err_line = next(
                    (ln for ln in reversed(tail) if "MemoryError" in ln or "SIGKILL" in ln or "ABORT" in ln or "Error" in ln),
                    None,
                )
                st.summary = err_line or f"Crashed with exit code {exit_code} at {st.peak_rss_mib:.0f} MiB RSS"
