"""Sequential engine experiment with equal sampled memory budgets and deadlines.

RSS sampling can overshoot between observations. Distributed Spark measurements
include the driver process tree and whole worker anonymous RSS, including worker
overhead. Idle workers are required for attribution.
"""

from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass, field
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
from typing import Any

from ...common.runtime import REPOSITORY_ROOT, config_section, finite_number, positive_int, read_yaml_mapping
from .cluster_http import docker_api_request, query_spark_master_json

_DOCKER_SOCKET = "/var/run/docker.sock"
_WORKER_SERVICES = frozenset({"spark-worker", "spark-worker-2"})
_RESULT_FIELDS = frozenset({"groups", "purchases", "reorders", "user_purchase_sum", "product_purchase_sum", "pair_purchase_sum"})


@dataclass(frozen=True)
class BenchmarkConfig:
    memory_limit_mib: int
    timeout_seconds: int
    sample_interval_seconds: float
    stream_pause_timeout_seconds: int
    spark_driver_memory: str
    spark_executor_memory: str
    spark_executor_cores: int
    spark_total_cores: int
    shuffle_partitions: int

    @classmethod
    def load(cls) -> BenchmarkConfig:
        section = config_section(read_yaml_mapping(REPOSITORY_ROOT / "config/pipeline.yaml"), "dashboard", "engine_benchmark")
        values = {key: section[key] for key in cls.__dataclass_fields__}
        for key in ("memory_limit_mib", "timeout_seconds", "stream_pause_timeout_seconds", "spark_executor_cores", "spark_total_cores", "shuffle_partitions"):
            positive_int(values[key], f"dashboard.engine_benchmark.{key}")
        finite_number(values["sample_interval_seconds"], "sample_interval_seconds", minimum=0.01)
        return cls(**values)


_PANDAS_SCRIPT = """
import json, sys, time
import pandas as pd
prior_path, orders_path = sys.argv[1:]
t0 = time.monotonic()
print("Loading prior facts and order keys into Pandas", flush=True)
prior = pd.read_parquet(prior_path, columns=["order_id", "product_id", "reordered"])
orders = pd.read_parquet(orders_path, columns=["order_id", "user_id"])
merged = prior.merge(orders, on="order_id")
up = merged.groupby(["user_id", "product_id"], as_index=False).agg(
    purchase_count=("order_id", "count"), reorder_sum=("reordered", "sum"))
up["user_id"] = up.user_id.astype("int64")
up["product_id"] = up.product_id.astype("int64")
result = {
    "groups": len(up), "purchases": int(up.purchase_count.sum()), "reorders": int(up.reorder_sum.sum()),
    "user_purchase_sum": int((up.user_id * up.purchase_count).sum()),
    "product_purchase_sum": int((up.product_id * up.purchase_count).sum()),
    "pair_purchase_sum": int((up.user_id * up.product_id * up.purchase_count).sum()),
}
print("RESULT " + json.dumps(result, sort_keys=True), flush=True)
print(f"Completed aggregation in {time.monotonic()-t0:.2f}s", flush=True)
""".strip()

_SPARK_SCRIPT = """
import json, socket, sys, time
from pyspark.sql import SparkSession, functions as F
prior_path, orders_path, master, settings_json = sys.argv[1:]
cfg = json.loads(settings_json)
t0 = time.monotonic()
builder = (SparkSession.builder.master(master).appName("engine-capacity-experiment")
    .config("spark.driver.memory", cfg["spark_driver_memory"])
    .config("spark.executor.memory", cfg["spark_executor_memory"])
    .config("spark.sql.shuffle.partitions", str(cfg["shuffle_partitions"]))
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.ansi.enabled", "true")
    .config("spark.ui.enabled", "false"))
if master.startswith("spark://"):
    builder = (builder.config("spark.cores.max", str(cfg["spark_total_cores"]))
        .config("spark.executor.cores", str(cfg["spark_executor_cores"]))
        .config("spark.driver.host", socket.gethostname())
        .config("spark.driver.bindAddress", "0.0.0.0"))
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
t_ready = time.monotonic()
try:
    prior = spark.read.parquet(prior_path).select("order_id", "product_id", "reordered")
    orders = spark.read.parquet(orders_path).select("order_id", "user_id")
    up = prior.join(orders, "order_id").groupBy("user_id", "product_id").agg(
        F.count("*").alias("purchase_count"), F.sum(F.col("reordered").cast("long")).alias("reorder_sum"))
    # Consume every aggregate: counting groups alone lets Catalyst prune sums.
    row = up.agg(F.count("*").alias("groups"), F.sum("purchase_count").alias("purchases"),
        F.sum("reorder_sum").alias("reorders"),
        F.sum(F.col("user_id").cast("long") * F.col("purchase_count")).alias("user_purchase_sum"),
        F.sum(F.col("product_id").cast("long") * F.col("purchase_count")).alias("product_purchase_sum"),
        F.sum(F.col("user_id").cast("long") * F.col("product_id").cast("long") * F.col("purchase_count")).alias("pair_purchase_sum")
    ).first().asDict()
    t_done = time.monotonic()
    print("TIMING " + json.dumps({"jvm_startup_seconds": round(t_ready - t0, 2), "query_seconds": round(t_done - t_ready, 2)}, sort_keys=True), flush=True)
    print("RESULT " + json.dumps({k: int(v or 0) for k, v in row.items()}, sort_keys=True), flush=True)
    print(f"Completed aggregation in {t_done-t0:.2f}s (JVM startup {t_ready-t0:.2f}s + query {t_done-t_ready:.2f}s)", flush=True)
finally:
    spark.stop()
""".strip()


def _proc_tree_rss_mib(root_pid: int) -> float | None:
    children: dict[int, list[int]] = {}
    resident: dict[int, int] = {}
    for path in Path("/proc").glob("[0-9]*/status"):
        try:
            values = dict(line.split(":", 1) for line in path.read_text().splitlines())
            pid = int(path.parent.name)
            children.setdefault(int(values["PPid"]), []).append(pid)
            resident[pid] = int(values.get("VmRSS", "0 kB").split()[0])
        except (OSError, ValueError, KeyError):
            continue  # Processes can exit while /proc is being sampled.
    if root_pid not in resident:
        return None
    pending = [root_pid]
    total = 0
    while pending:
        pid = pending.pop()
        total += resident.get(pid, 0)
        pending.extend(children.get(pid, ()))
    return total / 1024.0


def _worker_container_ids() -> list[str]:
    status, items = docker_api_request(_DOCKER_SOCKET, "GET", "/containers/json")
    if status != 200 or not isinstance(items, list):
        raise RuntimeError("Worker inventory is unavailable; distributed RSS cannot be attributed")
    workers = [item for item in items if (item.get("Labels") or {}).get("com.docker.compose.service") in _WORKER_SERVICES]
    projects = {item["Labels"].get("com.docker.compose.project") for item in workers}
    if not workers or len(projects) != 1:
        raise RuntimeError("Exactly one Compose worker cluster is required for memory attribution")
    return [str(item["Id"]) for item in workers]


def _worker_anon_rss_mib(container_ids: list[str]) -> float:
    total = 0
    for cid in container_ids:
        status, payload = docker_api_request(_DOCKER_SOCKET, "GET", f"/containers/{cid}/stats?stream=false")
        if status != 200 or not isinstance(payload, dict):
            raise RuntimeError("Worker memory telemetry is unavailable")
        stats = (payload.get("memory_stats") or {}).get("stats") or {}
        value = stats.get("anon") if "anon" in stats else stats.get("rss")  # cgroup v2 / v1
        if type(value) is not int or value < 0:
            raise RuntimeError("Worker anonymous RSS is unavailable")
        total += value
    return total / (1024 * 1024)


@dataclass
class _EngineState:
    status: str = "idle"
    elapsed_seconds: float = 0.0
    jvm_startup_seconds: float | None = None
    query_seconds: float | None = None
    current_rss_mib: float | None = None
    peak_rss_mib: float | None = None
    driver_rss_mib: float | None = None
    executor_rss_mib: float | None = None
    exit_code: int | None = None
    summary: str | None = None
    result: dict[str, int] | None = None
    logs: deque[str] = field(default_factory=lambda: deque(maxlen=40))


class EngineBenchmarkRunner:
    """Run each engine separately; expose capacity failures without inventing speedups."""

    def __init__(self, app_root: Path, spark_master: str = "local[2]", spark_master_ui_url: str | None = None, stream_container: str | None = None) -> None:
        self._app_root = app_root
        self._spark_master = spark_master
        self._spark_master_ui_url = spark_master_ui_url
        self._stream_container = stream_container
        self._resume_container_id: str | None = None
        self._stream_control = "unchanged"
        self._lifecycle_error: str | None = None
        self._config = BenchmarkConfig.load()
        self._lock = threading.Lock()
        self._running = False
        self._pandas = _EngineState()
        self._spark = _EngineState()

    def _data_paths(self) -> tuple[Path, Path]:
        clean = self._app_root / "data/clean"
        return clean / "order_products__prior.parquet", clean / "orders.parquet"

    def _snapshot_locked(self) -> dict[str, Any]:
        available = all(path.is_file() for path in self._data_paths())
        engines = {}
        for name, engine in (("pandas", self._pandas), ("spark", self._spark)):
            values = asdict(engine)
            values["logs"] = list(engine.logs)
            if engine.status == "idle" and not available:
                values["status"] = "unavailable"
            engines[name] = values
        reconciled = None
        if self._pandas.status == self._spark.status == "completed":
            reconciled = self._pandas.result == self._spark.result
        return {
            "running": self._running, "dataset_available": available,
            "memory_limit_mib": self._config.memory_limit_mib,
            "timeout_seconds": self._config.timeout_seconds,
            "execution": "sequential", "memory_enforcement": "sampled_rss",
            "measurement_scope": "process tree plus whole worker anonymous RSS; worker overhead included; sampling can overshoot",
            "results_reconciled": reconciled,
            "stream_control": self._stream_control,
            "lifecycle_error": self._lifecycle_error,
            "spark_master": self._spark_master,
            "workload": "prior JOIN orders -> user/product counts and reorder sums; six aggregate checks",
            **engines,
        }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def _idle_workers(self) -> list[str]:
        if not self._spark_master.startswith("spark://"):
            return []
        payload = query_spark_master_json(self._spark_master_ui_url)
        if payload is None:
            raise RuntimeError("Spark Master telemetry is required for a distributed benchmark")
        if payload.get("activeapps"):
            raise RuntimeError("Stop active Spark applications before the engine experiment; shared workers would contaminate RSS")
        workers = _worker_container_ids()
        alive = [worker for worker in payload.get("workers", []) if worker.get("state") == "ALIVE"]
        if len(alive) != len(workers) or sum(int(worker["cores"]) for worker in alive) < self._config.spark_total_cores:
            raise RuntimeError("Observed workers do not match the benchmark resource allocation")
        _worker_anon_rss_mib(workers)
        return workers

    def start(self) -> dict[str, Any]:
        if not all(path.is_file() for path in self._data_paths()):
            raise FileNotFoundError("Full cleaned Parquet files are required")
        if not Path("/proc/self/status").is_file():
            raise RuntimeError("Linux process memory telemetry is required")
        with self._lock:
            if self._running:
                return self._snapshot_locked()
            if self._stream_container is None:
                self._idle_workers()
            else:
                payload = query_spark_master_json(self._spark_master_ui_url)
                if payload is None:
                    raise RuntimeError("Spark Master telemetry is required before pausing the configured stream")
                active = payload.get("activeapps") or []
                if active and (len(active) != 1 or active[0].get("name") != "instacart-module3"):
                    raise RuntimeError("Another Spark application owns the cluster; engine experiment rejected")
            self._pandas = _EngineState(status="queued")
            self._spark = _EngineState(status="queued")
            self._stream_control = "unchanged"
            self._lifecycle_error = None
            self._running = True
            threading.Thread(target=self._run, daemon=True).start()
            return self._snapshot_locked()

    def _read_output(self, engine: _EngineState, process: subprocess.Popen[str]) -> None:
        assert process.stdout is not None
        for line in process.stdout:
            line = line.rstrip()
            with self._lock:
                engine.logs.append(line)
                if line.startswith("TIMING "):
                    try:
                        timing = json.loads(line[7:])
                        if isinstance(timing, dict):
                            engine.jvm_startup_seconds = float(timing.get("jvm_startup_seconds", 0.0))
                            engine.query_seconds = float(timing.get("query_seconds", 0.0))
                    except (ValueError, TypeError):
                        pass
                elif line.startswith("RESULT "):
                    try:
                        result = json.loads(line[7:])
                        valid = isinstance(result, dict) and set(result) == _RESULT_FIELDS
                        if valid and all(type(value) is int and value >= 0 for value in result.values()):
                            engine.result = result
                    except ValueError:
                        engine.logs.append("Invalid aggregate reconciliation result")

    def _run(self) -> None:
        try:
            if self._stream_container is not None:
                status, info = docker_api_request(_DOCKER_SOCKET, "GET", f"/containers/{self._stream_container}/json")
                if status != 200 or (info.get("Config", {}).get("Labels") or {}).get("com.docker.compose.service") != "module3":
                    raise RuntimeError("Configured stream container ownership could not be verified")
                if info["State"]["Running"]:
                    self._resume_container_id = str(info["Id"])
                    with self._lock:
                        self._stream_control = "pausing"
                    pause_timeout = self._config.stream_pause_timeout_seconds
                    status, _ = docker_api_request(_DOCKER_SOCKET, "POST", f"/containers/{self._resume_container_id}/stop?t={pause_timeout}", timeout=pause_timeout + 5)
                    if status not in {204, 304}:
                        raise RuntimeError("Failed to stop the configured stream for the engine experiment")
                    with self._lock:
                        self._stream_control = "paused"
                    deadline = time.monotonic() + pause_timeout
                    while True:
                        try:
                            self._idle_workers()
                            break
                        except RuntimeError:
                            if time.monotonic() >= deadline:
                                raise
                            time.sleep(self._config.sample_interval_seconds)
            for name, engine, script in (("pandas", self._pandas, _PANDAS_SCRIPT), ("spark", self._spark, _SPARK_SCRIPT)):
                workers = self._idle_workers() if name == "spark" else []
                args = [sys.executable, "-c", script, *(str(path) for path in self._data_paths())]
                if name == "spark":
                    args.extend((self._spark_master, json.dumps(asdict(self._config))))
                env = {**os.environ, "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1", "MALLOC_ARENA_MAX": "2"}
                env["PYSPARK_SUBMIT_ARGS"] = f"--driver-memory {self._config.spark_driver_memory} pyspark-shell"
                started = time.monotonic()
                with self._lock:
                    engine.status = "running"
                process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env, start_new_session=True)
                reader = threading.Thread(target=self._read_output, args=(engine, process), daemon=True)
                reader.start()
                failure = None
                try:
                    while process.poll() is None:
                        resident = _proc_tree_rss_mib(process.pid)
                        if resident is None:
                            if process.poll() is not None:
                                break
                            raise RuntimeError("Driver memory telemetry is unavailable")
                        worker_rss = _worker_anon_rss_mib(workers)
                        total = resident + worker_rss
                        elapsed = time.monotonic() - started
                        with self._lock:
                            engine.current_rss_mib = total
                            engine.peak_rss_mib = max(engine.peak_rss_mib or 0.0, total)
                            engine.elapsed_seconds = elapsed
                            if name == "spark":
                                engine.driver_rss_mib = resident
                                engine.executor_rss_mib = worker_rss
                        if total > self._config.memory_limit_mib:
                            raise RuntimeError(f"Sampled RSS exceeded {self._config.memory_limit_mib} MiB budget")
                        if elapsed > self._config.timeout_seconds:
                            raise RuntimeError(f"Exceeded common {self._config.timeout_seconds}s deadline")
                        time.sleep(self._config.sample_interval_seconds)
                except Exception as exc:
                    failure = str(exc)
                    if process.poll() is None:
                        try:
                            os.killpg(process.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass  # The process can exit between poll and signal.
                exit_code = process.wait()
                reader.join(timeout=5)
                with self._lock:
                    engine.exit_code = exit_code
                    engine.elapsed_seconds = time.monotonic() - started
                    complete = exit_code == 0 and engine.result is not None and failure is None
                    engine.status = "completed" if complete else "crashed"
                    engine.summary = "Completed with aggregate reconciliation data" if complete else failure or f"Exit {exit_code}; no valid aggregate result"
        except Exception as exc:
            with self._lock:
                for engine in (self._pandas, self._spark):
                    if engine.status in {"queued", "running"}:
                        engine.status = "crashed"
                        engine.summary = str(exc)
        finally:
            if self._resume_container_id is not None:
                try:
                    status, _ = docker_api_request(_DOCKER_SOCKET, "POST", f"/containers/{self._resume_container_id}/start", timeout=15)
                    if status not in {204, 304}:
                        raise RuntimeError("Stream restart was not acknowledged")
                    status, info = docker_api_request(_DOCKER_SOCKET, "GET", f"/containers/{self._resume_container_id}/json")
                    if status != 200 or info["State"]["Running"] is not True:
                        raise RuntimeError("Stream container did not resume")
                    with self._lock:
                        self._stream_control = "resumed"
                except Exception:
                    with self._lock:
                        self._stream_control = "resume_failed"
                        self._lifecycle_error = "The owned stream container could not be resumed; inspect its logs and restart it before further streaming experiments"
                finally:
                    self._resume_container_id = None
            with self._lock:
                self._running = False
