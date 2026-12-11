"""Equivalent-work and resource-accounting checks for the systems experiment."""

from dataclasses import asdict
import io
import json
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

from src.module4.dashboard import engine_benchmark as benchmark


def _inputs(tmp_path):
    import pandas as pd

    clean = tmp_path / "data/clean"
    clean.mkdir(parents=True)
    pd.DataFrame({"order_id": [1, 2, 3], "user_id": [200001, 200001, 206209]}, dtype="int32").to_parquet(clean / "orders.parquet")
    prior = pd.DataFrame({"order_id": [1, 1, 2, 3], "product_id": [49688, 1, 49688, 49688]}, dtype="int32")
    prior["reordered"] = [True, False, True, False]
    prior.to_parquet(clean / "order_products__prior.parquet")
    return clean


@pytest.mark.integration
def test_engines_materialize_the_same_aggregates_with_wide_integer_arithmetic(tmp_path):
    pytest.importorskip("pyspark")
    clean = _inputs(tmp_path)
    cfg = benchmark.BenchmarkConfig.load()
    args = [str(clean / "order_products__prior.parquet"), str(clean / "orders.parquet")]
    results = []
    for script, extra in ((benchmark._PANDAS_SCRIPT, []), (benchmark._SPARK_SCRIPT, ["local[2]", json.dumps(asdict(cfg))])):
        proc = subprocess.run([sys.executable, "-c", script, *args, *extra], capture_output=True, text=True, timeout=120)
        assert proc.returncode == 0, proc.stderr
        results.append(json.loads(next(line[7:] for line in proc.stdout.splitlines() if line.startswith("RESULT "))))
    expected = {
        "groups": 3, "purchases": 4, "reorders": 2,
        "user_purchase_sum": 200001 * 3 + 206209,
        "product_purchase_sum": 49688 * 3 + 1,
        "pair_purchase_sum": 200001 * 49688 * 2 + 200001 + 206209 * 49688,
    }
    assert results == [expected, expected]


@pytest.mark.skipif(not Path("/proc/self/status").is_file(), reason="Linux process groups and RSS required")
def test_memory_budget_is_enforced_for_both_engines(tmp_path, monkeypatch):
    _inputs(tmp_path)
    monkeypatch.setattr(benchmark, "_PANDAS_SCRIPT", "import time; time.sleep(30)")
    monkeypatch.setattr(benchmark, "_SPARK_SCRIPT", "import time; time.sleep(30)")
    monkeypatch.setattr(benchmark, "_proc_tree_rss_mib", lambda pid: 4096.0)
    runner = benchmark.EngineBenchmarkRunner(tmp_path)
    runner.start()
    deadline = time.monotonic() + 10
    while runner.snapshot()["running"] and time.monotonic() < deadline:
        time.sleep(0.02)
    snapshot = runner.snapshot()
    assert snapshot["running"] is False
    assert snapshot["results_reconciled"] is None
    for engine in (snapshot["pandas"], snapshot["spark"]):
        assert engine["status"] == "crashed"
        assert engine["peak_rss_mib"] == 4096.0
        assert "Sampled RSS exceeded" in engine["summary"]


def test_active_spark_applications_reject_contaminated_benchmarks(tmp_path, monkeypatch):
    runner = benchmark.EngineBenchmarkRunner(tmp_path, spark_master="spark://master:7077")
    monkeypatch.setattr(benchmark, "query_spark_master_json", lambda url: {"activeapps": [{"name": "streaming"}]})
    with pytest.raises(RuntimeError, match="Stop active Spark applications"):
        runner._idle_workers()


def test_missing_worker_memory_is_not_reported_as_zero(monkeypatch):
    monkeypatch.setattr(benchmark, "docker_api_request", lambda *args, **kwargs: (200, {"memory_stats": {"stats": {}}}))
    with pytest.raises(RuntimeError, match="RSS is unavailable"):
        benchmark._worker_anon_rss_mib(["worker"])


@pytest.mark.parametrize("invalid", [True, -1, 1.5])
def test_invalid_result_cannot_enable_comparison(tmp_path, invalid):
    runner = benchmark.EngineBenchmarkRunner(tmp_path)
    result = dict.fromkeys(benchmark._RESULT_FIELDS, 1)
    result["groups"] = invalid
    state = benchmark._EngineState()
    runner._read_output(state, SimpleNamespace(stdout=io.StringIO("RESULT " + json.dumps(result))))
    assert state.result is None


def test_comparison_reports_mismatch_and_unobserved_memory(tmp_path):
    runner = benchmark.EngineBenchmarkRunner(tmp_path)
    snapshot = runner.snapshot()
    assert snapshot["pandas"]["peak_rss_mib"] is None
    runner._pandas = benchmark._EngineState(status="completed", result={"groups": 2})
    runner._spark = benchmark._EngineState(status="completed", result={"groups": 3})
    assert runner.snapshot()["results_reconciled"] is False


@pytest.mark.skipif(not Path("/proc/self/status").is_file(), reason="Linux subprocess lifecycle required")
@pytest.mark.parametrize("restart_status", [204, 500])
def test_stream_cleanup_runs_after_failed_engine_jobs(tmp_path, monkeypatch, restart_status):
    calls = []

    def docker_request(socket_path, method, path, **kwargs):
        calls.append((method, path))
        if method == "GET":
            return 200, {"Id": "owned-stream", "Config": {"Labels": {"com.docker.compose.service": "module3"}}, "State": {"Running": True}}
        return (restart_status if path.endswith("/start") else 204), None

    monkeypatch.setattr(benchmark, "docker_api_request", docker_request)
    monkeypatch.setattr(benchmark, "_PANDAS_SCRIPT", "raise RuntimeError('test capacity failure')")
    monkeypatch.setattr(benchmark, "_SPARK_SCRIPT", "raise RuntimeError('test capacity failure')")
    runner = benchmark.EngineBenchmarkRunner(tmp_path, stream_container="configured-stream")
    monkeypatch.setattr(runner, "_idle_workers", lambda: [])
    runner._run()
    assert ("POST", "/containers/owned-stream/stop?t=30") in calls
    assert ("POST", "/containers/owned-stream/start") in calls
    state = runner.snapshot()
    assert state["running"] is False
    assert state["pandas"]["status"] == state["spark"]["status"] == "crashed"
    assert state["stream_control"] == ("resumed" if restart_status == 204 else "resume_failed")
    assert bool(state["lifecycle_error"]) is (restart_status != 204)
