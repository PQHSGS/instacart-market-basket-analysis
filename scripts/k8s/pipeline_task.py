"""Container-side Kubernetes pipeline job runner (step_input .. step_hybrid)."""

from __future__ import annotations

import argparse
from contextlib import redirect_stdout
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
from threading import Thread
import time
from typing import Any

from src.common.spark import stop_spark_safely

from .common import (
    TREND_SOURCE_NAMESPACE,
    als_model_version,
    demo_database,
    graph_version,
    inspect_input_directory,
    redact_secrets,
    validate_full_data_storage_budget,
    write_fixture,
    write_json_atomic,
)
from .config import (
    PIPELINE_CONFIG_DEFAULT,
    get_execution_config,
    get_models_config,
    get_step_timeout,
    get_streaming_config,
    get_synthesis_config,
)


WORKSPACE = Path("/workspace")
RUNTIME_ROOT = Path("/run/pipeline")
INPUT_ROOT = RUNTIME_ROOT / "input"


class TaskError(RuntimeError):
    """A container step failed without exposing command secrets."""


def _is_resume_allowed() -> bool:
    return str(get_execution_config()["resume_policy"]).strip().lower() == "enabled"


def _load_completed_receipt(
    receipt_path: Path,
    run_id: str,
    *,
    required_paths: tuple[Path, ...] = (),
    unwrap_receipt: bool = False,
) -> dict | None:
    if not _is_resume_allowed() or not receipt_path.is_file() or any(not p.is_file() for p in required_paths):
        return None
    try:
        cached = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(cached, dict):
        return None
    payload = cached.get("receipt", cached) if unwrap_receipt else cached
    if unwrap_receipt:
        if cached.get("status") != "completed":
            return None
    elif cached.get("run_id") != run_id or cached.get("status") != "completed":
        return None
    return payload if isinstance(payload, dict) else None


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_json_atomic(path, value, mode=0o600, replace=True)


def _artifact_inventory(root: Path) -> list[dict[str, Any]]:
    if not root.is_dir() or root.is_symlink():
        raise TaskError("pipeline output directory is missing or unsafe")
    artifacts = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise TaskError("pipeline output contains an unexpected symbolic link")
        if not path.is_file():
            continue
        digest = hashlib.sha256()
        size = 0
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
                size += len(block)
        artifacts.append({"path": path.relative_to(root).as_posix(), "bytes": size, "sha256": digest.hexdigest()})
    return artifacts


def _subprocess(command: list[str], *, env: dict[str, str], log_path: Path, timeout: int) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", encoding="utf-8") as log:
        process = subprocess.Popen(
            command, cwd=WORKSPACE, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, bufsize=1
        )

        def copy_output() -> None:
            assert process.stdout is not None
            for line in process.stdout:
                clean = redact_secrets(line.rstrip("\n"))
                log.write(clean + "\n")
                log.flush()
                print(clean, flush=True)

        reader = Thread(target=copy_output, name="pipeline-log-reader", daemon=True)
        reader.start()
        try:
            code = process.wait(timeout=max(1, timeout))
        except subprocess.TimeoutExpired as exc:
            process.kill()
            process.wait()
            reader.join(timeout=5)
            raise TaskError(f"{Path(command[0]).name} exceeded its {timeout}-second timeout") from exc
        except Exception:
            process.kill()
            process.wait()
            reader.join(timeout=5)
            raise
        reader.join(timeout=5)
        if reader.is_alive():
            raise TaskError("subprocess output reader did not close after process exit")
    if code != 0:
        raise TaskError(f"{Path(command[0]).name} exited with status {code}; sanitized output: {log_path}")


def runtime_values() -> dict[str, str]:
    required = ("PIPELINE_RUN_ID", "PIPELINE_MODE", "PIPELINE_HDFS_ROOT", "PIPELINE_HDFS_URI", "PIPELINE_TOPIC")
    values = {key: os.environ.get(key, "") for key in required}
    if not re.fullmatch(r"[0-9a-f]{12}", values["PIPELINE_RUN_ID"]):
        raise TaskError("PIPELINE_RUN_ID must be a 12-character hex run identity")
    if values["PIPELINE_MODE"] not in {"fixture", "full"}:
        raise TaskError("PIPELINE_MODE must be fixture or full")
    run_id = values["PIPELINE_RUN_ID"]
    if values["PIPELINE_HDFS_ROOT"] != f"/instacart/{run_id}":
        raise TaskError("pipeline HDFS root must match this run identity")
    if values["PIPELINE_HDFS_URI"] != f"hdfs://namenode:8020/instacart/{run_id}":
        raise TaskError("pipeline HDFS URI must target run-scoped NameNode path")
    if values["PIPELINE_TOPIC"] != f"instacart-purchase-events-{run_id}":
        raise TaskError("pipeline Kafka topic must match this run identity")
    if os.environ.get("PIPELINE_KAFKA_BOOTSTRAP") != "kafka:29092":
        raise TaskError("pipeline Kafka bootstrap must use the in-profile service")
    return values


def _result_root(module: str) -> Path:
    return RUNTIME_ROOT / "results" / module


def step_input() -> dict:
    values = runtime_values()
    receipt_path = RUNTIME_ROOT / "evidence" / "input-stage-receipt.json"
    source_path = RUNTIME_ROOT / "evidence" / "source-receipt.json"
    cached = _load_completed_receipt(receipt_path, values["PIPELINE_RUN_ID"], required_paths=(source_path,))
    if cached is not None:
        print(f"[RESUME] Reusing completed input receipt for {values['PIPELINE_RUN_ID']}", flush=True)
        return cached

    fixture_manifest = None
    if values["PIPELINE_MODE"] == "fixture":
        fixture_manifest = write_fixture(INPUT_ROOT)
    else:
        INPUT_ROOT.mkdir(parents=True, exist_ok=True)
        marker = INPUT_ROOT / ".upload-complete"
        deadline = time.monotonic() + 900
        while time.monotonic() < deadline and not marker.is_file():
            time.sleep(2)
        if not marker.is_file():
            raise TaskError("full-data input transfer did not complete within 900 seconds")
    input_manifest = inspect_input_directory(INPUT_ROOT)
    if values["PIPELINE_MODE"] == "full":
        validate_full_data_storage_budget(input_manifest["total_bytes"])
        expected_digest = os.environ.get("PIPELINE_SOURCE_RECEIPT_SHA256")
        if input_manifest["manifest_sha256"] != expected_digest:
            raise TaskError("uploaded six-file input does not match the source receipt")

    source_receipt = {
        "schema_version": 1,
        "run_id": values["PIPELINE_RUN_ID"],
        "scope": "synthetic_fixture" if values["PIPELINE_MODE"] == "fixture" else "full_data_input",
        "manifest_sha256": input_manifest["manifest_sha256"],
        "total_bytes": input_manifest["total_bytes"],
        "files": input_manifest["files"],
        "fixture": fixture_manifest,
    }
    write_json(source_path, source_receipt)
    receipt = {
        "schema_version": 1,
        "run_id": values["PIPELINE_RUN_ID"],
        "status": "completed",
        "source_manifest_sha256": input_manifest["manifest_sha256"],
        "source_receipt": str(source_path),
        "source_files": input_manifest["files"],
        "fixture_manifest": fixture_manifest,
    }
    write_json(receipt_path, receipt)
    return receipt


def step_module1() -> dict:
    values = runtime_values()
    input_manifest = inspect_input_directory(INPUT_ROOT)
    records = input_manifest["files"]
    manifest_digest = input_manifest["manifest_sha256"]
    if values["PIPELINE_MODE"] == "full" and manifest_digest != os.environ.get("PIPELINE_SOURCE_RECEIPT_SHA256"):
        raise TaskError("uploaded six-file input does not match the preflight source receipt")

    source_path = RUNTIME_ROOT / "evidence" / "source-receipt.json"
    source_receipt = json.loads(source_path.read_text(encoding="utf-8"))
    expected_scope = "synthetic_fixture" if values["PIPELINE_MODE"] == "fixture" else "full_data_input"
    if (
        source_receipt.get("run_id") != values["PIPELINE_RUN_ID"]
        or source_receipt.get("scope") != expected_scope
        or source_receipt.get("manifest_sha256") != manifest_digest
    ):
        raise TaskError("Module 1 source receipt does not match this run's six input files")

    work_root = RUNTIME_ROOT / "work" / f"module1-{values['PIPELINE_RUN_ID']}"
    clean_dir = work_root / "clean"
    feed_dir = work_root / "feed"
    receipt_path = RUNTIME_ROOT / "evidence" / f"module1-{values['PIPELINE_RUN_ID']}.json"

    cached = _load_completed_receipt(
        receipt_path, values["PIPELINE_RUN_ID"], required_paths=(feed_dir / "events.parquet",)
    )
    if cached is not None:
        return cached

    synthesis_cfg = get_synthesis_config()
    step_timeout = get_step_timeout("module1", values["PIPELINE_MODE"])
    env = dict(os.environ)
    _subprocess(
        [sys.executable, "-m", "src.module1.clean", "--data-dir", str(work_root), "--raw-dir", str(INPUT_ROOT), "--output-dir", str(clean_dir)],
        env=env, log_path=work_root / "clean.log", timeout=min(1800, step_timeout),
    )
    generate = [
        sys.executable, "-m", "src.module1.generate", "--data-dir", str(clean_dir), "--output-dir", str(feed_dir),
        "--scenario", synthesis_cfg["scenario"], "--scatter-weeks", str(synthesis_cfg["scatter_weeks"]), "--seed", str(synthesis_cfg["seed"]),
    ]
    if values["PIPELINE_MODE"] == "fixture" and synthesis_cfg.get("limit_users") is not None:
        generate += ["--limit-users", str(synthesis_cfg["limit_users"])]
    _subprocess(generate, env=env, log_path=work_root / "generate.log", timeout=min(1800, step_timeout))

    import pyarrow.parquet as pq

    event_count = pq.ParquetFile(feed_dir / "events.parquet").metadata.num_rows
    if values["PIPELINE_MODE"] == "fixture" and event_count > synthesis_cfg["limit_events"]:
        raise TaskError("generated fixture event count exceeds configured hard bound")
    _subprocess(
        [
            sys.executable, "-m", "src.module1.stage_hdfs", "--feed", str(feed_dir),
            "--webhdfs", os.environ.get("PIPELINE_WEBHDFS_URL", ""),
            "--hdfs-root", values["PIPELINE_HDFS_ROOT"],
            "--clean-dir", str(clean_dir), "--no-rewrite-datanode-to-localhost", "--user", "k8spipeline",
        ],
        env=env, log_path=work_root / "stage.log", timeout=step_timeout,
    )
    spark_master = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
    _subprocess(
        [
            sys.executable, "-m", "src.module1.lakehouse_ingest",
            "--root", values["PIPELINE_HDFS_URI"],
            "--master", spark_master,
            "--summary-out", str(work_root / "iceberg_commit.json"),
        ],
        env=env, log_path=work_root / "lakehouse_ingest.log", timeout=step_timeout,
    )
    receipt = {
        "schema_version": 1, "run_id": values["PIPELINE_RUN_ID"], "mode": values["PIPELINE_MODE"],
        "status": "completed", "source_manifest_sha256": manifest_digest,
        "source_receipt": str(source_path), "generated_events": event_count,
        "hdfs_root": values["PIPELINE_HDFS_ROOT"], "source_files": records,
        "fixture_manifest": source_receipt.get("fixture"),
        "synthetic_event_time_provenance": "Synthetic event time for replay simulation",
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    write_json(receipt_path, receipt)
    return receipt


def _verify_api_egress_is_blocked() -> dict[str, str]:
    host, port = "module4d-api", 8000
    try:
        socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise TaskError("pipeline-role API deny-path probe could not resolve in-profile API") from exc
    try:
        with socket.create_connection((host, port), timeout=3):
            raise TaskError("pipeline workload unexpectedly reached the API service")
    except OSError:
        return {"target": f"{host}:{port}", "connection": "blocked"}


def step_module2() -> dict:
    values = runtime_values()
    uri = os.environ.get("MONGODB_URI")
    if not uri:
        raise TaskError("Module 2 requires the dedicated Mongo publisher Secret")
    output = _result_root("module2")
    experiment_path = output / f"k8s-{values['PIPELINE_RUN_ID']}" / "summary.json"
    step_receipt_path = RUNTIME_ROOT / "evidence" / "steps" / "module2.json"
    cached = _load_completed_receipt(
        step_receipt_path, values["PIPELINE_RUN_ID"], required_paths=(experiment_path,), unwrap_receipt=True
    )
    if cached is not None:
        return cached

    step_timeout = get_step_timeout("module2", values["PIPELINE_MODE"])
    spark_master = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
    env = dict(os.environ, MODULE2_ROOT=values["PIPELINE_HDFS_URI"], SPARK_MASTER=spark_master, MONGODB_URI=uri)
    from src.common.runtime import config_section, read_yaml_mapping

    pipeline_cfg_path = Path(os.environ.get("IT4931_PIPELINE_CONFIG", PIPELINE_CONFIG_DEFAULT))
    min_support = (
        1
        if values["PIPELINE_MODE"] == "fixture"
        else int(config_section(read_yaml_mapping(pipeline_cfg_path), "analytics")["min_support"])
    )
    _subprocess(
        [sys.executable, "-m", "src.module2.cli", "all", "--root", values["PIPELINE_HDFS_URI"],
         "--master", spark_master, "--output", str(output), "--run-id", f"k8s-{values['PIPELINE_RUN_ID']}", "--min-support", str(min_support)],
        env=env, log_path=output / "orchestrator.log", timeout=step_timeout,
    )
    experiment_summary = json.loads(experiment_path.read_text(encoding="utf-8"))
    experiment_fields = {"join_benchmark", "partition_pruning", "cache_benchmark"}
    if experiment_summary.get("status") != "passed" or not experiment_fields.issubset(experiment_summary):
        raise TaskError("Module 2 did not complete all required join, partition, and cache experiments")
    experiment_receipt = {
        "status": "passed",
        "summary_path": str(experiment_path),
        "summary_sha256": hashlib.sha256(experiment_path.read_bytes()).hexdigest(),
        "experiments": sorted(experiment_fields),
        "source_sha256": experiment_summary.get("validation", {}).get("source_receipt", {}).get("source_sha256"),
    }

    from src.module2.executor_benchmark import build_plan, execute_plan

    benchmark_kwargs: dict[str, Any] = {
        "root": values["PIPELINE_HDFS_URI"], "output": output.parent, "run_id": f"executor-k8s-{values['PIPELINE_RUN_ID']}",
        "repetitions": 3, "warmups": 1, "shuffle_partitions": 8, "timeout_seconds": 1200,
    }
    if spark_master.startswith("spark://"):
        benchmark_kwargs.update(execution_mode="standalone", master=spark_master)
    benchmark_plan = build_plan(**benchmark_kwargs)
    benchmark_result = execute_plan(benchmark_plan)
    return {
        "status": "completed", "run_id": values["PIPELINE_RUN_ID"],
        "module2_output": str(output), "artifacts": _artifact_inventory(output),
        "module2_experiments": experiment_receipt,
        "network_policy_denied_api_path": _verify_api_egress_is_blocked(),
        "executor_benchmark": benchmark_result,
        "executor_benchmark_artifacts": _artifact_inventory(Path(benchmark_plan["output_directory"])),
    }


def step_module4() -> dict:
    values = runtime_values()
    uri = os.environ.get("MONGODB_URI")
    if not uri:
        raise TaskError("Module 4 requires the dedicated Mongo publisher Secret")
    output = _result_root("module4")
    step_receipt_path = RUNTIME_ROOT / "evidence" / "steps" / "module4.json"
    cached = _load_completed_receipt(
        step_receipt_path, values["PIPELINE_RUN_ID"], required_paths=(output / "orchestrator.log",), unwrap_receipt=True
    )
    if cached is not None:
        return cached

    models_cfg = get_models_config()
    als_cfg, graph_cfg = models_cfg["als"], models_cfg["graph"]
    spark_master = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
    args = [
        sys.executable, "-m", "src.module4.cli", "all", "--root", values["PIPELINE_HDFS_URI"],
        "--master", spark_master, "--output", str(output), "--run-id", f"k8s-{values['PIPELINE_RUN_ID']}",
        "--model-version", als_model_version(values["PIPELINE_RUN_ID"]),
        "--graph-version", graph_version(values["PIPELINE_RUN_ID"]),
        "--graph-min-edge-weight", str(graph_cfg["min_edge_weight"]),
        "--scope", "staged" if values["PIPELINE_MODE"] == "fixture" else "full_data",
        "--pilot-users", str(als_cfg["pilot_users"]), "--max-trials", str(als_cfg["max_trials"]),
    ]
    if values["PIPELINE_MODE"] == "full":
        args += ["--source-receipt", str(RUNTIME_ROOT / "evidence" / "source-receipt.json")]
    database = os.environ.get("MODULE4D_MONGO_DATABASE", "")
    if database != demo_database(values["PIPELINE_RUN_ID"]):
        raise TaskError("Module 4 requires the exact run-scoped Mongo database")
    env = dict(os.environ, MODULE4_ROOT=values["PIPELINE_HDFS_URI"], SPARK_MASTER=spark_master, MONGODB_URI=uri, MODULE4_MONGO_DATABASE=database)
    _subprocess(args, env=env, log_path=output / "orchestrator.log", timeout=get_step_timeout("module4", values["PIPELINE_MODE"]))
    return {"status": "completed", "run_id": values["PIPELINE_RUN_ID"], "module4_output": str(output), "artifacts": _artifact_inventory(output)}


def _ensure_topic(config) -> None:
    from kafka import KafkaAdminClient
    from kafka.admin import NewTopic
    from kafka.errors import TopicAlreadyExistsError

    streaming_cfg = get_streaming_config()
    expected_partitions = int(streaming_cfg.get("kafka_partitions", 4))
    last_error = None
    for attempt in range(12):
        admin = None
        try:
            admin = KafkaAdminClient(bootstrap_servers=config.bootstrap_servers, request_timeout_ms=5000)
            try:
                admin.create_topics([NewTopic(config.topic, num_partitions=expected_partitions, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
            topics = admin.describe_topics([config.topic])
            record = next((item for item in topics if item.get("name", item.get("topic")) == config.topic), None)
            if record is None or len(record.get("partitions", [])) != expected_partitions:
                raise TaskError(f"run-scoped Kafka topic must have {expected_partitions} partitions")
            return
        except TaskError:
            raise
        except Exception as exc:
            last_error = type(exc).__name__
            time.sleep(min(2 + attempt, 10))
        finally:
            if admin is not None:
                admin.close()
    raise TaskError(f"Kafka broker did not become ready ({last_error or 'unknown failure'})")


def step_replay() -> dict:
    values = runtime_values()
    from src.module3.config import Config as StreamConfig, session
    from src.module3.kafka_utils import validate_kafka, validate_mongo
    from src.module3.replay import ReplayCompletion, kafka_end_offsets, validate_replay_budget, validate_replay_completion
    from src.module3.stream import run_stream
    import pyarrow.parquet as pq

    uri = os.environ.get("MONGODB_URI")
    if not uri:
        raise TaskError("Module 3 requires the dedicated Mongo publisher Secret")
    output = _result_root("module3") / f"k8s-{values['PIPELINE_RUN_ID']}"
    receipt_path = output / "replay-receipt.json"
    cached = _load_completed_receipt(receipt_path, values["PIPELINE_RUN_ID"])
    if cached is not None:
        return cached

    output.mkdir(parents=True, exist_ok=True)
    output.chmod(0o700)
    candidates = sorted((RUNTIME_ROOT / "work").glob("*/feed/events.parquet"))
    if len(candidates) != 1:
        raise TaskError("Module 3 requires exactly one validated run-scoped Module 1 event feed")
    event_feed = candidates[0].parent
    expected_events = pq.ParquetFile(candidates[0]).metadata.num_rows

    streaming_cfg = get_streaming_config()
    mode = values["PIPELINE_MODE"]
    rate, duration = streaming_cfg[f"{mode}_rate"], streaming_cfg[f"{mode}_duration_seconds"]
    validate_replay_budget(expected_events, rate, duration)

    config = StreamConfig.from_pipeline_config(
        root=values["PIPELINE_HDFS_URI"],
        master=os.environ.get("SPARK_MASTER", "spark://spark-master:7077"),
        bootstrap_servers=os.environ.get("PIPELINE_KAFKA_BOOTSTRAP", ""),
        topic=values["PIPELINE_TOPIC"],
        starting_offsets="earliest",
        fail_on_data_loss=True,
        max_offsets_per_trigger=streaming_cfg["full_max_offsets_per_trigger"] if mode == "full" else None,
        mongodb_uri=uri,
        mongo_database=os.environ.get("MODULE4D_MONGO_DATABASE", ""),
        mongo_top_k_per_window=streaming_cfg["mongo_top_k"],
        publish_trend_bundles=True,
        trend_source_namespace=os.environ.get("PIPELINE_TREND_NAMESPACE", TREND_SOURCE_NAMESPACE),
        trend_source_scope="synthetic_fixture" if mode == "fixture" else "full_data_input",
    )
    _ensure_topic(config)
    start_offsets = kafka_end_offsets(config.bootstrap_servers, config.topic)
    if any(value != 0 for value in start_offsets.values()):
        raise TaskError("replay requires a fresh empty topic")
    if validate_kafka(config).get("ok") is not True or validate_mongo(config).get("ok") is not True:
        raise TaskError("Kafka or Mongo readiness check failed")

    producer_receipt = output / "producer-receipt.json"
    producer_log = output / "producer.log"
    producer_command = [
        sys.executable, "-m", "src.module1.producer", "--feed", str(event_feed),
        "--bootstrap", config.bootstrap_servers, "--topic", config.topic,
        "--target-events-per-second", str(rate), "--receipt", str(producer_receipt),
    ]
    with producer_log.open("w", encoding="utf-8") as handle:
        producer = None
        spark = None
        try:
            spark = session(config, output / "eventlog")

            def start_replay(_query):
                nonlocal producer
                producer = subprocess.Popen(
                    producer_command, cwd=WORKSPACE, env=dict(os.environ), stdout=handle, stderr=subprocess.STDOUT, text=True
                )
                return {"producer_pid": producer.pid, "start": "after-Structured-Streaming-query-start"}

            completion = ReplayCompletion(
                expected_events=expected_events, topic=config.topic, start_offsets=start_offsets,
                producer=lambda: producer, receipt_path=producer_receipt,
                end_offsets=lambda: kafka_end_offsets(config.bootstrap_servers, config.topic),
            )
            stream_receipt = run_stream(
                spark, config, output, f"k8s-{values['PIPELINE_RUN_ID']}",
                duration_seconds=duration, checkpoint_id=f"k8s-{values['PIPELINE_RUN_ID']}",
                checkpoint_root=Path("/run/checkpoints") / "module3", on_query_started=start_replay, until_complete=completion,
            )
            if stream_receipt.get("interrupted") is True or producer is None:
                raise TaskError("Structured Streaming replay ended incomplete or failed to start producer")
            if producer.wait(timeout=1) != 0 or not producer_receipt.is_file():
                raise TaskError("Kafka event producer failed")
        except Exception:
            if producer is not None and producer.poll() is None:
                producer.terminate()
                try:
                    producer.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    producer.kill()
                    producer.wait()
            raise
        finally:
            if spark is not None:
                stop_spark_safely(spark)

    replay_values = json.loads(producer_receipt.read_text(encoding="utf-8"))
    validate_replay_completion(stream_receipt.get("completion", {}))
    if replay_values.get("failed_events") != 0 or replay_values.get("acked_events", 0) != replay_values.get("attempted_events"):
        raise TaskError("Kafka producer acknowledgement receipt does not reconcile all attempted events")
    receipt = {
        "status": "completed", "run_id": values["PIPELINE_RUN_ID"], "topic": config.topic,
        "checkpoint": stream_receipt.get("checkpoint_location"), "checkpoint_id": stream_receipt.get("checkpoint_id"),
        "producer_receipt": str(producer_receipt), "producer": replay_values,
        "last_progress": stream_receipt.get("last_progress"), "completion": stream_receipt["completion"],
        "synthetic_event_time_provenance": "Synthetic event time for replay simulation",
    }
    write_json(receipt_path, receipt)
    return receipt


def step_hybrid() -> dict:
    values = runtime_values()
    user_id = os.environ.get("PIPELINE_DEMO_USER_ID", "1")
    if not re.fullmatch(r"[1-9][0-9]*", user_id):
        raise TaskError("PIPELINE_DEMO_USER_ID must be a positive integer")
    as_of = os.environ.get("PIPELINE_AS_OF_EVENT_TIME", "")
    parsed_as_of = datetime.fromisoformat(as_of.replace("Z", "+00:00"))
    if parsed_as_of.tzinfo is None or parsed_as_of.utcoffset() != timezone.utc.utcoffset(parsed_as_of):
        raise TaskError("PIPELINE_AS_OF_EVENT_TIME must use UTC")

    output_path = _result_root("hybrid") / "hybrid-receipt.json"
    if _is_resume_allowed() and output_path.is_file():
        try:
            cached = json.loads(output_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            cached = None
        if isinstance(cached, dict) and cached.get("run_id") == values["PIPELINE_RUN_ID"]:
            return cached

    from src.module4.hybrid.cli import main as hybrid_main

    output_path.parent.mkdir(parents=True, exist_ok=True)
    uri = os.environ.get("MONGODB_URI")
    if not uri:
        raise TaskError("Hybrid publication requires the dedicated Mongo publisher Secret")

    capture = io.StringIO()
    with redirect_stdout(capture):
        code = hybrid_main([
            "serve-user", "--user-id", user_id,
            "--source-namespace", os.environ.get("PIPELINE_TREND_NAMESPACE", TREND_SOURCE_NAMESPACE),
            "--as-of-event-time", as_of, "--mongodb-uri", uri,
            "--mongo-database", os.environ.get("MODULE4D_MONGO_DATABASE", ""),
        ])
    if code != 0:
        raise TaskError("Hybrid publication failed")
    receipt = {"run_id": values["PIPELINE_RUN_ID"], "as_of_event_time": as_of, **json.loads(capture.getvalue())}
    write_json(output_path, receipt)
    return receipt


STEPS = {
    "input": step_input,
    "module1": step_module1,
    "module2": step_module2,
    "module4": step_module4,
    "replay": step_replay,
    "hybrid": step_hybrid,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=tuple(STEPS))
    arguments = parser.parse_args(argv)
    try:
        result = STEPS[arguments.step]()
        step_receipt = {"schema_version": 1, "step": arguments.step, "status": "completed", "receipt": result}
        write_json(RUNTIME_ROOT / "evidence" / "steps" / f"{arguments.step}.json", step_receipt)
        print(json.dumps(step_receipt, default=str, sort_keys=True))
        return 0
    except TaskError as exc:
        print(f"pipeline step failed: {redact_secrets(str(exc))}", file=sys.stderr, flush=True)
        return 2
    except Exception as exc:
        print(f"pipeline step failed ({type(exc).__name__}); sensitive details redacted", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
