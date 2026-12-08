"""In-cluster B4 acceptance probes for one already completed B3 run."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import sys
import time
from typing import Any

from src.common.mongo import mongo_client
from src.common.runtime import sha256_json
from src.common.spark import stop_spark_safely

from .common import REQUIRED_HEADERS, als_model_version, graph_version, redact_secrets, source_manifest_digest
from .config import get_checkpoint_recovery_duration
from .pipeline_task import RUNTIME_ROOT, TaskError, runtime_values, write_json


def _check(name: str, evidence: Any) -> dict[str, Any]:
    return {"name": name, "status": "passed", "evidence_sha256": sha256_json(evidence)}


def _load_step(name: str) -> dict[str, Any]:
    path = RUNTIME_ROOT / "evidence" / "steps" / f"{name}.json"
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TaskError(f"required B3 {name} step receipt is unavailable") from exc
    if value.get("step") != name or value.get("status") != "completed":
        raise TaskError(f"required B3 {name} step did not complete")
    return value


def _check_input_provenance(run_id: str, mode: str) -> dict[str, Any]:
    source = json.loads((RUNTIME_ROOT / "evidence" / "source-receipt.json").read_text(encoding="utf-8"))
    input_step = _load_step("input").get("receipt", {})
    module1_step = _load_step("module1").get("receipt", {})
    files, digest = source.get("files"), source.get("manifest_sha256")
    expected_scope = "synthetic_fixture" if mode == "fixture" else "full_data_input"
    if (
        source.get("run_id") != run_id or source.get("scope") != expected_scope
        or not isinstance(files, dict) or set(files) != set(REQUIRED_HEADERS)
        or digest != source_manifest_digest(files)
        or input_step.get("source_manifest_sha256") != digest or module1_step.get("source_manifest_sha256") != digest
    ):
        raise TaskError("B4 six-file source receipt does not reconcile with Module 1")
    if mode == "full" and digest != os.environ.get("PIPELINE_SOURCE_RECEIPT_SHA256"):
        raise TaskError("B4 full-data source receipt differs from preflight evidence")
    fixture = source.get("fixture")
    if mode == "fixture" and (
        not isinstance(fixture, dict) or fixture.get("scope") != "synthetic_fixture"
        or type(fixture.get("users")) is not int or fixture["users"] > 50
        or type(module1_step.get("generated_events")) is not int or module1_step["generated_events"] > 5000
    ):
        raise TaskError("B4 fixture exceeds declared user/event bound")
    return {"scope": expected_scope, "manifest_sha256": digest, "file_count": len(files), "fixture": fixture}


def _check_hdfs_readback(run_id: str) -> dict[str, Any]:
    import requests

    response = requests.get(
        f"http://namenode:9870/webhdfs/v1/instacart/{run_id}/curated/_sources.json",
        params={"op": "OPEN", "user.name": "k8spipeline"}, timeout=30,
    )
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict) or not payload:
        raise TaskError("HDFS curated source manifest is empty")
    for table, record in payload.items():
        if not isinstance(table, str) or not isinstance(record, dict) or type(record.get("rows")) is not int:
            raise TaskError("HDFS curated source manifest entry invalid")
    return {"tables": len(payload), "manifest_sha256": sha256_json(payload)}


def check_executor_benchmark(module2_receipt: dict[str, Any]) -> dict[str, Any]:
    benchmark = module2_receipt.get("executor_benchmark")
    if (
        not isinstance(benchmark, dict) or benchmark.get("status") != "passed"
        or benchmark.get("same_source_and_output_verified") is not True
    ):
        raise TaskError("Module 2 executor benchmark failed its gate")
    arms = benchmark.get("arms")
    if not isinstance(arms, list) or len(arms) != 2:
        raise TaskError("Module 2 executor benchmark must contain two arms")
    summaries = {
        arm.get("run_id", arm["environment"]["actual_master"]): {
            "actual_master": arm["environment"]["actual_master"],
            "source_sha256": arm["validation"]["source_receipt"]["source_sha256"],
            "input_rows": arm["workload"]["input_rows"],
            "input_bytes": arm["workload"]["input_bytes"],
            "median_seconds": arm["workload"]["median_seconds"],
        }
        for arm in arms
    }
    if benchmark.get("execution_mode") == "standalone":
        if benchmark.get("executor_configuration_comparison_verified") is not True or len(summaries) != 2:
            raise TaskError("Module 2 standalone executor benchmark failed comparison verification")
    elif {item["actual_master"] for item in summaries.values()} != {"local[1]", "local[2]"}:
        raise TaskError("Module 2 executor benchmark did not compare local[1] and local[2]")
    return {"scope": benchmark["execution_scope"], "arms": summaries, "executor_scaling_claimed": False}


def check_module2_experiments(module2_receipt: dict[str, Any]) -> dict[str, Any]:
    experiment = module2_receipt.get("module2_experiments") or {}
    path = Path(str(experiment.get("summary_path", "")))
    if path.is_symlink() or not path.is_file():
        raise TaskError("Module 2 performance summary is missing")
    summary = json.loads(path.read_text(encoding="utf-8"))
    if summary.get("status") != "passed" or not {"join_benchmark", "partition_pruning", "cache_benchmark"}.issubset(summary):
        raise TaskError("Module 2 performance summary incomplete")
    return {
        "summary_sha256": experiment.get("summary_sha256"),
        "source_sha256": experiment.get("source_sha256"),
        "join_medians_seconds": {k: summary["join_benchmark"][k]["median_seconds"] for k in ("sort_merge", "broadcast_hash")},
        "partition_medians_seconds": {k: summary["partition_pruning"][k]["median_seconds"] for k in ("full_scan", "date_filter", "partition_filter")},
        "cache_medians_seconds": {k: summary["cache_benchmark"][k]["median_seconds"] for k in ("uncached", "cached_reuse")},
    }


def controlled_trend_rows(
    product_ids: list[int],
    window_start: datetime,
    window_end: datetime,
    *,
    trend_leader_index: int,
    trend_weight_short: float,
) -> list[dict[str, Any]]:
    if (
        len(product_ids) != 2 or len(set(product_ids)) != 2
        or any(type(pid) is not int or pid <= 0 for pid in product_ids)
        or trend_leader_index not in (0, 1)
        or not math.isfinite(float(trend_weight_short))
        or window_start >= window_end
    ):
        raise TaskError("B4 controlled trend rows parameters invalid")
    return [
        {
            "window_start": window_start, "window_end": window_end, "product_id": pid,
            "purchase_count_30m": 1 if idx == trend_leader_index else 0,
            "purchase_count_120m": 1,
            "trend_score": float(trend_weight_short) if idx == trend_leader_index else 0.0,
            "trend_rank": 1 if idx == trend_leader_index else 2,
        }
        for idx, pid in enumerate(product_ids)
    ]


def check_kafka_round_trip(run_id: str) -> dict[str, Any]:
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
    from kafka.admin import KafkaAdminClient, NewTopic

    bootstrap = os.environ["PIPELINE_KAFKA_BOOTSTRAP"]
    topic = f"instacart-b4-{run_id}"
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=5000)
    try:
        if topic in set(admin.list_topics()):
            raise TaskError("B4 Kafka probe topic already exists")
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    finally:
        admin.close()

    marker = {"run_id": run_id, "probe": "kafka-round-trip", "created_at_utc": datetime.now(timezone.utc).isoformat()}
    producer = KafkaProducer(bootstrap_servers=bootstrap, value_serializer=lambda v: json.dumps(v).encode())
    try:
        producer.send(topic, key=run_id.encode(), value=marker).get(timeout=15)
        producer.flush(timeout=15)
    finally:
        producer.close(timeout=10)
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap, enable_auto_commit=False, request_timeout_ms=5000,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    observed = None
    try:
        part = TopicPartition(topic, 0)
        consumer.assign([part])
        consumer.seek(part, 0)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and observed is None:
            for records in consumer.poll(timeout_ms=1000).values():
                for rec in records:
                    observed = rec.value
                    break
                if observed is not None:
                    break
    finally:
        consumer.close()
    if observed != marker:
        raise TaskError("B4 Kafka marker did not round-trip")
    return {"topic": topic, "partition": 0, "marker_sha256": sha256_json(marker)}


def _check_checkpoint_recovery(run_id: str, config, spark) -> dict[str, Any]:
    from kafka import KafkaAdminClient
    from src.module3.demo import build_event
    from src.module3.kafka_utils import create_topic, produce_json_events, safe_topic_name
    from src.module3.stream import run_stream

    topic = safe_topic_name(f"{config.topic}-b4-checkpoint")
    checkpoint_root = Path("/run/checkpoints") / "module3" / "b4-recovery"
    if checkpoint_root.exists():
        raise TaskError("B4 checkpoint path already exists")
    admin = KafkaAdminClient(bootstrap_servers=config.bootstrap_servers, request_timeout_ms=5000)
    try:
        if topic in set(admin.list_topics()):
            raise TaskError("B4 checkpoint topic already exists")
    finally:
        admin.close()
    create_topic(config.bootstrap_servers, topic, partitions=1, reset=False)
    recovery_config = replace(config, topic=topic, trigger_interval="2 seconds", starting_offsets="earliest")
    checkpoint_id = f"b4-checkpoint-{run_id}"
    output_root = RUNTIME_ROOT / "results" / os.environ.get("POD_NAME", "acceptance") / "checkpoint-recovery"
    receipts = []
    for sequence in (1, 2):
        event = build_event(f"b4-checkpoint-{run_id}-{sequence}", 970000 + sequence, datetime(2030, 1, 1, 0, sequence * 5, tzinfo=timezone.utc))
        phase_output = output_root / f"phase-{sequence}"
        phase_output.mkdir(parents=True, exist_ok=False)
        receipt = run_stream(
            spark, recovery_config, phase_output, f"b4-checkpoint-{run_id}",
            duration_seconds=get_checkpoint_recovery_duration(), checkpoint_id=checkpoint_id,
            checkpoint_root=checkpoint_root,
            on_query_started=lambda _q, cur=event: {"published_events": produce_json_events(recovery_config.bootstrap_servers, topic, [cur])},
        )
        progress_records = [
            json.loads(line)
            for line in (phase_output / "streaming_progress.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        observed_rows = sum(int(item.get("numInputRows") or 0) for item in progress_records)
        if observed_rows < 1:
            raise TaskError(f"checkpoint recovery phase {sequence} consumed 0 rows")
        receipts.append({
            "query_id": str(receipt.get("query_id")),
            "checkpoint_id": receipt.get("checkpoint_id"),
            "checkpoint_location": receipt.get("checkpoint_location"),
            "num_input_rows": observed_rows,
        })
    if receipts[0]["query_id"] != receipts[1]["query_id"] or receipts[0]["checkpoint_location"] != receipts[1]["checkpoint_location"]:
        raise TaskError("Structured Streaming checkpoint identity changed across recovery")
    return {"phases": receipts, "checkpoint_id": checkpoint_id}


def _check_late_data_and_sink(run_id: str, config, spark) -> dict[str, Any]:
    from src.module3.demo import run_late_data_demo

    output = RUNTIME_ROOT / "results" / os.environ.get("POD_NAME", "acceptance") / "late-data"
    output.mkdir(parents=True, exist_ok=False)
    evidence = run_late_data_demo(
        spark, config, output, f"b4-late-{run_id}", duration_seconds=1,
        checkpoint_id=f"b4-late-{run_id}", reset_topic=False,
        checkpoint_root=Path("/run/checkpoints") / "module3" / "late-demo",
    )
    if evidence.get("conclusion") != {
        "within_watermark_accepted": True,
        "beyond_watermark_dropped": True,
        "duplicate_event_id_dropped": True,
        "poison_event_counted_invalid": True,
        "accepted_count": 2,
    }:
        raise TaskError("Module 3 late-data evidence did not satisfy contract")
    return {"evidence_sha256": hashlib.sha256((output / "late_data_evidence.json").read_bytes()).hexdigest(), "conclusion": evidence["conclusion"]}


def _check_mongo_idempotent(run_id: str) -> dict[str, Any]:
    uri, database = os.environ["MONGODB_URI"], os.environ["MODULE4D_MONGO_DATABASE"]
    identity = f"b4-idempotency-{run_id}"
    document = {"_id": identity, "run_id": run_id, "probe": "idempotent-upsert"}
    with mongo_client(uri) as client:
        col = client[database]["b4_acceptance_idempotency"]
        col.replace_one({"_id": identity}, document, upsert=True)
        col.replace_one({"_id": identity}, document, upsert=True)
        count = col.count_documents({"_id": identity})
        observed = col.find_one({"_id": identity})
    if count != 1 or observed != document:
        raise TaskError("MongoDB idempotency probe failed")
    return {"collection": "b4_acceptance_idempotency", "documents_after_repeat": count, "document_sha256": sha256_json(document)}


def _check_als_graph_readback(run_id: str) -> dict[str, Any]:
    uri, database = os.environ["MONGODB_URI"], os.environ["MODULE4D_MONGO_DATABASE"]
    model, graph = als_model_version(run_id), graph_version(run_id)
    with mongo_client(uri) as client:
        db = client[database]
        rec_count = db[os.environ.get("MODULE4_RECOMMENDATION_COLLECTION", "user_recommendations")].count_documents({"model_version": model})
        graph_count = db[os.environ.get("MODULE4_GRAPH_COLLECTION", "product_graph_metrics")].count_documents({"graph_version": graph})
    if rec_count <= 0 or graph_count <= 0:
        raise TaskError("ALS or graph snapshot missing from MongoDB")
    return {"model_version": model, "recommendation_documents": rec_count, "graph_version": graph, "graph_documents": graph_count}


def _check_hybrid_trend_sensitivity(spark) -> dict[str, Any]:
    from pyspark.sql.types import DoubleType, IntegerType, LongType, StructField, StructType, TimestampType
    import requests
    from src.module3.config import Config as StreamConfig
    from src.module3.trend_bundle import BUNDLE_COLLECTION_NAME, write_trend_bundles
    from src.module4.config import Config as Module4Config
    from src.module4.hybrid.config import HybridRankingConfig
    from src.module4.hybrid.data import capture_verified_user_sources
    from src.module4.hybrid.service import serve_hybrid_user
    from src.module4.hybrid.trend_reader import read_verified_trend_snapshot

    user_id = int(os.environ.get("PIPELINE_DEMO_USER_ID", "1"))
    uri, database = os.environ["MONGODB_URI"], os.environ["MODULE4D_MONGO_DATABASE"]
    source_namespace = os.environ.get("PIPELINE_TREND_NAMESPACE", "instacart-k8s-demo-v1")
    as_of = datetime.fromisoformat(os.environ["PIPELINE_AS_OF_EVENT_TIME"].replace("Z", "+00:00"))
    as_of = as_of.replace(microsecond=(as_of.microsecond // 1000) * 1000)
    spark_master = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
    module4_config = Module4Config(root=os.environ["PIPELINE_HDFS_URI"], master=spark_master, mongodb_uri=uri, mongo_database=database, recommendation_k=20)

    with mongo_client(uri) as client:
        trend_result = read_verified_trend_snapshot(
            client[database][BUNDLE_COLLECTION_NAME], source_namespace=source_namespace,
            as_of_event_time=as_of, processing_time_utc=datetime.now(timezone.utc),
        )
    if not trend_result.available or trend_result.window_start is None or trend_result.window_end is None:
        raise TaskError("B4 Hybrid probe cannot read verified trend snapshot")
    captured = capture_verified_user_sources(
        module4_config, user_id, prospective_trend_product_ids=[r.product_id for r in trend_result.trend_recommendations]
    )
    if len(captured.als_recommendations) < 2:
        raise TaskError("B4 Hybrid sensitivity needs at least two ALS candidates")
    ranking_config = HybridRankingConfig.from_pipeline_config()
    processing_time = datetime.now(timezone.utc).replace(microsecond=(datetime.now(timezone.utc).microsecond // 1000) * 1000)

    def read_api_snapshot() -> dict[str, Any]:
        resp = requests.get(f"http://module4d-api:8000/api/v1/recommendations/{user_id}", headers={"Cache-Control": "no-cache"}, timeout=15)
        resp.raise_for_status()
        payload = resp.json()
        if not payload.get("recommendations"):
            raise TaskError("B4 API returned empty recommendations")
        return payload

    baseline_pub = serve_hybrid_user(
        module4_config, user_id=user_id, source_namespace=source_namespace,
        as_of_event_time=as_of, ranking_config=ranking_config, processing_time_utc=processing_time,
    )
    before = read_api_snapshot()
    before_top = before["recommendations"][0]
    target_pid = before_top["product_id"]
    other_pid = next(r.product_id for r in captured.als_recommendations if r.product_id != target_pid)
    stream_config = StreamConfig.from_pipeline_config(
        root=os.environ["PIPELINE_HDFS_URI"], master=os.environ.get("SPARK_MASTER", "spark://spark-master:7077"), mongodb_uri=uri, mongo_database=database,
        mongo_top_k_per_window=20, publish_trend_bundles=True, trend_source_namespace=source_namespace,
        trend_source_scope="b4_controlled_trend_sensitivity",
    )
    changed_as_of = max(as_of, trend_result.window_end) + timedelta(milliseconds=1)
    changed_start = changed_as_of - (trend_result.window_end - trend_result.window_start)
    changed_rows = controlled_trend_rows(
        [target_pid, other_pid], changed_start, changed_as_of,
        trend_leader_index=1 if float(before_top["normalized_trend_score"]) > 0.5 else 0,
        trend_weight_short=stream_config.weight_short,
    )
    schema = StructType([
        StructField("window_start", TimestampType(), False), StructField("window_end", TimestampType(), False),
        StructField("product_id", LongType(), False), StructField("purchase_count_30m", LongType(), False),
        StructField("purchase_count_120m", LongType(), False), StructField("trend_score", DoubleType(), False),
        StructField("trend_rank", IntegerType(), False),
    ])
    with mongo_client(uri) as writer:
        write_trend_bundles(
            spark.createDataFrame(changed_rows, schema=schema), writer[database][BUNDLE_COLLECTION_NAME], stream_config,
            source_namespace=source_namespace, source_scope="b4_controlled_trend_sensitivity", published_at=processing_time, retention_seconds=86_400,
        )
    changed_pub = serve_hybrid_user(
        module4_config, user_id=user_id, source_namespace=source_namespace,
        as_of_event_time=changed_as_of, ranking_config=ranking_config, processing_time_utc=processing_time,
    )
    after = read_api_snapshot()
    after_top = after["recommendations"][0]
    if after["serving_version"] != changed_pub.serving_version or changed_pub.serving_version == baseline_pub.serving_version:
        raise TaskError("B4 API did not reflect later serving version")
    if before_top["product_id"] == after_top["product_id"] and abs(before_top["final_score"] - after_top["final_score"]) <= 1e-12:
        raise TaskError("published trend change did not alter ranking or score")
    return {"baseline_serving_version": baseline_pub.serving_version, "changed_serving_version": changed_pub.serving_version, "api_readback_verified": True}


def run() -> dict[str, Any]:
    values = runtime_values()
    mode = os.environ.get("PIPELINE_MODE", "")
    if mode not in {"fixture", "full"}:
        raise TaskError("B4 requires fixture or full mode")
    steps = {step: _load_step(step)["receipt"] for step in ("input", "module1", "module2", "module4", "replay", "hybrid")}

    from src.module3.config import Config as StreamConfig, session
    import requests

    config = StreamConfig.from_pipeline_config(
        root=values["PIPELINE_HDFS_URI"], master=os.environ.get("SPARK_MASTER", "spark://spark-master:7077"),
        bootstrap_servers=os.environ["PIPELINE_KAFKA_BOOTSTRAP"], topic=values["PIPELINE_TOPIC"],
        mongodb_uri=os.environ["MONGODB_URI"], mongo_database=os.environ["MODULE4D_MONGO_DATABASE"],
    )
    spark = session(config, RUNTIME_ROOT / "results" / "acceptance-eventlog")
    try:
        api_health = requests.get("http://module4d-api:8000/health", timeout=10).json()
        web_resp = requests.get("http://module4d-api:8000/", timeout=10)
        web_resp.raise_for_status()
        if "text/html" not in web_resp.headers.get("content-type", ""):
            raise TaskError("Web Control Room at / did not return HTML")
        details = {
            "input_provenance": _check_input_provenance(values["PIPELINE_RUN_ID"], mode),
            "hdfs_readback": _check_hdfs_readback(values["PIPELINE_RUN_ID"]),
            "kafka_delivery": check_kafka_round_trip(values["PIPELINE_RUN_ID"]),
            "spark_batch_outputs": {"module2_artifacts": len(steps["module2"].get("artifacts", []))},
            "spark_query_experiments": check_module2_experiments(steps["module2"]),
            "spark_executor_benchmark": check_executor_benchmark(steps["module2"]),
            "checkpoint_recovery": _check_checkpoint_recovery(values["PIPELINE_RUN_ID"], config, spark),
            "event_time_watermark_late_data": _check_late_data_and_sink(values["PIPELINE_RUN_ID"], config, spark),
            "mongo_idempotent_publication": _check_mongo_idempotent(values["PIPELINE_RUN_ID"]),
            "als_graph_readback": _check_als_graph_readback(values["PIPELINE_RUN_ID"]),
            "hybrid_trend_change": _check_hybrid_trend_sensitivity(spark),
            "api_web_smoke": {"api_health": api_health, "web_status": web_resp.status_code},
            "network_policy_denied_api_path": steps["module2"]["network_policy_denied_api_path"],
            "storage_provenance": {"hdfs_root": values["PIPELINE_HDFS_ROOT"]},
        }
    finally:
        stop_spark_safely(spark)

    receipt = {
        "schema_version": 1,
        "run_id": values["PIPELINE_RUN_ID"],
        "mode": mode,
        "status": "passed",
        "checks": [_check(name, details[name]) for name in sorted(details)],
    }
    write_json(RUNTIME_ROOT / "evidence" / f"acceptance-{values['PIPELINE_RUN_ID']}.json", receipt)
    return receipt


def main() -> int:
    try:
        receipt = run()
        print(json.dumps(receipt, sort_keys=True))
        return 0
    except Exception as exc:
        print(f"acceptance probe failed: {redact_secrets(str(exc))}", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
