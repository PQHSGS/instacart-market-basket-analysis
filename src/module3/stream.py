"""Stream runner: Kafka -> trending -> foreachBatch MongoDB upsert.

Designed for the `run` and `late-demo` CLI subcommands and reused by benchmark
orchestration with finite durations.
"""

from collections import deque
from dataclasses import asdict
from datetime import datetime, timezone
import json
from pathlib import Path
import signal
from threading import Event
import time

from ..common.mongo import mongo_client
from ..common.runtime import safe_error_text
from .config import Config
from .dlq import extract_kafka_offset_ranges, route_poison_to_dlq
from .parse import from_kafka
from .sink_mongo import ensure_indexes as ensure_sink_indexes, write_mongo
from .trend_bundle import (
    BUNDLE_COLLECTION_NAME,
    ensure_bundle_indexes,
    write_trend_bundles,
)
from .trending import build_window_counts, rank_trending_batch, select_top_k
from .metrics import (
    _extract_state_and_quality,
    build_snapshot,
    publish_snapshot,
    summarize_ingestion_to_output,
)
from .replay import wait_for_replay
from .progress_log import (
    PROGRESS_LOG_NAME,
    CompletedBatchPublisher,
    ensure_checkpoint,
    progress_logger as _progress_logger,
)
CHECKPOINT_STATE_VERSION = "ingestion-latency"


def _publish_finalized_batch(
    batch_df, batch_id, config: Config, *, ensure_indexes_on_write: bool = True
) -> dict:
    """Publish finalized Top-K rows, then optional immutable window bundles."""
    ranked = rank_trending_batch(batch_df, config)
    top_k = select_top_k(ranked, config).persist()
    try:
        if not config.publish_trend_bundles:
            result = write_mongo(
                top_k,
                batch_id,
                config,
                ensure_indexes_on_write=ensure_indexes_on_write,
            )
            result["sink_write_duration_ms"] = result.get("duration_ms")
            timestamp_stats = result.pop(
                "ingestion_timestamp_stats", {"count": 0, "sum": 0, "min": None, "max": None}
            )
        else:
            with mongo_client(config.mongodb_uri) as client:
                # Keep the established row sink first. If it raises, bundles are not attempted.
                result = write_mongo(
                    top_k,
                    batch_id,
                    config,
                    client=client,
                    ensure_indexes_on_write=ensure_indexes_on_write,
                )
                result["sink_write_duration_ms"] = result.get("duration_ms")
                timestamp_stats = result.pop(
                    "ingestion_timestamp_stats", {"count": 0, "sum": 0, "min": None, "max": None}
                )
                started = time.perf_counter()
                collection = client[config.mongo_database][BUNDLE_COLLECTION_NAME]
                bundle_report = write_trend_bundles(
                    top_k,
                    collection,
                    config,
                    source_namespace=config.trend_source_namespace,
                    source_scope=config.trend_source_scope,
                    retention_seconds=config.ttl_seconds,
                    ensure_indexes_on_write=ensure_indexes_on_write,
                )
                result["trend_bundles"] = {
                    "collection": BUNDLE_COLLECTION_NAME,
                    "source_namespace": config.trend_source_namespace,
                    "source_scope": config.trend_source_scope,
                    **asdict(bundle_report),
                    "publication_duration_ms": round((time.perf_counter() - started) * 1000, 3),
                }
        result["ingestion_to_output_latency"] = summarize_ingestion_to_output(
            timestamp_stats, time.time_ns() // 1_000_000
        )
        return result
    finally:
        top_k.unpersist()


def _foreach_batch(
    batch_df,
    batch_id,
    config: Config,
    sink_log: Path,
    *,
    ensure_indexes_on_write: bool = True,
) -> dict:
    """Log only after every enabled publisher has completed successfully."""
    result = _publish_finalized_batch(
        batch_df, batch_id, config, ensure_indexes_on_write=ensure_indexes_on_write
    )
    with sink_log.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(result, default=str, sort_keys=True) + "\n")
    return result



def run_stream(
    spark,
    config: Config,
    output_dir: Path,
    run_id: str,
    duration_seconds: int | None = None,
    checkpoint_id: str | None = None,
    checkpoint_root: Path | None = None,
    on_query_started=None,
    until_complete=None,
) -> dict:
    """Run until the duration expires, or indefinitely until interrupted."""
    events = from_kafka(spark, config)
    counts = build_window_counts(events, config)
    checkpoint_identity = checkpoint_id or run_id
    checkpoint = ensure_checkpoint(
        output_dir.parent,
        checkpoint_identity,
        checkpoint_root=checkpoint_root,
        state_version=CHECKPOINT_STATE_VERSION,
    )
    sink_log = output_dir / "sink_batches.jsonl"
    metrics_errors = []
    stop_event = Event()
    session_totals = {
        "input_rows": 0,
        "valid_records": 0,
        "invalid_records": 0,
        "dlq_events": 0,
        "dedup_dropped_rows": 0,
        "watermark_dropped_rows": 0,
        "finalized_rows": 0,
        "bundles_created": 0,
    }
    recent_batches: deque[dict] = deque(maxlen=24)
    dlq_recent_samples: deque[dict] = deque(maxlen=5)
    stream_policy = {
        "window_short": config.window_short,
        "window_long": config.window_long,
        "slide": config.slide,
        "watermark": config.watermark,
        "trigger_interval": config.trigger_interval or "continuous",
    }

    def _publish_progress(progress, sink_result):
        extracted = _extract_state_and_quality(progress)
        input_rows = int(progress["numInputRows"])
        finalized_rows = max(0, int(sink_result.get("finalized_rows") or 0))
        bundles_created = max(0, int(sink_result.get("bundles_created") or 0))
        dlq_sent = 0
        if extracted["invalid_records"] > 0:
            start_offsets, end_offsets = extract_kafka_offset_ranges(progress, config.topic)
            if end_offsets:
                dlq_sent, samples = route_poison_to_dlq(
                    config.bootstrap_servers,
                    config.topic,
                    config.dlq_topic,
                    start_offsets,
                    end_offsets,
                )
                dlq_recent_samples.extend(samples)
        session_totals["input_rows"] += input_rows
        session_totals["valid_records"] += extracted["valid_records"]
        session_totals["invalid_records"] += extracted["invalid_records"]
        session_totals["dlq_events"] += dlq_sent
        session_totals["dedup_dropped_rows"] += extracted["dedup_dropped_rows"]
        session_totals["watermark_dropped_rows"] += extracted["watermark_dropped_rows"]
        session_totals["finalized_rows"] += finalized_rows
        session_totals["bundles_created"] += bundles_created
        if input_rows > 0 or finalized_rows > 0:
            input_rate = progress.get("inputRowsPerSecond")
            proc_rate = progress.get("processedRowsPerSecond")
            recent_batches.append(
                {
                    "batch_id": progress["batchId"],
                    "input_rows": input_rows,
                    "input_rate": round(float(input_rate), 2) if isinstance(input_rate, (int, float)) else 0.0,
                    "proc_rate": round(float(proc_rate), 2) if isinstance(proc_rate, (int, float)) else 0.0,
                    "trigger_ms": extracted["trigger_execution_ms"],
                    "dedup_dropped": extracted["dedup_dropped_rows"],
                    "watermark_dropped": extracted["watermark_dropped_rows"],
                    "state_rows_total": extracted["state_rows_total"],
                    "state_rows_removed": extracted["state_rows_removed"],
                    "finalized_rows": finalized_rows,
                    "ts": datetime.now(timezone.utc).isoformat(),
                }
            )
        document = build_snapshot(
            progress,
            sink_result,
            source_namespace=config.trend_source_namespace,
            source_scope=config.trend_source_scope,
            run_id=run_id,
            policy=stream_policy,
            session_totals=session_totals,
            recent_batches=list(recent_batches),
            dlq_events=dlq_sent,
            dlq_recent_samples=list(dlq_recent_samples),
        )
        publish_snapshot(config, document)

    progress_publisher = (
        CompletedBatchPublisher(_publish_progress)
        if config.publish_trend_bundles
        else None
    )

    with mongo_client(config.mongodb_uri) as startup_client:
        db = startup_client[config.mongo_database]
        ensure_sink_indexes(db[config.mongo_collection], config.ttl_seconds)
        if config.publish_trend_bundles:
            ensure_bundle_indexes(db[BUNDLE_COLLECTION_NAME], config.ttl_seconds)

    def _foreach(batch_df, batch_id):
        try:
            result = _foreach_batch(
                batch_df,
                batch_id,
                config,
                sink_log,
                ensure_indexes_on_write=False,
            )
        except Exception as exc:
            # Spark formats callback exceptions before the CLI can catch them.
            raise RuntimeError(safe_error_text(exc)) from None
        if progress_publisher is not None:
            progress_publisher.record_sink_result(
                batch_id,
                {
                    "batch_id": batch_id,
                    "finalized_rows": int(result.get("rows") or 0),
                    "bundles_created": int((result.get("trend_bundles") or {}).get("bundles_created") or 0),
                    "ingestion_to_output_latency": result["ingestion_to_output_latency"],
                },
            )

    writer = (
        counts.writeStream
        # Append emits only finalized windows. This guarantees foreachBatch sees
        # every product for a window_end together for complete normalization.
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .foreachBatch(_foreach)
        .queryName("instacart-realtime-trending")
    )
    if config.trigger_interval:
        writer = writer.trigger(processingTime=config.trigger_interval)
    query = writer.start()
    started_monotonic = time.monotonic()

    info = {
        "query_id": query.id,
        "query_name": query.name,
        "checkpoint_location": checkpoint,
        "checkpoint_id": checkpoint_identity,
        "checkpoint_state_version": CHECKPOINT_STATE_VERSION,
        "trigger_interval": config.trigger_interval,
        "window_short": config.window_short,
        "window_long": config.window_long,
        "slide": config.slide,
        "watermark": config.watermark,
        "topic": config.topic,
        "serving_semantics": "finalized-event-time-windows",
        "mongo_top_k_per_window": config.mongo_top_k_per_window,
        "ttl_seconds": config.ttl_seconds,
        "progress_log": str(output_dir / PROGRESS_LOG_NAME),
        "sink_log": str(sink_log),
    }

    logger_thread = _progress_logger(
        query,
        output_dir,
        stop_event,
        progress_publisher,
        metrics_errors,
        on_error=progress_publisher.fail if progress_publisher is not None else None,
    )
    logger_thread.start()

    def _raise_metrics_error():
        if metrics_errors:
            raise RuntimeError(
                f"stream progress/metrics publication failed: {metrics_errors[0]}"
            )

    previous_sigterm = None
    try:
        def _handle_sigterm(_signum, _frame):
            raise KeyboardInterrupt("SIGTERM received")

        previous_sigterm = signal.signal(signal.SIGTERM, _handle_sigterm)
    except ValueError:
        previous_sigterm = None

    try:
        if on_query_started is not None:
            info["orchestration"] = on_query_started(query)
        if until_complete is not None:
            if duration_seconds is None or duration_seconds <= 0:
                raise ValueError("completion-driven streaming requires a positive hard deadline")
            info["completion"] = wait_for_replay(
                query,
                until_complete,
                duration_seconds - (time.monotonic() - started_monotonic),
                check_progress=_raise_metrics_error,
            )
        elif duration_seconds is not None and duration_seconds > 0:
            deadline = started_monotonic + duration_seconds
            while query.isActive:
                _raise_metrics_error()
                remaining = deadline - time.monotonic()
                # PySpark truncates seconds to milliseconds; Spark rejects zero.
                if remaining < 0.001:
                    break
                query.awaitTermination(min(1.0, remaining))
            _raise_metrics_error()
            if not query.isActive:
                failure = query.exception()
                if failure is not None:
                    raise failure
        else:
            # Do not block inside a Py4J call forever: PySpark's SIGINT handler
            # also uses the gateway and can otherwise re-enter it on Ctrl+C.
            while query.isActive:
                _raise_metrics_error()
                time.sleep(1.0)
            failure = query.exception()
            if failure is not None:
                raise failure
    except KeyboardInterrupt:
        info["interrupted"] = True
    finally:
        try:
            # Spark can report isActive=False before its execution thread has
            # published final progress. stop() waits for that thread, so only
            # signal the logger after this synchronous shutdown has completed.
            query.stop()
        finally:
            if previous_sigterm is not None:
                try:
                    signal.signal(signal.SIGTERM, previous_sigterm)
                except ValueError:
                    pass
            stop_event.set()
            logger_thread.join(timeout=30.0)

    if logger_thread.is_alive() or metrics_errors:
        detail = metrics_errors[0] if metrics_errors else "progress logger did not stop"
        raise RuntimeError(f"stream progress/metrics publication failed: {detail}")

    info["last_progress"] = list(query.recentProgress)[-1] if query.recentProgress else None
    return info
