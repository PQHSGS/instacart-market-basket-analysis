"""Bounded, versioned latest-batch telemetry shared by publisher and readers."""

from datetime import datetime, timezone
import json
import math
import re

from ..common.mongo import mongo_client

COLLECTION = "streaming_metrics"
MAX_BSON_INT64 = (1 << 63) - 1
MIN_BSON_INT64 = -(1 << 63)
_POLICY_KEYS = {"window_short", "window_long", "slide", "watermark", "trigger_interval"}
_SESSION_TOTAL_KEYS = {
    "input_rows",
    "valid_records",
    "invalid_records",
    "dlq_events",
    "dedup_dropped_rows",
    "watermark_dropped_rows",
    "finalized_rows",
    "bundles_created",
}
_DLQ_SAMPLE_KEYS = {"topic", "partition", "offset", "reason", "payload"}
_BATCH_HISTORY_KEYS = {
    "batch_id",
    "input_rows",
    "input_rate",
    "proc_rate",
    "trigger_ms",
    "dedup_dropped",
    "watermark_dropped",
    "state_rows_total",
    "state_rows_removed",
    "finalized_rows",
    "ts",
}
_INT_FIELDS = (
    "schema_version",
    "batch_id",
    "num_input_rows",
    "trigger_execution_ms",
    "add_batch_ms",
    "valid_records",
    "invalid_records",
    "dlq_events",
    "dedup_dropped_rows",
    "watermark_dropped_rows",
    "state_rows_total",
    "state_rows_removed",
    "state_memory_bytes",
    "finalized_rows",
    "bundles_created",
)
FIELDS = {
    "schema_version",
    "source_namespace",
    "source_scope",
    "run_id",
    "query_id",
    "batch_id",
    "captured_at",
    "num_input_rows",
    "input_rows_per_second",
    "processed_rows_per_second",
    "trigger_execution_ms",
    "add_batch_ms",
    "event_time_watermark",
    "valid_records",
    "invalid_records",
    "dlq_events",
    "dedup_dropped_rows",
    "watermark_dropped_rows",
    "state_rows_total",
    "state_rows_removed",
    "state_memory_bytes",
    "finalized_rows",
    "bundles_created",
    "kafka_end_offsets",
    "policy",
    "session_totals",
    "recent_batches",
    "dlq_recent_samples",
    "ingestion_to_output_latency",
}


def _is_integer(value):
    """Accept Python/BSON integers without accepting booleans or floats."""
    return isinstance(value, int) and not isinstance(value, bool)


def _valid_int64(value, *, minimum=MIN_BSON_INT64, maximum=MAX_BSON_INT64):
    return _is_integer(value) and minimum <= value <= maximum


def _valid_finite_number(value):
    if _is_integer(value):
        return MIN_BSON_INT64 <= value <= MAX_BSON_INT64
    return type(value) is float and math.isfinite(value)


def validate_snapshot(document):
    """Reject malformed telemetry before storing or exposing it; no coercion."""
    if not isinstance(document, dict) or set(document) != FIELDS:
        raise ValueError("invalid streaming metrics fields")
    if len(json.dumps(document, allow_nan=False).encode()) > 16_384:
        raise ValueError("streaming metrics exceed the document bound")
    if not _valid_int64(document["schema_version"], minimum=1, maximum=1):
        raise ValueError("unsupported streaming metrics version")
    for key, maximum in (("source_namespace", 256), ("source_scope", 128), ("run_id", 256), ("query_id", 128)):
        value = document[key]
        if not isinstance(value, str) or not 1 <= len(value) <= maximum or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/-]*", value):
            raise ValueError("invalid streaming metrics identity")
    for key in _INT_FIELDS[1:]:
        if not _valid_int64(document[key], minimum=0):
            raise ValueError(f"invalid streaming metrics count: {key}")
    captured = datetime.fromisoformat(document["captured_at"])
    if captured.tzinfo is None:
        raise ValueError("streaming metrics timestamp requires timezone")
    wm = document["event_time_watermark"]
    if wm is not None:
        if not isinstance(wm, str) or datetime.fromisoformat(wm.replace("Z", "+00:00")).tzinfo is None:
            raise ValueError("invalid event_time_watermark timestamp")
    for key in ("input_rows_per_second", "processed_rows_per_second"):
        value = document[key]
        if value is not None and (not _valid_finite_number(value) or value < 0):
            raise ValueError("invalid streaming rate")

    policy = document["policy"]
    if not isinstance(policy, dict) or set(policy) != _POLICY_KEYS or any(
        not isinstance(v, str) or len(v) > 64 for v in policy.values()
    ):
        raise ValueError("invalid streaming policy metadata")

    totals = document["session_totals"]
    if not isinstance(totals, dict) or set(totals) != _SESSION_TOTAL_KEYS or any(
        not _valid_int64(v, minimum=0) for v in totals.values()
    ):
        raise ValueError("invalid streaming session totals")

    offsets = document["kafka_end_offsets"]
    if not isinstance(offsets, dict) or len(offsets) > 8:
        raise ValueError("invalid kafka end offsets")
    for topic_name, part_map in offsets.items():
        if not isinstance(topic_name, str) or not isinstance(part_map, dict) or len(part_map) > 64:
            raise ValueError("invalid kafka partition offset map")
        for part_key, part_off in part_map.items():
            if not isinstance(part_key, str) or not _valid_int64(part_off, minimum=0):
                raise ValueError("invalid kafka partition offset value")

    recent = document["recent_batches"]
    if not isinstance(recent, list) or len(recent) > 24:
        raise ValueError("invalid recent_batches list")
    for entry in recent:
        if not isinstance(entry, dict) or set(entry) != _BATCH_HISTORY_KEYS:
            raise ValueError("invalid recent_batches item keys")
        for int_key in (
            "batch_id",
            "input_rows",
            "trigger_ms",
            "dedup_dropped",
            "watermark_dropped",
            "state_rows_total",
            "state_rows_removed",
            "finalized_rows",
        ):
            if not _valid_int64(entry[int_key], minimum=0):
                raise ValueError(f"invalid recent_batches {int_key}")
        for num_key in ("input_rate", "proc_rate"):
            if not _valid_finite_number(entry[num_key]) or entry[num_key] < 0:
                raise ValueError(f"invalid recent_batches {num_key}")
        if not isinstance(entry["ts"], str) or not 1 <= len(entry["ts"]) <= 64:
            raise ValueError("invalid recent_batches timestamp")

    dlq_samples = document["dlq_recent_samples"]
    if not isinstance(dlq_samples, list) or len(dlq_samples) > 5:
        raise ValueError("invalid dlq_recent_samples list")
    for sample in dlq_samples:
        if not isinstance(sample, dict) or set(sample) != _DLQ_SAMPLE_KEYS:
            raise ValueError("invalid dlq_recent_samples item keys")
        if not _valid_int64(sample["partition"], minimum=0) or not _valid_int64(sample["offset"], minimum=0):
            raise ValueError("invalid dlq_recent_samples partition/offset")
        for str_key in ("topic", "reason", "payload"):
            if not isinstance(sample[str_key], str) or len(sample[str_key]) > 256:
                raise ValueError(f"invalid dlq_recent_samples {str_key}")

    latency = document["ingestion_to_output_latency"]
    if not isinstance(latency, dict):
        raise ValueError("invalid streaming latency")
    if latency.get("status") == "unavailable":
        required = {"status", "reason", "sample_count"}
        if (
            set(latency) != required
            or latency["reason"] != "no_valid_ingestion_timestamps_in_finalized_output"
            or not _valid_int64(latency["sample_count"], minimum=0, maximum=0)
        ):
            raise ValueError("invalid unavailable latency")
    elif latency.get("status") == "measured":
        required = {"status", "sample_count", "source_timestamp_field", "output_completion_epoch_ms", "sample_boundary",
                    "latency_ms", "clock_skew_detected", "timestamp_provenance", "limitations"}
        if set(latency) != required or not _valid_int64(latency["sample_count"], minimum=1):
            raise ValueError("invalid measured latency")
        if not _valid_int64(latency["output_completion_epoch_ms"], minimum=1):
            raise ValueError("invalid latency completion time")
        values = latency["latency_ms"]
        if not isinstance(values, dict) or set(values) != {"minimum", "mean", "maximum"}:
            raise ValueError("invalid latency summary")
        if any(not _valid_finite_number(v) for v in values.values()):
            raise ValueError("invalid latency values")
        if not values["minimum"] <= values["mean"] <= values["maximum"]:
            raise ValueError("inconsistent latency values")
        if type(latency["clock_skew_detected"]) is not bool or latency["clock_skew_detected"] != (values["minimum"] < 0):
            raise ValueError("invalid latency clock skew flag")
        if latency["source_timestamp_field"] != "ingestion_time_epoch_ms":
            raise ValueError("invalid latency source")
        for key in ("sample_boundary", "timestamp_provenance"):
            if not isinstance(latency[key], str) or not 1 <= len(latency[key]) <= 1024:
                raise ValueError("invalid latency provenance")
        if not isinstance(latency["limitations"], list) or len(latency["limitations"]) > 10 or any(not isinstance(v, str) or len(v) > 1024 for v in latency["limitations"]):
            raise ValueError("invalid latency limitations")
    else:
        raise ValueError("invalid latency status")
    return document


def canonicalize_snapshot_for_json(document):
    """Validate a stored document and convert BSON integer subclasses at the API boundary."""
    validate_snapshot(document)
    canonical = dict(document)
    for key in _INT_FIELDS:
        canonical[key] = int(document[key])
    for key in ("input_rows_per_second", "processed_rows_per_second"):
        if _is_integer(document[key]):
            canonical[key] = int(document[key])
    canonical["session_totals"] = {k: int(v) for k, v in document["session_totals"].items()}
    canonical["kafka_end_offsets"] = {
        topic: {part: int(off) for part, off in pmap.items()}
        for topic, pmap in document["kafka_end_offsets"].items()
    }
    canonical["recent_batches"] = [
        {
            **entry,
            "batch_id": int(entry["batch_id"]),
            "input_rows": int(entry["input_rows"]),
            "trigger_ms": int(entry["trigger_ms"]),
            "dedup_dropped": int(entry["dedup_dropped"]),
            "watermark_dropped": int(entry["watermark_dropped"]),
            "finalized_rows": int(entry["finalized_rows"]),
            "input_rate": int(entry["input_rate"]) if _is_integer(entry["input_rate"]) else entry["input_rate"],
            "proc_rate": int(entry["proc_rate"]) if _is_integer(entry["proc_rate"]) else entry["proc_rate"],
        }
        for entry in document["recent_batches"]
    ]
    canonical["dlq_recent_samples"] = [
        {
            **sample,
            "partition": int(sample["partition"]),
            "offset": int(sample["offset"]),
        }
        for sample in document["dlq_recent_samples"]
    ]
    latency = dict(document["ingestion_to_output_latency"])
    if latency.get("status") == "measured":
        latency["sample_count"] = int(latency["sample_count"])
        latency["output_completion_epoch_ms"] = int(latency["output_completion_epoch_ms"])
        latency_values = dict(latency["latency_ms"])
        for key, value in latency_values.items():
            if _is_integer(value):
                latency_values[key] = int(value)
        latency["latency_ms"] = latency_values
    else:
        latency["sample_count"] = int(latency["sample_count"])
    canonical["ingestion_to_output_latency"] = latency
    return canonical


def _extract_state_and_quality(progress: dict) -> dict:
    durations = progress.get("durationMs") or {}
    raw_rq = (progress.get("observedMetrics") or {}).get("record_quality") or {}
    if isinstance(raw_rq, list) and raw_rq:
        raw_rq = raw_rq[0]
    rq = raw_rq if isinstance(raw_rq, dict) else {}
    num_in = int(progress["numInputRows"])
    valid_records = int(rq.get("valid_records") if rq.get("valid_records") is not None else num_in)
    invalid_records = int(rq.get("invalid_records") or 0)

    dedup_dropped = 0
    watermark_dropped = 0
    state_rows_total = 0
    state_rows_removed = 0
    state_memory_bytes = 0
    for op in progress.get("stateOperators") or []:
        if not isinstance(op, dict):
            continue
        custom = op.get("customMetrics") or {}
        dedup_dropped += int(custom.get("numDroppedDuplicateRows") or 0)
        watermark_dropped += int(op.get("numRowsDroppedByWatermark") or 0)
        state_rows_total = max(state_rows_total, int(op.get("numRowsTotal") or 0))
        state_rows_removed += int(op.get("numRowsRemoved") or 0)
        state_memory_bytes += int(op.get("memoryUsedBytes") or 0)

    raw_wm = (progress.get("eventTime") or {}).get("watermark")
    wm = None
    if isinstance(raw_wm, str) and raw_wm.strip():
        try:
            if datetime.fromisoformat(raw_wm.replace("Z", "+00:00")).year > 1971:
                wm = raw_wm
        except ValueError:
            wm = None

    kafka_end_offsets: dict[str, dict[str, int]] = {}
    for src in progress.get("sources") or []:
        end_off = (src or {}).get("endOffset")
        if isinstance(end_off, dict):
            for topic_name, part_map in end_off.items():
                if isinstance(part_map, dict):
                    kafka_end_offsets[str(topic_name)] = {str(p): int(o) for p, o in part_map.items()}

    return {
        "trigger_execution_ms": max(0, int(durations.get("triggerExecution") or 0)),
        "add_batch_ms": max(0, int(durations.get("addBatch") or 0)),
        "event_time_watermark": wm,
        "valid_records": max(0, valid_records),
        "invalid_records": max(0, invalid_records),
        "dedup_dropped_rows": max(0, dedup_dropped),
        "watermark_dropped_rows": max(0, watermark_dropped),
        "state_rows_total": max(0, state_rows_total),
        "state_rows_removed": max(0, state_rows_removed),
        "state_memory_bytes": max(0, state_memory_bytes),
        "kafka_end_offsets": kafka_end_offsets,
    }


def build_snapshot(
    progress,
    sink_result,
    *,
    source_namespace,
    source_scope,
    run_id,
    policy=None,
    session_totals=None,
    recent_batches=None,
    dlq_events: int = 0,
    dlq_recent_samples=None,
):
    """Pair rates, Spark quality/watermark/dedup state, and latency from the same completed batch."""
    if progress.get("batchId") != sink_result.get("batch_id"):
        raise ValueError("streaming metrics require matching batch identities")

    def rate(key):
        value = progress.get(key)
        return value if type(value) in (int, float) and math.isfinite(value) and value >= 0 else None

    extracted = _extract_state_and_quality(progress)
    finalized_rows = max(0, int(sink_result.get("finalized_rows") or 0))
    bundles_created = max(0, int(sink_result.get("bundles_created") or 0))
    default_policy = {
        "window_short": "30 minutes",
        "window_long": "120 minutes",
        "slide": "5 minutes",
        "watermark": "10 minutes",
        "trigger_interval": "10 seconds",
    }
    resolved_policy = {k: str((policy or {}).get(k, default_policy[k])) for k in _POLICY_KEYS}
    default_totals = {
        "input_rows": int(progress["numInputRows"]),
        "valid_records": extracted["valid_records"],
        "invalid_records": extracted["invalid_records"],
        "dlq_events": max(0, int(dlq_events)),
        "dedup_dropped_rows": extracted["dedup_dropped_rows"],
        "watermark_dropped_rows": extracted["watermark_dropped_rows"],
        "finalized_rows": finalized_rows,
        "bundles_created": bundles_created,
    }
    resolved_totals = (
        {k: int(session_totals[k]) for k in _SESSION_TOTAL_KEYS}
        if session_totals is not None
        else default_totals
    )
    resolved_batches = list(recent_batches[-24:]) if recent_batches is not None else []
    resolved_dlq_samples = list(dlq_recent_samples[-5:]) if dlq_recent_samples is not None else []
    return validate_snapshot({
        "schema_version": 1,
        "source_namespace": source_namespace,
        "source_scope": source_scope,
        "run_id": run_id,
        "query_id": str(progress["id"]),
        "batch_id": progress["batchId"],
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "num_input_rows": progress["numInputRows"],
        "input_rows_per_second": rate("inputRowsPerSecond"),
        "processed_rows_per_second": rate("processedRowsPerSecond"),
        "finalized_rows": finalized_rows,
        "bundles_created": bundles_created,
        "dlq_events": max(0, int(dlq_events)),
        "policy": resolved_policy,
        "session_totals": resolved_totals,
        "recent_batches": resolved_batches,
        "dlq_recent_samples": resolved_dlq_samples,
        "ingestion_to_output_latency": sink_result["ingestion_to_output_latency"],
        **extracted,
    })


def publish_snapshot(config, document):
    """Upsert one latest snapshot per namespace; API readers never call this."""
    validate_snapshot(document)
    with mongo_client(config.mongodb_uri) as client:
        client[config.mongo_database][COLLECTION].replace_one(
            {"_id": document["source_namespace"]}, {"_id": document["source_namespace"], **document}, upsert=True
        )


def summarize_ingestion_to_output(stats: dict, output_epoch_ms: int) -> dict:
    """Summarize row-level max-ingestion timestamps at one output boundary.

    Each sample is the latest producer timestamp among the events contributing
    to one finalized (window, product) row. This is a bounded summary: callers
    accumulate count/sum/min/max while streaming rows to the sink.
    """
    if type(output_epoch_ms) is not int or output_epoch_ms <= 0:
        raise ValueError("output_epoch_ms must be a positive integer")
    required = {"count", "sum", "min", "max"}
    if not isinstance(stats, dict) or not required.issubset(stats):
        raise ValueError("timestamp stats must contain count, sum, min, and max")
    count = stats["count"]
    if type(count) is not int or count < 0:
        raise ValueError("timestamp stats count must be a non-negative integer")
    if count == 0:
        return {
            "status": "unavailable",
            "reason": "no_valid_ingestion_timestamps_in_finalized_output",
            "sample_count": 0,
        }
    minimum = stats["min"]
    maximum = stats["max"]
    total = stats["sum"]
    if any(type(value) is not int or value <= 0 for value in (minimum, maximum, total)):
        raise ValueError("timestamp stats values must be positive integers")
    if minimum > maximum or not (count * minimum <= total <= count * maximum):
        raise ValueError("timestamp stats are inconsistent")

    return {
        "status": "measured",
        "sample_count": count,
        "source_timestamp_field": "ingestion_time_epoch_ms",
        "output_completion_epoch_ms": output_epoch_ms,
        "sample_boundary": "latest contributing event per finalized product-window output row",
        "latency_ms": {
            "minimum": output_epoch_ms - maximum,
            "mean": output_epoch_ms - (total / count),
            "maximum": output_epoch_ms - minimum,
        },
        "clock_skew_detected": maximum > output_epoch_ms,
        "timestamp_provenance": (
            "producer wall clock immediately before Kafka send, compared with the "
            "output host wall clock after sink publication; clock synchronization "
            "is not independently verified"
        ),
        "limitations": [
            "not Kafka acknowledgement latency",
            "not micro-batch duration or Spark processing rate",
            "not Mongo sink duration",
            "uses the latest contributing event timestamp for each product-window row, not every event",
            "finalized event-time windows wait for the configured watermark before output",
        ],
    }
