"""Dead-Letter Queue (DLQ) routing for malformed or schema-violating Kafka events."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from typing import Any

MAX_EPOCH_MS = 253_402_300_799_999


def classify_event_payload(raw_bytes: bytes | str | None) -> tuple[bool, str, str]:
    """Validate one raw Kafka payload against the Module 3 streaming schema.

    Returns ``(is_valid, reason_or_ok, preview_text)``.
    """
    if raw_bytes is None:
        return False, "empty_payload", ""
    text = raw_bytes.decode("utf-8", errors="replace") if isinstance(raw_bytes, (bytes, bytearray)) else str(raw_bytes)
    preview = text[:200]
    try:
        obj = json.loads(text)
    except Exception:
        return False, "invalid_json", preview
    if not isinstance(obj, dict):
        return False, "json_not_object", preview

    for field in ("user_id", "order_id", "product_id", "add_to_cart_order", "aisle_id", "department_id"):
        val = obj.get(field)
        if isinstance(val, bool) or not isinstance(val, int) or val <= 0:
            return False, f"invalid_{field}", preview

    reordered = obj.get("reordered")
    if not (isinstance(reordered, bool) or (isinstance(reordered, int) and reordered in (0, 1))):
        return False, "invalid_reordered", preview

    dow = obj.get("order_dow")
    if isinstance(dow, bool) or not isinstance(dow, int) or not (0 <= dow <= 6):
        return False, "invalid_order_dow", preview

    hour = obj.get("order_hour_of_day")
    if isinstance(hour, bool) or not isinstance(hour, int) or not (0 <= hour <= 23):
        return False, "invalid_order_hour_of_day", preview

    if not isinstance(obj.get("event_id"), str) or not obj["event_id"].strip():
        return False, "invalid_event_id", preview

    raw_event_type = obj.get("event_type")
    if raw_event_type is not None:
        if not isinstance(raw_event_type, str) or raw_event_type.strip().lower() not in ("purchase", "cancel"):
            return False, "invalid_event_type", preview

    epoch_ms = obj.get("event_time_epoch_ms")
    if isinstance(epoch_ms, bool) or not isinstance(epoch_ms, int) or not (1 <= epoch_ms <= MAX_EPOCH_MS):
        return False, "invalid_event_time_epoch_ms", preview

    iso = obj.get("event_time_iso")
    if not isinstance(iso, str) or not iso.strip():
        return False, "invalid_event_time_iso", preview
    try:
        datetime.fromisoformat(iso.strip().replace("Z", "+00:00"))
    except ValueError:
        return False, "invalid_event_time_iso", preview

    ingest_ms = obj.get("ingestion_time_epoch_ms")
    if isinstance(ingest_ms, bool) or not isinstance(ingest_ms, int) or ingest_ms <= 0:
        return False, "invalid_ingestion_time_epoch_ms", preview

    return True, "ok", preview


def extract_kafka_offset_ranges(progress: dict[str, Any], topic: str) -> tuple[dict[str, int], dict[str, int]]:
    """Extract per-partition (start, end) Kafka offset bounds from Spark query progress."""
    start_offsets: dict[str, int] = {}
    end_offsets: dict[str, int] = {}
    for src in progress.get("sources") or ():
        if not isinstance(src, dict):
            continue
        raw_start = src.get("startOffset")
        raw_end = src.get("endOffset")
        if isinstance(raw_start, dict) and isinstance(raw_start.get(topic), dict):
            start_offsets = {str(p): int(off) for p, off in raw_start[topic].items()}
        if isinstance(raw_end, dict) and isinstance(raw_end.get(topic), dict):
            end_offsets = {str(p): int(off) for p, off in raw_end[topic].items()}
    return start_offsets, end_offsets


def route_poison_to_dlq(
    bootstrap_servers: str,
    source_topic: str,
    dlq_topic: str,
    start_offsets: dict[str, int],
    end_offsets: dict[str, int],
    *,
    max_samples: int = 5,
) -> tuple[int, list[dict[str, Any]]]:
    """Scan only [start, end) offsets of a poisoned batch and forward invalid rows to DLQ."""
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition

    partitions_to_scan = [
        (TopicPartition(source_topic, int(part)), int(start_offsets.get(part, 0)), int(end_off))
        for part, end_off in end_offsets.items()
        if int(end_off) > int(start_offsets.get(part, 0))
    ]
    if not partitions_to_scan:
        return 0, []

    servers = [s.strip() for s in bootstrap_servers.split(",") if s.strip()]
    consumer = KafkaConsumer(
        bootstrap_servers=servers,
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
    )
    poison_records: list[dict[str, Any]] = []
    try:
        for tp, start_off, end_off in partitions_to_scan:
            consumer.assign([tp])
            consumer.seek(tp, start_off)
            for msg in consumer:
                if msg.offset >= end_off:
                    break
                valid, reason, preview = classify_event_payload(msg.value)
                if not valid:
                    poison_records.append(
                        {
                            "topic": source_topic,
                            "partition": int(msg.partition),
                            "offset": int(msg.offset),
                            "reason": reason,
                            "payload": preview,
                            "quarantined_at_utc": datetime.now(timezone.utc).isoformat(),
                        }
                    )
                if msg.offset + 1 >= end_off:
                    break
    finally:
        consumer.close()

    if not poison_records:
        return 0, []

    producer = KafkaProducer(
        bootstrap_servers=servers,
        value_serializer=lambda item: json.dumps(item).encode("utf-8"),
        request_timeout_ms=5000,
    )
    try:
        for rec in poison_records:
            producer.send(dlq_topic, value=rec)
        producer.flush(timeout=5)
    finally:
        producer.close()

    samples = [
        {
            "topic": dlq_topic,
            "partition": rec["partition"],
            "offset": rec["offset"],
            "reason": rec["reason"],
            "payload": rec["payload"][:120],
        }
        for rec in poison_records[-max_samples:]
    ]
    return len(poison_records), samples
