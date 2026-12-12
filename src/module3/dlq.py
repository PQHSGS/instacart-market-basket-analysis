"""Quarantine invalid records using the streaming parser and acknowledged Kafka writes."""

from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import json
from typing import Any

from .config import Config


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
    spark: Any,
    config: Config,
    start_offsets: dict[str, int],
    end_offsets: dict[str, int],
    *,
    max_samples: int = 5,
) -> tuple[int, list[dict[str, Any]]]:
    """Rescan a completed offset range through the authoritative native parser.

    Only invalid rows reach the driver, one partition at a time. Kafka replay
    can redeliver quarantine entries; their source partition/offset is retained.
    """
    from kafka import KafkaProducer

    from .parse import parse_json_records

    if not any(int(end) > int(start_offsets.get(part, 0)) for part, end in end_offsets.items()):
        return 0, []
    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", config.topic)
        .option("startingOffsets", json.dumps({config.topic: start_offsets}))
        .option("endingOffsets", json.dumps({config.topic: end_offsets}))
        .option("failOnDataLoss", str(config.fail_on_data_loss).lower())
        .load()
        .selectExpr("CAST(value AS STRING) AS json_str", "partition", "offset")
    )
    invalid = parse_json_records(raw).where("NOT is_valid").select(
        "partition", "offset", "invalid_reason", "raw_payload",
    )
    producer = KafkaProducer(
        bootstrap_servers=[s.strip() for s in config.bootstrap_servers.split(",") if s.strip()],
        value_serializer=lambda item: json.dumps(item).encode("utf-8"),
        request_timeout_ms=5000,
    )
    samples: deque[dict[str, Any]] = deque(maxlen=max_samples)
    pending: list[Any] = []
    sent = 0

    def _await_pending() -> None:
        nonlocal sent
        for future in pending:
            future.get(timeout=5)
        sent += len(pending)
        pending.clear()

    try:
        for row in invalid.toLocalIterator():
            record = {
                "topic": config.topic,
                "partition": int(row.partition),
                "offset": int(row.offset),
                "reason": row.invalid_reason,
                "payload": row.raw_payload or "",
                "quarantined_at_utc": datetime.now(timezone.utc).isoformat(),
            }
            pending.append(producer.send(config.dlq_topic, value=record))
            samples.append({
                "topic": config.dlq_topic, "partition": record["partition"], "offset": record["offset"],
                "reason": record["reason"], "payload": record["payload"][:120],
            })
            if len(pending) >= 500:
                _await_pending()
        _await_pending()
    finally:
        producer.close()
    return sent, list(samples)
