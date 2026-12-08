"""Deterministic live scenarios for watermark and late-data validation."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time

from ..common.mongo import mongo_client
from .config import Config
from .kafka_utils import create_topic, produce_json_events, safe_topic_name, topic_metadata
from .stream import run_stream


def _epoch_ms(value: datetime) -> int:
    return int(value.timestamp() * 1000)


def build_event(event_id: str, product_id: int, event_time: datetime, *, user_id: int = 900001) -> dict:
    epoch_ms = _epoch_ms(event_time)
    return {
        "event_id": event_id,
        "order_id": epoch_ms + product_id,
        "user_id": user_id,
        "product_id": product_id,
        "add_to_cart_order": 1,
        "reordered": False,
        "aisle_id": 1,
        "department_id": 1,
        "order_dow": event_time.weekday(),
        "order_hour_of_day": event_time.hour,
        "event_time_epoch_ms": epoch_ms,
        "event_time_iso": event_time.isoformat(),
        "ingestion_time_epoch_ms": int(time.time() * 1000),
    }


def _batch_id(progress: dict | None) -> int:
    return int((progress or {}).get("batchId", -1))


def _latest_batch(query) -> int:
    return max((_batch_id(item) for item in query.recentProgress), default=-1)


def _watermark(progress: dict) -> datetime | None:
    value = (progress.get("eventTime") or {}).get("watermark")
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _dropped(progress: dict) -> int:
    return sum(
        int(operator.get("numRowsDroppedByWatermark") or 0)
        for operator in progress.get("stateOperators") or []
    )


def _duplicates(progress: dict) -> int:
    return sum(
        int((operator.get("customMetrics") or {}).get("numDroppedDuplicateRows") or 0)
        for operator in progress.get("stateOperators") or []
    )


def _invalid(progress: dict) -> int:
    quality = (progress.get("observedMetrics") or {}).get("record_quality") or {}
    return int(quality.get("invalid_records") or 0)


def _wait_for(query, predicate, description: str, after_batch: int = -1, timeout: float = 90) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for progress in reversed(list(query.recentProgress)):
            if _batch_id(progress) > after_batch and predicate(progress):
                return progress
        if not query.isActive:
            raise RuntimeError(f"Stream stopped while waiting for {description}")
        time.sleep(0.25)
    raise TimeoutError(f"Timed out waiting for {description}; lastProgress={query.lastProgress}")


def _wait_for_batches(query, predicate, description: str, after_batch: int = -1, timeout: float = 90) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        batches = [p for p in list(query.recentProgress) if _batch_id(p) > after_batch]
        if batches and predicate(batches):
            return batches[-1]
        if not query.isActive:
            raise RuntimeError(f"Stream stopped while waiting for {description}")
        time.sleep(0.25)
    raise TimeoutError(f"Timed out waiting for {description}; lastProgress={query.lastProgress}")


def _progress_evidence(progress: dict) -> dict:
    return {
        "batchId": progress.get("batchId"),
        "numInputRows": progress.get("numInputRows"),
        "eventTime": progress.get("eventTime"),
        "observedMetrics": progress.get("observedMetrics") or {},
        "stateOperators": [
            {
                key: operator.get(key)
                for key in (
                    "numRowsTotal",
                    "numRowsUpdated",
                    "numRowsRemoved",
                    "numRowsDroppedByWatermark",
                    "customMetrics",
                )
            }
            for operator in progress.get("stateOperators") or []
        ],
    }


def run_late_data_demo(
    spark,
    config: Config,
    output_dir: Path,
    run_id: str,
    duration_seconds: int,
    checkpoint_id: str | None = None,
    reset_topic: bool = True,
    checkpoint_root: Path | None = None,
) -> dict:
    """Exercise on-time, within-watermark, and dropped late events."""
    topic = safe_topic_name(f"{config.topic}-late-demo")
    metadata = create_topic(config.bootstrap_servers, topic, partitions=1, reset=reset_topic)
    demo_config = replace(
        config,
        topic=topic,
        starting_offsets="earliest",
        trigger_interval="3 seconds",
    )

    on_time_at = datetime(2030, 1, 1, 0, 20, tzinfo=timezone.utc)
    within_at = datetime(2030, 1, 1, 0, 15, tzinfo=timezone.utc)
    too_late_at = datetime(2030, 1, 1, 0, 18, tzinfo=timezone.utc)
    advance_at = datetime(2030, 1, 1, 3, 0, tzinfo=timezone.utc)
    expected_watermark = datetime(2030, 1, 1, 2, 50, tzinfo=timezone.utc)
    selected_window_end = datetime(2030, 1, 1, 0, 25, tzinfo=timezone.utc)
    now = datetime.now(timezone.utc)
    started_at = now.replace(microsecond=(now.microsecond // 1000) * 1000)

    events = {
        "on_time": build_event("late-demo-on-time", 4242, on_time_at),
        "duplicate": build_event("late-demo-on-time", 4242, on_time_at),
        "poison": build_event("late-demo-poison", 4242, on_time_at) | {
            "product_id": "MALFORMED"
        },
        "within_watermark": build_event("late-demo-within", 4242, within_at),
        "watermark_advance": build_event("late-demo-advance", 9999, advance_at),
        "beyond_watermark": build_event("late-demo-dropped", 4242, too_late_at),
    }

    def orchestrate(query):
        evidence = {}

        previous = _latest_batch(query)
        produce_json_events(
            config.bootstrap_servers,
            topic,
            [events["on_time"], events["duplicate"], events["poison"]],
        )
        progress = _wait_for_batches(
            query,
            lambda items: (
                sum(int(item.get("numInputRows") or 0) for item in items) >= 3
                and max((_duplicates(item) for item in items), default=0) >= 1
                and sum(_invalid(item) for item in items) >= 1
            ),
            "on-time, duplicate, and poison event batch",
            after_batch=previous,
        )
        evidence["on_time"] = _progress_evidence(progress)

        progress = _wait_for(
            query,
            lambda item: (_watermark(item) or datetime.min.replace(tzinfo=timezone.utc))
            >= datetime(2030, 1, 1, 0, 10, tzinfo=timezone.utc),
            "initial watermark advancement",
            after_batch=_batch_id(progress),
        )

        previous = _batch_id(progress)
        produce_json_events(config.bootstrap_servers, topic, [events["within_watermark"]])
        progress = _wait_for(
            query,
            lambda item: item.get("numInputRows", 0) >= 1 and _dropped(item) == 0,
            "within-watermark event batch",
            after_batch=previous,
        )
        evidence["within_watermark"] = _progress_evidence(progress)

        previous = _batch_id(progress)
        produce_json_events(config.bootstrap_servers, topic, [events["watermark_advance"]])
        progress = _wait_for(
            query,
            lambda item: item.get("numInputRows", 0) >= 1,
            "watermark advance event batch",
            after_batch=previous,
        )
        progress = _wait_for(
            query,
            lambda item: (_watermark(item) or datetime.min.replace(tzinfo=timezone.utc))
            >= expected_watermark,
            "watermark/state cleanup",
            after_batch=_batch_id(progress),
        )
        evidence["watermark_advanced"] = _progress_evidence(progress)

        previous = _batch_id(progress)
        produce_json_events(config.bootstrap_servers, topic, [events["beyond_watermark"]])
        progress = _wait_for(
            query,
            lambda item: item.get("numInputRows", 0) >= 1 and _dropped(item) >= 1,
            "beyond-watermark dropped event",
            after_batch=previous,
        )
        evidence["beyond_watermark"] = _progress_evidence(progress)
        return evidence

    stream_info = run_stream(
        spark,
        demo_config,
        output_dir,
        run_id,
        duration_seconds=duration_seconds,
        checkpoint_id=checkpoint_id or f"late-data-{run_id}",
        checkpoint_root=checkpoint_root,
        on_query_started=orchestrate,
    )

    with mongo_client(config.mongodb_uri) as client:
        collection = client[config.mongo_database][config.mongo_collection]
        document = collection.find_one(
            {"window_end": selected_window_end.replace(tzinfo=None), "product_id": 4242}
        )
        duplicate_groups = list(
            collection.aggregate(
                [
                    {"$match": {"window_end": selected_window_end.replace(tzinfo=None)}},
                    {"$group": {"_id": "$product_id", "count": {"$sum": 1}}},
                    {"$match": {"count": {"$gt": 1}}},
                ]
            )
        )

    updated_at = None if document is None else document.get("updated_at")
    if document is None or updated_at is None or updated_at < started_at.replace(tzinfo=None):
        raise RuntimeError("Late-data demo did not write the selected finalized window")
    if document["purchase_count_30m"] != 2 or document["purchase_count_120m"] != 2:
        raise RuntimeError(f"Late-data counts are incorrect; expected 2/2: {document}")
    if duplicate_groups:
        raise RuntimeError(f"Duplicate sink keys found: {duplicate_groups}")

    evidence = {
        "topic_metadata": metadata,
        "events": events,
        "selected_window_end": selected_window_end,
        "selected_document": document,
        "duplicate_groups": duplicate_groups,
        "stream": stream_info,
        "conclusion": {
            "within_watermark_accepted": True,
            "beyond_watermark_dropped": True,
            "duplicate_event_id_dropped": True,
            "poison_event_counted_invalid": True,
            "accepted_count": 2,
        },
    }
    evidence_path = output_dir / "late_data_evidence.json"
    evidence_path.write_text(
        json.dumps(evidence, indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )
    evidence["evidence_path"] = str(evidence_path)
    return evidence


def _scenario_event(event_id: str, product_id: int, hour: int, minute: int) -> dict:
    event_time = datetime(2031, 1, 1, hour, minute, tzinfo=timezone.utc)
    return build_event(event_id, product_id, event_time, user_id=910001)


SCENARIOS = {
    "recovery-first": lambda: [
        _scenario_event("recovery-first-a", 5101, 0, 20),
        _scenario_event("recovery-first-b", 5102, 0, 22),
        _scenario_event("recovery-first-advance", 5199, 3, 0),
    ],
    "recovery-second": lambda: [
        _scenario_event("recovery-second-a", 5101, 3, 5),
        _scenario_event("recovery-second-advance", 5199, 6, 0),
    ],
}


def main(argv=None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=sorted(SCENARIOS))
    parser.add_argument("--topic", required=True)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
    )
    parser.add_argument("--partitions", type=int, default=2)
    parser.add_argument("--reset-topic", action="store_true")
    args = parser.parse_args(argv)

    before = create_topic(
        args.bootstrap_servers,
        args.topic,
        partitions=args.partitions,
        reset=args.reset_topic,
    )
    sent = produce_json_events(args.bootstrap_servers, args.topic, SCENARIOS[args.scenario]())
    after = topic_metadata(args.bootstrap_servers, args.topic)
    print(
        json.dumps(
            {
                "scenario": args.scenario,
                "sent": sent,
                "before": before,
                "after": after,
            },
            sort_keys=True,
        ),
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
