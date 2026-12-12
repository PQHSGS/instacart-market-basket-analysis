"""Pure event construction for live Kafka scenario waves."""

from datetime import datetime, timedelta
from typing import Any


def tag_order_base(tag: str) -> int:
    """Derive a collision-free synthetic order_id base from a hex batch tag."""
    return (int(tag, 16) + 1) * 1_000_000


def build_kafka_event(
    *,
    event_id: str,
    order_id: int,
    user_id: int,
    product_id: int | str,
    aisle_id: int,
    department_id: int,
    event_time: datetime,
    ingestion_time: datetime,
    reordered: bool,
    add_to_cart_order: int = 1,
    event_type: str | None = None,
) -> dict[str, Any]:
    """Build one canonical Kafka purchase/cancellation event payload."""
    event: dict[str, Any] = {
        "event_id": event_id,
        "order_id": order_id,
        "user_id": user_id,
        "product_id": product_id,
        "add_to_cart_order": add_to_cart_order,
        "reordered": reordered,
        "aisle_id": aisle_id,
        "department_id": department_id,
        "order_dow": event_time.weekday(),
        "order_hour_of_day": event_time.hour,
        "event_time_epoch_ms": int(event_time.timestamp() * 1000),
        "event_time_iso": event_time.strftime("%Y-%m-%dT%H:%M:%S.%f"),
        "ingestion_time_epoch_ms": int(ingestion_time.timestamp() * 1000),
    }
    if event_type is not None:
        event["event_type"] = event_type
    return event


def cancellation_wave(
    count: int, *, product: tuple[int, int, int], anchor: tuple[int, int, int],
    users: list[int], clock: datetime, tag: str,
) -> list[dict[str, Any]]:
    """Emit balanced pairs, current-time watermark markers, and one invalid action.

    An odd request adds a watermark marker, preserving both the exact wire count
    and a zero net contribution from paired purchase/cancellation records.
    """
    def record(event_id, order_id, user_id, metadata, at, action):
        pid, aisle, department = metadata
        return build_kafka_event(
            event_id=event_id, order_id=order_id, user_id=user_id,
            product_id=pid, aisle_id=aisle, department_id=department,
            event_time=at, ingestion_time=clock,
            reordered=action in {"purchase", "cancel"}, event_type=action,
        )

    order_base = tag_order_base(tag)
    events = []
    for idx in range((count - 2) // 2):
        at = clock - timedelta(seconds=36 + idx % 3)
        for action in ("purchase", "cancel"):
            events.append(record(
                f"cu-{action}-{tag}-{idx}", order_base + idx,
                users[idx % len(users)], product, at, action,
            ))
    for idx in range(1 + count % 2):
        events.append(record(f"cu-wm-{tag}-{idx}", order_base + count + idx, users[0], anchor, clock, "purchase"))
    events.append(record(
        f"cu-poison-{tag}", order_base + count + 2, users[0], product,
        clock - timedelta(seconds=2), "invalid_action",
    ))
    return events
