"""Pure event construction for the paired purchase/cancellation experiment."""

from datetime import datetime, timedelta
from typing import Any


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
        return {
            "event_id": event_id, "event_type": action, "order_id": order_id, "user_id": user_id,
            "product_id": pid, "aisle_id": aisle, "department_id": department,
            "add_to_cart_order": 1, "reordered": action in {"purchase", "cancel"},
            "order_dow": at.weekday(), "order_hour_of_day": at.hour,
            "event_time_epoch_ms": int(at.timestamp() * 1000),
            "event_time_iso": at.strftime("%Y-%m-%dT%H:%M:%S.%f"),
            "ingestion_time_epoch_ms": int(clock.timestamp() * 1000),
        }

    order_base = (int(tag, 16) + 1) * 1_000_000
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
