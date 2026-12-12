"""The cancellation protocol preserves exact counts and paired business identity."""

from collections import defaultdict
from datetime import datetime, timezone

import pytest

from src.module4.dashboard.scenarios import cancellation_wave


@pytest.mark.parametrize("count", [50, 51, 400, 401])
def test_cancellation_wave_has_exact_wire_count_and_balanced_target(count):
    clock = datetime(2026, 5, 1, 12, tzinfo=timezone.utc)
    events = cancellation_wave(count, product=(10, 2, 3), anchor=(20, 4, 5), users=[7, 8], clock=clock, tag="abc123")
    assert len(events) == count
    assert len({event["event_id"] for event in events}) == count
    assert sum(event["event_type"] == "invalid_action" for event in events) == 1
    pairs = defaultdict(list)
    for event in events:
        if event["event_type"] in {"purchase", "cancel"} and event["product_id"] == 10:
            pairs[(event["order_id"], event["product_id"])].append(event)
    assert len(pairs) == (count - 2) // 2
    for pair in pairs.values():
        assert {event["event_type"] for event in pair} == {"purchase", "cancel"}
        assert len({(event["user_id"], event["event_time_epoch_ms"]) for event in pair}) == 1
    assert all(event["event_time_epoch_ms"] <= int(clock.timestamp() * 1000) for event in events)
