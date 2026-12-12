"""A drained offset fence and state eviction are independent observations."""

from types import SimpleNamespace
from itertools import chain, repeat
from unittest.mock import Mock

import pytest

from src.module4.dashboard import stress_wave


@pytest.mark.parametrize("consumed,expected", [(0, "timed_out"), (5, "completed")])
def test_wave_counts_acknowledged_duplicates_and_does_not_pass_a_timeout(monkeypatch, consumed, expected, tmp_path):
    runner = stress_wave.StressWaveRunner(database={}, app_root=tmp_path, kafka_topic="events", kafka_bootstrap_servers="broker:9092")
    runner._settings.update(chunk_size=2, observation_seconds=0.01, poll_interval_seconds=0.001)
    runner._state.running = True
    metadata = iter(range(5))
    producer = Mock()
    producer.send.side_effect = lambda *args, **kwargs: SimpleNamespace(get=Mock(return_value=SimpleNamespace(partition=0, offset=next(metadata))))
    import kafka
    monkeypatch.setattr(kafka, "KafkaProducer", Mock(return_value=producer))
    monkeypatch.setattr(runner, "_load_seed_rows", lambda count: [(1, 2, 3, 4, 5, False)])
    monkeypatch.setattr(runner, "_broker_end_offsets", lambda servers: {"0": 0})
    baseline = {"batch_id": 0, "kafka_end_offsets": {"events": {"0": 0}}}
    latest = {"batch_id": 1, "kafka_end_offsets": {"events": {"0": consumed}}, "state_rows_total": 8,
              "state_rows_removed": 0, "recent_batches": []}
    monkeypatch.setattr(runner, "_metrics_snapshot", Mock(side_effect=chain([baseline], repeat(latest))))
    monkeypatch.setattr(stress_wave.time, "sleep", lambda seconds: None)
    runner._run_wave(4, 2000, stress_wave.time.monotonic())
    snapshot = runner.snapshot()
    assert snapshot["phase"] == expected
    assert snapshot["events_sent"] == 5  # Four unique events plus one duplicate.
    assert snapshot["base_events_sent"] == 4
    assert snapshot["duplicate_events_sent"] == 1
    assert snapshot["poison_events_sent"] == 0
    unique = {call.kwargs["value"]["event_id"]: call.kwargs["value"] for call in producer.send.call_args_list}
    assert len({row["order_id"] for row in unique.values()}) == 4
    assert snapshot["rocksdb_evicted_rows"] == 0
    assert snapshot["current_kafka_lag"] == 5 - consumed
    if expected == "timed_out":
        assert snapshot["progress_pct"] < 100
    producer.close.assert_called_once()


def test_missing_consumer_offsets_are_not_zero_lag(tmp_path):
    runner = stress_wave.StressWaveRunner(database={}, app_root=tmp_path)
    with pytest.raises(RuntimeError, match="offsets are unavailable"):
        runner._consumed_offsets({})


def test_partial_broker_failure_retains_confirmed_ack_count(monkeypatch, tmp_path):
    import kafka

    runner = stress_wave.StressWaveRunner(database={}, app_root=tmp_path, kafka_bootstrap_servers="broker:9092")
    runner._settings["chunk_size"] = 2
    producer = Mock()
    producer.send.side_effect = [
        SimpleNamespace(get=Mock(return_value=SimpleNamespace(partition=0, offset=0))),
        SimpleNamespace(get=Mock(side_effect=RuntimeError("broker rejected record"))),
    ]
    monkeypatch.setattr(kafka, "KafkaProducer", Mock(return_value=producer))
    monkeypatch.setattr(runner, "_load_seed_rows", lambda count: [(1, 2, 3, 4, 5, False)])
    monkeypatch.setattr(runner, "_broker_end_offsets", lambda servers: {"0": 0})
    monkeypatch.setattr(runner, "_metrics_snapshot", lambda: {"batch_id": 0})
    runner._run_wave(2, 2000, stress_wave.time.monotonic())
    snapshot = runner.snapshot()
    assert snapshot["phase"] == "failed"
    assert snapshot["events_sent"] == snapshot["base_events_sent"] == 1
    assert snapshot["duplicate_events_sent"] == 0
    producer.close.assert_called_once()
