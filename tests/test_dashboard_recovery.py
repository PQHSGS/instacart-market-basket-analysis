"""Recovery must establish partition progress and retained query/dedup identity."""

import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from src.module4.dashboard import checkpoint_recovery as recovery


def test_partition_progress_cannot_be_hidden_by_another_partition():
    assert not recovery.offsets_reached({"0": 110, "1": 90}, {"0": 100, "1": 100})
    assert not recovery.offsets_reached({"0": 200}, {"0": 100, "1": 100})
    assert recovery.offsets_reached({"0": 110, "1": 100}, {"0": 100, "1": 100})


@pytest.mark.parametrize("query_id,dropped,expected", [("original", 20, "completed"), ("new-query", 20, "failed"), ("original", 0, "failed"), ("original", 21, "failed")])
def test_restart_requires_same_checkpoint_and_replay_suppression(monkeypatch, query_id, dropped, expected):
    runner = recovery.CheckpointRecoveryRunner(database={}, kafka_topic="events")
    runner._started = time.monotonic()
    runner._state["running"] = True
    seeded = {"query_id": "original", "batch_id": 3, "state_rows_total": 100, "kafka_end_offsets": {"events": {"0": 10}}}
    after = {**seeded, "query_id": query_id, "batch_id": 4, "session_totals": {"dedup_dropped_rows": dropped},
             "kafka_end_offsets": {"events": {"0": 30}}}
    monkeypatch.setattr(runner, "_read_metrics_doc", Mock(side_effect=[seeded, seeded, seeded, after]))
    monkeypatch.setattr(runner, "_probe_events", lambda metrics: [{"event_id": str(i)} for i in range(20)])
    monkeypatch.setattr(runner, "_send", Mock(side_effect=[{"0": 10}, {"0": 30}]))
    docker = Mock(return_value=(204, {}))
    monkeypatch.setattr(recovery, "docker_api_request", docker)

    monkeypatch.setattr(recovery, "kafka_offset_bounds", lambda *args: ({"0": 0}, {"0": 0}))
    runner._run_drill("owned-stream", seeded)

    assert runner._state["phase"] == expected
    assert runner._state["running"] is False
    assert docker.call_args_list[0].args[2].startswith("/containers/owned-stream/stop")
    assert docker.call_args_list[1].args[2] == "/containers/owned-stream/start"
    if expected == "completed":
        assert runner._state["evidence"]["state_restored"] is True
        assert runner._state["evidence"]["target_offsets"] == {"0": 30}
    else:
        assert "error" in runner._state["evidence"]


def test_buffer_failure_still_restarts_the_owned_stream(monkeypatch):
    runner = recovery.CheckpointRecoveryRunner(database={})
    runner._started = time.monotonic()
    metrics = {"query_id": "q", "batch_id": 3, "state_rows_total": 10, "kafka_end_offsets": {"instacart-purchase-events": {"0": 10}}}
    monkeypatch.setattr(runner, "_probe_events", lambda metrics: [{"event_id": "probe"}])
    monkeypatch.setattr(runner, "_read_metrics_doc", lambda: metrics)
    monkeypatch.setattr(runner, "_send", Mock(side_effect=[{"0": 10}, RuntimeError("broker unavailable")]))
    docker = Mock(return_value=(204, {}))
    monkeypatch.setattr(recovery, "docker_api_request", docker)
    monkeypatch.setattr(recovery, "kafka_offset_bounds", lambda *args: ({"0": 0}, {"0": 0}))
    runner._run_drill("owned-stream", metrics)
    assert runner._state["phase"] == "failed"
    assert docker.call_args.args[2] == "/containers/owned-stream/start"


def test_recovery_rejects_an_unowned_container(monkeypatch):
    runner = recovery.CheckpointRecoveryRunner(database={}, stream_container="someone-else")
    monkeypatch.setattr(runner, "is_available", lambda: True)
    monkeypatch.setattr(recovery, "docker_api_request", lambda *args: (200, {"Config": {"Labels": {"com.docker.compose.service": "mongodb"}}}))
    with pytest.raises(RuntimeError, match="ownership"):
        runner.start()


def test_recovery_uses_acknowledged_partition_offsets(monkeypatch):
    producer = Mock()
    producer.send.side_effect = [SimpleNamespace(get=Mock(return_value=SimpleNamespace(partition=p, offset=o)))
                                 for p, o in [(0, 9), (1, 4), (0, 12)]]
    import kafka
    monkeypatch.setattr(kafka, "KafkaProducer", Mock(return_value=producer))
    runner = recovery.CheckpointRecoveryRunner(database={}, kafka_bootstrap_servers="broker:9092")
    assert runner._send([{}, {}, {}]) == {"0": 13, "1": 5}
    producer.close.assert_called_once()


def test_recovery_does_not_inject_a_probe_behind_a_future_watermark():
    product = {"product_id": 3, "aisle_id": 4, "department_id": 5}
    database = {"product_graph_metrics": SimpleNamespace(find_one=lambda *args, **kwargs: product)}
    runner = recovery.CheckpointRecoveryRunner(database=database)
    with pytest.raises(RuntimeError, match="watermark is ahead"):
        runner._probe_events({"event_time_watermark": "2099-01-01T00:00:00Z"})
