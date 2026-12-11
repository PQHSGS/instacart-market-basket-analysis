from src.module4.dashboard.control_plane import action_statuses, build_control_plane_snapshot, evaluate_action, load_control_plane_config


def test_control_plane_defaults_and_classes():
    cfg = load_control_plane_config(None)
    snap = build_control_plane_snapshot(cfg, active_owner=None, available_actions={"stream_trigger": True, "benchmark_parallel": True, "worker_failover": False, "lakehouse_maintain": True})
    assert snap["resource_budget"]["total_cluster_cores"] == 4
    assert snap["actions"]["stream_trigger"]["class"] == "read_only"
    assert snap["actions"]["stream_trigger"]["state"] == "ready"
    assert snap["actions"]["worker_failover"]["state"] == "unavailable"


def test_cluster_exclusive_action_blocks_when_owner_active():
    cfg = load_control_plane_config(None)
    decision = evaluate_action(cfg, "worker_failover", active_owner="benchmark_parallel", available=True)
    assert decision["allowed"] is False
    assert decision["status_code"] == 409
    assert decision["error_code"] == "cluster_exclusive_conflict"
    assert "Engine comparison rerun" in decision["reason"]


def test_read_only_action_not_blocked_by_exclusive_owner():
    cfg = load_control_plane_config(None)
    statuses = action_statuses(cfg, active_owner="benchmark_parallel", available_actions={"stream_trigger": True})
    assert statuses["stream_trigger"]["state"] == "ready"
