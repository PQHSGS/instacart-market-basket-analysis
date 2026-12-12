from src.module4.dashboard.control_plane import action_statuses, build_control_plane_snapshot, evaluate_action, load_control_plane_config


def test_control_plane_defaults_and_classes():
    cfg = load_control_plane_config()
    snap = build_control_plane_snapshot(cfg, active_owner=None, available_actions={"stream_trigger": True, "benchmark_engines": True, "checkpoint_recovery": False, "lakehouse_maintain": True})
    assert snap["resource_budget"]["total_cluster_cores"] == 4
    assert snap["actions"]["stream_trigger"]["class"] == "stream_mutation"
    assert snap["actions"]["stream_trigger"]["state"] == "ready"
    assert snap["actions"]["checkpoint_recovery"]["state"] == "unavailable"


def test_cluster_exclusive_action_blocks_when_owner_active():
    cfg = load_control_plane_config()
    decision = evaluate_action(cfg, "checkpoint_recovery", active_owner="benchmark_engines", available=True)
    assert decision["allowed"] is False
    assert decision["status_code"] == 409
    assert decision["error_code"] == "cluster_exclusive_conflict"
    assert "Engine comparison rerun" in decision["reason"]


def test_stream_mutation_is_blocked_by_an_active_experiment():
    cfg = load_control_plane_config()
    statuses = action_statuses(cfg, active_owner="benchmark_engines", available_actions={"stream_trigger": True})
    assert statuses["stream_trigger"]["state"] == "blocked"
    assert statuses["stress_wave"]["state"] == "blocked"
