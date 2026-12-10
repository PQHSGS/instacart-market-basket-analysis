"""Shared-cluster control plane for the demo dashboard.

Makes resource ownership/admission explicit so the UI does not imply isolated
parallel execution on a single Spark Standalone cluster.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from src.common.runtime import config_section, read_yaml_mapping


DEFAULT_CONTROL_PLANE = {
    "profile": "single_vm_standalone",
    "note": "Single 4-core Spark Standalone cluster is shared. Streaming and ad-hoc Spark jobs contend for workers; exclusive actions are serialized.",
    "total_cluster_cores": 4,
    "streaming_reserved_cores": 2,
    "adhoc_job_cores": 2,
    "actions": {
        "stream_trigger": {"label": "Kafka scenario trigger (producer)", "class": "read_only"},
        "benchmark_parallel": {"label": "Engine comparison rerun (Spark + Pandas)", "class": "cluster_exclusive"},
        "worker_failover": {"label": "Worker failure recovery drill", "class": "cluster_exclusive"},
        "lakehouse_maintain": {"label": "Iceberg sync/compaction", "class": "cluster_exclusive"},
    },
}


@dataclass(frozen=True)
class ActionSpec:
    key: str
    label: str
    action_class: str  # read_only | cluster_exclusive


def load_control_plane_config(application_root: str | None) -> dict[str, Any]:
    cfg = dict(DEFAULT_CONTROL_PLANE)
    cfg["actions"] = {k: dict(v) for k, v in DEFAULT_CONTROL_PLANE["actions"].items()}
    if not application_root:
        return cfg
    try:
        root = read_yaml_mapping(str((__import__("pathlib").Path(application_root) / "config" / "pipeline.yaml")))
        dashboard = config_section(root, "dashboard")
        demo = config_section(dashboard, "demo_control_plane")
    except Exception:
        return cfg
    for key in ("profile", "note", "total_cluster_cores", "streaming_reserved_cores", "adhoc_job_cores"):
        if key in demo:
            cfg[key] = demo[key]
    actions = demo.get("actions")
    if isinstance(actions, Mapping):
        for action_key, raw in actions.items():
            if not isinstance(raw, Mapping):
                continue
            base = dict(cfg["actions"].get(action_key, {}))
            for field in ("label", "class"):
                if field in raw:
                    base[field] = raw[field]
            cfg["actions"][str(action_key)] = base
    return cfg


def _action_specs(cfg: Mapping[str, Any]) -> dict[str, ActionSpec]:
    specs: dict[str, ActionSpec] = {}
    for key, raw in (cfg.get("actions") or {}).items():
        if not isinstance(raw, Mapping):
            continue
        specs[str(key)] = ActionSpec(
            key=str(key),
            label=str(raw.get("label") or key),
            action_class=str(raw.get("class") or "cluster_exclusive"),
        )
    return specs


def action_statuses(
    cfg: Mapping[str, Any],
    *,
    active_owner: str | None = None,
    available_actions: Mapping[str, bool] | None = None,
) -> dict[str, dict[str, Any]]:
    specs = _action_specs(cfg)
    available_actions = dict(available_actions or {})
    statuses: dict[str, dict[str, Any]] = {}
    for key, spec in specs.items():
        available = bool(available_actions.get(key, True))
        state = "ready"
        reason = None
        if not available:
            state = "unavailable"
            reason = "Required runtime dependency is not available in this environment."
        elif spec.action_class == "cluster_exclusive" and active_owner and active_owner != key:
            owner_label = specs.get(active_owner, ActionSpec(active_owner, active_owner, "cluster_exclusive")).label
            state = "blocked"
            reason = f"Shared Spark cluster is occupied by '{owner_label}'. Wait for it to finish or avoid starting another cluster-exclusive action."
        statuses[key] = {
            "key": key,
            "label": spec.label,
            "class": spec.action_class,
            "state": state,
            "reason": reason,
        }
    return statuses


def evaluate_action(
    cfg: Mapping[str, Any],
    action_key: str,
    *,
    active_owner: str | None = None,
    available: bool = True,
) -> dict[str, Any]:
    specs = _action_specs(cfg)
    spec = specs.get(action_key) or ActionSpec(action_key, action_key, "cluster_exclusive")
    if not available:
        return {
            "allowed": False,
            "status_code": 503,
            "error_code": f"{action_key}_unavailable",
            "state": "unavailable",
            "reason": f"{spec.label} is unavailable in this environment.",
            "label": spec.label,
        }
    if spec.action_class == "cluster_exclusive" and active_owner and active_owner != action_key:
        owner_label = specs.get(active_owner, ActionSpec(active_owner, active_owner, "cluster_exclusive")).label
        return {
            "allowed": False,
            "status_code": 409,
            "error_code": "cluster_exclusive_conflict",
            "state": "blocked",
            "reason": f"Cannot start '{spec.label}' while '{owner_label}' is running on the shared Spark cluster.",
            "label": spec.label,
            "owner": active_owner,
            "owner_label": owner_label,
        }
    return {"allowed": True, "state": "ready", "reason": None, "label": spec.label}


def build_control_plane_snapshot(
    cfg: Mapping[str, Any],
    *,
    active_owner: str | None = None,
    available_actions: Mapping[str, bool] | None = None,
) -> dict[str, Any]:
    return {
        "profile": cfg.get("profile"),
        "note": cfg.get("note"),
        "resource_budget": {
            "total_cluster_cores": int(cfg.get("total_cluster_cores", 4)),
            "streaming_reserved_cores": int(cfg.get("streaming_reserved_cores", 2)),
            "adhoc_job_cores": int(cfg.get("adhoc_job_cores", 2)),
        },
        "active_exclusive_action": active_owner,
        "actions": action_statuses(cfg, active_owner=active_owner, available_actions=available_actions),
    }
