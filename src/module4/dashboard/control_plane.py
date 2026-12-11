"""Shared-cluster control plane for the demo dashboard.

Makes resource ownership/admission explicit so the UI does not imply isolated
parallel execution on a single Spark Standalone cluster.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from src.common.runtime import REPOSITORY_ROOT, config_section, positive_int, read_yaml_mapping


@dataclass(frozen=True)
class ActionSpec:
    key: str
    label: str
    action_class: str  # read_only | cluster_exclusive


def load_control_plane_config() -> dict[str, Any]:
    """Validate the canonical resource contract; configuration errors fail startup."""
    root = read_yaml_mapping(REPOSITORY_ROOT / "config/pipeline.yaml")
    cfg = dict(config_section(root, "dashboard", "demo_control_plane"))
    for key in ("total_cluster_cores", "streaming_reserved_cores", "adhoc_job_cores"):
        positive_int(cfg[key], f"dashboard.demo_control_plane.{key}")
    if cfg["streaming_reserved_cores"] + cfg["adhoc_job_cores"] > cfg["total_cluster_cores"]:
        raise ValueError("Control plane reservations exceed cluster capacity")
    for action in config_section(cfg, "actions").values():
        if action["class"] not in {"read_only", "cluster_exclusive"} or not action["label"]:
            raise ValueError("Invalid control plane action")
    return cfg


def _action_specs(cfg: Mapping[str, Any]) -> dict[str, ActionSpec]:
    specs: dict[str, ActionSpec] = {}
    for key, raw in cfg["actions"].items():
        specs[str(key)] = ActionSpec(
            key=str(key),
            label=raw["label"],
            action_class=raw["class"],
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
    spec = specs[action_key]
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
        "profile": cfg["profile"],
        "note": cfg["note"],
        "resource_budget": {
            "total_cluster_cores": cfg["total_cluster_cores"],
            "streaming_reserved_cores": cfg["streaming_reserved_cores"],
            "adhoc_job_cores": cfg["adhoc_job_cores"],
        },
        "active_exclusive_action": active_owner,
        "actions": action_statuses(cfg, active_owner=active_owner, available_actions=available_actions),
    }
