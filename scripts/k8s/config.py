"""Centralized configuration and operational timeout loader for Kubernetes runners."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from src.common.runtime import config_section, env_float, env_int, finite_number, positive_int, read_yaml_mapping

PIPELINE_CONFIG_DEFAULT = Path(__file__).resolve().parents[2] / "config" / "pipeline.yaml"


def load_timeouts_config(path: Path | str | None = None) -> dict[str, Any]:
    """Load and validate operational pipeline settings from config/pipeline.yaml."""
    selected = path if path is not None else os.environ.get("IT4931_PIPELINE_CONFIG", PIPELINE_CONFIG_DEFAULT)
    loaded = read_yaml_mapping(Path(selected))
    timeouts = config_section(loaded, "timeouts")
    resources = config_section(loaded, "resources")
    result = {
        "synthesis": config_section(loaded, "synthesis"),
        "models": config_section(loaded, "models"),
        "streaming": config_section(loaded, "streaming"),
        "execution": config_section(loaded, "execution"),
        "pipeline_steps": config_section(timeouts, "steps"),
        "acceptance": config_section(timeouts, "acceptance"),
        "infrastructure": config_section(timeouts, "infrastructure"),
        "capacity_reserve": config_section(resources, "capacity_reserve"),
    }
    required = (
        (result["synthesis"], "synthesis", "scenario scatter_weeks seed limit_users limit_events"),
        (
            config_section(loaded, "models", "als"),
            "models.als",
            "rank max_iter reg_param alpha strength_col recommendation_k pilot_users max_trials",
        ),
        (config_section(loaded, "models", "graph"), "models.graph", "min_edge_weight reset_probability max_iter"),
        (config_section(loaded, "models", "reorder"), "models.reorder", "half_life_orders"),
        (
            config_section(loaded, "models", "ranker"),
            "models.ranker",
            "max_iter max_depth step_size max_train_users history_candidate_k als_candidate_k "
            "graph_candidate_k graph_anchor_items graph_neighbors_per_item",
        ),
        (
            result["streaming"],
            "streaming",
            "window_short window_long slide watermark trigger_interval "
            "fixture_rate full_rate fixture_duration_seconds full_duration_seconds mongo_top_k full_max_offsets_per_trigger",
        ),
        (result["execution"], "execution", "resume_policy"),
        (result["pipeline_steps"], "timeouts.steps", "input module1 module2 module4 replay_fixture replay_full hybrid"),
        (result["acceptance"], "timeouts.acceptance", "checkpoint_recovery_duration command_timeout"),
        (result["infrastructure"], "timeouts.infrastructure", "rollout_timeout pod_ready_timeout"),
        (result["capacity_reserve"], "resources.capacity_reserve", "cpu_cores memory_gib free_disk_gib"),
    )
    missing = [f"{section}.{key}" for values, section, keys in required for key in keys.split() if key not in values]
    if missing:
        raise ValueError(f"missing required pipeline settings: {', '.join(missing)}")
    for section in ("pipeline_steps", "acceptance", "infrastructure"):
        for name, value in result[section].items():
            positive_int(value, f"{section}.{name}")
    for name in ("scatter_weeks", "limit_events"):
        positive_int(result["synthesis"][name], f"synthesis.{name}")
    if result["synthesis"]["limit_users"] is not None:
        positive_int(result["synthesis"]["limit_users"], "synthesis.limit_users")
    for name in ("fixture_duration_seconds", "full_duration_seconds", "mongo_top_k", "full_max_offsets_per_trigger"):
        positive_int(result["streaming"][name], f"streaming.{name}")
    for name in ("fixture_rate", "full_rate"):
        finite_number(result["streaming"][name], f"streaming.{name}", minimum=1)
    reserve = result["capacity_reserve"]
    if type(reserve["cpu_cores"]) is not int or reserve["cpu_cores"] < 0:
        raise ValueError("capacity_reserve.cpu_cores must be a non-negative integer")
    for field in ("memory_gib", "free_disk_gib"):
        finite_number(reserve[field], f"capacity_reserve.{field}", minimum=0)
    if result["execution"]["resume_policy"] not in ("enabled", "strict", "disabled"):
        raise ValueError("execution.resume_policy must be enabled, strict, or disabled")
    return result


def get_step_timeout(step: str, mode: str = "fixture") -> int:
    variable = f"IT4931_STEP_TIMEOUT_{step.upper()}"
    override = env_int(variable, None)
    if override is not None:
        return positive_int(override, variable)
    steps = load_timeouts_config()["pipeline_steps"]
    key = ("replay_full" if mode == "full" else "replay_fixture") if step == "replay" else step
    return steps[key]


def get_checkpoint_recovery_duration() -> int:
    variable = "IT4931_CHECKPOINT_RECOVERY_DURATION"
    override = env_int(variable, None)
    if override is not None:
        return positive_int(override, variable)
    return load_timeouts_config()["acceptance"]["checkpoint_recovery_duration"]


def get_acceptance_command_timeout() -> int:
    variable = "IT4931_ACCEPTANCE_COMMAND_TIMEOUT"
    override = env_int(variable, None)
    if override is not None:
        return positive_int(override, variable)
    return load_timeouts_config()["acceptance"]["command_timeout"]


def get_infrastructure_timeout(name: str) -> int:
    variable = f"IT4931_{name.upper()}"
    override = env_int(variable, None)
    if override is not None:
        return positive_int(override, variable)
    return load_timeouts_config()["infrastructure"][name]


def get_capacity_reserve() -> dict[str, int | float]:
    reserve = dict(load_timeouts_config()["capacity_reserve"])
    for field, variable, parse in (
        ("cpu_cores", "IT4931_CAPACITY_RESERVE_CPU_CORES", env_int),
        ("memory_gib", "IT4931_CAPACITY_RESERVE_MEMORY_GIB", env_float),
        ("free_disk_gib", "IT4931_CAPACITY_RESERVE_FREE_DISK_GIB", env_float),
    ):
        override = parse(variable, None)
        if override is not None:
            finite_number(override, variable, minimum=0)
            reserve[field] = override
    return reserve


def get_synthesis_config() -> dict[str, Any]:
    return load_timeouts_config()["synthesis"]


def get_models_config() -> dict[str, Any]:
    return load_timeouts_config()["models"]


def get_streaming_config() -> dict[str, Any]:
    return load_timeouts_config()["streaming"]


def get_execution_config() -> dict[str, Any]:
    return load_timeouts_config()["execution"]
