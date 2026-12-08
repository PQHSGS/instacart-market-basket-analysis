"""SyntheticConfig — the knobs that fully describe one generated feed.

The generator reads exactly one object, so a scenario is reproducible and
documentable. See docs/docker.md#syntheticconfig-and-scenarios.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re

from ..common.runtime import REPOSITORY_ROOT, config_section, read_yaml_mapping

INT32_MAX = 2**31 - 1
PARQUET_COMPRESSION = "zstd"
ORDER_HOUR_INTEGER = re.compile(r"[0-9]{1,2}\Z")
RAW_COLUMNS = {
    "orders": (
        "order_id", "user_id", "eval_set", "order_number", "order_dow",
        "order_hour_of_day", "days_since_prior_order",
    ),
    "order_products__prior": ("order_id", "product_id", "add_to_cart_order", "reordered"),
    "order_products__train": ("order_id", "product_id", "add_to_cart_order", "reordered"),
    "products": ("product_id", "product_name", "aisle_id", "department_id"),
    "aisles": ("aisle_id", "aisle"),
    "departments": ("department_id", "department"),
}


def validate_cart_position_range(minimum: int, maximum: int) -> tuple[int, int]:
    """Reject cart-position bounds that cannot be represented as positive int32."""
    if (
        type(minimum) is not int
        or type(maximum) is not int
        or minimum < 1
        or maximum < minimum
        or maximum > INT32_MAX
    ):
        raise ValueError("add_to_cart_order values must be positive int32 integers")
    return minimum, maximum


SCATTER_WINDOW_WEEKS = (1, 4, 13, 26, 52)
TIME_MODES = ("uniform", "hash")


@dataclass(frozen=True)
class DeltaSampler:
    """Distribution of the seconds between two item-adds inside a basket.

    - exponential: Poisson arrivals -> Exp(mean) clipped to [lo, hi].
    - uniform:     flat gaps in [lo, hi].
    """

    kind: str
    mean_s: float | None = None
    lo_s: float = 5.0
    hi_s: float = 120.0

    @classmethod
    def exponential(cls, mean_s: float, lo_s: float, hi_s: float) -> "DeltaSampler":
        return cls("exponential", mean_s, lo_s, hi_s)

    @classmethod
    def uniform(cls, lo_s: float, hi_s: float) -> "DeltaSampler":
        return cls("uniform", None, lo_s, hi_s)

    def validate(self) -> None:
        """Reject unsupported distributions or invalid distribution parameters."""
        if self.kind == "exponential":
            if self.mean_s is None or not (5.0 <= self.mean_s <= 300.0):
                raise ValueError(f"exponential mean out of range: {self.mean_s}")
            if self.lo_s <= 0 or self.hi_s < self.lo_s:
                raise ValueError(
                    f"exponential bounds must satisfy 0 < lo <= hi: {self.lo_s}, {self.hi_s}"
                )
        elif self.kind == "uniform":
            if self.lo_s <= 0 or self.hi_s <= self.lo_s:
                raise ValueError(
                    f"uniform bounds must satisfy 0 < lo < hi: {self.lo_s}, {self.hi_s}"
                )
        else:
            raise ValueError(f"unknown delta kind: {self.kind!r}")

    def to_dict(self) -> dict:
        """Return the distribution parameters recorded in feed manifests."""
        return {"kind": self.kind, "mean_s": self.mean_s, "lo_s": self.lo_s, "hi_s": self.hi_s}


@dataclass(frozen=True)
class SyntheticConfig:
    """Immutable seed, timing, and user-limit settings for one generated feed."""

    seed: int = 42
    scatter_window_weeks: int = 13
    time_mode: str = "uniform"
    delta: DeltaSampler = DeltaSampler.exponential(30.0, 5.0, 120.0)
    limit_users: int | None = None

    @classmethod
    def from_scenario(
        cls,
        scenario: str,
        *,
        seed: int | None = None,
        scatter_window_weeks: int | None = None,
        time_mode: str | None = None,
        limit_users: int | None = None,
    ) -> "SyntheticConfig":
        """Build a validated preset, replacing only options supplied as non-None."""
        if scenario not in SCENARIOS:
            raise ValueError(f"unknown scenario {scenario!r}; choose from {sorted(SCENARIOS)}")
        kwargs = dict(SCENARIOS[scenario])
        if seed is not None:
            kwargs["seed"] = seed
        if scatter_window_weeks is not None:
            kwargs["scatter_window_weeks"] = scatter_window_weeks
        if time_mode is not None:
            kwargs["time_mode"] = time_mode
        if limit_users is not None:
            kwargs["limit_users"] = limit_users
        config = cls(**kwargs)
        config.validate()
        return config

    def validate(self) -> None:
        """Validate feed settings and the nested item-gap distribution."""
        if self.scatter_window_weeks not in SCATTER_WINDOW_WEEKS:
            raise ValueError(
                f"scatter_window_weeks must be one of {SCATTER_WINDOW_WEEKS}, "
                f"got {self.scatter_window_weeks}"
            )
        if self.time_mode not in TIME_MODES:
            raise ValueError(f"time_mode must be one of {TIME_MODES}")
        if self.limit_users is not None and self.limit_users <= 0:
            raise ValueError(f"limit_users must be positive, got {self.limit_users}")
        self.delta.validate()

    @classmethod
    def from_pipeline_config(
        cls,
        path: Path | None = None,
        *,
        scenario: str | None = None,
        seed: int | None = None,
        scatter_window_weeks: int | None = None,
        time_mode: str | None = None,
        limit_users: int | None = None,
    ) -> "SyntheticConfig":
        """Load synthesis defaults from config/pipeline.yaml, applying non-None overrides."""
        yaml_path = path if path is not None else REPOSITORY_ROOT / "config" / "pipeline.yaml"
        section = config_section(read_yaml_mapping(yaml_path), "synthesis")
        resolved_scenario = scenario if scenario is not None else str(section["scenario"])
        resolved_seed = seed if seed is not None else int(section["seed"])
        resolved_weeks = (
            scatter_window_weeks
            if scatter_window_weeks is not None
            else int(section["scatter_weeks"])
        )
        resolved_time_mode = (
            time_mode
            if time_mode is not None
            else (str(section["time_mode"]) if scenario is None else None)
        )
        resolved_limit = (
            limit_users
            if limit_users is not None
            else (int(section["limit_users"]) if section.get("limit_users") is not None else None)
        )
        delta_cfg = section.get("delta_sampler")
        config = cls.from_scenario(
            resolved_scenario,
            seed=resolved_seed,
            scatter_window_weeks=resolved_weeks,
            time_mode=resolved_time_mode,
            limit_users=resolved_limit,
        )
        if scenario is None and isinstance(delta_cfg, dict):
            kind = str(delta_cfg["kind"])
            if kind == "uniform":
                delta = DeltaSampler.uniform(float(delta_cfg["lo_s"]), float(delta_cfg["hi_s"]))
            else:
                delta = DeltaSampler.exponential(
                    float(delta_cfg["mean_s"]),
                    float(delta_cfg["lo_s"]),
                    float(delta_cfg["hi_s"]),
                )
            config = cls(
                seed=config.seed,
                scatter_window_weeks=config.scatter_window_weeks,
                time_mode=config.time_mode,
                delta=delta,
                limit_users=config.limit_users,
            )
            config.validate()
        return config

    def to_dict(self) -> dict:
        """Return manifest settings with the nested sampler serialized as a dict."""
        return {
            "seed": self.seed,
            "scatter_window_weeks": self.scatter_window_weeks,
            "time_mode": self.time_mode,
            "delta": self.delta.to_dict(),
            "limit_users": self.limit_users,
        }


SCENARIOS: dict[str, dict] = {
    "default": dict(
        delta=DeltaSampler.exponential(30.0, 5.0, 120.0),
        time_mode="uniform",
    ),
    "mobile-fast": dict(
        delta=DeltaSampler.exponential(20.0, 3.0, 90.0),
        time_mode="uniform",
    ),
    "desktop-browse": dict(
        delta=DeltaSampler.exponential(40.0, 10.0, 240.0),
        time_mode="uniform",
    ),
    "uniform": dict(
        delta=DeltaSampler.uniform(15.0, 50.0),
        time_mode="uniform",
    ),
    "deterministic": dict(
        delta=DeltaSampler.exponential(30.0, 5.0, 120.0),
        time_mode="hash",
    ),
}


def preset_summary() -> str:
    """Describe presets in their declared order for the generator CLI."""
    lines = []
    for name, scenario in SCENARIOS.items():
        delta = scenario["delta"]
        if delta.kind == "exponential":
            params = f"Exp(mean={delta.mean_s}s, clip=[{delta.lo_s}, {delta.hi_s}]s)"
        else:
            params = f"U([{delta.lo_s}, {delta.hi_s}]s)"
        lines.append(f"  {name:<16s} {delta.kind:<12s} {params:<42s} time={scenario['time_mode']}")
    return "\n".join(lines)
