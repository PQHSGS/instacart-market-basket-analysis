"""Configuration and immutable data contracts for the Module 4C ranker."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from ...common.runtime import (
    REPOSITORY_ROOT,
    config_section,
    finite_number,
    nonempty_str,
    positive_int,
    read_yaml_mapping,
    unit_float,
)


@dataclass(frozen=True, slots=True)
class HybridRankingConfig:
    """Validated limits and 3-way weights (alpha=ALS, beta=Graph, gamma=Trend)."""

    als_top_n: int = 20
    trend_top_m: int = 20
    output_top_k: int = 20
    alpha: float = 0.5
    beta: float = 0.2
    gamma: float = 0.3
    epsilon: float = 1e-12
    algorithm_version: str = "hybrid"

    def __post_init__(self) -> None:
        for name, value in (
            ("als_top_n", self.als_top_n),
            ("trend_top_m", self.trend_top_m),
            ("output_top_k", self.output_top_k),
        ):
            parsed = positive_int(value, name)
            if parsed > 20:
                raise ValueError(f"{name} must not exceed 20")

        alpha = unit_float(self.alpha, "alpha")
        beta = unit_float(self.beta, "beta")
        gamma = unit_float(self.gamma, "gamma")
        if abs(alpha + beta + gamma - 1.0) > 1e-9:
            raise ValueError("alpha, beta, and gamma weights must sum to 1")

        epsilon = finite_number(self.epsilon, "epsilon")
        if epsilon <= 0.0:
            raise ValueError("epsilon must be finite and strictly positive")

        nonempty_str(self.algorithm_version, "algorithm_version")

    @classmethod
    def from_pipeline_config(
        cls,
        path: Any = None,
        *,
        alpha: float | None = None,
        beta: float | None = None,
        gamma: float | None = None,
        output_top_k: int | None = None,
    ) -> "HybridRankingConfig":
        cfg_path = Path(path) if path is not None else REPOSITORY_ROOT / "config" / "pipeline.yaml"
        hybrid_cfg = config_section(read_yaml_mapping(cfg_path), "models", "hybrid")
        allowed = {"alpha", "beta", "gamma", "output_top_k", "ablation_weights"}
        if set(hybrid_cfg) - allowed:
            raise ValueError("models.hybrid contains unsupported settings")
        defaults = cls()
        values = {
            "alpha": finite_number(
                alpha if alpha is not None else hybrid_cfg.get("alpha", defaults.alpha),
                "models.hybrid.alpha",
            ),
            "beta": finite_number(
                beta if beta is not None else hybrid_cfg.get("beta", defaults.beta),
                "models.hybrid.beta",
            ),
            "gamma": finite_number(
                gamma if gamma is not None else hybrid_cfg.get("gamma", defaults.gamma),
                "models.hybrid.gamma",
            ),
            "output_top_k": positive_int(
                output_top_k if output_top_k is not None else hybrid_cfg.get("output_top_k", defaults.output_top_k),
                "models.hybrid.output_top_k",
            ),
        }
        return cls(**values)


def load_ablation_weights(path: Any = None) -> tuple[dict[str, Any], ...]:
    """Load validated hybrid sensitivity weight arms from config/pipeline.yaml."""
    cfg_path = Path(path) if path is not None else REPOSITORY_ROOT / "config" / "pipeline.yaml"
    hybrid_cfg = config_section(read_yaml_mapping(cfg_path), "models", "hybrid")
    raw_arms = hybrid_cfg.get("ablation_weights")
    if not isinstance(raw_arms, list) or not raw_arms:
        raise ValueError("models.hybrid.ablation_weights must be a non-empty list")
    arms = []
    seen_labels: set[str] = set()
    for idx, entry in enumerate(raw_arms):
        if not isinstance(entry, Mapping):
            raise ValueError(f"models.hybrid.ablation_weights[{idx}] must be a mapping")
        label = nonempty_str(entry.get("label"), f"models.hybrid.ablation_weights[{idx}].label")
        if label in seen_labels:
            raise ValueError(f"duplicate ablation weight label: {label!r}")
        seen_labels.add(label)
        cfg = HybridRankingConfig(
            alpha=finite_number(entry.get("alpha"), f"{label}.alpha"),
            beta=finite_number(entry.get("beta"), f"{label}.beta"),
            gamma=finite_number(entry.get("gamma"), f"{label}.gamma"),
            output_top_k=positive_int(hybrid_cfg.get("output_top_k", 20), "models.hybrid.output_top_k"),
        )
        arms.append({"label": label, "alpha": cfg.alpha, "beta": cfg.beta, "gamma": cfg.gamma})
    return tuple(arms)


@dataclass(frozen=True, slots=True)
class VerifiedSourceContext:
    """Readiness assertion verifying Module 4A (ALS) and 4B (graph) snapshots."""

    als_available: bool
    graph_available: bool


@dataclass(frozen=True, slots=True)
class ALSRecommendation:
    """One Module 4A row using its published field names."""

    user_id: int
    product_id: int
    als_score: float | None
    als_rank: int


@dataclass(frozen=True, slots=True)
class TrendRecommendation:
    """One Module 3 row's ranking and window-count fields."""

    product_id: int
    trend_score: float
    trend_rank: int
    purchase_count_30m: int = 0
    purchase_count_120m: int = 0


@dataclass(frozen=True, slots=True)
class TrendSnapshot:
    """Explicitly available finalized trend rows or an unavailable snapshot."""

    available: bool
    rows: tuple[TrendRecommendation | Mapping[str, Any], ...] = ()
    window_start: Any | None = None
    window_end: Any | None = None
    unavailable_reason: str | None = None

    def __post_init__(self) -> None:
        if type(self.available) is not bool:
            raise ValueError("trend snapshot available must be a boolean")
        if not isinstance(self.rows, tuple):
            raise ValueError("trend snapshot rows must be an immutable tuple")
        if not self.available and self.rows:
            raise ValueError("unavailable trend snapshot cannot contain rows")
        if self.unavailable_reason is not None and (
            not isinstance(self.unavailable_reason, str) or not self.unavailable_reason.strip()
        ):
            raise ValueError("unavailable_reason must be None or a non-empty string")
        if self.available and self.unavailable_reason is not None:
            raise ValueError("available trend snapshot cannot have an unavailable_reason")


@dataclass(frozen=True, slots=True)
class ProductMetadata:
    """Verified catalog metadata from Module 4B graph collection."""

    product_id: int
    product_name: str
    pagerank: float | None = None


@dataclass(frozen=True, slots=True)
class Recommendation:
    """One final hybrid recommendation prior to persistence metadata."""

    user_id: int
    product_id: int
    product_name: str
    als_score: float | None
    trend_score: float | None
    normalized_als_score: float
    normalized_trend_score: float
    final_score: float
    rank: int
    from_als: bool
    from_trend: bool
    pagerank_score: float | None = None
    normalized_pagerank_score: float = 0.0


@dataclass(frozen=True, slots=True)
class HybridRankingMetadata:
    """Pure scoring and coverage diagnostics for one requested user."""

    mode: str
    reason: str | None
    alpha_requested: float
    beta_requested: float
    gamma_requested: float
    alpha_effective: float
    beta_effective: float
    gamma_effective: float
    algorithm_version: str
    candidate_count: int
    recommendation_count: int
    als_source_available: bool
    graph_source_available: bool
    trend_source_available: bool
    als_source_count: int
    trend_source_count: int
    overlap_count: int
    excluded_trend_product_ids: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class HybridRankingResult:
    """Deterministic Top-K output and metadata returned by the ranker."""

    user_id: int
    recommendations: tuple[Recommendation, ...]
    metadata: HybridRankingMetadata
