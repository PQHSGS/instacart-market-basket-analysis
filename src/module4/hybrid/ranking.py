"""Pure Python, deterministic 3-way hybrid recommendation ranking."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
import math
from typing import Any

from ...common.runtime import finite_number, nonempty_str, positive_int
from .config import (
    ALSRecommendation,
    HybridRankingConfig,
    HybridRankingMetadata,
    HybridRankingResult,
    ProductMetadata,
    Recommendation,
    TrendRecommendation,
    TrendSnapshot,
    VerifiedSourceContext,
)


class RankingContractError(ValueError):
    """Raised when a published source or catalog violates its data contract."""


class SourceContextError(RankingContractError):
    """Raised when required Module 4A/4B sources have not been verified."""


_RECORD_ACCESSORS = {
    "user_id": lambda r: r.user_id,
    "product_id": lambda r: r.product_id,
    "als_rank": lambda r: r.als_rank,
    "als_score": lambda r: r.als_score,
    "trend_rank": lambda r: r.trend_rank,
    "trend_score": lambda r: r.trend_score,
    "product_name": lambda r: r.product_name,
    "pagerank": lambda r: r.pagerank,
}


def _field(row: Any, key: str, source: str) -> Any:
    if isinstance(row, Mapping):
        if key not in row:
            raise RankingContractError(f"{source}: missing required field {key!r}")
        return row[key]
    if isinstance(row, (ALSRecommendation, TrendRecommendation, ProductMetadata)):
        return _RECORD_ACCESSORS[key](row)
    raise RankingContractError(f"{source}: expected mapping or typed contract record, got {type(row).__name__}")


def _rows(rows: Iterable[Any], source: str) -> tuple[Any, ...]:
    if isinstance(rows, (str, bytes, Mapping)):
        raise RankingContractError(f"{source} must be an iterable of row records")
    try:
        return tuple(rows)
    except TypeError as exc:
        raise RankingContractError(f"{source} must be an iterable of row records") from exc


def _rank_sequence(ranks: list[int], source: str) -> None:
    if len(set(ranks)) != len(ranks):
        raise RankingContractError(f"{source} contains duplicate ranks")
    if set(ranks) != set(range(1, len(ranks) + 1)):
        raise RankingContractError(f"{source} ranks must be contiguous starting at 1")


def _min_max_normalize(scores: dict[int, float], epsilon: float) -> dict[int, float]:
    if not scores:
        return {}
    minimum = min(scores.values())
    maximum = max(scores.values())
    if minimum == maximum:
        return {product_id: 0.0 for product_id in scores}
    span = maximum - minimum
    if math.isfinite(span):
        denominator = span + epsilon
        if math.isfinite(denominator):
            return {product_id: (score - minimum) / denominator for product_id, score in scores.items()}
        scale = max(span, epsilon)
        scaled_denominator = span / scale + epsilon / scale
        return {product_id: ((score - minimum) / scale) / scaled_denominator for product_id, score in scores.items()}

    scale = max(abs(minimum), abs(maximum), epsilon)
    scaled_min = minimum / scale
    scaled_max = maximum / scale
    scaled_eps = epsilon / scale
    denominator = scaled_max - scaled_min + scaled_eps
    return {product_id: (score / scale - scaled_min) / denominator for product_id, score in scores.items()}


def _read_als_rows(requested_user_id: int, input_rows: Iterable[Any], limit: int) -> dict[int, float]:
    rows = _rows(input_rows, "ALS recommendations")
    if len(rows) > limit:
        raise RankingContractError(f"ALS recommendations exceed configured Top-{limit}")
    scores: dict[int, float] = {}
    ranks: list[int] = []
    for row in rows:
        user_id = positive_int(_field(row, "user_id", "ALS recommendation"), "ALS.user_id", error=RankingContractError)
        if user_id != requested_user_id:
            raise RankingContractError(
                f"ALS recommendation user_id {user_id} does not match requested user {requested_user_id}"
            )
        product_id = positive_int(
            _field(row, "product_id", "ALS recommendation"), "ALS.product_id", error=RankingContractError
        )
        rank = positive_int(_field(row, "als_rank", "ALS recommendation"), "ALS.als_rank", error=RankingContractError)
        score = finite_number(_field(row, "als_score", "ALS recommendation"), "ALS.als_score", error=RankingContractError)
        if product_id in scores:
            raise RankingContractError(f"ALS recommendations contain duplicate product_id {product_id}")
        scores[product_id] = score
        ranks.append(rank)
    _rank_sequence(ranks, "ALS recommendations")
    return scores


def _read_trend_rows(snapshot: TrendSnapshot, limit: int) -> dict[int, float]:
    if not isinstance(snapshot, TrendSnapshot):
        raise RankingContractError("trend_snapshot must be a TrendSnapshot")
    if not snapshot.available:
        return {}
    if len(snapshot.rows) > limit:
        raise RankingContractError(f"trending recommendations exceed configured Top-{limit}")
    scores: dict[int, float] = {}
    ranks: list[int] = []
    for row in snapshot.rows:
        product_id = positive_int(
            _field(row, "product_id", "trending recommendation"), "trend.product_id", error=RankingContractError
        )
        rank = positive_int(
            _field(row, "trend_rank", "trending recommendation"), "trend.trend_rank", error=RankingContractError
        )
        score = finite_number(
            _field(row, "trend_score", "trending recommendation"),
            "trend.trend_score",
            minimum=0.0,
            error=RankingContractError,
        )
        if score > 1.0:
            raise RankingContractError("trend.trend_score must be within [0, 1]")
        if product_id in scores:
            raise RankingContractError(f"trending recommendations contain duplicate product_id {product_id}")
        scores[product_id] = score
        ranks.append(rank)
    _rank_sequence(ranks, "trending recommendations")
    return scores


def _read_catalog_details(
    catalog: Iterable[ProductMetadata | Mapping[str, Any]] | Mapping[int, str],
) -> tuple[dict[int, str], dict[int, float]]:
    if isinstance(catalog, Mapping):
        if "product_id" in catalog or "product_name" in catalog:
            catalog_rows: Iterable[Any] = (catalog,)
        else:
            catalog_rows = tuple(
                {"product_id": product_id, "product_name": product_name}
                for product_id, product_name in catalog.items()
            )
    else:
        catalog_rows = catalog

    names: dict[int, str] = {}
    pageranks: dict[int, float] = {}
    for row in _rows(catalog_rows, "product catalog"):
        product_id = positive_int(
            _field(row, "product_id", "product catalog"), "catalog.product_id", error=RankingContractError
        )
        product_name = nonempty_str(
            _field(row, "product_name", "product catalog"),
            f"catalog.product_name[{product_id}]",
            error=RankingContractError,
        )
        if product_id in names:
            raise RankingContractError(f"product catalog contains duplicate product_id {product_id}")
        names[product_id] = product_name
        pr = row.get("pagerank") if isinstance(row, Mapping) else row.pagerank
        if pr is not None:
            pageranks[product_id] = finite_number(
                pr, f"catalog.pagerank[{product_id}]", minimum=0.0, error=RankingContractError
            )
    return names, pageranks


def _normalize_pageranks(
    pagerank_scores: dict[int, float],
    pagerank_bounds: tuple[float, float] | None,
    epsilon: float,
) -> dict[int, float]:
    if not pagerank_scores:
        return {}
    if pagerank_bounds is not None:
        if not isinstance(pagerank_bounds, tuple) or len(pagerank_bounds) != 2:
            raise RankingContractError("pagerank_bounds must be a (min_pagerank, max_pagerank) pair")
        min_pr = finite_number(pagerank_bounds[0], "pagerank_bounds[0]", minimum=0.0, error=RankingContractError)
        max_pr = finite_number(pagerank_bounds[1], "pagerank_bounds[1]", minimum=0.0, error=RankingContractError)
        if min_pr > max_pr:
            raise RankingContractError("pagerank_bounds minimum cannot exceed maximum")
        span = max_pr - min_pr
        normalized: dict[int, float] = {}
        for pid, score in pagerank_scores.items():
            if score < min_pr - 1e-12 or score > max_pr + 1e-12:
                raise RankingContractError(f"catalog.pagerank for product {pid} falls outside global pagerank_bounds")
            clipped = min(max(score, min_pr), max_pr)
            if span > 0.0:
                normalized[pid] = (clipped - min_pr) / (span + epsilon)
            else:
                normalized[pid] = 1.0 if max_pr > 0.0 else 0.0
        return normalized

    min_pr = min(pagerank_scores.values())
    max_pr = max(pagerank_scores.values())
    span = max_pr - min_pr
    return {
        pid: (score - min_pr) / (span + epsilon) if span > 0.0 else (1.0 if max_pr > 0.0 else 0.0)
        for pid, score in pagerank_scores.items()
    }


def _resolve_weights_and_mode(
    config: HybridRankingConfig,
    *,
    has_als: bool,
    trend_available: bool,
    has_pagerank: bool,
    unavailable_reason: str | None,
) -> tuple[str, str, str | None, tuple[float, float, float]]:
    alpha = float(config.alpha)
    beta = float(config.beta) if has_pagerank else 0.0
    gamma = float(config.gamma)

    if has_als and trend_available:
        active_sum = alpha + beta + gamma
        if active_sum == 0.0:
            return "none", "no_candidates", "all_weights_zero_after_pagerank_absence", (0.0, 0.0, 0.0)
        a_eff, b_eff, g_eff = alpha / active_sum, beta / active_sum, gamma / active_sum
        if a_eff == 1.0:
            return "als", "als_only", None, (1.0, 0.0, 0.0)
        if g_eff == 1.0:
            return "trend", "trend_only", None, (0.0, 0.0, 1.0)
        if g_eff == 0.0:
            return "als", "als_graph_only", None, (a_eff, b_eff, 0.0)
        if a_eff == 0.0:
            return "trend", "graph_trend_only", None, (0.0, b_eff, g_eff)
        return "both", "hybrid", None, (a_eff, b_eff, g_eff)

    if has_als:
        ab_sum = alpha + beta
        weights = (alpha / ab_sum, beta / ab_sum, 0.0) if ab_sum > 0.0 else (1.0, 0.0, 0.0)
        return "als", "als_fallback_trend_unavailable", unavailable_reason or "trend_snapshot_unavailable", weights

    if trend_available:
        return "trend", "cold_user_trend_only", "user_has_no_als_recommendations", (0.0, 0.0, 1.0)

    return "none", "no_candidates", "user_has_no_als_recommendations_and_trend_snapshot_unavailable", (0.0, 0.0, 0.0)


def rank_hybrid_recommendations(
    user_id: int,
    als_recommendations: Iterable[Any],
    trend_snapshot: TrendSnapshot,
    product_catalog: Iterable[ProductMetadata | Mapping[str, Any]] | Mapping[int, str],
    source_context: VerifiedSourceContext,
    config: HybridRankingConfig = HybridRankingConfig(),
    *,
    pagerank_bounds: tuple[float, float] | None = None,
) -> HybridRankingResult:
    """Rank one user's ALS, PageRank, and finalized trend candidates deterministically."""
    requested_user_id = positive_int(user_id, "user_id", error=RankingContractError)
    if not isinstance(source_context, VerifiedSourceContext):
        raise SourceContextError("source_context must be a VerifiedSourceContext")
    if type(source_context.als_available) is not bool or type(source_context.graph_available) is not bool:
        raise SourceContextError("ALS and graph source availability must be booleans")
    if not source_context.als_available or not source_context.graph_available:
        unavailable = [
            name
            for name, ok in (("ALS", source_context.als_available), ("graph", source_context.graph_available))
            if not ok
        ]
        raise SourceContextError(
            f"required source context is unavailable: {', '.join(unavailable)}; cannot classify user as cold"
        )
    if not isinstance(config, HybridRankingConfig):
        raise RankingContractError("config must be a HybridRankingConfig")

    als_scores = _read_als_rows(requested_user_id, als_recommendations, config.als_top_n)
    trend_scores = _read_trend_rows(trend_snapshot, config.trend_top_m)
    catalog, pagerank_scores = _read_catalog_details(product_catalog)

    for product_id in als_scores:
        if product_id not in catalog:
            raise RankingContractError(
                f"ALS product {product_id} is missing from the verified product catalog"
            )

    excluded_trend_product_ids = tuple(sorted(set(trend_scores).difference(catalog)))

    normalized_als = _min_max_normalize(als_scores, config.epsilon)
    max_trend_score = max(trend_scores.values(), default=0.0)
    normalized_trend = (
        {pid: 0.0 for pid in trend_scores}
        if max_trend_score == 0.0
        else {pid: score / (max_trend_score + config.epsilon) for pid, score in trend_scores.items()}
    )
    normalized_pr = _normalize_pageranks(pagerank_scores, pagerank_bounds, config.epsilon)

    candidate_source, mode, reason, (a_eff, b_eff, g_eff) = _resolve_weights_and_mode(
        config,
        has_als=bool(als_scores),
        trend_available=trend_snapshot.available,
        has_pagerank=bool(pagerank_scores),
        unavailable_reason=trend_snapshot.unavailable_reason,
    )

    if candidate_source == "als":
        candidate_ids = set(als_scores)
    elif candidate_source == "trend":
        candidate_ids = set(trend_scores)
    elif candidate_source == "both":
        candidate_ids = set(als_scores).union(trend_scores)
    else:
        candidate_ids = set()
    candidate_ids.difference_update(excluded_trend_product_ids)

    if not candidate_ids and mode != "no_candidates":
        if candidate_source == "trend":
            reason = "trend_snapshot_empty" if not trend_scores else "trend_candidates_missing_from_catalog"
        elif candidate_source == "als":
            reason = "user_has_no_als_recommendations"
        else:
            reason = "selected_sources_have_no_candidates"

    candidates = []
    for product_id in candidate_ids:
        from_als = product_id in als_scores
        from_trend = product_id in trend_scores
        n_als = normalized_als.get(product_id, 0.0)
        n_trend = normalized_trend.get(product_id, 0.0)
        n_pr = normalized_pr.get(product_id, 0.0)
        final_score = a_eff * n_als + b_eff * n_pr + g_eff * n_trend
        candidates.append(
            Recommendation(
                user_id=requested_user_id,
                product_id=product_id,
                product_name=catalog[product_id],
                als_score=als_scores.get(product_id) if from_als else None,
                trend_score=trend_scores.get(product_id) if from_trend else None,
                normalized_als_score=n_als,
                normalized_trend_score=n_trend,
                final_score=final_score,
                rank=0,
                from_als=from_als,
                from_trend=from_trend,
                pagerank_score=pagerank_scores.get(product_id),
                normalized_pagerank_score=n_pr,
            )
        )

    ordered = sorted(candidates, key=lambda row: (-row.final_score, row.product_id))
    recommendations = tuple(
        Recommendation(
            user_id=row.user_id,
            product_id=row.product_id,
            product_name=row.product_name,
            als_score=row.als_score,
            trend_score=row.trend_score,
            normalized_als_score=row.normalized_als_score,
            normalized_trend_score=row.normalized_trend_score,
            final_score=row.final_score,
            rank=rank,
            from_als=row.from_als,
            from_trend=row.from_trend,
            pagerank_score=row.pagerank_score,
            normalized_pagerank_score=row.normalized_pagerank_score,
        )
        for rank, row in enumerate(ordered[: config.output_top_k], start=1)
    )

    metadata = HybridRankingMetadata(
        mode=mode,
        reason=reason,
        alpha_requested=float(config.alpha),
        beta_requested=float(config.beta),
        gamma_requested=float(config.gamma),
        alpha_effective=a_eff,
        beta_effective=b_eff,
        gamma_effective=g_eff,
        algorithm_version=config.algorithm_version,
        candidate_count=len(candidate_ids),
        recommendation_count=len(recommendations),
        als_source_available=source_context.als_available,
        graph_source_available=source_context.graph_available,
        trend_source_available=trend_snapshot.available,
        als_source_count=len(als_scores),
        trend_source_count=len(trend_scores),
        overlap_count=len(set(als_scores).intersection(trend_scores)),
        excluded_trend_product_ids=excluded_trend_product_ids,
    )
    return HybridRankingResult(
        user_id=requested_user_id,
        recommendations=recommendations,
        metadata=metadata,
    )
