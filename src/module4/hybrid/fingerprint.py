"""Deterministic snapshotting, payload fingerprinting, and Mongo document builders for Module 4C."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import math
from numbers import Real
import re
from typing import Any

from src.common.runtime import aware_utc_millisecond, positive_int, stored_utc, strict_canonical_json
from src.module3.trend_bundle import BUNDLE_SCHEMA_VERSION

from .config import (
    HybridRankingConfig,
    HybridRankingMetadata,
    HybridRankingResult,
    Recommendation,
)
from .data import CapturedUserSources
from .trend_reader import TrendSnapshotReadResult


SERVING_SCHEMA_VERSION = 1
MAX_FINAL_RECOMMENDATIONS = 20
_SHA256_PATTERN = re.compile(r"[0-9a-f]{64}\Z")


class HybridPublisherError(RuntimeError):
    """Base error for final recommendation preparation and publication."""


class HybridSnapshotContractError(HybridPublisherError, ValueError):
    """Inputs or ranked output violate the C1-C5 serving contract."""


class HybridPublicationConflictError(HybridPublisherError):
    """An immutable version or per-user pointer conflicts with this request."""


@dataclass(frozen=True, slots=True)
class PreparedHybridSnapshot:
    """Pure, validated logical content ready for immutable row publication."""

    user_id: int
    serving_version: str
    input_content_sha256: str
    input_fingerprint_payload_json: str
    fingerprint_sha256: str
    fingerprint_payload_json: str
    algorithm_version: str
    ranking_config_sha256: str
    als_top_n: int
    trend_top_m: int
    output_top_k: int
    epsilon: float
    alpha_requested: float
    beta_requested: float
    gamma_requested: float
    alpha_effective: float
    beta_effective: float
    gamma_effective: float
    pagerank_bounds: tuple[float, float] | None
    mode: str
    reason: str | None
    source_run_id: str
    model_version: str
    graph_version: str
    trend_source_namespace: str
    trend_source_scope: str | None
    trend_window_start: datetime | None
    trend_window_end: datetime | None
    trend_content_sha256: str | None
    as_of_event_time: datetime
    rows: tuple[Recommendation, ...]

    @property
    def expected_rows(self) -> int:
        return len(self.rows)


def _nonempty_string(value: Any, field: str, *, maximum: int | None = 256) -> str:
    if (
        not isinstance(value, str)
        or not value
        or value != value.strip()
        or (maximum is not None and len(value) > maximum)
        or "\x00" in value
    ):
        raise HybridSnapshotContractError(f"{field} must be a stable non-empty string")
    return value


def _stored_bson_utc(value: Any, field: str) -> datetime:
    if not isinstance(value, datetime):
        raise HybridPublicationConflictError(f"existing pointer {field} is not a BSON datetime")
    normalized = stored_utc(value, field, error=HybridPublicationConflictError)
    if normalized.microsecond % 1000:
        raise HybridPublicationConflictError(f"existing pointer {field} is not BSON millisecond-aligned")
    return normalized


def _finite_float(value: Any, field: str, *, nullable: bool = False) -> float | None:
    if value is None and nullable:
        return None
    if isinstance(value, bool) or not isinstance(value, Real):
        raise HybridSnapshotContractError(f"{field} must be a finite number")
    try:
        number = float(value)
    except (OverflowError, ValueError) as exc:
        raise HybridSnapshotContractError(f"{field} must be a finite number") from exc
    if not math.isfinite(number):
        raise HybridSnapshotContractError(f"{field} must be a finite number")
    return number


def _unit_float(value: Any, field: str) -> float:
    number = _finite_float(value, field)
    assert number is not None
    if not 0.0 <= number <= 1.0:
        raise HybridSnapshotContractError(f"{field} must be within [0, 1]")
    return number


def _float_token(value: float | None) -> str | None:
    return None if value is None else float(value).hex()


def _bounds_tokens(bounds: tuple[float, float] | None) -> list[str] | None:
    return None if bounds is None else [_float_token(bounds[0]), _float_token(bounds[1])]


def _canonical_json(payload: Any) -> str:
    try:
        return strict_canonical_json(payload)
    except (TypeError, ValueError) as exc:
        raise HybridSnapshotContractError("fingerprint payload is not canonical JSON") from exc


def _sha256(payload: Any) -> str:
    return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


def _time_token(value: datetime | None) -> str | None:
    return None if value is None else value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _config_payload(config: HybridRankingConfig) -> dict[str, Any]:
    return {
        "als_top_n": config.als_top_n,
        "trend_top_m": config.trend_top_m,
        "output_top_k": config.output_top_k,
        "alpha": _float_token(float(config.alpha)),
        "beta": _float_token(float(config.beta)),
        "gamma": _float_token(float(config.gamma)),
        "epsilon": _float_token(float(config.epsilon)),
        "algorithm_version": config.algorithm_version,
    }


def _canonical_recommendation(row: Recommendation, index: int) -> Recommendation:
    if not isinstance(row, Recommendation):
        raise HybridSnapshotContractError(f"recommendations[{index}] must be a Recommendation")
    positive_int(row.user_id, f"recommendations[{index}].user_id", error=HybridSnapshotContractError)
    positive_int(row.product_id, f"recommendations[{index}].product_id", error=HybridSnapshotContractError)
    positive_int(row.rank, f"recommendations[{index}].rank", error=HybridSnapshotContractError)
    _nonempty_string(row.product_name, f"recommendations[{index}].product_name", maximum=None)
    if type(row.from_als) is not bool or type(row.from_trend) is not bool:
        raise HybridSnapshotContractError(f"recommendations[{index}] modality flags must be booleans")
    if not row.from_als and not row.from_trend:
        raise HybridSnapshotContractError(f"recommendations[{index}] has no source modality")

    als_score = _finite_float(row.als_score, f"recommendations[{index}].als_score", nullable=True)
    trend_score = _finite_float(row.trend_score, f"recommendations[{index}].trend_score", nullable=True)
    if row.from_als != (als_score is not None):
        raise HybridSnapshotContractError(f"recommendations[{index}] ALS score nullability disagrees with from_als")
    if row.from_trend != (trend_score is not None):
        raise HybridSnapshotContractError(f"recommendations[{index}] trend score nullability disagrees with from_trend")
    if trend_score is not None and not 0.0 <= trend_score <= 1.0:
        raise HybridSnapshotContractError(f"recommendations[{index}].trend_score must be within [0, 1]")

    normalized_als = _unit_float(row.normalized_als_score, f"recommendations[{index}].normalized_als_score")
    normalized_trend = _unit_float(row.normalized_trend_score, f"recommendations[{index}].normalized_trend_score")
    final_score = _unit_float(row.final_score, f"recommendations[{index}].final_score")
    if not row.from_als and normalized_als != 0.0:
        raise HybridSnapshotContractError(f"recommendations[{index}] normalized ALS score must be zero when absent")
    if not row.from_trend and normalized_trend != 0.0:
        raise HybridSnapshotContractError(f"recommendations[{index}] normalized trend score must be zero when absent")
    pagerank_score = _finite_float(row.pagerank_score, f"recommendations[{index}].pagerank_score", nullable=True)
    if pagerank_score is not None and pagerank_score < 0.0:
        raise HybridSnapshotContractError(f"recommendations[{index}].pagerank_score must be non-negative")
    normalized_pagerank = _unit_float(row.normalized_pagerank_score, f"recommendations[{index}].normalized_pagerank_score")
    if pagerank_score is None and normalized_pagerank != 0.0:
        raise HybridSnapshotContractError(
            f"recommendations[{index}] normalized PageRank score must be zero when PageRank is absent"
        )
    return Recommendation(
        user_id=row.user_id,
        product_id=row.product_id,
        product_name=row.product_name,
        als_score=als_score,
        trend_score=trend_score,
        normalized_als_score=normalized_als,
        normalized_trend_score=normalized_trend,
        final_score=final_score,
        rank=row.rank,
        from_als=row.from_als,
        from_trend=row.from_trend,
        pagerank_score=pagerank_score,
        normalized_pagerank_score=normalized_pagerank,
    )


def _output_row_payload(row: Recommendation) -> dict[str, Any]:
    return {
        "rank": row.rank,
        "product_id": row.product_id,
        "product_name": row.product_name,
        "als_score": _float_token(row.als_score),
        "trend_score": _float_token(row.trend_score),
        "pagerank_score": _float_token(row.pagerank_score),
        "normalized_als_score": _float_token(row.normalized_als_score),
        "normalized_pagerank_score": _float_token(row.normalized_pagerank_score),
        "normalized_trend_score": _float_token(row.normalized_trend_score),
        "final_score": _float_token(row.final_score),
        "from_als": row.from_als,
        "from_trend": row.from_trend,
    }


def _source_input_payload(
    captured: CapturedUserSources,
    trend_result: TrendSnapshotReadResult,
    as_of_event_time: datetime,
    config: HybridRankingConfig,
    metadata: HybridRankingMetadata,
) -> dict[str, Any]:
    als_rows = sorted(
        (
            {
                "user_id": positive_int(row.user_id, "captured ALS user_id", error=HybridSnapshotContractError),
                "product_id": positive_int(row.product_id, "captured ALS product_id", error=HybridSnapshotContractError),
                "als_rank": positive_int(row.als_rank, "captured ALS rank", error=HybridSnapshotContractError),
                "als_score": _float_token(_finite_float(row.als_score, "captured ALS score", nullable=True)),
            }
            for row in captured.als_recommendations
        ),
        key=lambda value: (value["als_rank"], value["product_id"]),
    )

    catalog_rows = []
    for row in captured.product_catalog:
        pid = positive_int(row.product_id, "captured catalog product_id", error=HybridSnapshotContractError)
        if not isinstance(row.product_name, str) or not row.product_name.strip():
            raise HybridSnapshotContractError("captured catalog product_name must be non-empty")
        entry: dict[str, Any] = {"product_id": pid, "product_name": row.product_name}
        if row.pagerank is not None:
            entry["pagerank"] = _float_token(float(row.pagerank))
        catalog_rows.append(entry)
    catalog_rows.sort(key=lambda value: value["product_id"])

    trend_rows = sorted(
        (
            {
                "product_id": positive_int(row.product_id, "captured trend product_id", error=HybridSnapshotContractError),
                "trend_rank": positive_int(row.trend_rank, "captured trend rank", error=HybridSnapshotContractError),
                "trend_score": _float_token(_unit_float(row.trend_score, "captured trend score")),
            }
            for row in trend_result.trend_recommendations
        ),
        key=lambda value: (value["trend_rank"], value["product_id"]),
    )

    return {
        "schema_version": SERVING_SCHEMA_VERSION,
        "user_id": captured.user_id,
        "source": {
            "source_run_id": captured.run_id,
            "model_version": captured.model_version,
            "graph_version": captured.graph_version,
        },
        "pagerank_bounds": _bounds_tokens(captured.pagerank_bounds),
        "as_of_event_time": _time_token(as_of_event_time),
        "trend": {
            "status": trend_result.status,
            "reason": trend_result.reason,
            "schema_version": trend_result.schema_version,
            "config_hash": trend_result.config_hash,
            "source_namespace": trend_result.source_namespace,
            "source_scope": trend_result.source_scope,
            "window_start": _time_token(trend_result.window_start),
            "window_end": _time_token(trend_result.window_end),
            "content_sha256": trend_result.content_sha256,
            "recommendations": trend_rows,
        },
        "als_recommendations": als_rows,
        "product_catalog": catalog_rows,
        "ranking_config": _config_payload(config),
        "mode": metadata.mode,
        "reason": metadata.reason,
        "alpha_effective": _float_token(metadata.alpha_effective),
        "beta_effective": _float_token(metadata.beta_effective),
        "gamma_effective": _float_token(metadata.gamma_effective),
    }


def prepare_hybrid_snapshot(
    captured_sources: CapturedUserSources,
    trend_result: TrendSnapshotReadResult,
    ranking_result: HybridRankingResult,
    ranking_config: HybridRankingConfig,
    *,
    as_of_event_time: datetime,
) -> PreparedHybridSnapshot:
    """Validate C1-C5 boundary invariants and derive a deterministic per-user version."""
    user_id = positive_int(captured_sources.user_id, "captured_sources.user_id", error=HybridSnapshotContractError)
    if positive_int(ranking_result.user_id, "ranking_result.user_id", error=HybridSnapshotContractError) != user_id:
        raise HybridSnapshotContractError("ranking result user_id does not match captured sources")
    if len(ranking_result.recommendations) > min(MAX_FINAL_RECOMMENDATIONS, ranking_config.output_top_k):
        raise HybridSnapshotContractError("recommendation output exceeds resolved Top-K")
    if not captured_sources.source_context.als_available or not captured_sources.source_context.graph_available:
        raise HybridSnapshotContractError("captured A/B source context is not fully available")

    run_id = _nonempty_string(captured_sources.run_id, "source_run_id", maximum=80)
    model_version = _nonempty_string(captured_sources.model_version, "model_version", maximum=80)
    graph_version = _nonempty_string(captured_sources.graph_version, "graph_version", maximum=80)
    for value, field in ((run_id, "source_run_id"), (model_version, "model_version"), (graph_version, "graph_version")):
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", value) is None or ".." in value:
            raise HybridSnapshotContractError(f"{field} is not a valid source version")

    as_of = aware_utc_millisecond(as_of_event_time, "as_of_event_time", error=HybridSnapshotContractError)
    metadata = ranking_result.metadata
    _nonempty_string(metadata.mode, "ranking metadata mode", maximum=None)
    if metadata.algorithm_version != ranking_config.algorithm_version:
        raise HybridSnapshotContractError("ranking algorithm version does not match its config")
    a_req = _unit_float(metadata.alpha_requested, "alpha_requested")
    b_req = _unit_float(metadata.beta_requested, "beta_requested")
    g_req = _unit_float(metadata.gamma_requested, "gamma_requested")
    a_eff = _unit_float(metadata.alpha_effective, "alpha_effective")
    b_eff = _unit_float(metadata.beta_effective, "beta_effective")
    g_eff = _unit_float(metadata.gamma_effective, "gamma_effective")

    trend_namespace = _nonempty_string(trend_result.source_namespace, "trend_source_namespace")
    trend_scope = (
        _nonempty_string(trend_result.source_scope, "trend_source_scope", maximum=128)
        if trend_result.source_scope is not None
        else None
    )
    trend_start = (
        aware_utc_millisecond(trend_result.window_start, "trend_window_start", error=HybridSnapshotContractError)
        if trend_result.window_start is not None
        else None
    )
    trend_end = (
        aware_utc_millisecond(trend_result.window_end, "trend_window_end", error=HybridSnapshotContractError)
        if trend_result.window_end is not None
        else None
    )
    if (trend_start is None) != (trend_end is None) or (trend_start is not None and trend_start >= trend_end):
        raise HybridSnapshotContractError("trend window bounds must be valid and ordered")
    if trend_end is not None and trend_end > as_of:
        raise HybridSnapshotContractError("trend_window_end must not exceed as_of_event_time")
    trend_hash = trend_result.content_sha256
    if trend_hash is not None and (not isinstance(trend_hash, str) or _SHA256_PATTERN.fullmatch(trend_hash) is None):
        raise HybridSnapshotContractError("trend_content_sha256 must be lowercase hexadecimal SHA-256")
    if trend_result.available and (
        trend_scope is None
        or trend_start is None
        or trend_end is None
        or trend_hash is None
        or trend_result.config_hash is None
        or trend_result.schema_version != BUNDLE_SCHEMA_VERSION
    ):
        raise HybridSnapshotContractError("available C5 trend result is missing verified provenance")

    rows = tuple(
        sorted(
            (_canonical_recommendation(row, i) for i, row in enumerate(ranking_result.recommendations)),
            key=lambda row: row.rank,
        )
    )
    if any(row.user_id != user_id for row in rows):
        raise HybridSnapshotContractError("recommendation rows contain a different user_id")
    if len({row.product_id for row in rows}) != len(rows):
        raise HybridSnapshotContractError("recommendations contain duplicate product IDs")
    if [row.rank for row in rows] != list(range(1, len(rows) + 1)):
        raise HybridSnapshotContractError("recommendation ranks must be unique and contiguous from 1")
    if not rows and (metadata.mode == "" or not metadata.reason):
        raise HybridSnapshotContractError("empty results require a descriptive mode and reason")

    config_payload = _config_payload(ranking_config)
    config_sha256 = _sha256(config_payload)
    input_payload = _source_input_payload(captured_sources, trend_result, as_of, ranking_config, metadata)
    input_payload_json = _canonical_json(input_payload)
    input_sha256 = hashlib.sha256(input_payload_json.encode("utf-8")).hexdigest()
    fingerprint_payload = {
        "schema_version": SERVING_SCHEMA_VERSION,
        "user_id": user_id,
        "input_content_sha256": input_sha256,
        "source_run_id": run_id,
        "model_version": model_version,
        "graph_version": graph_version,
        "pagerank_bounds": _bounds_tokens(captured_sources.pagerank_bounds),
        "trend_source_namespace": trend_namespace,
        "trend_source_scope": trend_scope,
        "trend_window_start": _time_token(trend_start),
        "trend_window_end": _time_token(trend_end),
        "trend_content_sha256": trend_hash,
        "as_of_event_time": _time_token(as_of),
        "algorithm_version": ranking_config.algorithm_version,
        "ranking_config": config_payload,
        "mode": metadata.mode,
        "reason": metadata.reason,
        "alpha_effective": _float_token(a_eff),
        "beta_effective": _float_token(b_eff),
        "gamma_effective": _float_token(g_eff),
        "recommendations": [_output_row_payload(row) for row in rows],
    }
    fingerprint_json = _canonical_json(fingerprint_payload)
    fingerprint_sha256 = hashlib.sha256(fingerprint_json.encode("utf-8")).hexdigest()
    serving_version = f"hybrid:{fingerprint_sha256}"

    return PreparedHybridSnapshot(
        user_id=user_id,
        serving_version=serving_version,
        input_content_sha256=input_sha256,
        input_fingerprint_payload_json=input_payload_json,
        fingerprint_sha256=fingerprint_sha256,
        fingerprint_payload_json=fingerprint_json,
        algorithm_version=ranking_config.algorithm_version,
        ranking_config_sha256=config_sha256,
        als_top_n=ranking_config.als_top_n,
        trend_top_m=ranking_config.trend_top_m,
        output_top_k=ranking_config.output_top_k,
        epsilon=float(ranking_config.epsilon),
        alpha_requested=a_req,
        beta_requested=b_req,
        gamma_requested=g_req,
        alpha_effective=a_eff,
        beta_effective=b_eff,
        gamma_effective=g_eff,
        pagerank_bounds=captured_sources.pagerank_bounds,
        mode=metadata.mode,
        reason=metadata.reason,
        source_run_id=run_id,
        model_version=model_version,
        graph_version=graph_version,
        trend_source_namespace=trend_namespace,
        trend_source_scope=trend_scope,
        trend_window_start=trend_start,
        trend_window_end=trend_end,
        trend_content_sha256=trend_hash,
        as_of_event_time=as_of,
        rows=rows,
    )


def row_document(prepared: PreparedHybridSnapshot, row: Recommendation, generated_at: datetime) -> dict[str, Any]:
    return {
        "schema_version": SERVING_SCHEMA_VERSION,
        "_id": f"{prepared.serving_version}:{prepared.user_id}:{row.product_id}",
        "serving_version": prepared.serving_version,
        "algorithm_version": prepared.algorithm_version,
        "user_id": prepared.user_id,
        "product_id": row.product_id,
        "product_name": row.product_name,
        "als_score": row.als_score,
        "trend_score": row.trend_score,
        "pagerank_score": row.pagerank_score,
        "normalized_als_score": row.normalized_als_score,
        "normalized_pagerank_score": row.normalized_pagerank_score,
        "normalized_trend_score": row.normalized_trend_score,
        "final_score": row.final_score,
        "rank": row.rank,
        "from_als": row.from_als,
        "from_trend": row.from_trend,
        "alpha_requested": prepared.alpha_requested,
        "beta_requested": prepared.beta_requested,
        "gamma_requested": prepared.gamma_requested,
        "alpha_effective": prepared.alpha_effective,
        "beta_effective": prepared.beta_effective,
        "gamma_effective": prepared.gamma_effective,
        "mode": prepared.mode,
        "reason": prepared.reason,
        "source_run_id": prepared.source_run_id,
        "model_version": prepared.model_version,
        "graph_version": prepared.graph_version,
        "trend_source_namespace": prepared.trend_source_namespace,
        "trend_source_scope": prepared.trend_source_scope,
        "trend_window_start": prepared.trend_window_start,
        "trend_window_end": prepared.trend_window_end,
        "trend_content_sha256": prepared.trend_content_sha256,
        "as_of_event_time": prepared.as_of_event_time,
        "input_content_sha256": prepared.input_content_sha256,
        "generated_at": generated_at,
        "als_top_n": prepared.als_top_n,
        "trend_top_m": prepared.trend_top_m,
        "output_top_k": prepared.output_top_k,
        "epsilon": prepared.epsilon,
        "ranking_config_sha256": prepared.ranking_config_sha256,
    }


def _pointer_id(user_id: int) -> str:
    return f"hybrid:{user_id}"


def pointer_document(prepared: PreparedHybridSnapshot, updated_at: datetime) -> dict[str, Any]:
    return {
        "schema_version": SERVING_SCHEMA_VERSION,
        "_id": _pointer_id(prepared.user_id),
        "user_id": prepared.user_id,
        "status": "ready",
        "ready": True,
        "serving_version": prepared.serving_version,
        "expected_rows": prepared.expected_rows,
        "source_run_id": prepared.source_run_id,
        "model_version": prepared.model_version,
        "graph_version": prepared.graph_version,
        "trend_source_namespace": prepared.trend_source_namespace,
        "trend_window_end": prepared.trend_window_end,
        "trend_content_sha256": prepared.trend_content_sha256,
        "as_of_event_time": prepared.as_of_event_time,
        "algorithm_version": prepared.algorithm_version,
        "alpha_requested": prepared.alpha_requested,
        "beta_requested": prepared.beta_requested,
        "gamma_requested": prepared.gamma_requested,
        "alpha_effective": prepared.alpha_effective,
        "beta_effective": prepared.beta_effective,
        "gamma_effective": prepared.gamma_effective,
        "mode": prepared.mode,
        "reason": prepared.reason,
        "input_content_sha256": prepared.input_content_sha256,
        "ranking_config_sha256": prepared.ranking_config_sha256,
        "als_top_n": prepared.als_top_n,
        "trend_top_m": prepared.trend_top_m,
        "output_top_k": prepared.output_top_k,
        "epsilon": prepared.epsilon,
        "updated_at": updated_at,
    }


def validate_existing_pointer(document: Any, user_id: int) -> dict[str, Any]:
    if not isinstance(document, Mapping):
        raise HybridPublicationConflictError("per-user readiness pointer is not a document")
    if document.get("_id") != _pointer_id(user_id) or type(document.get("user_id")) is not int or document.get("user_id") != user_id:
        raise HybridPublicationConflictError("per-user readiness pointer identity is inconsistent")
    if type(document.get("schema_version")) is not int or document["schema_version"] != SERVING_SCHEMA_VERSION:
        raise HybridPublicationConflictError("existing per-user pointer has an unsupported schema_version")
    if document.get("status") != "ready" or document.get("ready") is not True:
        raise HybridPublicationConflictError("existing per-user readiness pointer is not ready")
    if type(document.get("expected_rows")) is not int or not 0 <= document["expected_rows"] <= 20:
        raise HybridPublicationConflictError("existing per-user pointer has invalid expected_rows")
    for field in ("trend_window_end", "trend_content_sha256", "reason", "updated_at"):
        if field not in document:
            raise HybridPublicationConflictError(f"existing per-user pointer lacks {field}")
    for field in (
        "serving_version",
        "source_run_id",
        "model_version",
        "graph_version",
        "trend_source_namespace",
        "algorithm_version",
        "mode",
        "input_content_sha256",
        "ranking_config_sha256",
    ):
        value = document.get(field)
        if not isinstance(value, str) or not value:
            raise HybridPublicationConflictError(f"existing per-user pointer lacks {field}")
    for field in (
        "alpha_requested",
        "beta_requested",
        "gamma_requested",
        "alpha_effective",
        "beta_effective",
        "gamma_effective",
    ):
        raw = document.get(field)
        if isinstance(raw, bool) or not isinstance(raw, Real) or not math.isfinite(float(raw)) or not 0.0 <= float(raw) <= 1.0:
            raise HybridPublicationConflictError(f"existing per-user pointer has invalid {field}")
    if _SHA256_PATTERN.fullmatch(document["input_content_sha256"]) is None:
        raise HybridPublicationConflictError("existing per-user pointer has invalid input_content_sha256")
    serving_version = document["serving_version"]
    if not serving_version.startswith("hybrid:") or _SHA256_PATTERN.fullmatch(serving_version[len("hybrid:") :]) is None:
        raise HybridPublicationConflictError("existing per-user pointer has invalid serving_version")
    if _SHA256_PATTERN.fullmatch(document["ranking_config_sha256"]) is None:
        raise HybridPublicationConflictError("existing per-user pointer has invalid ranking config digest")
    for field in ("als_top_n", "trend_top_m", "output_top_k"):
        if type(document.get(field)) is not int or not 1 <= document[field] <= 20:
            raise HybridPublicationConflictError(f"existing per-user pointer has invalid {field}")
    epsilon = document.get("epsilon")
    if isinstance(epsilon, bool) or not isinstance(epsilon, Real) or not math.isfinite(float(epsilon)) or epsilon <= 0.0:
        raise HybridPublicationConflictError("existing per-user pointer has invalid epsilon")
    if document.get("trend_content_sha256") is not None and (
        not isinstance(document["trend_content_sha256"], str)
        or _SHA256_PATTERN.fullmatch(document["trend_content_sha256"]) is None
    ):
        raise HybridPublicationConflictError("existing per-user pointer has invalid trend digest")
    if document.get("reason") is not None and not isinstance(document.get("reason"), str):
        raise HybridPublicationConflictError("existing per-user pointer has invalid reason")
    if document["expected_rows"] == 0 and (not isinstance(document.get("reason"), str) or not document["reason"].strip()):
        raise HybridPublicationConflictError("empty per-user pointer must describe its reason")
    result = dict(document)
    result["as_of_event_time"] = _stored_bson_utc(document.get("as_of_event_time"), "as_of_event_time")
    result["trend_window_end"] = (
        _stored_bson_utc(document["trend_window_end"], "trend_window_end")
        if document.get("trend_window_end") is not None
        else None
    )
    result["updated_at"] = _stored_bson_utc(document["updated_at"], "updated_at")
    return result


def pointer_matches(document: Mapping[str, Any], prepared: PreparedHybridSnapshot) -> bool:
    try:
        normalized = validate_existing_pointer(document, prepared.user_id)
    except HybridPublicationConflictError:
        return False
    return all(
        normalized.get(field) == value
        for field, value in (
            ("_id", _pointer_id(prepared.user_id)),
            ("schema_version", SERVING_SCHEMA_VERSION),
            ("user_id", prepared.user_id),
            ("status", "ready"),
            ("ready", True),
            ("serving_version", prepared.serving_version),
            ("expected_rows", prepared.expected_rows),
            ("source_run_id", prepared.source_run_id),
            ("model_version", prepared.model_version),
            ("graph_version", prepared.graph_version),
            ("trend_source_namespace", prepared.trend_source_namespace),
            ("trend_content_sha256", prepared.trend_content_sha256),
            ("algorithm_version", prepared.algorithm_version),
            ("alpha_requested", prepared.alpha_requested),
            ("beta_requested", prepared.beta_requested),
            ("gamma_requested", prepared.gamma_requested),
            ("alpha_effective", prepared.alpha_effective),
            ("beta_effective", prepared.beta_effective),
            ("gamma_effective", prepared.gamma_effective),
            ("mode", prepared.mode),
            ("reason", prepared.reason),
            ("input_content_sha256", prepared.input_content_sha256),
            ("ranking_config_sha256", prepared.ranking_config_sha256),
            ("als_top_n", prepared.als_top_n),
            ("trend_top_m", prepared.trend_top_m),
            ("output_top_k", prepared.output_top_k),
            ("epsilon", prepared.epsilon),
        )
    ) and normalized["as_of_event_time"] == prepared.as_of_event_time and normalized["trend_window_end"] == prepared.trend_window_end
