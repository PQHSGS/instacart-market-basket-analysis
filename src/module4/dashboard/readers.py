"""Fail-closed, read-only readers for published Module 4D snapshots."""

from __future__ import annotations
from ...common.runtime import stored_utc

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache
import math
from numbers import Real
from pathlib import Path
import re
import time
from typing import Any
import urllib.request
import json

from src.module3.trend_bundle import BUNDLE_COLLECTION_NAME
from src.module4.hybrid.trend_reader import (
    TrendSnapshotIntegrityError,
    TrendSnapshotQueryError,
    TrendSnapshotRequestError,
    read_verified_trend_snapshot,
)


READINESS_COLLECTION = "module4_snapshot_readiness"
FINAL_RECOMMENDATIONS_COLLECTION = "final_recommendations"
ALS_RECOMMENDATIONS_COLLECTION = "user_recommendations"
GRAPH_METRICS_COLLECTION = "product_graph_metrics"
TREND_BUNDLE_COLLECTION = BUNDLE_COLLECTION_NAME
SESSION_CHECKOUTS_COLLECTION = "session_checkouts"
SERVING_SCHEMA_VERSION = 1
MAX_RECOMMENDATIONS = 20
MAX_ALS_RECOMMENDATIONS = 20
MAX_PRODUCT_NAME_CHARS = 4096
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_POINTER_FIELDS = {
    "schema_version",
    "_id",
    "user_id",
    "status",
    "ready",
    "serving_version",
    "expected_rows",
    "source_run_id",
    "model_version",
    "graph_version",
    "trend_source_namespace",
    "trend_window_end",
    "trend_content_sha256",
    "as_of_event_time",
    "algorithm_version",
    "alpha_requested",
    "beta_requested",
    "gamma_requested",
    "alpha_effective",
    "beta_effective",
    "gamma_effective",
    "mode",
    "reason",
    "input_content_sha256",
    "ranking_config_sha256",
    "als_top_n",
    "trend_top_m",
    "output_top_k",
    "epsilon",
    "updated_at",
}
_ROW_FIELDS = {
    "_id",
    "schema_version",
    "serving_version",
    "algorithm_version",
    "user_id",
    "product_id",
    "product_name",
    "als_score",
    "trend_score",
    "pagerank_score",
    "normalized_als_score",
    "normalized_pagerank_score",
    "normalized_trend_score",
    "final_score",
    "rank",
    "from_als",
    "from_trend",
    "alpha_requested",
    "beta_requested",
    "gamma_requested",
    "alpha_effective",
    "beta_effective",
    "gamma_effective",
    "mode",
    "reason",
    "source_run_id",
    "model_version",
    "graph_version",
    "trend_source_namespace",
    "trend_source_scope",
    "trend_window_start",
    "trend_window_end",
    "trend_content_sha256",
    "as_of_event_time",
    "input_content_sha256",
    "generated_at",
    "als_top_n",
    "trend_top_m",
    "output_top_k",
    "epsilon",
    "ranking_config_sha256",
}
_POINTER_IDENTITY_FIELDS = tuple(sorted(_POINTER_FIELDS))


class SnapshotReadError(RuntimeError):
    """Base error that the HTTP layer maps to a stable response."""


class SnapshotNotFound(SnapshotReadError):
    """No per-user Hybrid pointer has been published."""


class SnapshotNotReady(SnapshotReadError):
    """The per-user readiness pointer is not a valid ready contract."""


class SnapshotChanged(SnapshotReadError):
    """The selected per-user pointer changed during the read."""


class InvalidSnapshot(SnapshotReadError):
    """The persisted pointer or rows violate the C6 published contract."""


class DatabaseReadFailure(SnapshotReadError):
    """MongoDB could not complete a bounded read."""


class TrendSnapshotIndexUnavailable(SnapshotReadError):
    """The administrator-provisioned index required by C5 selection is absent."""


class ALSModelNotFound(SnapshotReadError):
    """No active ALS model, or the requested model is not the active snapshot."""


class ALSModelNotReady(SnapshotReadError):
    """The active A/B pointer does not confirm a complete ALS publication."""


class ALSSnapshotChanged(SnapshotReadError):
    """The active A/B generation changed while ALS rows were being read."""


class InvalidALSSnapshot(SnapshotReadError):
    """Stored ALS recommendation rows violate the Module 4A contract."""


@dataclass(frozen=True, slots=True)
class _ValidatedPointer:
    document: dict[str, Any]

    def identity(self) -> tuple[Any, ...]:
        return tuple(self.document.get(field) for field in _POINTER_IDENTITY_FIELDS)



def _finite_number(value: Any, field: str, *, minimum: float | None = None, maximum: float | None = None) -> float:
    if isinstance(value, bool) or not isinstance(value, Real):
        raise InvalidSnapshot(f"{field} must be a finite stored number")
    try:
        result = float(value)
    except (OverflowError, ValueError) as exc:
        raise InvalidSnapshot(f"{field} must be a finite stored number") from exc
    if not math.isfinite(result):
        raise InvalidSnapshot(f"{field} must be a finite stored number")
    if minimum is not None and result < minimum:
        raise InvalidSnapshot(f"{field} is below its allowed range")
    if maximum is not None and result > maximum:
        raise InvalidSnapshot(f"{field} is above its allowed range")
    return result


def _sha256(value: Any, field: str, *, nullable: bool = False) -> str | None:
    if nullable and value is None:
        return None
    if not isinstance(value, str) or _SHA256.fullmatch(value) is None:
        raise SnapshotNotReady(f"pointer {field} is not a lowercase SHA-256 digest")
    return value


def _nonempty(value: Any, field: str, *, maximum: int = 256) -> str:
    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value) > maximum
        or value != value.strip()
        or "\x00" in value
    ):
        raise SnapshotNotReady(f"pointer {field} is missing or invalid")
    return value


def _validated_pointer(document: Any, user_id: int) -> _ValidatedPointer:
    if not isinstance(document, Mapping):
        raise SnapshotNotReady("per-user readiness pointer is not a document")
    if set(document) != _POINTER_FIELDS:
        raise SnapshotNotReady("per-user readiness pointer has an unsupported field schema")
    if type(document.get("schema_version")) is not int or document["schema_version"] != SERVING_SCHEMA_VERSION:
        raise SnapshotNotReady("per-user readiness pointer schema_version is unsupported")
    if document.get("_id") != f"hybrid:{user_id}" or type(document.get("user_id")) is not int or document[
        "user_id"
    ] != user_id:
        raise SnapshotNotReady("per-user readiness pointer identity is inconsistent")
    if document.get("status") != "ready" or document.get("ready") is not True:
        raise SnapshotNotReady("per-user readiness pointer is not ready")
    expected_rows = document.get("expected_rows")
    if type(expected_rows) is not int or not 0 <= expected_rows <= MAX_RECOMMENDATIONS:
        raise SnapshotNotReady("per-user readiness pointer expected_rows is invalid")

    normalized = dict(document)
    for field in (
        "source_run_id",
        "model_version",
        "graph_version",
        "algorithm_version",
        "mode",
        "trend_source_namespace",
    ):
        normalized[field] = _nonempty(document.get(field), field)
    normalized["serving_version"] = _nonempty(document.get("serving_version"), "serving_version", maximum=71)
    if not normalized["serving_version"].startswith("hybrid:") or _SHA256.fullmatch(
        normalized["serving_version"][7:]
    ) is None:
        raise SnapshotNotReady("per-user readiness pointer serving_version is invalid")
    normalized["input_content_sha256"] = _sha256(document.get("input_content_sha256"), "input_content_sha256")
    normalized["ranking_config_sha256"] = _sha256(
        document.get("ranking_config_sha256"), "ranking_config_sha256"
    )
    normalized["trend_content_sha256"] = _sha256(
        document.get("trend_content_sha256"), "trend_content_sha256", nullable=True
    )
    for field in ("als_top_n", "trend_top_m", "output_top_k"):
        if type(document.get(field)) is not int or not 1 <= document[field] <= MAX_RECOMMENDATIONS:
            raise SnapshotNotReady(f"per-user readiness pointer {field} is invalid")
    for field in (
        "alpha_requested",
        "beta_requested",
        "gamma_requested",
        "alpha_effective",
        "beta_effective",
        "gamma_effective",
    ):
        try:
            normalized[field] = _finite_number(document.get(field), field, minimum=0.0, maximum=1.0)
        except InvalidSnapshot as exc:
            raise SnapshotNotReady(f"per-user readiness pointer {field} is invalid") from exc
    if expected_rows > document["output_top_k"]:
        raise SnapshotNotReady("per-user readiness pointer expected_rows exceeds output_top_k")
    try:
        normalized["epsilon"] = _finite_number(document.get("epsilon"), "epsilon", minimum=0.0)
    except InvalidSnapshot as exc:
        raise SnapshotNotReady("per-user readiness pointer epsilon is invalid") from exc
    if normalized["epsilon"] <= 0.0:
        raise SnapshotNotReady("per-user readiness pointer epsilon must be positive")
    reason = document.get("reason")
    if reason is not None and (not isinstance(reason, str) or not reason.strip() or len(reason) > 512):
        raise SnapshotNotReady("per-user readiness pointer reason is invalid")
    if expected_rows == 0 and reason is None:
        raise SnapshotNotReady("empty per-user readiness pointer must include a reason")
    normalized["trend_window_end"] = (
        None
        if document.get("trend_window_end") is None
        else stored_utc(document.get("trend_window_end"), "trend_window_end", error=SnapshotNotReady)
    )
    normalized["as_of_event_time"] = stored_utc(document.get("as_of_event_time"), "as_of_event_time", error=SnapshotNotReady)
    normalized["updated_at"] = stored_utc(document.get("updated_at"), "updated_at", error=SnapshotNotReady)
    if normalized["trend_window_end"] is not None and normalized["trend_window_end"] > normalized[
        "as_of_event_time"
    ]:
        raise SnapshotNotReady("per-user readiness pointer trend window exceeds its as-of time")
    if (normalized["trend_content_sha256"] is None) != (normalized["trend_window_end"] is None):
        raise SnapshotNotReady("per-user readiness pointer trend digest and window end must agree")
    return _ValidatedPointer(normalized)


def _row_datetime(row: Mapping[str, Any], field: str) -> datetime | None:
    value = row.get(field)
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise InvalidSnapshot(f"row {field} must be a BSON datetime or null")
    try:
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    except (OverflowError, ValueError) as exc:
        raise InvalidSnapshot(f"row {field} is not a valid UTC instant") from exc


def _validate_rows(
    rows: list[Any], pointer: _ValidatedPointer, user_id: int
) -> tuple[list[dict[str, Any]], datetime | None, str | None, datetime | None]:
    document = pointer.document
    expected = document["expected_rows"]
    if len(rows) > MAX_RECOMMENDATIONS:
        raise InvalidSnapshot("stored recommendation rows exceed the accepted Top-20 bound")
    if len(rows) != expected:
        raise InvalidSnapshot("stored recommendation row count differs from the readiness pointer")
    if expected == 0:
        return [], None, None, None

    validated: list[dict[str, Any]] = []
    product_ids: set[int] = set()
    ranks: list[int] = []
    pointer_match = {
        "serving_version": document["serving_version"],
        "algorithm_version": document["algorithm_version"],
        "user_id": user_id,
        "alpha_requested": document["alpha_requested"],
        "beta_requested": document["beta_requested"],
        "gamma_requested": document["gamma_requested"],
        "alpha_effective": document["alpha_effective"],
        "beta_effective": document["beta_effective"],
        "gamma_effective": document["gamma_effective"],
        "mode": document["mode"],
        "reason": document["reason"],
        "source_run_id": document["source_run_id"],
        "model_version": document["model_version"],
        "graph_version": document["graph_version"],
        "trend_source_namespace": document["trend_source_namespace"],
        "trend_window_end": document["trend_window_end"],
        "trend_content_sha256": document["trend_content_sha256"],
        "as_of_event_time": document["as_of_event_time"],
        "input_content_sha256": document["input_content_sha256"],
        "als_top_n": document["als_top_n"],
        "trend_top_m": document["trend_top_m"],
        "output_top_k": document["output_top_k"],
        "epsilon": document["epsilon"],
        "ranking_config_sha256": document["ranking_config_sha256"],
    }
    trend_scopes: set[str | None] = set()
    trend_starts: set[datetime | None] = set()
    generated_times: set[datetime] = set()

    for row in rows:
        if not isinstance(row, Mapping) or set(row) != _ROW_FIELDS:
            raise InvalidSnapshot("stored recommendation row has an unsupported field schema")
        if type(row.get("schema_version")) is not int or row["schema_version"] != SERVING_SCHEMA_VERSION:
            raise InvalidSnapshot("stored recommendation row schema_version is unsupported")
        product_id = row.get("product_id")
        rank = row.get("rank")
        if type(product_id) is not int or product_id <= 0:
            raise InvalidSnapshot("stored recommendation product_id is invalid")
        if type(rank) is not int or not 1 <= rank <= MAX_RECOMMENDATIONS:
            raise InvalidSnapshot("stored recommendation rank is invalid")
        if product_id in product_ids:
            raise InvalidSnapshot("stored recommendation products are not unique")
        if row.get("_id") != f"{document['serving_version']}:{user_id}:{product_id}":
            raise InvalidSnapshot("stored recommendation _id does not match its immutable identity")
        product_ids.add(product_id)
        ranks.append(rank)
        for field, expected_value in pointer_match.items():
            value = row.get(field)
            if field in {"trend_window_end", "as_of_event_time"}:
                value = _row_datetime(row, field)
            if value != expected_value:
                raise InvalidSnapshot(f"stored recommendation {field} differs from its pointer")
        if row.get("reason") is not None and not isinstance(row.get("reason"), str):
            raise InvalidSnapshot("stored recommendation reason is invalid")
        product_name = row.get("product_name")
        if (
            not isinstance(product_name, str)
            or not product_name.strip()
            or len(product_name) > MAX_PRODUCT_NAME_CHARS
        ):
            raise InvalidSnapshot("stored recommendation product_name is invalid")

        from_als = row.get("from_als")
        from_trend = row.get("from_trend")
        if type(from_als) is not bool or type(from_trend) is not bool or not (from_als or from_trend):
            raise InvalidSnapshot("stored recommendation modality flags are invalid")
        als_score = row.get("als_score")
        trend_score = row.get("trend_score")
        normalized_als = _finite_number(
            row.get("normalized_als_score"), "normalized_als_score", minimum=0.0, maximum=1.0
        )
        normalized_trend = _finite_number(
            row.get("normalized_trend_score"), "normalized_trend_score", minimum=0.0, maximum=1.0
        )
        if from_als:
            _finite_number(als_score, "als_score")
        elif als_score is not None or normalized_als != 0.0:
            raise InvalidSnapshot("ALS-only score fields violate modality nullability")
        if from_trend:
            _finite_number(trend_score, "trend_score", minimum=0.0, maximum=1.0)
            if document["trend_content_sha256"] is None:
                raise InvalidSnapshot("trend recommendation lacks verified trend provenance")
        elif trend_score is not None or normalized_trend != 0.0:
            raise InvalidSnapshot("trend score fields violate modality nullability")
        _finite_number(row.get("final_score"), "final_score", minimum=0.0, maximum=1.0)
        pagerank_score = row.get("pagerank_score")
        if pagerank_score is not None:
            _finite_number(pagerank_score, "pagerank_score", minimum=0.0)
        normalized_pagerank = _finite_number(
            row.get("normalized_pagerank_score"), "normalized_pagerank_score", minimum=0.0, maximum=1.0
        )
        if pagerank_score is None and normalized_pagerank != 0.0:
            raise InvalidSnapshot("normalized_pagerank_score must be zero when pagerank_score is null")
        for weight_field in (
            "alpha_requested",
            "beta_requested",
            "gamma_requested",
            "alpha_effective",
            "beta_effective",
            "gamma_effective",
        ):
            _finite_number(row.get(weight_field), weight_field, minimum=0.0, maximum=1.0)
        for field in ("als_top_n", "trend_top_m", "output_top_k"):
            if type(row.get(field)) is not int or not 1 <= row[field] <= MAX_RECOMMENDATIONS:
                raise InvalidSnapshot(f"stored recommendation {field} is invalid")
        _finite_number(row.get("epsilon"), "epsilon", minimum=0.0)
        if row["epsilon"] <= 0.0:
            raise InvalidSnapshot("stored recommendation epsilon must be positive")
        for field in ("input_content_sha256", "ranking_config_sha256"):
            if not isinstance(row.get(field), str) or _SHA256.fullmatch(row[field]) is None:
                raise InvalidSnapshot(f"stored recommendation {field} is invalid")
        scope = row.get("trend_source_scope")
        if scope is not None and (not isinstance(scope, str) or not scope or len(scope) > 128):
            raise InvalidSnapshot("stored recommendation trend_source_scope is invalid")
        row_trend_start = _row_datetime(row, "trend_window_start")
        row_trend_end = _row_datetime(row, "trend_window_end")
        if document["trend_content_sha256"] is None:
            if scope is not None or row_trend_start is not None or row_trend_end is not None:
                raise InvalidSnapshot("recommendation has trend metadata without a verified trend digest")
        elif scope is None or row_trend_start is None or row_trend_end is None:
            raise InvalidSnapshot("recommendation is missing verified trend metadata")
        trend_scopes.add(scope)
        trend_starts.add(row_trend_start)
        generated = _row_datetime(row, "generated_at")
        if generated is None:
            raise InvalidSnapshot("stored recommendation generated_at is missing")
        generated_times.add(generated)
        normalized = dict(row)
        normalized["trend_window_start"] = _row_datetime(row, "trend_window_start")
        normalized["trend_window_end"] = _row_datetime(row, "trend_window_end")
        normalized["as_of_event_time"] = _row_datetime(row, "as_of_event_time")
        normalized["generated_at"] = generated
        normalized["als_score"] = float(als_score) if als_score is not None else None
        normalized["trend_score"] = float(trend_score) if trend_score is not None else None
        normalized["normalized_als_score"] = normalized_als
        normalized["normalized_trend_score"] = normalized_trend
        normalized["pagerank_score"] = float(pagerank_score) if pagerank_score is not None else None
        normalized["normalized_pagerank_score"] = normalized_pagerank
        normalized["final_score"] = float(row["final_score"])
        validated.append(normalized)

    if sorted(ranks) != list(range(1, expected + 1)):
        raise InvalidSnapshot("stored recommendation ranks are not contiguous from 1")
    if len(trend_scopes) != 1 or len(trend_starts) != 1 or len(generated_times) != 1:
        raise InvalidSnapshot("stored recommendation provenance differs across rows")
    if next(iter(generated_times)) != document["updated_at"]:
        raise InvalidSnapshot("stored recommendation generated_at differs from pointer updated_at")
    trend_start = next(iter(trend_starts))
    if trend_start is not None and (
        document["trend_window_end"] is None or trend_start >= document["trend_window_end"]
    ):
        raise InvalidSnapshot("stored recommendation trend window bounds are inconsistent")
    validated.sort(key=lambda item: item["rank"])
    return validated, next(iter(generated_times)), next(iter(trend_scopes)), trend_start


def _close_cursor(cursor: Any) -> None:
    # Best effort: a cursor that fails to close must not mask the read result.
    if cursor is not None:
        try:
            cursor.close()
        except Exception:
            pass


def _active_als_identity(document: Any) -> tuple[str, str, str]:
    if not isinstance(document, Mapping):
        raise ALSModelNotReady("active A/B readiness document is missing")
    if document.get("_id") != "active" or document.get("status") != "ready" or document.get("ready") is not True:
        raise ALSModelNotReady("active A/B readiness does not identify a ready model")
    if document.get("recommendation_published") is not True or document.get("graph_published") is not True:
        raise ALSModelNotReady("active A/B readiness does not confirm both published snapshots")
    if document.get("single_writer_policy") != "module4_publication_lock" or document.get("error"):
        raise ALSModelNotReady("active A/B readiness violates the publication contract")
    values = []
    for field in ("run_id", "model_version", "graph_version"):
        value = document.get(field)
        if (
            not isinstance(value, str)
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", value)
            or ".." in value
        ):
            raise ALSModelNotReady(f"active A/B readiness has an invalid {field}")
        values.append(value)
    return tuple(values)


def _read_bounded_cursor(collection: Any, query: dict[str, Any], projection: dict[str, int], index: str, sort: list[tuple[str, int]], limit: int, max_time_ms: int) -> list[Mapping[str, Any]]:
    cursor = None
    try:
        cursor = collection.find(query, projection=projection, max_time_ms=max_time_ms)
        cursor = cursor.hint(index).sort(sort).limit(limit).max_time_ms(max_time_ms)
        rows = list(cursor)
    except Exception as exc:
        raise DatabaseReadFailure("MongoDB could not complete a bounded source read") from exc
    finally:
        if cursor is not None:
            _close_cursor(cursor)
    if any(not isinstance(row, Mapping) for row in rows):
        raise InvalidALSSnapshot("stored ALS source contains a non-document row")
    return rows


def read_als_snapshot(
    database: Any,
    user_id: int,
    *,
    model_version: str | None = None,
    limit: int = MAX_ALS_RECOMMENDATIONS,
    max_time_ms: int = 5_000,
) -> dict[str, Any]:
    """Read one bounded user ALS list from the active, paired A/B generation.

    The active readiness identity is read before and after immutable ALS rows
    and optional graph-catalog metadata. This path is strictly read-only.
    """
    if type(user_id) is not int or not 0 < user_id <= 9_223_372_036_854_775_807:
        raise ValueError("user_id must be a positive signed 64-bit integer")
    if type(limit) is not int or not 1 <= limit <= MAX_ALS_RECOMMENDATIONS:
        raise ValueError("limit must be between 1 and 20")
    if type(max_time_ms) is not int or not 1 <= max_time_ms <= 60_000:
        raise ValueError("max_time_ms must be between 1 and 60000")

    readiness = database[READINESS_COLLECTION]
    try:
        first_raw = readiness.find_one({"_id": "active"}, max_time_ms=max_time_ms)
    except Exception as exc:
        raise DatabaseReadFailure("MongoDB readiness lookup failed") from exc
    if first_raw is None:
        raise ALSModelNotFound("no active ALS model is published")
    first = _active_als_identity(first_raw)
    run_id, active_model, graph_version = first
    if model_version is not None:
        if (
            not isinstance(model_version, str)
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", model_version)
            or ".." in model_version
        ):
            raise ValueError("model_version has an invalid format")
        if model_version != active_model:
            raise ALSModelNotFound("requested model_version is not the active published ALS model")

    query = {"model_version": active_model, "run_id": run_id, "user_id": user_id}
    rows = _read_bounded_cursor(
        database[ALS_RECOMMENDATIONS_COLLECTION],
        query,
        {"_id": 0, "user_id": 1, "product_id": 1, "als_score": 1, "als_rank": 1, "model_version": 1, "run_id": 1},
        "uq_model_user_rank",
        [("als_rank", 1), ("product_id", 1)],
        MAX_ALS_RECOMMENDATIONS + 1,
        max_time_ms,
    )
    if len(rows) > MAX_ALS_RECOMMENDATIONS:
        raise InvalidALSSnapshot("ALS recommendation rows exceed the published Top-20 bound")

    product_ids: list[int] = []
    ranks: list[int] = []
    validated_rows: list[dict[str, Any]] = []
    for row in rows:
        if row.get("model_version") != active_model or row.get("run_id") != run_id:
            raise InvalidALSSnapshot("ALS row provenance does not match the active A/B pointer")
        if type(row.get("user_id")) is not int or row["user_id"] != user_id:
            raise InvalidALSSnapshot("ALS row user_id does not match the request")
        product_id, rank = row.get("product_id"), row.get("als_rank")
        if type(product_id) is not int or product_id <= 0:
            raise InvalidALSSnapshot("ALS row product_id must be a positive integer")
        if type(rank) is not int or not 1 <= rank <= MAX_ALS_RECOMMENDATIONS:
            raise InvalidALSSnapshot("ALS row als_rank is outside the published Top-20 bound")
        try:
            score = _finite_number(row.get("als_score"), "als_score")
        except InvalidSnapshot as exc:
            raise InvalidALSSnapshot("ALS score must be finite") from exc
        product_ids.append(product_id)
        ranks.append(rank)
        validated_rows.append({"product_id": product_id, "als_rank": rank, "als_score": score})
    if len(set(product_ids)) != len(product_ids) or len(set(ranks)) != len(ranks):
        raise InvalidALSSnapshot("ALS rows contain duplicate products or ranks")
    if ranks != list(range(1, len(ranks) + 1)):
        raise InvalidALSSnapshot("ALS ranks must be contiguous from 1 in deterministic order")
    score_order = sorted(validated_rows, key=lambda row: (-row["als_score"], row["product_id"]))
    if [(row["als_rank"], row["product_id"]) for row in validated_rows] != [
        (row["als_rank"], row["product_id"]) for row in score_order
    ]:
        raise InvalidALSSnapshot("ALS ranks do not follow descending score and ascending product ID")

    names: dict[int, str] = {}
    if product_ids:
        catalog_rows = _read_bounded_cursor(
            database[GRAPH_METRICS_COLLECTION],
            {"graph_version": graph_version, "run_id": run_id, "product_id": {"$in": product_ids}},
            {"_id": 0, "product_id": 1, "product_name": 1, "graph_version": 1, "run_id": 1},
            "uq_graph_product",
            [("product_id", 1)],
            len(product_ids) + 1,
            max_time_ms,
        )
        if len(catalog_rows) > len(product_ids):
            raise InvalidALSSnapshot("graph metadata query exceeded its requested product IDs")
        for row in catalog_rows:
            product_id = row.get("product_id")
            name = row.get("product_name")
            if (
                row.get("graph_version") != graph_version
                or row.get("run_id") != run_id
                or type(product_id) is not int
                or product_id not in product_ids
                or product_id in names
            ):
                raise InvalidALSSnapshot("graph metadata provenance or product identity is invalid")
            if name is None:
                continue
            if not isinstance(name, str) or not name.strip() or len(name) > MAX_PRODUCT_NAME_CHARS:
                raise InvalidALSSnapshot("graph product metadata has an invalid product_name")
            names[product_id] = name

    try:
        second_raw = readiness.find_one({"_id": "active"}, max_time_ms=max_time_ms)
    except Exception as exc:
        raise DatabaseReadFailure("MongoDB readiness recheck failed") from exc
    if second_raw is None or _active_als_identity(second_raw) != first:
        raise ALSSnapshotChanged("active A/B source identity changed during the ALS read")

    items = [
        {"product_id": row["product_id"], "product_name": names.get(row["product_id"]),
         "als_rank": row["als_rank"], "als_score": row["als_score"]}
        for row in validated_rows[:limit]
    ]
    return {
        "user_id": user_id,
        "model_version": active_model,
        "status": "available" if items else "empty",
        "reason": None if items else "no_als_rows_for_user_in_selected_model",
        "recommendation_count": len(items),
        "requested_limit": limit,
        "has_more": len(validated_rows) > limit,
        "source": {"run_id": run_id, "model_version": active_model, "graph_version": graph_version},
        "recommendations": items,
    }


def read_hybrid_snapshot(database: Any, user_id: int, *, max_time_ms: int = 5_000) -> dict[str, Any]:
    """Read one exact immutable Hybrid version bracketed by its readiness pointer."""
    if type(user_id) is not int or not 0 < user_id <= 9_223_372_036_854_775_807:
        raise ValueError("user_id must be a positive integer")
    readiness = database[READINESS_COLLECTION]
    try:
        first_raw = readiness.find_one({"_id": f"hybrid:{user_id}"}, max_time_ms=max_time_ms)
    except Exception as exc:
        raise DatabaseReadFailure("MongoDB readiness lookup failed") from exc
    if first_raw is None:
        raise SnapshotNotFound("no published Hybrid snapshot was found")
    first = _validated_pointer(first_raw, user_id)

    query = {"user_id": user_id, "serving_version": first.document["serving_version"]}
    cursor = None
    try:
        projection = {field: 1 for field in _ROW_FIELDS}
        cursor = database[FINAL_RECOMMENDATIONS_COLLECTION].find(
            query, projection=projection, max_time_ms=max_time_ms
        )
        cursor = (
            cursor.hint("uq_serving_user_rank")
            .sort([("rank", 1)])
            .limit(MAX_RECOMMENDATIONS + 1)
            .max_time_ms(max_time_ms)
        )
        rows = list(cursor)
    except Exception as exc:
        raise DatabaseReadFailure("MongoDB recommendation row lookup failed") from exc
    finally:
        if cursor is not None:
            _close_cursor(cursor)
    if len(rows) > MAX_RECOMMENDATIONS:
        raise InvalidSnapshot("stored recommendation rows exceed the accepted Top-20 bound")
    result_rows, generated_at, scope, trend_start = _validate_rows(rows, first, user_id)

    try:
        second_raw = readiness.find_one({"_id": f"hybrid:{user_id}"}, max_time_ms=max_time_ms)
    except Exception as exc:
        raise DatabaseReadFailure("MongoDB readiness recheck failed") from exc
    if second_raw is None:
        raise SnapshotChanged("per-user readiness pointer disappeared during the read")
    try:
        second = _validated_pointer(second_raw, user_id)
    except SnapshotNotReady as exc:
        raise SnapshotChanged("per-user readiness pointer changed during the read") from exc
    if first.identity() != second.identity():
        raise SnapshotChanged("per-user readiness pointer changed during the read")

    pointer = first.document
    return {
        "user_id": user_id,
        "serving_version": pointer["serving_version"],
        "status": "ready",
        "recommendation_count": len(result_rows),
        "mode": pointer["mode"],
        "reason": pointer["reason"],
        "source": {
            "source_run_id": pointer["source_run_id"],
            "model_version": pointer["model_version"],
            "graph_version": pointer["graph_version"],
            "trend_source_namespace": pointer["trend_source_namespace"],
            "trend_source_scope": scope,
            "trend_window_start": trend_start,
            "trend_window_end": pointer["trend_window_end"],
            "trend_content_sha256": pointer["trend_content_sha256"],
            "as_of_event_time": pointer["as_of_event_time"],
            "input_content_sha256": pointer["input_content_sha256"],
            "pointer_updated_at": pointer["updated_at"],
        },
        "ranking_config": {
            "algorithm_version": pointer["algorithm_version"],
            "alpha_requested": pointer["alpha_requested"],
            "beta_requested": pointer["beta_requested"],
            "gamma_requested": pointer["gamma_requested"],
            "alpha_effective": pointer["alpha_effective"],
            "beta_effective": pointer["beta_effective"],
            "gamma_effective": pointer["gamma_effective"],
            "als_top_n": pointer["als_top_n"],
            "trend_top_m": pointer["trend_top_m"],
            "output_top_k": pointer["output_top_k"],
            "epsilon": pointer["epsilon"],
            "ranking_config_sha256": pointer["ranking_config_sha256"],
        },
        "generated_at": generated_at,
        "recommendations": [
            {
                key: row[key]
                for key in (
                    "product_id",
                    "product_name",
                    "rank",
                    "from_als",
                    "from_trend",
                    "als_score",
                    "trend_score",
                    "pagerank_score",
                    "normalized_als_score",
                    "normalized_pagerank_score",
                    "normalized_trend_score",
                    "final_score",
                )
            }
            for row in result_rows
        ],
    }


TREND_SELECTION_INDEX_NAME = "idx_source_namespace_window_end_desc"


def _supports_trend_selection(index: Any) -> bool:
    if not isinstance(index, Mapping):
        return False
    if index.get("hidden") is True or "partialFilterExpression" in index:
        return False
    collation = index.get("collation")
    if isinstance(collation, Mapping) and collation.get("locale") != "simple":
        return False
    keys = index.get("key")
    if not isinstance(keys, (list, tuple)) or len(keys) < 2:
        return False
    namespace_key, window_key = keys[:2]
    return (
        isinstance(namespace_key, (list, tuple))
        and len(namespace_key) == 2
        and namespace_key[0] == "source_namespace"
        and type(namespace_key[1]) is int
        and namespace_key[1] in (-1, 1)
        and isinstance(window_key, (list, tuple))
        and len(window_key) == 2
        and window_key[0] == "window_end"
        and type(window_key[1]) is int
        and window_key[1] in (-1, 1)
    )


def _trend_selection_index_name(collection: Any) -> str:
    try:
        indexes = collection.index_information()
    except Exception as exc:
        raise TrendSnapshotQueryError("failed to inspect finalized trend indexes") from exc
    if not isinstance(indexes, Mapping):
        raise TrendSnapshotQueryError("MongoDB returned invalid finalized trend index metadata")
    compatible = sorted(
        name for name, definition in indexes.items() if isinstance(name, str) and _supports_trend_selection(definition)
    )
    if TREND_SELECTION_INDEX_NAME in compatible:
        return TREND_SELECTION_INDEX_NAME
    if compatible:
        return compatible[0]
    raise TrendSnapshotIndexUnavailable("the finalized trend selection index is not provisioned")


def read_trend_snapshot(
    database: Any,
    *,
    source_namespace: str,
    as_of_event_time: datetime,
    max_event_age_seconds: int | None = None,
    max_time_ms: int = 5_000,
) -> Any:
    """Call the accepted C5 verifier using the deterministic indexed bundle key."""
    age = None
    if max_event_age_seconds is not None:
        if type(max_event_age_seconds) is not int or not 0 <= max_event_age_seconds <= 31_536_000:
            raise TrendSnapshotRequestError("max_event_age_seconds must be between 0 and 31536000")
        age = timedelta(seconds=max_event_age_seconds)
    try:
        collection = database[TREND_BUNDLE_COLLECTION]
        index_name = _trend_selection_index_name(collection)
        return read_verified_trend_snapshot(
            collection,
            source_namespace=source_namespace,
            as_of_event_time=as_of_event_time,
            max_event_age=age,
            hint=index_name,
            max_time_ms=max_time_ms,
        )
    except (
        TrendSnapshotRequestError,
        TrendSnapshotIntegrityError,
        TrendSnapshotQueryError,
        TrendSnapshotIndexUnavailable,
    ):
        raise
    except Exception as exc:
        raise TrendSnapshotQueryError("failed to read the finalized trend bundle") from exc


def read_streaming_metrics(database: Any, source_namespace: str, *, max_time_ms: int) -> dict[str, Any]:
    """Read one bounded metrics document through MongoDB's built-in _id index."""
    from src.module3.metrics import COLLECTION, FIELDS, canonicalize_snapshot_for_json

    try:
        document = database[COLLECTION].find_one(
            {"_id": source_namespace}, {"_id": 0, **{key: 1 for key in FIELDS}}, max_time_ms=max_time_ms
        )
    except Exception as exc:
        raise DatabaseReadFailure("streaming metrics query failed") from exc
    if document is not None:
        try:
            document = canonicalize_snapshot_for_json(document)
            if document["source_namespace"] != source_namespace:
                raise ValueError("metrics namespace mismatch")
        except (TypeError, ValueError, KeyError, OverflowError) as exc:
            raise InvalidSnapshot("streaming metrics failed validation") from exc
    return {"available": document is not None, "source_namespace": source_namespace, "metrics": document}


def _active_versions(database: Any, *, max_time_ms: int) -> tuple[str | None, str | None]:
    try:
        doc = database[READINESS_COLLECTION].find_one({"_id": "active"}, max_time_ms=max_time_ms)
    except Exception as exc:
        raise DatabaseReadFailure("failed to read active readiness pointer") from exc
    if not isinstance(doc, Mapping):
        return None, None
    return doc.get("model_version"), doc.get("graph_version")


def _normalized_map(scores: dict[int, float]) -> dict[int, float]:
    if not scores:
        return {}
    lo, hi = min(scores.values()), max(scores.values())
    if hi <= lo:
        return {k: (1.0 if hi > 0 else 0.0) for k in scores}
    span = hi - lo + 1e-12
    return {k: (v - lo) / span for k, v in scores.items()}


def read_control_room_catalog(
    database: Any,
    trend_namespaces: tuple[str, ...],
    kafka_trigger_enabled: bool,
    *,
    max_time_ms: int = 5_000,
) -> dict[str, Any]:
    """Read top graph-central products and available sample user IDs for the Control Room."""
    model_version, graph_version = _active_versions(database, max_time_ms=max_time_ms)
    graph_query = {"graph_version": graph_version} if graph_version else {}
    try:
        graph_rows = list(
            database[GRAPH_METRICS_COLLECTION]
            .find(graph_query, projection={"_id": 0}, max_time_ms=max_time_ms)
            .sort([("pagerank", -1), ("product_id", 1)])
            .limit(24)
        )
    except Exception as exc:
        raise DatabaseReadFailure("failed to query graph catalog") from exc

    product_ids = [int(r["product_id"]) for r in graph_rows if "product_id" in r]
    batch_map: dict[int, Mapping[str, Any]] = {}
    if product_ids:
        try:
            for row in database["batch_product_metrics"].find(
                {"product_id": {"$in": product_ids}},
                projection={"_id": 0, "product_id": 1, "purchase_count": 1, "reorder_rate": 1},
                max_time_ms=max_time_ms,
            ):
                batch_map[int(row["product_id"])] = row
        except Exception as exc:
            raise DatabaseReadFailure("failed to query batch product metrics") from exc

    user_query: dict[str, Any] = {"als_rank": 1}
    if model_version:
        user_query["model_version"] = model_version
    sample_users: list[int] = []
    try:
        seen: set[int] = set()
        cursor = (
            database[ALS_RECOMMENDATIONS_COLLECTION]
            .find(user_query, projection={"_id": 0, "user_id": 1}, max_time_ms=max_time_ms)
            .sort([("user_id", 1)])
            .limit(2000)
        )
        for row in cursor:
            uid = row.get("user_id")
            if uid is not None:
                val = int(uid)
                if val not in seen:
                    seen.add(val)
                    sample_users.append(val)
    except Exception as exc:
        raise DatabaseReadFailure("failed to query sample user catalog") from exc

    top_products = []
    for row in graph_rows:
        pid = int(row["product_id"])
        batch = batch_map.get(pid, {})
        top_products.append(
            {
                "product_id": pid,
                "product_name": str(row.get("product_name") or f"Product #{pid}"),
                "aisle": str(row["aisle"]) if row.get("aisle") else None,
                "department": str(row["department"]) if row.get("department") else None,
                "pagerank": float(row.get("pagerank", 0.0)),
                "weighted_degree": int(row.get("weighted_degree", 0)),
                "neighbor_count": int(row.get("neighbor_count", 0)),
                "purchase_count": int(batch["purchase_count"]) if batch.get("purchase_count") is not None else None,
                "reorder_rate": float(batch["reorder_rate"]) if batch.get("reorder_rate") is not None else None,
            }
        )

    return {
        "sample_user_ids": sample_users,
        "trend_namespaces": list(trend_namespaces),
        "active_model_version": model_version,
        "active_graph_version": graph_version,
        "kafka_trigger_enabled": bool(kafka_trigger_enabled),
        "top_products": top_products,
    }


def read_graph_neighbors(database: Any, product_id: int, *, max_time_ms: int = 5_000) -> dict[str, Any]:
    """Return GraphFrames metrics and Top-8 co-purchase neighbors for a single product."""
    t0 = time.perf_counter()
    _, graph_version = _active_versions(database, max_time_ms=max_time_ms)
    query: dict[str, Any] = {"product_id": product_id}
    if graph_version:
        query["graph_version"] = graph_version
    try:
        docs = list(
            database[GRAPH_METRICS_COLLECTION]
            .find(query, projection={"_id": 0}, max_time_ms=max_time_ms)
            .limit(1)
        )
        doc = docs[0] if docs else None
    except Exception as exc:
        raise DatabaseReadFailure("failed to query graph neighbors") from exc
    if doc is None:
        raise SnapshotNotFound(f"no graph metrics found for product {product_id}")
    raw_neighbors = doc.get("top_neighbors") or []
    neighbors = [
        {
            "product_id": int(nbr["product_id"]),
            "product_name": str(nbr.get("product_name") or f"Product #{nbr['product_id']}"),
            "weight": int(nbr["weight"]),
        }
        for nbr in raw_neighbors
        if isinstance(nbr, Mapping) and "product_id" in nbr and "weight" in nbr
    ]
    return {
        "product_id": int(doc["product_id"]),
        "product_name": str(doc.get("product_name") or f"Product #{product_id}"),
        "aisle": str(doc["aisle"]) if doc.get("aisle") else None,
        "department": str(doc["department"]) if doc.get("department") else None,
        "pagerank": float(doc.get("pagerank", 0.0)),
        "weighted_degree": int(doc.get("weighted_degree", 0)),
        "neighbor_count": int(doc.get("neighbor_count", 0)),
        "top_neighbors": neighbors,
        "query_latency_ms": round((time.perf_counter() - t0) * 1000, 2),
    }


@lru_cache(maxsize=4)
def catalog_name_lookup(application_root: str) -> dict[int, tuple[str, str | None]]:
    """Best-effort cached lookup of full Instacart product names & departments when data/clean exists."""
    clean_dir = Path(application_root) / "data" / "clean"
    products_path = clean_dir / "products.parquet"
    if not products_path.is_file():
        return {}
    try:
        import pandas as pd

        depts_path = clean_dir / "departments.parquet"
        dept_names: dict[int, str] = {}
        if depts_path.is_file():
            ddf = pd.read_parquet(depts_path, columns=["department_id", "department"])
            dept_names = {int(r.department_id): str(r.department) for r in ddf.itertuples(index=False)}
        pdf = pd.read_parquet(products_path, columns=["product_id", "product_name", "department_id"])
        return {
            int(r.product_id): (str(r.product_name), dept_names.get(int(r.department_id)))
            for r in pdf.itertuples(index=False)
        }
    except Exception:
        return {}


def record_session_checkout(
    database: Any,
    *,
    user_id: int,
    product_id: int,
    product_name: str,
    max_time_ms: int = 5_000,
) -> tuple[float, datetime]:
    """Persist one live shopper checkout into MongoDB operational state and return write time."""
    t0 = time.perf_counter()
    now_utc = datetime.now(timezone.utc)
    try:
        database[SESSION_CHECKOUTS_COLLECTION].replace_one(
            {"_id": f"{user_id}:{product_id}"},
            {
                "_id": f"{user_id}:{product_id}",
                "user_id": user_id,
                "product_id": product_id,
                "product_name": product_name,
                "checked_out_at": now_utc,
            },
            upsert=True,
        )
    except Exception as exc:
        raise DatabaseReadFailure("failed to persist live session checkout") from exc
    return round((time.perf_counter() - t0) * 1000, 2), now_utc


def clear_session_checkouts(database: Any, *, user_id: int) -> int:
    """Reset one shopper's live session checkouts for demo repeatability."""
    try:
        res = database[SESSION_CHECKOUTS_COLLECTION].delete_many({"user_id": user_id})
        return int(getattr(res, "deleted_count", 0))
    except KeyError:
        return 0
    except Exception as exc:
        raise DatabaseReadFailure("failed to clear live session checkouts") from exc


def read_cluster_status(
    database: Any,
    *,
    spark_master_ui_url: str | None,
    kafka_bootstrap: str | None,
    kafka_topic: str | None,
    source_namespace: str,
    max_time_ms: int = 5_000,
) -> dict[str, Any]:
    """Read live cluster topology, Kafka partition lag, and MongoDB collection counts."""
    spark_info: dict[str, Any] = {"available": False, "workers": [], "active_apps": [], "alive_workers": 0, "cores_total": 0, "cores_used": 0, "memory_mib": 0, "memory_used_mib": 0}
    candidates = []
    if spark_master_ui_url:
        candidates.append(spark_master_ui_url.rstrip("/") + "/json/")
    candidates.extend(("http://spark-master:8080/json/", "http://127.0.0.1:8080/json/"))
    for url in dict.fromkeys(candidates):
        try:
            with urllib.request.urlopen(url, timeout=1.5) as resp:
                if resp.status == 200:
                    payload = json.loads(resp.read().decode("utf-8"))
                    workers = [w for w in (payload.get("workers") or []) if w.get("state") == "ALIVE"]
                    apps = list(payload.get("activeapps") or [])
                    spark_info = {
                        "available": True,
                        "status": payload.get("status", "ALIVE"),
                        "alive_workers": len(workers),
                        "cores_total": sum(int(w.get("cores") or 0) for w in workers),
                        "cores_used": sum(int(w.get("coresused") or 0) for w in workers),
                        "memory_mib": sum(int(w.get("memory") or 0) for w in workers),
                        "memory_used_mib": sum(int(w.get("memoryused") or 0) for w in workers),
                        "workers": [
                            {
                                "id": w.get("id"),
                                "host": w.get("host"),
                                "cores": int(w.get("cores") or 0),
                                "cores_used": int(w.get("coresused") or 0),
                                "memory_mib": int(w.get("memory") or 0),
                                "memory_used_mib": int(w.get("memoryused") or 0),
                            }
                            for w in workers
                        ],
                        "active_apps": [
                            {
                                "id": a.get("id"),
                                "name": a.get("name"),
                                "cores": int(a.get("cores") or 0),
                                "memory_per_executor_mib": int(a.get("memoryperslave") or 0),
                                "state": a.get("state"),
                            }
                            for a in apps
                        ],
                    }
                    break
        except Exception:
            continue

    kafka_info: dict[str, Any] = {"available": False, "topic": kafka_topic, "partitions": 0, "end_offsets": {}, "consumed_offsets": {}, "lag_by_partition": {}, "total_lag": 0}
    consumed_offsets: dict[str, int] = {}
    try:
        from src.module3.metrics import COLLECTION as METRICS_COLLECTION

        m_doc = database[METRICS_COLLECTION].find_one({"_id": source_namespace}, projection={"_id": 0, "kafka_end_offsets": 1}, max_time_ms=max_time_ms)
        if isinstance(m_doc, Mapping) and isinstance(m_doc.get("kafka_end_offsets"), Mapping):
            consumed_offsets = {
                str(p): int(o)
                for p, o in (m_doc["kafka_end_offsets"].get(kafka_topic or "", {}) or {}).items()
            }
    except Exception:
        consumed_offsets = {}

    if kafka_bootstrap and kafka_topic:
        try:
            from src.module3.kafka_utils import topic_metadata

            meta = topic_metadata(kafka_bootstrap, kafka_topic)
            end_offsets = {str(p): int(o) for p, o in (meta.get("end_offsets") or {}).items()}
            lag_map = {
                p: max(0, end_offsets[p] - consumed_offsets.get(p, 0))
                for p in end_offsets
            }
            kafka_info = {
                "available": True,
                "topic": kafka_topic,
                "partitions": int(meta.get("partitions") or 0),
                "total_records": int(meta.get("total_records") or 0),
                "end_offsets": end_offsets,
                "consumed_offsets": consumed_offsets,
                "lag_by_partition": lag_map,
                "total_lag": sum(lag_map.values()),
            }
        except Exception:
            pass

    counts: dict[str, int] = {}
    indexes: dict[str, list[str]] = {}
    for coll in (
        ALS_RECOMMENDATIONS_COLLECTION,
        GRAPH_METRICS_COLLECTION,
        "batch_product_metrics",
        TREND_BUNDLE_COLLECTION,
        SESSION_CHECKOUTS_COLLECTION,
    ):
        try:
            counts[coll] = int(database[coll].count_documents({}, maxTimeMS=max_time_ms))
            indexes[coll] = sorted(str(k) for k in database[coll].index_information())
        except Exception:
            continue

    readiness = None
    try:
        r_doc = database[READINESS_COLLECTION].find_one({"_id": "active"}, projection={"_id": 0}, max_time_ms=max_time_ms)
        if isinstance(r_doc, Mapping):
            readiness = dict(r_doc)
    except Exception:
        readiness = None

    return {
        "spark": spark_info,
        "kafka": kafka_info,
        "mongo": {"counts": counts, "indexes": indexes, "readiness": readiness},
    }


def serve_live_hybrid_inspector(
    database: Any,
    *,
    user_id: int,
    source_namespace: str,
    w_model: float,
    w_graph: float,
    w_trend: float,
    mode: str = "hybrid",
    application_root: str | Path | None = None,
    max_time_ms: int = 5_000,
) -> dict[str, Any]:
    """Dynamically blend stored ranker scores, Graph PageRank, session cart, and live Kafka trends."""
    t0 = time.perf_counter()
    model_version, graph_version = _active_versions(database, max_time_ms=max_time_ms)
    rec_query: dict[str, Any] = {"user_id": user_id}
    if model_version:
        rec_query["model_version"] = model_version
    try:
        model_rows = list(
            database[ALS_RECOMMENDATIONS_COLLECTION]
            .find(rec_query, projection={"_id": 0}, max_time_ms=max_time_ms)
            .sort([("als_rank", 1)])
            .limit(20)
        )
    except Exception as exc:
        raise DatabaseReadFailure("failed to query user recommendations") from exc

    trend_items: list[Any] = []
    trend_window_end = None
    trend_available = False
    if mode != "batch_only":
        try:
            trend_res = read_trend_snapshot(
                database,
                source_namespace=source_namespace,
                as_of_event_time=datetime.now(timezone.utc) + timedelta(days=1),
                max_time_ms=max_time_ms,
            )
            if trend_res.available:
                trend_available = True
                trend_window_end = trend_res.window_end
                trend_items = list(trend_res.trend_recommendations)
        except (TrendSnapshotIndexUnavailable, TrendSnapshotQueryError, TrendSnapshotIntegrityError):
            trend_available = False

    if not model_rows:
        raise SnapshotNotFound(f"Shopper #{user_id} was not included in this live 2,000-shopper index.")

    session_cart_ids: list[int] = []
    session_cart_names: list[str] = []
    try:
        cart_docs = list(
            database[SESSION_CHECKOUTS_COLLECTION]
            .find({"user_id": user_id}, projection={"_id": 0, "product_id": 1, "product_name": 1}, max_time_ms=max_time_ms)
            .sort([("product_id", 1)])
        )
        session_cart_ids = [int(d["product_id"]) for d in cart_docs if "product_id" in d]
        session_cart_names = [str(d.get("product_name") or f"#{d['product_id']}") for d in cart_docs if "product_id" in d]
    except KeyError:
        session_cart_ids = []
        session_cart_names = []
    except Exception:
        session_cart_ids = []
        session_cart_names = []
    session_cart_set = set(session_cart_ids)

    model_scores = {int(r["product_id"]): float(r.get("als_score", 0.0)) for r in model_rows}
    model_meta = {int(r["product_id"]): r for r in model_rows}
    trend_scores = {int(r.product_id): float(r.trend_score) for r in trend_items} if mode != "batch_only" else {}
    norm_model = _normalized_map(model_scores)
    norm_trend = _normalized_map(trend_scores)

    co_bought_boost: dict[int, float] = {}
    if session_cart_set:
        cart_query: dict[str, Any] = {"product_id": {"$in": list(session_cart_set)}}
        if graph_version:
            cart_query["graph_version"] = graph_version
        try:
            cart_graph_docs = list(database[GRAPH_METRICS_COLLECTION].find(cart_query, projection={"_id": 0}, max_time_ms=max_time_ms))
        except Exception:
            cart_graph_docs = []
        for cdoc in cart_graph_docs:
            nbrs = cdoc.get("top_neighbors") or []
            max_w = max((int(n.get("weight", 0)) for n in nbrs if isinstance(n, Mapping)), default=1)
            for n in nbrs:
                if not isinstance(n, Mapping) or "product_id" not in n:
                    continue
                npid = int(n["product_id"])
                if npid in session_cart_set:
                    continue
                boost = 0.45 * (float(n.get("weight", 0)) / max(max_w, 1))
                if boost > co_bought_boost.get(npid, 0.0):
                    co_bought_boost[npid] = round(boost, 6)

    all_pids = sorted(set(model_scores) | set(trend_scores) | set(co_bought_boost))
    graph_query: dict[str, Any] = {"product_id": {"$in": all_pids}}
    if graph_version:
        graph_query["graph_version"] = graph_version
    graph_meta: dict[int, Mapping[str, Any]] = {}
    try:
        for doc in database[GRAPH_METRICS_COLLECTION].find(
            graph_query, projection={"_id": 0}, max_time_ms=max_time_ms
        ):
            graph_meta[int(doc["product_id"])] = doc
    except Exception as exc:
        raise DatabaseReadFailure("failed to query graph metadata for hybrid view") from exc

    pr_raw = {pid: float(graph_meta[pid].get("pagerank", 0.0)) if pid in graph_meta else 0.0 for pid in all_pids}
    norm_pr = _normalized_map(pr_raw)

    eff_trend = 0.0 if mode == "batch_only" else w_trend
    weight_sum = max(w_model + w_graph + eff_trend, 1e-9)
    wm, wg, wt = w_model / weight_sum, w_graph / weight_sum, eff_trend / weight_sum
    name_lookup = catalog_name_lookup(str(application_root)) if application_root else {}

    combined = []
    for pid in all_pids:
        m = model_meta.get(pid, {})
        g = graph_meta.get(pid, {})
        fallback_name, fallback_dept = name_lookup.get(pid, (None, None))
        m_norm = norm_model.get(pid, 0.0)
        p_norm = norm_pr.get(pid, 0.0)
        t_norm = norm_trend.get(pid, 0.0)
        c_boost = co_bought_boost.get(pid, 0.0)
        final_score = wm * m_norm + wg * p_norm + wt * t_norm + c_boost
        combined.append(
            {
                "product_id": pid,
                "product_name": str(g.get("product_name") or fallback_name or f"Product #{pid}"),
                "department": str(g["department"]) if g.get("department") else fallback_dept,
                "from_model": pid in model_scores,
                "from_trend": pid in trend_scores,
                "bought_in_session": pid in session_cart_set,
                "co_bought_boost": round(c_boost, 6),
                "ranker_model": str(m.get("ranker_model") or ("graph_complement" if c_boost > 0 else ("unified_gbt_v1" if pid in model_scores else "trending_only"))),
                "final_score": round(final_score, 6),
                "cadence_component": float(m.get("cadence_component", 0.0)),
                "als_component": float(m.get("als_component", m_norm if pid in model_scores else 0.0)),
                "graph_component": max(float(m.get("graph_component", 0.0)), c_boost),
                "global_component": float(m.get("global_component", p_norm)),
                "trend_score": round(trend_scores.get(pid, 0.0), 6),
                "pagerank_norm": round(p_norm, 6),
            }
        )
    combined.sort(key=lambda item: (item["bought_in_session"], -item["final_score"], item["product_id"]))
    items = [{**item, "rank": idx} for idx, item in enumerate(combined[:20], start=1)]
    query_latency_ms = round((time.perf_counter() - t0) * 1000, 2)
    return {
        "user_id": user_id,
        "mode": mode,
        "model_version": model_version,
        "graph_version": graph_version,
        "source_namespace": source_namespace,
        "trend_available": trend_available,
        "trend_window_end": trend_window_end,
        "query_latency_ms": query_latency_ms,
        "index_used": "IXSCAN uq_model_user_rank + idx_source_namespace_window_end_desc",
        "session_cart_ids": sorted(session_cart_set),
        "session_cart_names": session_cart_names,
        "weights": {"model": round(wm, 4), "graph": round(wg, 4), "trend": round(wt, 4)},
        "items": items,
    }
