"""Immutable MongoDB publication for one user's final hybrid snapshot."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from src.common.mongo import mongo_client
from src.common.runtime import aware_utc_millisecond
from src.module4.config import Config as Module4Config

from .data import READINESS_COLLECTION, READINESS_ID, readiness_identity
from .fingerprint import (
    MAX_FINAL_RECOMMENDATIONS,
    PreparedHybridSnapshot,
    HybridPublicationConflictError,
    HybridPublisherError,
    HybridSnapshotContractError,
    _pointer_id,
    _stored_bson_utc,
    pointer_document,
    pointer_matches,
    prepare_hybrid_snapshot,
    row_document,
    validate_existing_pointer,
)


FINAL_RECOMMENDATIONS_COLLECTION = "final_recommendations"
_ROW_INDEXES = (
    ([("serving_version", 1), ("user_id", 1), ("product_id", 1)], {"unique": True, "name": "uq_serving_user_product"}),
    ([("serving_version", 1), ("user_id", 1), ("rank", 1)], {"unique": True, "name": "uq_serving_user_rank"}),
)


class HybridPublicationWriteError(HybridPublisherError):
    """Rows could not be completely written and verified."""


class HybridPublicationPromotionError(HybridPublisherError):
    """The per-user pointer could not be safely promoted or verified."""


@dataclass(frozen=True, slots=True)
class HybridPublicationResult:
    """Outcome and stable identity of one per-user pointer publication."""

    status: str
    serving_version: str
    user_id: int
    expected_rows: int
    input_content_sha256: str
    mode: str
    reason: str | None
    generated_at: datetime
    pointer_id: str
    idempotent: bool


def ensure_final_recommendation_indexes(collection: Any) -> None:
    """Create and verify the two immutable per-version uniqueness indexes."""
    for keys, options in _ROW_INDEXES:
        try:
            collection.create_index(keys, **options)
        except Exception as exc:
            raise HybridPublicationWriteError(
                f"could not create final recommendation index {options['name']!r}"
            ) from exc
    try:
        indexes = collection.index_information()
    except Exception as exc:
        raise HybridPublicationWriteError("could not verify final recommendation indexes") from exc
    for keys, options in _ROW_INDEXES:
        name = options["name"]
        actual = indexes.get(name)
        if actual is None:
            raise HybridPublicationWriteError(f"required index {name!r} is missing")
        if list(actual.get("key", ())) != keys or actual.get("unique") is not True:
            raise HybridPublicationConflictError(f"existing index {name!r} has an incompatible definition")


def _logical_row(document: Mapping[str, Any]) -> dict[str, Any]:
    logical = {key: value for key, value in document.items() if key != "generated_at"}
    for field in ("trend_window_start", "trend_window_end", "as_of_event_time"):
        if logical.get(field) is not None:
            logical[field] = _stored_bson_utc(logical[field], field)
    return logical


def _cursor_rows(collection: Any, query: dict[str, Any]) -> list[Mapping[str, Any]]:
    try:
        rows = list(collection.find(query).limit(MAX_FINAL_RECOMMENDATIONS + 1))
    except Exception as exc:
        raise HybridPublicationWriteError("failed to read bounded final recommendation rows") from exc
    if len(rows) > MAX_FINAL_RECOMMENDATIONS:
        raise HybridPublicationConflictError("stored serving snapshot exceeds the Top-20 bound")
    if any(not isinstance(row, Mapping) for row in rows):
        raise HybridPublicationConflictError("stored final recommendation row is not a document")
    return rows


def _verify_stored_rows(
    collection: Any,
    prepared: PreparedHybridSnapshot,
    expected_documents: list[dict[str, Any]],
) -> tuple[list[Mapping[str, Any]], datetime | None]:
    query = {"serving_version": prepared.serving_version, "user_id": prepared.user_id}
    existing = _cursor_rows(collection, query)
    expected_by_id = {document["_id"]: document for document in expected_documents}
    generated_at_values: set[datetime] = set()
    for stored in existing:
        expected = expected_by_id.get(stored.get("_id"))
        if expected is None or _logical_row(stored) != _logical_row(expected):
            raise HybridPublicationConflictError("stored rows conflict with immutable serving-version content")
        generated_at_values.add(_stored_bson_utc(stored.get("generated_at"), "generated_at"))
    if len(generated_at_values) > 1:
        raise HybridPublicationConflictError("stored rows have inconsistent generated_at timestamps")
    if len(existing) > len(expected_documents):
        raise HybridPublicationConflictError("stored serving version has unexpected extra rows")
    return existing, next(iter(generated_at_values), None)


def _write_and_verify_rows(
    collection: Any,
    prepared: PreparedHybridSnapshot,
    processing_time: datetime,
) -> datetime:
    ensure_final_recommendation_indexes(collection)
    existing: list[Mapping[str, Any]] = []
    existing_generated_at: datetime | None = None
    if prepared.rows:
        existing, existing_generated_at = _verify_stored_rows(
            collection,
            prepared,
            [row_document(prepared, row, processing_time) for row in prepared.rows],
        )
    generated_at = existing_generated_at or processing_time
    expected_documents = [row_document(prepared, row, generated_at) for row in prepared.rows]
    existing_ids = {document.get("_id") for document in existing}
    missing_documents = [doc for doc in expected_documents if doc["_id"] not in existing_ids]
    if missing_documents:
        try:
            collection.insert_many(missing_documents, ordered=False)
        except Exception as exc:
            try:
                existing, existing_generated_at = _verify_stored_rows(collection, prepared, expected_documents)
            except HybridPublisherError:
                raise HybridPublicationWriteError("final recommendation row write failed before verification") from exc
            if len(existing) != len(expected_documents):
                raise HybridPublicationWriteError(
                    "final recommendation row write was partial; retry the same snapshot"
                ) from exc
            generated_at = existing_generated_at or generated_at

    existing, verified_generated_at = _verify_stored_rows(collection, prepared, expected_documents)
    if len(existing) != prepared.expected_rows:
        raise HybridPublicationWriteError(
            f"stored row count {len(existing)} does not match expected {prepared.expected_rows}"
        )
    if {row["product_id"] for row in existing} != {row.product_id for row in prepared.rows}:
        raise HybridPublicationConflictError("stored product membership differs from prepared snapshot")
    if prepared.expected_rows and verified_generated_at is not None:
        generated_at = verified_generated_at
    return generated_at


def _validate_active_ab_readiness(database: Any, prepared: PreparedHybridSnapshot) -> None:
    try:
        document = database[READINESS_COLLECTION].find_one({"_id": READINESS_ID})
    except Exception as exc:
        raise HybridPublicationPromotionError("failed to recheck active A/B readiness") from exc
    try:
        identity = readiness_identity(document)
    except Exception as exc:
        raise HybridPublicationPromotionError("active A/B readiness is not publishable") from exc
    if (
        identity.run_id != prepared.source_run_id
        or identity.model_version != prepared.model_version
        or identity.graph_version != prepared.graph_version
    ):
        raise HybridPublicationConflictError("active A/B readiness generation changed after source capture")


def _assert_pointer_source_matches(previous: Mapping[str, Any], prepared: PreparedHybridSnapshot) -> None:
    if (
        previous["source_run_id"] != prepared.source_run_id
        or previous["model_version"] != prepared.model_version
        or previous["graph_version"] != prepared.graph_version
    ):
        raise HybridPublicationConflictError("cannot order a new publication across changed A/B source generations")
    if previous["trend_source_namespace"] != prepared.trend_source_namespace:
        raise HybridPublicationConflictError("cannot order a new publication across trend source namespaces")


def _compare_and_promote(database: Any, prepared: PreparedHybridSnapshot, updated_at: datetime) -> tuple[str, bool]:
    readiness = database[READINESS_COLLECTION]
    pointer_id = _pointer_id(prepared.user_id)
    try:
        existing_raw = readiness.find_one({"_id": pointer_id})
    except Exception as exc:
        raise HybridPublicationPromotionError("failed to read per-user readiness pointer") from exc
    desired = pointer_document(prepared, updated_at)

    if existing_raw is None:
        try:
            readiness.insert_one(desired)
            inserted = readiness.find_one({"_id": pointer_id})
            if isinstance(inserted, Mapping) and pointer_matches(inserted, prepared):
                return "published", False
            raise HybridPublicationPromotionError("initial per-user pointer insert was not visible after acknowledgement")
        except Exception as exc:
            if isinstance(exc, HybridPublicationPromotionError):
                raise
            try:
                after_error = readiness.find_one({"_id": pointer_id})
            except Exception as read_error:
                raise HybridPublicationPromotionError(
                    "pointer insert failed and resulting state could not be verified"
                ) from read_error
            if isinstance(after_error, Mapping) and pointer_matches(after_error, prepared):
                return "already_active", True
            if after_error is None:
                raise HybridPublicationPromotionError("initial per-user pointer insert failed") from exc
            existing_raw = after_error

    previous = validate_existing_pointer(existing_raw, prepared.user_id)
    _assert_pointer_source_matches(previous, prepared)
    if previous["serving_version"] == prepared.serving_version:
        if not pointer_matches(previous, prepared):
            raise HybridPublicationConflictError("same serving_version is already active with conflicting pointer content")
        return "already_active", True

    if previous["as_of_event_time"] > prepared.as_of_event_time:
        raise HybridPublicationConflictError("stale as_of_event_time cannot replace a newer pointer")
    if previous["as_of_event_time"] == prepared.as_of_event_time:
        raise HybridPublicationConflictError("different serving content cannot replace the pointer at the same as_of_event_time")

    filter_query = {
        "_id": pointer_id,
        "serving_version": previous["serving_version"],
        "expected_rows": previous["expected_rows"],
        "source_run_id": previous["source_run_id"],
        "model_version": previous["model_version"],
        "graph_version": previous["graph_version"],
        "trend_source_namespace": previous["trend_source_namespace"],
        "input_content_sha256": previous["input_content_sha256"],
        "as_of_event_time": previous["as_of_event_time"],
    }
    try:
        result = readiness.replace_one(filter_query, desired, upsert=False)
    except Exception as exc:
        try:
            after_error = readiness.find_one({"_id": pointer_id})
        except Exception as read_error:
            raise HybridPublicationPromotionError(
                "pointer promotion failed and resulting state could not be verified"
            ) from read_error
        if isinstance(after_error, Mapping) and pointer_matches(after_error, prepared):
            return "published", False
        raise HybridPublicationPromotionError("per-user pointer promotion failed") from exc

    if result.matched_count == 1:
        try:
            promoted = readiness.find_one({"_id": pointer_id})
        except Exception as exc:
            raise HybridPublicationPromotionError("pointer promotion succeeded but resulting state could not be verified") from exc
        if isinstance(promoted, Mapping) and pointer_matches(promoted, prepared):
            return "published", False
        raise HybridPublicationPromotionError("pointer promotion was acknowledged but new pointer content did not verify")

    try:
        after_cas = readiness.find_one({"_id": pointer_id})
    except Exception as exc:
        raise HybridPublicationPromotionError("pointer compare-and-set missed and resulting state could not be read") from exc
    if isinstance(after_cas, Mapping) and pointer_matches(after_cas, prepared):
        return "already_active", True
    raise HybridPublicationPromotionError("per-user pointer changed during compare-and-set")


def _publish_with_client(
    client: Any,
    config: Module4Config,
    prepared: PreparedHybridSnapshot,
    processing_time: datetime,
) -> HybridPublicationResult:
    try:
        database = client[config.mongo_database]
        row_collection = database[FINAL_RECOMMENDATIONS_COLLECTION]
    except Exception as exc:
        raise HybridPublicationWriteError("could not select final recommendation collection") from exc

    generated_at = _write_and_verify_rows(row_collection, prepared, processing_time)
    _validate_active_ab_readiness(database, prepared)
    status, idempotent = _compare_and_promote(database, prepared, processing_time)
    _validate_active_ab_readiness(database, prepared)

    return HybridPublicationResult(
        status=status,
        serving_version=prepared.serving_version,
        user_id=prepared.user_id,
        expected_rows=prepared.expected_rows,
        input_content_sha256=prepared.input_content_sha256,
        mode=prepared.mode,
        reason=prepared.reason,
        generated_at=generated_at,
        pointer_id=_pointer_id(prepared.user_id),
        idempotent=idempotent,
    )


def publish_hybrid_recommendations(
    config: Module4Config,
    prepared: PreparedHybridSnapshot,
    *,
    client: Any | None = None,
    processing_time_utc: datetime | None = None,
) -> HybridPublicationResult:
    """Write immutable rows, verify them, and optimistically promote the per-user pointer."""
    if not isinstance(config, Module4Config):
        raise HybridSnapshotContractError("config must be a Module4 Config")
    if not isinstance(prepared, PreparedHybridSnapshot):
        raise HybridSnapshotContractError("prepared must be PreparedHybridSnapshot")
    if processing_time_utc is None:
        now = datetime.now(timezone.utc)
        processing_time = now.replace(microsecond=(now.microsecond // 1000) * 1000)
    else:
        processing_time = aware_utc_millisecond(
            processing_time_utc, "processing_time_utc", error=HybridSnapshotContractError
        )
    try:
        with (mongo_client(config.mongodb_uri) if client is None else nullcontext(client)) as active_client:
            return _publish_with_client(active_client, config, prepared, processing_time)
    except HybridPublisherError:
        raise
    except Exception as exc:
        raise HybridPublicationWriteError("MongoDB final recommendation publication failed") from exc


__all__ = [
    "FINAL_RECOMMENDATIONS_COLLECTION",
    "HybridPublicationConflictError",
    "HybridPublicationPromotionError",
    "HybridPublicationResult",
    "HybridPublicationWriteError",
    "HybridPublisherError",
    "HybridSnapshotContractError",
    "PreparedHybridSnapshot",
    "ensure_final_recommendation_indexes",
    "pointer_document",
    "prepare_hybrid_snapshot",
    "publish_hybrid_recommendations",
    "row_document",
]
