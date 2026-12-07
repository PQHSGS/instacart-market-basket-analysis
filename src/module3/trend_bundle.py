"""Atomic, replay-safe Spark -> MongoDB bundles for finalized Module 3 trending windows."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
import time
from typing import TYPE_CHECKING, Any, Iterable

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

from ..common.mongo import ensure_indexes
from ..common.runtime import record_mapping, sha256_json, strict_canonical_json
from .config import Config
from .trend_bundle_schema import (  # noqa: F401
    BUNDLE_COLLECTION_NAME,
    BUNDLE_SCHEMA_VERSION,
    DEFAULT_SOURCE_SCOPE,
    DEFAULT_WRITE_BATCH_SIZE,
    MAX_TREND_TOP_K,
    MAX_WRITE_BATCH_SIZE,
    REQUIRED_ROW_FIELDS,
    TREND_SELECTION_INDEX_NAME,
    TTL_INDEX_NAME,
    TrendBundleConflictError,
    TrendBundlePublicationError,
    TrendBundleValidationError,
    TrendBundleWriteReport,
    _Counters,
    _canonical_datetime,
    _config_payload,
    build_document,
    canonical_window_datetime,
    validate_namespace,
)


def _chunks(iterator: Iterable[dict[str, Any]], batch_size: int):
    chunk = []
    for value in iterator:
        chunk.append(value)
        if len(chunk) >= batch_size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


def _bundle_documents(
    grouped: DataFrame,
    *,
    source_namespace: str,
    source_scope: str,
    top_k: int,
    config_hash: str,
    published_at: datetime,
    retention_seconds: int,
):
    for row in grouped.toLocalIterator():
        yield build_document(
            row,
            source_namespace=source_namespace,
            source_scope=source_scope,
            top_k=top_k,
            config_hash=config_hash,
            published_at=published_at,
            retention_seconds=retention_seconds,
        )


def ensure_bundle_indexes(collection: Any, retention_seconds: int) -> None:
    """Maintain the TTL index and the trend selection index on the collection."""
    existing = collection.index_information()
    selection = existing.get(TREND_SELECTION_INDEX_NAME)
    if selection and list(selection.get("key", [])) != [("source_namespace", 1), ("window_end", -1)]:
        collection.drop_index(TREND_SELECTION_INDEX_NAME)
    ttl_index = existing.get(TTL_INDEX_NAME)
    correct_ttl = bool(
        ttl_index
        and list(ttl_index.get("key", [])) == [("expires_at", 1)]
        and ttl_index.get("expireAfterSeconds") == 0
    )
    if ttl_index and (retention_seconds == 0 or not correct_ttl):
        collection.drop_index(TTL_INDEX_NAME)
    specs = [([("source_namespace", 1), ("window_end", -1)], {"name": TREND_SELECTION_INDEX_NAME})]
    if retention_seconds > 0:
        specs.append(([("expires_at", 1)], {"expireAfterSeconds": 0, "name": TTL_INDEX_NAME}))
    ensure_indexes(collection, specs)


def _existing_for_chunk(collection: Any, documents: list[dict[str, Any]]) -> dict[str, Any]:
    identities = [document["_id"] for document in documents]
    cursor = collection.find({"_id": {"$in": identities}})
    existing = {}
    for row in cursor:
        mapping = dict(record_mapping(row, "stored_trend_bundle"))
        existing[mapping.get("_id")] = mapping
    return existing


def _existing_metadata_error(expected: dict[str, Any], stored: Any) -> str | None:
    if not isinstance(stored, Mapping):
        return "stored bundle is not a document"
    if stored.get("_id") != expected["_id"]:
        return "stored bundle _id does not match the requested identity"

    for field in (
        "schema_version",
        "source_namespace",
        "source_scope",
        "top_k",
        "row_count",
        "items",
        "config_hash",
    ):
        try:
            if strict_canonical_json(stored.get(field)) != strict_canonical_json(expected[field]):
                return f"stored bundle {field} does not match the expected publication"
        except (TypeError, ValueError):
            return f"stored bundle {field} is malformed"

    for field in ("window_start", "window_end"):
        try:
            actual, _ = canonical_window_datetime(stored.get(field), field)
        except (TypeError, ValueError, OverflowError):
            return f"stored bundle {field} is not a valid BSON-compatible timestamp"
        if actual != expected[field]:
            return f"stored bundle {field} does not match the expected publication"

    try:
        published_at, _ = _canonical_datetime(stored.get("published_at"), "published_at", allow_naive_utc=True)
    except (TypeError, ValueError, OverflowError):
        return "stored bundle published_at is not a valid BSON timestamp"

    if "expires_at" in stored:
        try:
            expires_at, _ = _canonical_datetime(stored["expires_at"], "expires_at", allow_naive_utc=True)
        except (TypeError, ValueError, OverflowError):
            return "stored bundle expires_at is not a valid BSON timestamp"
        if expires_at <= published_at:
            return "stored bundle expires_at is not later than published_at"
    return None


def _check_chunk_integrity(
    collection: Any,
    documents: list[dict[str, Any]],
    counters: _Counters,
    started: float,
    *,
    require_present: bool = False,
    partial_accounted: int = 0,
    missing_message: str = "duplicate-key recovery found missing bundle identity/identities",
    error_message: str = "failed to check existing trending bundle identities",
) -> tuple[int, int]:
    try:
        existing = _existing_for_chunk(collection, documents)
    except Exception as exc:
        counters.rejected_publications += 1
        raise TrendBundlePublicationError(error_message, counters.report(started)) from exc

    missing_count = 0
    matching_count = 0
    conflicts = []
    corrupted = []
    for document in documents:
        prior = existing.get(document["_id"])
        if prior is None:
            missing_count += 1
            continue
        if prior.get("content_sha256") != document["content_sha256"]:
            conflicts.append(document["_id"])
            continue
        metadata_error = _existing_metadata_error(document, prior)
        if metadata_error:
            corrupted.append((document["_id"], metadata_error))
            continue
        matching_count += 1

    if conflicts:
        counters.rejected_publications += len(conflicts)
        raise TrendBundleConflictError(
            f"conflicting content already exists for {len(conflicts)} trending bundle identity/identities",
            counters.report(started),
        )
    if corrupted:
        counters.rejected_publications += len(corrupted)
        raise TrendBundlePublicationError(
            f"stored trending bundle metadata is corrupted for {len(corrupted)} identity/identities",
            counters.report(started),
        )
    if require_present:
        counters.identical_content_retries += max(0, matching_count - partial_accounted)
        if missing_count:
            counters.rejected_publications += 1
            raise TrendBundlePublicationError(missing_message, counters.report(started))
    return len(existing), matching_count


def _duplicate_key_outcome(exc: Exception, documents: list[dict[str, Any]]):
    """Return reliable partial counts only for duplicate _id write errors."""
    from pymongo.errors import BulkWriteError, DuplicateKeyError

    if isinstance(exc, BulkWriteError):
        details = exc.details
        if not isinstance(details, Mapping) or details.get("writeConcernErrors"):
            return None
        write_errors = details.get("writeErrors")
        if not isinstance(write_errors, list) or not write_errors:
            return None
    elif isinstance(exc, DuplicateKeyError) and len(documents) == 1:
        details = getattr(exc, "details", None)
        write_errors = [
            {
                "index": 0,
                "code": getattr(exc, "code", None),
                "keyPattern": details.get("keyPattern") if isinstance(details, Mapping) else None,
                "keyValue": details.get("keyValue") if isinstance(details, Mapping) else None,
            }
        ]
    else:
        return None

    duplicate_indexes = set()
    for error in write_errors:
        if not isinstance(error, Mapping) or error.get("code") != 11000:
            return None
        index = error.get("index")
        if type(index) is not int or not 0 <= index < len(documents):
            return None
        if error.get("keyPattern") != {"_id": 1}:
            return None
        if error.get("keyValue") != {"_id": documents[index]["_id"]}:
            return None
        if index in duplicate_indexes:
            return None
        duplicate_indexes.add(index)

    upserted_count = details.get("nUpserted", 0)
    matched_count = details.get("nMatched", 0)
    upserted = details.get("upserted", [])
    if (
        type(upserted_count) is not int
        or upserted_count < 0
        or type(matched_count) is not int
        or matched_count < 0
        or not isinstance(upserted, list)
        or upserted_count != len(upserted)
        or upserted_count + matched_count + len(duplicate_indexes) > len(documents)
    ):
        return None

    upserted_indexes = set()
    for item in upserted:
        if not isinstance(item, Mapping):
            return None
        index = item.get("index")
        if type(index) is not int or not 0 <= index < len(documents):
            return None
        if item.get("_id") != documents[index]["_id"] or index in upserted_indexes:
            return None
        upserted_indexes.add(index)
    if duplicate_indexes & upserted_indexes:
        return None
    return upserted_count, matched_count


def _upsert_chunk(
    collection: Any,
    documents: list[dict[str, Any]],
    counters: _Counters,
    started: float,
) -> None:
    from pymongo import UpdateOne
    from pymongo.errors import BulkWriteError

    operations = [
        UpdateOne(
            {"_id": document["_id"], "content_sha256": document["content_sha256"]},
            {"$setOnInsert": document},
            upsert=True,
        )
        for document in documents
    ]
    try:
        result = collection.bulk_write(operations, ordered=False)
    except Exception as exc:
        partial_accounted = 0
        if isinstance(exc, BulkWriteError) and isinstance(exc.details, Mapping):
            details = exc.details
            partial_upserted = details.get("nUpserted", 0)
            partial_matched = details.get("nMatched", 0)
            if type(partial_upserted) is int and partial_upserted >= 0:
                counters.bundles_created += partial_upserted
                partial_accounted += partial_upserted
            if type(partial_matched) is int and partial_matched >= 0:
                counters.identical_content_retries += partial_matched
                partial_accounted += partial_matched

        if _duplicate_key_outcome(exc, documents) is not None:
            _check_chunk_integrity(
                collection,
                documents,
                counters,
                started,
                require_present=True,
                partial_accounted=partial_accounted,
                missing_message="duplicate-key recovery found missing expected trending bundle identity/identities",
                error_message="failed to verify trending bundle identities after a duplicate-key write",
            )
            return
        counters.rejected_publications += 1
        raise TrendBundlePublicationError(
            "MongoDB failed to atomically publish a trending bundle chunk",
            counters.report(started),
        ) from exc

    counters.bundles_created += int(result.upserted_count)
    counters.identical_content_retries += int(result.matched_count)


def write_trend_bundles(
    batch_df: DataFrame,
    collection: Any,
    config: Config,
    *,
    source_namespace: str,
    source_scope: str = DEFAULT_SOURCE_SCOPE,
    published_at: datetime | None = None,
    retention_seconds: int | None = None,
    batch_size: int = DEFAULT_WRITE_BATCH_SIZE,
    ensure_indexes_on_write: bool = True,
) -> TrendBundleWriteReport:
    """Validate and atomically publish one immutable document per finalized window."""
    from pyspark.sql import DataFrame, functions as F
    from pyspark.sql.types import TimestampType

    started = time.perf_counter()
    counters = _Counters()

    def invalid(message: str, cause: Exception | None = None):
        counters.rejected_publications += 1
        error = TrendBundleValidationError(message, counters.report(started))
        if cause is None:
            raise error
        raise error from cause

    if not isinstance(batch_df, DataFrame):
        invalid("batch_df must be a PySpark DataFrame")
    if batch_df.isStreaming:
        invalid("write_trend_bundles accepts only a static finalized-window DataFrame")
    if not isinstance(config, Config):
        invalid("config must be a Module 3 Config")
    collection_name = getattr(collection, "name", None)
    if collection_name is not None and collection_name != BUNDLE_COLLECTION_NAME:
        invalid(f"collection must be {BUNDLE_COLLECTION_NAME!r}")

    try:
        namespace = validate_namespace(source_namespace, "source_namespace", maximum=256)
        scope = validate_namespace(source_scope, "source_scope", maximum=128)
        top_k = config.mongo_top_k_per_window
        if type(top_k) is not int or not 1 <= top_k <= MAX_TREND_TOP_K:
            raise ValueError("mongo_top_k_per_window must be an integer between 1 and 20")
        retention = config.ttl_seconds if retention_seconds is None else retention_seconds
        if type(retention) is not int or retention < 0:
            raise ValueError("retention_seconds must be a nonnegative integer")
        if type(batch_size) is not int or not 1 <= batch_size <= MAX_WRITE_BATCH_SIZE:
            raise ValueError(f"batch_size must be between 1 and {MAX_WRITE_BATCH_SIZE}")
        if published_at is None:
            publication_time = datetime.now(timezone.utc)
        else:
            publication_time, _ = _canonical_datetime(published_at, "published_at", allow_naive_utc=False)

        missing = sorted(set(REQUIRED_ROW_FIELDS).difference(batch_df.columns))
        if missing:
            raise ValueError(f"trending batch is missing required fields: {missing}")
        for field in ("window_start", "window_end"):
            if not isinstance(batch_df.schema[field].dataType, TimestampType):
                raise ValueError(f"{field} must have Spark TimestampType")
        spark_timezone = batch_df.sparkSession.conf.get("spark.sql.session.timeZone", "UTC")
        if spark_timezone.upper() not in {"UTC", "ETC/UTC", "GMT", "ETC/GMT", "Z"}:
            raise ValueError("Spark session timezone must be UTC for canonical window timestamps")

        config_hash = sha256_json(_config_payload(config, top_k))
    except (TypeError, ValueError) as exc:
        invalid(str(exc), exc)

    source = batch_df.select(*REQUIRED_ROW_FIELDS)
    try:
        # Collapse emptiness + boundary checks + window-consistency checks into
        # two compact Spark jobs instead of 7 sequential full-scan jobs.
        expected_window_end = F.col("window_start") + F.expr(f"INTERVAL {config.window_long}")
        row_checks = next(
            iter(
                source.agg(
                    F.count(F.lit(1)).alias("row_count"),
                    F.sum(
                        F.when(
                            F.col("window_start").isNotNull()
                            & (F.pmod(F.unix_micros(F.col("window_start")), F.lit(1000)) != F.lit(0)),
                            1,
                        ).otherwise(0)
                    ).alias("bad_start_ms"),
                    F.sum(
                        F.when(
                            F.col("window_end").isNotNull()
                            & (F.pmod(F.unix_micros(F.col("window_end")), F.lit(1000)) != F.lit(0)),
                            1,
                        ).otherwise(0)
                    ).alias("bad_end_ms"),
                    F.sum(
                        F.when(
                            F.col("window_start").isNotNull()
                            & F.col("window_end").isNotNull()
                            & (F.col("window_end") <= F.col("window_start")),
                            1,
                        ).otherwise(0)
                    ).alias("backwards"),
                    F.sum(
                        F.when(
                            F.col("window_start").isNotNull()
                            & F.col("window_end").isNotNull()
                            & (F.col("window_end") != expected_window_end),
                            1,
                        ).otherwise(0)
                    ).alias("duration_mismatch"),
                ).toLocalIterator()
            ),
            None,
        )
        if not row_checks or int(row_checks["row_count"] or 0) == 0:
            return counters.report(started)
        if int(row_checks["bad_start_ms"] or 0) > 0:
            invalid("window_start must be aligned to BSON millisecond precision")
        if int(row_checks["bad_end_ms"] or 0) > 0:
            invalid("window_end must be aligned to BSON millisecond precision")
        if int(row_checks["backwards"] or 0) > 0:
            invalid("window_end must be later than window_start")
        if int(row_checks["duration_mismatch"] or 0) > 0:
            invalid("window_start and window_end do not match configured window_long")

        window_summary = next(
            iter(
                source.groupBy("window_end").agg(
                    F.count(F.lit(1)).alias("_rows"),
                    F.countDistinct("window_start").alias("_starts"),
                ).agg(
                    F.max("_rows").alias("max_rows"),
                    F.max("_starts").alias("max_starts"),
                ).toLocalIterator()
            ),
            None,
        )
        if window_summary and int(window_summary["max_rows"] or 0) > top_k:
            invalid(f"input contains a finalized window larger than configured Top-{top_k}")
        if window_summary and int(window_summary["max_starts"] or 0) > 1:
            invalid("one window_end is associated with multiple window_start values")
    except TrendBundleValidationError:
        raise
    except Exception as exc:
        counters.rejected_publications += 1
        raise TrendBundleValidationError(
            "Spark could not validate finalized window row bounds and timestamps",
            counters.report(started),
        ) from exc

    item_struct = F.struct(*(F.col(field).alias(field) for field in REQUIRED_ROW_FIELDS[2:]))
    grouped = (
        source.groupBy("window_start", "window_end")
        .agg(
            F.count(F.lit(1)).alias("_row_count"),
            F.collect_list(item_struct).alias("items"),
        )
        .persist()
    )

    def make_documents():
        return _bundle_documents(
            grouped,
            source_namespace=namespace,
            source_scope=scope,
            top_k=top_k,
            config_hash=config_hash,
            published_at=publication_time,
            retention_seconds=retention,
        )

    try:
        single_chunk: list[dict[str, Any]] | None = None
        chunk_count = 0
        try:
            for chunk in _chunks(make_documents(), batch_size):
                chunk_count += 1
                single_chunk = chunk if chunk_count == 1 else None
                counters.windows_processed += len(chunk)
                counters.trend_rows_represented += sum(doc["row_count"] for doc in chunk)
                _check_chunk_integrity(collection, chunk, counters, started)
        except (TrendBundleConflictError, TrendBundlePublicationError):
            raise
        except Exception as exc:
            counters.rejected_publications += 1
            raise TrendBundleValidationError(
                f"trending window failed bundle validation: {exc}", counters.report(started)
            ) from exc

        if counters.windows_processed == 0:
            return counters.report(started)

        if ensure_indexes_on_write:
            try:
                ensure_bundle_indexes(collection, retention)
            except Exception as exc:
                counters.rejected_publications += 1
                raise TrendBundlePublicationError(
                    "failed to configure the trending bundle TTL index", counters.report(started)
                ) from exc

        if single_chunk is not None:
            _upsert_chunk(collection, single_chunk, counters, started)
        else:
            for chunk in _chunks(make_documents(), batch_size):
                _upsert_chunk(collection, chunk, counters, started)
        return counters.report(started)
    finally:
        grouped.unpersist()
