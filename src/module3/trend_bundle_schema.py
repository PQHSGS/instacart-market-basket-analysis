"""Pure Python schema contracts, canonical digests, and bundle document builders."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import time
from typing import Any

from ..common.runtime import positive_int, record_mapping, sha256_json, unit_float
from .config import Config

BUNDLE_COLLECTION_NAME = "realtime_trending_windows"
BUNDLE_SCHEMA_VERSION = 1
DEFAULT_SOURCE_SCOPE = "unknown_or_mixed"
MAX_TREND_TOP_K = 20
DEFAULT_WRITE_BATCH_SIZE = 250
MAX_WRITE_BATCH_SIZE = 500
TTL_INDEX_NAME = "ttl_expires_at"
TREND_SELECTION_INDEX_NAME = "idx_source_namespace_window_end_desc"

REQUIRED_ROW_FIELDS = (
    "window_start",
    "window_end",
    "product_id",
    "purchase_count_30m",
    "purchase_count_120m",
    "trend_score",
    "trend_rank",
)


@dataclass(frozen=True, slots=True)
class TrendBundleWriteReport:
    """Counts for a completed write or a failed publication attempt."""

    bundles_created: int = 0
    identical_content_retries: int = 0
    windows_processed: int = 0
    trend_rows_represented: int = 0
    rejected_publications: int = 0
    duration_ms: float = 0.0


class _ReportedError:
    def __init__(self, message: str, report: TrendBundleWriteReport):
        super().__init__(message)
        self.report = report


class TrendBundleValidationError(_ReportedError, ValueError):
    """Input rows or publication metadata violate the bundle contract."""


class TrendBundleConflictError(_ReportedError, RuntimeError):
    """A namespace/window identity already contains different logical content."""


class TrendBundlePublicationError(_ReportedError, RuntimeError):
    """MongoDB rejected an otherwise validated bundle publication."""


@dataclass(slots=True)
class _Counters:
    bundles_created: int = 0
    identical_content_retries: int = 0
    windows_processed: int = 0
    trend_rows_represented: int = 0
    rejected_publications: int = 0

    def report(self, started: float) -> TrendBundleWriteReport:
        return TrendBundleWriteReport(
            bundles_created=self.bundles_created,
            identical_content_retries=self.identical_content_retries,
            windows_processed=self.windows_processed,
            trend_rows_represented=self.trend_rows_represented,
            rejected_publications=self.rejected_publications,
            duration_ms=round((time.perf_counter() - started) * 1000, 3),
        )


def validate_namespace(value: Any, field: str, *, maximum: int) -> str:
    if (
        not isinstance(value, str)
        or value != value.strip()
        or not value
        or len(value) > maximum
        or "\x00" in value
    ):
        raise ValueError(f"{field} must be a non-empty, stable string of at most {maximum} characters")
    return value


def _canonical_datetime(value: Any, field: str, *, allow_naive_utc: bool) -> tuple[datetime, str]:
    if not isinstance(value, datetime):
        raise ValueError(f"{field} must be a timestamp")
    if value.tzinfo is None or value.utcoffset() is None:
        if not allow_naive_utc:
            raise ValueError(f"{field} must include an explicit UTC offset")
        value = value.replace(tzinfo=timezone.utc)
    utc_value = value.astimezone(timezone.utc)
    canonical = utc_value.isoformat(timespec="microseconds").replace("+00:00", "Z")
    return utc_value, canonical


def canonical_window_datetime(value: Any, field: str) -> tuple[datetime, str]:
    """Normalize a window bound to UTC and require BSON-exact milliseconds."""
    utc_value, canonical = _canonical_datetime(value, field, allow_naive_utc=True)
    if utc_value.microsecond % 1000 != 0:
        raise ValueError(f"{field} must be aligned to BSON millisecond precision")
    return utc_value, canonical


def _config_payload(config: Config, top_k: int) -> dict[str, Any]:
    return {
        "formula_version": "module3-trend-v1",
        "window_short": config.window_short,
        "window_long": config.window_long,
        "slide": config.slide,
        "watermark": config.watermark,
        "weight_short": float(config.weight_short),
        "weight_long": float(config.weight_long),
        "top_k": top_k,
    }


def _nonneg_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field} must be a nonnegative integer")
    return int(value)


def _item_from_row(row: Any) -> dict[str, Any]:
    item = record_mapping(row, "trend_bundle_row")
    product_id = positive_int(item.get("product_id"), "product_id")
    counts = {
        field: _nonneg_int(item.get(field), field)
        for field in ("purchase_count_30m", "purchase_count_120m")
    }
    if counts["purchase_count_30m"] > counts["purchase_count_120m"]:
        raise ValueError("purchase_count_30m cannot exceed purchase_count_120m")
    score = unit_float(item.get("trend_score"), "trend_score")
    rank = positive_int(item.get("trend_rank"), "trend_rank")
    return {
        "product_id": product_id,
        "purchase_count_30m": counts["purchase_count_30m"],
        "purchase_count_120m": counts["purchase_count_120m"],
        "trend_score": score,
        "trend_rank": rank,
    }


def build_document(
    group: Mapping[str, Any] | Any,
    *,
    source_namespace: str,
    source_scope: str,
    top_k: int,
    config_hash: str,
    published_at: datetime,
    retention_seconds: int,
) -> dict[str, Any]:
    window_start, start_iso = canonical_window_datetime(group["window_start"], "window_start")
    window_end, end_iso = canonical_window_datetime(group["window_end"], "window_end")
    if window_end <= window_start:
        raise ValueError("window_end must be later than window_start")

    items = [_item_from_row(item) for item in group["items"]]
    row_count = group["_row_count"]
    if type(row_count) is not int or row_count != len(items):
        raise ValueError("row_count must equal the number of window items")
    if not items:
        raise ValueError("an empty window cannot be published")
    if len(items) > top_k:
        raise ValueError(f"window contains more than configured Top-{top_k}")

    if len({item["product_id"] for item in items}) != len(items):
        raise ValueError("window contains duplicate product IDs")
    if len({item["trend_rank"] for item in items}) != len(items):
        raise ValueError("window contains duplicate trend ranks")
    items.sort(key=lambda item: item["trend_rank"])
    if [item["trend_rank"] for item in items] != list(range(1, len(items) + 1)):
        raise ValueError("trend ranks must be contiguous, beginning at 1")

    logical_content = {
        "schema_version": BUNDLE_SCHEMA_VERSION,
        "source_namespace": source_namespace,
        "source_scope": source_scope,
        "window_start": start_iso,
        "window_end": end_iso,
        "top_k": top_k,
        "row_count": len(items),
        "items": items,
        "config_hash": config_hash,
    }
    namespace_digest = hashlib.sha256(source_namespace.encode("utf-8")).hexdigest()
    document = {
        "_id": f"trend-window:{namespace_digest}:{end_iso}",
        "schema_version": BUNDLE_SCHEMA_VERSION,
        "source_namespace": source_namespace,
        "source_scope": source_scope,
        "window_start": window_start,
        "window_end": window_end,
        "top_k": top_k,
        "row_count": len(items),
        "items": items,
        "content_sha256": sha256_json(logical_content),
        "config_hash": config_hash,
        "published_at": published_at,
    }
    if retention_seconds > 0:
        document["expires_at"] = published_at + timedelta(seconds=retention_seconds)
    return document
