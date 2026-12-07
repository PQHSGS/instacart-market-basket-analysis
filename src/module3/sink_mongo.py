"""Idempotent MongoDB upsert sink (Proposal §21, §22, §31.2).

Each complete finalized-window snapshot replaces any earlier version, then uses
deterministic (window_end, product_id) upserts. Replays converge to the same
Top-K documents without duplicates. Delete + upsert is not transactionally
atomic for concurrent readers. Indexes are created idempotently.

TTL defaults to seven days. Set ttl_seconds=0 to explicitly disable retention.
"""

from contextlib import nullcontext
from datetime import datetime, timezone
import time

from pyspark.sql import DataFrame

from ..common.mongo import mongo_client
from ..common.runtime import positive_int, stored_utc
from .config import Config


def document_identity(window_end, product_id: int) -> str:
    """Stable logical identity used for replay-safe upserts."""
    normalized = stored_utc(window_end, "window_end")
    return f"{normalized.isoformat()}__{product_id}"


def ensure_indexes(collection, ttl_seconds: int) -> None:
    """Create indexes idempotently; design follows Proposal §31.2."""
    existing = collection.index_information()
    rank_index = existing.get("idx_window_rank")
    if rank_index is not None and not rank_index.get("unique", False):
        collection.drop_index("idx_window_rank")
    ttl_index = existing.get("ttl_updated_at")
    if ttl_index is not None and (
        ttl_seconds == 0 or ttl_index.get("expireAfterSeconds") != ttl_seconds
    ):
        collection.drop_index("ttl_updated_at")
        ttl_index = None
    collection.create_index(
        [("window_end", 1), ("product_id", 1)],
        unique=True,
        name="uq_window_product",
    )
    collection.create_index(
        [("window_end", 1), ("trend_rank", 1)],
        unique=True,
        name="idx_window_rank",
    )
    if ttl_seconds > 0:
        collection.create_index(
            [("updated_at", 1)],
            expireAfterSeconds=ttl_seconds,
            name="ttl_updated_at",
        )


def write_mongo(
    batch_df: DataFrame,
    batch_id: int,
    config: Config,
    batch_size: int = 5000,
    *,
    client=None,
    ensure_indexes_on_write: bool = True,
) -> dict:
    """Upsert a Top-K micro-batch with bounded-memory unordered bulk writes.

    ``toLocalIterator`` is intentionally retained: Top-K is applied in Spark
    after full ranking, and this iterator buffers only Spark partitions plus at
    most ``batch_size`` Mongo operations on the driver.
    """
    from pymongo import UpdateOne

    started = time.perf_counter()
    totals = {"upserted": 0, "modified": 0, "matched": 0}
    row_count = 0
    windows: dict = {}
    replaced_documents = 0
    ingestion_timestamps = {"count": 0, "sum": 0, "min": None, "max": None}
    now = datetime.now(timezone.utc)
    validated_operations = []
    # Validate all rows in a single driver pass before deleting existing
    # snapshots so a bad row never wipes out previously committed windows.
    for row in batch_df.toLocalIterator():
        row_count += 1
        doc = row.asDict()
        ingestion_timestamp = doc.pop("_latest_ingestion_time_epoch_ms", None)
        if ingestion_timestamp is not None:
            ingestion_timestamp = positive_int(
                ingestion_timestamp,
                "_latest_ingestion_time_epoch_ms",
                message="Sink row has invalid latest ingestion timestamp",
            )
            ingestion_timestamps["count"] += 1
            ingestion_timestamps["sum"] += ingestion_timestamp
            ingestion_timestamps["min"] = (
                ingestion_timestamp
                if ingestion_timestamps["min"] is None
                else min(ingestion_timestamps["min"], ingestion_timestamp)
            )
            ingestion_timestamps["max"] = (
                ingestion_timestamp
                if ingestion_timestamps["max"] is None
                else max(ingestion_timestamps["max"], ingestion_timestamp)
            )
        if not 1 <= int(doc["trend_rank"]) <= config.mongo_top_k_per_window:
            raise ValueError(
                f"Sink row rank {doc['trend_rank']} exceeds Top-K "
                f"{config.mongo_top_k_per_window}"
            )
        window_end = doc["window_end"]
        windows[window_end] = windows.get(window_end, 0) + 1
        if windows[window_end] > config.mongo_top_k_per_window:
            raise ValueError(
                f"Window {window_end} exceeds Top-K "
                f"{config.mongo_top_k_per_window}"
            )
        doc["updated_at"] = now
        doc_id = document_identity(window_end, doc["product_id"])
        validated_operations.append(UpdateOne({"_id": doc_id}, {"$set": doc}, upsert=True))

    if not validated_operations:
        return {
            "batch_id": batch_id,
            "rows": 0,
            "skipped": True,
            "windows": 0,
            "max_rows_per_window": 0,
            "top_k_per_window": config.mongo_top_k_per_window,
            "replaced_documents": 0,
            "duration_ms": round((time.perf_counter() - started) * 1000, 3),
            "ingestion_timestamp_stats": ingestion_timestamps,
            **totals,
        }

    window_ends = list(windows)
    client_ctx = nullcontext(client) if client is not None else mongo_client(config.mongodb_uri)
    with client_ctx as active_client:
        col = active_client[config.mongo_database][config.mongo_collection]
        if ensure_indexes_on_write:
            ensure_indexes(col, config.ttl_seconds)

        # A bounded number of set-based deletes replaces complete finalized
        # snapshots cleanly despite the unique (window_end, trend_rank) index.
        for start in range(0, len(window_ends), 10_000):
            replaced_documents += col.delete_many(
                {"window_end": {"$in": window_ends[start : start + 10_000]}}
            ).deleted_count

        for start in range(0, len(validated_operations), batch_size):
            result = col.bulk_write(validated_operations[start : start + batch_size], ordered=False)
            totals["upserted"] += result.upserted_count
            totals["modified"] += result.modified_count
            totals["matched"] += result.matched_count
    return {
        "batch_id": batch_id,
        "rows": row_count,
        "skipped": False,
        "windows": len(windows),
        "max_rows_per_window": max(windows.values(), default=0),
        "top_k_per_window": config.mongo_top_k_per_window,
        "replaced_documents": replaced_documents,
        "duration_ms": round((time.perf_counter() - started) * 1000, 3),
        "ingestion_timestamp_stats": ingestion_timestamps,
        **totals,
    }
