"""Shared MongoDB client lifecycle, index management, and bounded read helpers."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import Any


@contextmanager
def mongo_client(uri: str, *, timeout_ms: int = 10_000) -> Iterator[Any]:
    """Open a bounded-timeout MongoClient and close it cleanly on exit."""
    import pymongo

    client = pymongo.MongoClient(uri, timeoutMS=timeout_ms, serverSelectionTimeoutMS=timeout_ms)
    try:
        yield client
    finally:
        client.close()


def ensure_indexes(collection: Any, specs: Sequence[tuple[Sequence[tuple[str, int]], dict[str, Any]]]) -> list[str]:
    """Create only missing indexes on ``collection`` and return the created index names."""
    existing = collection.index_information()
    existing_keys = {tuple(tuple(pair) for pair in info.get("key", ())) for info in existing.values()}
    created: list[str] = []
    for keys, kwargs in specs:
        normalized_keys = tuple((str(field), direction) for field, direction in keys)
        name = kwargs.get("name")
        if (name and name in existing) or normalized_keys in existing_keys:
            continue
        created.append(collection.create_index(list(keys), **kwargs))
    return created


def bounded_find(
    collection: Any,
    filter_doc: Mapping[str, Any],
    projection: Mapping[str, Any] | None = None,
    *,
    sort: Sequence[tuple[str, int]] | None = None,
    limit: int | None = None,
    hint: str | Sequence[tuple[str, int]] | None = None,
    max_time_ms: int | None = None,
) -> list[dict[str, Any]]:
    """Execute a bounded MongoDB query and close its cursor cleanly."""
    cursor = collection.find(dict(filter_doc), dict(projection) if projection is not None else None)
    try:
        if hint is not None:
            cursor = cursor.hint(hint)
        if sort is not None:
            cursor = cursor.sort(list(sort))
        if limit is not None and limit > 0:
            cursor = cursor.limit(limit)
        if max_time_ms is not None:
            cursor = cursor.max_time_ms(max_time_ms)
        return list(cursor)
    finally:
        close = getattr(cursor, "close", None)
        if callable(close):
            close()
