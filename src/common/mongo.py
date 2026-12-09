"""Shared MongoDB client lifecycle, index management, and bounded read helpers."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any


@contextmanager
def mongo_client(
    uri: str,
    *,
    timeout_ms: int | None = 10_000,
    server_selection_timeout_ms: int = 10_000,
) -> Iterator[Any]:
    """Open a bounded-timeout MongoClient and close it cleanly on exit."""
    import pymongo

    kwargs: dict[str, Any] = {"serverSelectionTimeoutMS": server_selection_timeout_ms}
    if timeout_ms is not None:
        kwargs["timeoutMS"] = timeout_ms
    client = pymongo.MongoClient(uri, **kwargs)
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
