"""Environment configuration for the Module 4D read API."""

from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
import re

from pymongo.uri_parser import parse_uri


_DATABASE_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,63}\Z")
_MAX_TREND_NAMESPACES = 32


@dataclass(frozen=True, slots=True)
class ApiConfig:
    """Required backend-only MongoDB settings and fixed read bounds."""

    mongodb_uri: str = field(repr=False)
    mongo_database: str
    trend_source_namespaces: tuple[str, ...]
    server_selection_timeout_ms: int = 3_000
    connect_timeout_ms: int = 3_000
    socket_timeout_ms: int = 5_000
    max_time_ms: int = 5_000
    application_root: Path = field(default_factory=lambda: Path(__file__).resolve().parents[3], repr=False)
    kafka_bootstrap_servers: str | None = None
    kafka_topic: str = "instacart-purchase-events"
    kafka_dlq_topic: str = "instacart.events.dlq"
    spark_master: str = "local[2]"
    spark_master_ui_url: str | None = None
    webhdfs_url: str | None = None
    stream_container_name: str | None = None

    def __post_init__(self) -> None:
        if self.stream_container_name is not None and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", self.stream_container_name):
            raise ValueError("MODULE4D_STREAM_CONTAINER must be an explicit Docker container name")
        if not isinstance(self.mongodb_uri, str) or not self.mongodb_uri.strip():
            raise ValueError("MODULE4D_MONGODB_URI must be explicitly configured")
        if not isinstance(self.mongo_database, str) or not _DATABASE_PATTERN.fullmatch(
            self.mongo_database
        ):
            raise ValueError("MODULE4D_MONGO_DATABASE must be a valid explicit database name")
        try:
            parsed = parse_uri(self.mongodb_uri)
        except Exception as exc:
            raise ValueError("MODULE4D_MONGODB_URI must be a valid MongoDB URI") from exc
        if parsed.get("database") not in (None, "", self.mongo_database):
            raise ValueError("MongoDB URI database must match MODULE4D_MONGO_DATABASE")

        namespaces = self.trend_source_namespaces
        if not isinstance(namespaces, tuple) or not 1 <= len(namespaces) <= _MAX_TREND_NAMESPACES:
            raise ValueError("at least one and at most 32 trend namespaces must be configured")
        if len(set(namespaces)) != len(namespaces):
            raise ValueError("configured trend namespaces must be unique")
        for namespace in namespaces:
            if (
                not isinstance(namespace, str)
                or not namespace
                or namespace != namespace.strip()
                or len(namespace) > 256
                or "\x00" in namespace
            ):
                raise ValueError("configured trend namespaces must be stable strings of at most 256 characters")
        for name, value in (
            ("server_selection_timeout_ms", self.server_selection_timeout_ms),
            ("connect_timeout_ms", self.connect_timeout_ms),
            ("socket_timeout_ms", self.socket_timeout_ms),
            ("max_time_ms", self.max_time_ms),
        ):
            if type(value) is not int or not 1 <= value <= 60_000:
                raise ValueError(f"{name} must be an integer between 1 and 60000")
        if isinstance(self.application_root, str):
            if not self.application_root.strip():
                raise ValueError("MODULE4D_APP_ROOT must be a configured application root")
            object.__setattr__(self, "application_root", Path(self.application_root).expanduser().resolve())
        elif isinstance(self.application_root, Path):
            object.__setattr__(self, "application_root", self.application_root.expanduser().resolve())
        else:
            raise ValueError("MODULE4D_APP_ROOT must be a configured application root")

    @classmethod
    def from_environment(cls) -> ApiConfig:
        """Load required settings without a production database fallback."""
        uri = os.environ.get("MODULE4D_MONGODB_URI")
        database = os.environ.get("MODULE4D_MONGO_DATABASE")
        namespaces_raw = os.environ.get("MODULE4D_TREND_SOURCE_NAMESPACES", "")
        if not uri:
            raise ValueError("MODULE4D_MONGODB_URI is required")
        if not database:
            raise ValueError("MODULE4D_MONGO_DATABASE is required")
        namespaces = tuple(value.strip() for value in namespaces_raw.split(",") if value.strip())
        if not namespaces:
            raise ValueError("MODULE4D_TREND_SOURCE_NAMESPACES is required")
        root = Path(os.environ.get("MODULE4D_APP_ROOT", Path(__file__).resolve().parents[3]))
        kafka_bootstrap = (os.environ.get("MODULE4D_KAFKA_BOOTSTRAP") or "").strip() or None
        kafka_topic = (os.environ.get("MODULE4D_KAFKA_TOPIC") or "instacart-purchase-events").strip()
        kafka_dlq_topic = (os.environ.get("MODULE4D_KAFKA_DLQ_TOPIC") or "instacart.events.dlq").strip()
        spark_master = (os.environ.get("MODULE4D_SPARK_MASTER") or "local[2]").strip() or "local[2]"
        spark_master_ui = (os.environ.get("MODULE4D_SPARK_MASTER_UI") or "").strip() or None
        webhdfs_url = (os.environ.get("MODULE4D_WEBHDFS_URL") or "").strip() or None
        return cls(
            uri,
            database,
            namespaces,
            application_root=root,
            kafka_bootstrap_servers=kafka_bootstrap,
            kafka_topic=kafka_topic,
            kafka_dlq_topic=kafka_dlq_topic,
            spark_master=spark_master,
            spark_master_ui_url=spark_master_ui,
            webhdfs_url=webhdfs_url,
            stream_container_name=os.environ.get("MODULE4D_STREAM_CONTAINER"),
        )
