"""Read-only FastAPI surface for verified Module 4C recommendations and trends."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import threading
from typing import Any, Callable, Literal
import uuid

from fastapi import FastAPI, Path as ApiPath, Query, Request
from fastapi.exceptions import RequestValidationError, ResponseValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pymongo import MongoClient
from src.common.runtime import REPOSITORY_ROOT, config_section, read_yaml_mapping

from src.module4.hybrid.trend_reader import (
    TrendSnapshotIntegrityError,
    TrendSnapshotQueryError,
    TrendSnapshotRequestError,
)

from .config import ApiConfig
from .control_plane import build_control_plane_snapshot, evaluate_action, load_control_plane_config
from .batch_readers import (
    BatchDatabaseFailure,
    BatchIndexUnavailable,
    InvalidBatchDocument,
    read_batch_departments,
    read_batch_products,
)
from .evidence import (
    EvidenceReadFailure,
    InvalidEvidence,
    RegisteredEvidenceMissing,
    UnknownEvidence,
    evidence_registry,
    read_als_evaluation,
    read_control_room_benchmarks,
    read_evidence,
    read_orders_distribution,
)
from .lakehouse import LakehouseMaintainRunner, read_lakehouse_tables_status
from .engine_benchmark import EngineBenchmarkRunner
from .checkpoint_recovery import CheckpointRecoveryRunner
from .stress_wave import StressWaveRunner
from .readers import (
    DatabaseReadFailure,
    InvalidSnapshot,
    SnapshotChanged,
    SnapshotNotFound,
    SnapshotNotReady,
    TrendSnapshotIndexUnavailable,
    catalog_name_lookup,
    read_cluster_status,
    read_control_room_catalog,
    read_graph_neighbors,
    read_hybrid_snapshot,
    read_streaming_metrics,
    read_trend_snapshot,
    serve_live_hybrid_inspector,
)
from .schemas import (
    ErrorEnvelope,
    AlsEvaluationResponse,
    BatchDepartmentsResponse,
    BatchProductsResponse,
    ClusterStatusResponse,
    ControlRoomBenchmarksResponse,
    ControlRoomCatalogResponse,
    DlqInspectResponse,
    EvidenceRegistryResponse,
    EvidenceResponse,
    GraphNeighborsResponse,
    HealthResponse,
    HybridServeResponse,
    LakehouseMaintainResponse,
    LakehouseTablesResponse,
    EngineBenchmarkResponse,
    StreamingMetricsResponse,
    StreamTriggerRequest,
    StreamTriggerResponse,
    OrdersDistributionResponse,
    RecommendationResponse,
    StressWaveResponse,
    TrendResponse,
    CheckpointRecoveryResponse,
)


def _error(request: Request, status: int, code: str, message: str) -> JSONResponse:
    envelope = ErrorEnvelope(
        error={"code": code, "message": message, "request_id": uuid.uuid4().hex}
    )
    return JSONResponse(status_code=status, content=envelope.model_dump(mode="json"))


def _parse_event_time(value: str) -> datetime:
    if len(value) > 64:
        raise ValueError("timestamp is too long")
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError as exc:
        raise ValueError("timestamp must be an ISO-8601 instant") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must include a UTC offset")
    try:
        return parsed.astimezone(timezone.utc)
    except (OverflowError, ValueError) as exc:
        raise ValueError("timestamp is outside the supported range") from exc


_WEB_DIR = Path(__file__).resolve().parent / "web"


def create_app(
    config: ApiConfig | None = None,
    *,
    client_factory: Callable[..., Any] | None = None,
    database: Any | None = None,
) -> FastAPI:
    """Create an app with a lifespan-owned client or an injected test database."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.api_config = config or ApiConfig.from_environment()
        app.state.control_plane_config = load_control_plane_config()
        dashboard = config_section(read_yaml_mapping(REPOSITORY_ROOT / "config/pipeline.yaml"), "dashboard")
        app.state.demo_settings = {key: dict(config_section(dashboard, key)) for key in ("serving", "stress", "recovery")}
        app.state.last_stream_trigger = None
        app.state.exclusive_launch_lock = threading.Lock()
        app.state.engine_benchmark_runner = EngineBenchmarkRunner(
            app.state.api_config.application_root,
            spark_master=app.state.api_config.spark_master,
            spark_master_ui_url=app.state.api_config.spark_master_ui_url,
            stream_container=app.state.api_config.stream_container_name,
        )
        app.state.lakehouse_maintain_runner = LakehouseMaintainRunner(
            spark_master=app.state.api_config.spark_master,
            spark_master_ui_url=app.state.api_config.spark_master_ui_url,
            kafka_bootstrap=app.state.api_config.kafka_bootstrap_servers,
            kafka_topic=app.state.api_config.kafka_topic,
        )

        def _init_db_runners(db_handle: Any) -> None:
            ns = app.state.api_config.trend_source_namespaces[0]
            app.state.checkpoint_recovery_runner = CheckpointRecoveryRunner(
                database=db_handle,
                kafka_bootstrap_servers=app.state.api_config.kafka_bootstrap_servers,
                kafka_topic=app.state.api_config.kafka_topic,
                stream_container=app.state.api_config.stream_container_name,
                source_namespace=ns,
            )
            app.state.stress_wave_runner = StressWaveRunner(
                database=db_handle,
                app_root=app.state.api_config.application_root,
                kafka_bootstrap_servers=app.state.api_config.kafka_bootstrap_servers,
                kafka_topic=app.state.api_config.kafka_topic,
                source_namespace=ns,
            )

        if database is not None:
            app.state.database = database
            app.state.mongo_client = None
            _init_db_runners(database)
            try:
                yield
            finally:
                app.state.database = None
            return

        factory = client_factory or MongoClient
        settings = app.state.api_config
        if settings.application_root:
            catalog_name_lookup(str(settings.application_root))
        client = factory(
            settings.mongodb_uri,
            serverSelectionTimeoutMS=settings.server_selection_timeout_ms,
            connectTimeoutMS=settings.connect_timeout_ms,
            socketTimeoutMS=settings.socket_timeout_ms,
            appname="module4d-read-api",
        )
        app.state.mongo_client = client
        app.state.database = client[settings.mongo_database]
        _init_db_runners(app.state.database)
        try:
            yield
        finally:
            client.close()
            app.state.database = None
            app.state.mongo_client = None

    app = FastAPI(
        title="Module 4D Verified Read API",
        version="0.1.0",
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url=None,
    )
    if _WEB_DIR.is_dir():
        app.mount("/static", StaticFiles(directory=str(_WEB_DIR)), name="control-room-static")

    @app.get("/", include_in_schema=False)
    def control_room_index() -> FileResponse:
        return FileResponse(_WEB_DIR / "index.html", media_type="text/html; charset=utf-8")

    _EXCEPTION_HANDLERS: tuple[tuple[type[Exception], int, str, str], ...] = (
        (RequestValidationError, 422, "invalid_request", "Request parameters are invalid."),
        (ResponseValidationError, 502, "invalid_source_document", "The stored source failed response validation."),
        (SnapshotNotFound, 404, "recommendation_snapshot_not_found", "No published snapshot was found."),
        (SnapshotNotReady, 503, "snapshot_not_ready", "The recommendation snapshot is not ready."),
        (SnapshotChanged, 409, "snapshot_changed", "The snapshot changed during the read; retry the request."),
        (InvalidSnapshot, 502, "invalid_snapshot", "The stored recommendation snapshot failed validation."),
        (DatabaseReadFailure, 503, "service_unavailable", "The data service is temporarily unavailable."),
        (BatchDatabaseFailure, 503, "service_unavailable", "The data service is temporarily unavailable."),
        (BatchIndexUnavailable, 503, "batch_index_unavailable", "A required product ranking index is not provisioned."),
        (InvalidBatchDocument, 502, "invalid_source_document", "The Module 2 metric snapshot failed validation."),
        (UnknownEvidence, 404, "unknown_evidence_id", "Evidence ID is not registered."),
        (RegisteredEvidenceMissing, 503, "evidence_unavailable", "Registered evidence is missing from this API runtime."),
        (EvidenceReadFailure, 503, "evidence_unavailable", "Registered evidence is unavailable."),
        (InvalidEvidence, 502, "invalid_evidence", "Registered evidence failed validation."),
        (TrendSnapshotIntegrityError, 502, "invalid_source_document", "The finalized trend bundle failed validation."),
        (TrendSnapshotIndexUnavailable, 503, "trend_index_unavailable", "The finalized trend query index is not provisioned."),
        (TrendSnapshotQueryError, 503, "service_unavailable", "The data service is temporarily unavailable."),
        (TrendSnapshotRequestError, 422, "invalid_filter", "Trend request parameters are invalid."),
    )
    for exc_type, status_code, error_code, error_message in _EXCEPTION_HANDLERS:
        def _register_handler(
            target_exc: type[Exception], code_num: int, err_code: str, err_msg: str
        ) -> None:
            @app.exception_handler(target_exc)
            async def _handler(request: Request, _exc: Exception) -> JSONResponse:
                return _error(request, code_num, err_code, err_msg)

        _register_handler(exc_type, status_code, error_code, error_message)

    @app.get("/health", response_model=HealthResponse, tags=["health"])
    def health() -> dict[str, str]:
        """Process liveness only; MongoDB is not contacted."""
        return {"status": "ok"}

    @app.get(
        "/api/v1/recommendations/{user_id}",
        response_model=RecommendationResponse,
        responses={
            404: {"model": ErrorEnvelope},
            409: {"model": ErrorEnvelope},
            422: {"model": ErrorEnvelope},
            502: {"model": ErrorEnvelope},
            503: {"model": ErrorEnvelope},
        },
        tags=["recommendations"],
    )
    def recommendations(
        request: Request, user_id: int = ApiPath(..., gt=0, le=9_223_372_036_854_775_807)
    ) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_hybrid_snapshot(request.app.state.database, user_id, max_time_ms=settings.max_time_ms)
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/trends",
        response_model=TrendResponse,
        responses={422: {"model": ErrorEnvelope}, 502: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["trends"],
    )
    def trends(
        request: Request,
        source_namespace: str = Query(..., min_length=1, max_length=256),
        as_of_event_time: str = Query(..., min_length=1, max_length=64),
        max_event_age_seconds: int | None = Query(None, ge=0, le=31_536_000),
    ) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        if source_namespace != source_namespace.strip() or source_namespace not in settings.trend_source_namespaces:
            return _error(request, 422, "invalid_namespace", "Trend source namespace is not configured.")
        try:
            event_time = _parse_event_time(as_of_event_time)
        except ValueError:
            return _error(
                request,
                422,
                "invalid_filter",
                "as_of_event_time must be a timezone-aware ISO-8601 instant.",
            )
        result = read_trend_snapshot(
            request.app.state.database,
            source_namespace=source_namespace,
            as_of_event_time=event_time,
            max_event_age_seconds=max_event_age_seconds,
            max_time_ms=settings.max_time_ms,
        )
        name_lookup = catalog_name_lookup(str(settings.application_root)) if settings.application_root else {}
        items = [
            {
                "product_id": row.product_id,
                "product_name": name_lookup.get(row.product_id, (None, None))[0],
                "purchase_count_30m": int(row.purchase_count_30m),
                "purchase_count_120m": int(row.purchase_count_120m),
                "trend_score": row.trend_score,
                "trend_rank": row.trend_rank,
            }
            for row in result.trend_recommendations
        ]
        return {
            "available": result.available,
            "status": result.status,
            "reason": result.reason,
            "source_namespace": result.source_namespace,
            "source_scope": result.source_scope,
            "window_start": result.window_start,
            "window_end": result.window_end,
            "published_at": result.published_at,
            "expires_at": result.expires_at,
            "schema_version": result.schema_version,
            "config_hash": result.config_hash,
            "content_sha256": result.content_sha256,
            "row_count": len(items),
            "items": items,
            "observed_at": datetime.now(timezone.utc),
        }

    @app.get("/api/v1/streaming/metrics", response_model=StreamingMetricsResponse, tags=["streaming"],
             responses={422: {"model": ErrorEnvelope}, 502: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}})
    def streaming_metrics(request: Request, source_namespace: str = Query(..., min_length=1, max_length=256)):
        settings: ApiConfig = request.app.state.api_config
        if source_namespace not in settings.trend_source_namespaces:
            return _error(request, 422, "invalid_namespace", "Trend source namespace is not configured.")
        result = read_streaming_metrics(request.app.state.database, source_namespace, max_time_ms=settings.max_time_ms)
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/batch/products",
        response_model=BatchProductsResponse,
        responses={422: {"model": ErrorEnvelope}, 502: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["batch analytics"],
    )
    def batch_products(
        request: Request,
        order: Literal["purchase_count", "reorder_rate"] = Query("purchase_count"),
        limit: int = Query(20, ge=1, le=50),
    ) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_batch_products(
            request.app.state.database,
            order=order,
            limit=limit,
            max_time_ms=settings.max_time_ms,
        )
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/batch/departments",
        response_model=BatchDepartmentsResponse,
        responses={502: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["batch analytics"],
    )
    def batch_departments(request: Request) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_batch_departments(request.app.state.database, max_time_ms=settings.max_time_ms)
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/evidence",
        response_model=EvidenceRegistryResponse,
        tags=["evidence"],
    )
    def evidence_list(request: Request) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        return {
            "items": evidence_registry(settings.application_root),
            "observed_at": datetime.now(timezone.utc),
        }

    @app.get(
        "/api/v1/evidence/{evidence_id}",
        response_model=EvidenceResponse,
        responses={404: {"model": ErrorEnvelope}, 502: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["evidence"],
    )
    def evidence_detail(
        request: Request, evidence_id: str = ApiPath(..., min_length=1, max_length=80)
    ) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_evidence(settings.application_root, evidence_id)
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/analytics/orders-distribution",
        response_model=OrdersDistributionResponse,
        responses={502: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["evidence"],
    )
    def orders_distribution(request: Request) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_orders_distribution(settings.application_root)
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/evaluation/als",
        response_model=AlsEvaluationResponse,
        responses={502: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["evidence"],
    )
    def als_evaluation(request: Request) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_als_evaluation(settings.application_root)
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/control-room/catalog",
        response_model=ControlRoomCatalogResponse,
        responses={503: {"model": ErrorEnvelope}},
        tags=["control-room"],
    )
    def control_room_catalog(request: Request) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_control_room_catalog(
            request.app.state.database,
            settings.trend_source_namespaces,
            bool(settings.kafka_bootstrap_servers),
            max_time_ms=settings.max_time_ms,
        )
        result["spark_master_ui_url"] = settings.spark_master_ui_url
        result["demo"] = request.app.state.demo_settings
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/control-room/benchmarks",
        response_model=ControlRoomBenchmarksResponse,
        tags=["control-room"],
    )
    def control_room_benchmarks(request: Request) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        return {
            "artifacts": read_control_room_benchmarks(settings.application_root),
            "observed_at": datetime.now(timezone.utc),
        }

    @app.get(
        "/api/v1/graph/neighbors/{product_id}",
        response_model=GraphNeighborsResponse,
        responses={404: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["control-room"],
    )
    def graph_neighbors(
        request: Request,
        product_id: int = ApiPath(..., gt=0, le=9_223_372_036_854_775_807),
    ) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_graph_neighbors(
            request.app.state.database, product_id, max_time_ms=settings.max_time_ms
        )
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.post(
        "/api/v1/stream/trigger",
        response_model=StreamTriggerResponse,
        responses={503: {"model": ErrorEnvelope}},
        tags=["control-room"],
    )
    def trigger_kafka_scenario(request: Request, payload: StreamTriggerRequest) -> dict[str, Any] | JSONResponse:
        scenario = payload.scenario
        count = payload.count
        focus_product_id = payload.focus_product_id
        settings: ApiConfig = request.app.state.api_config
        if request.app.state.checkpoint_recovery_runner.snapshot()["running"]:
            return _error(request, 409, "recovery_in_progress", "Wait for the recovery check before sending another workload.")
        if not settings.kafka_bootstrap_servers:
            return _error(
                request,
                503,
                "streaming_trigger_disabled",
                "Kafka live scenario trigger is disabled in this isolated read-only deployment.",
            )
        # Producer-only action: does not consume Spark cluster cores.
        from kafka import KafkaProducer

        now_utc = datetime.now(timezone.utc)
        rng = random.Random(int(now_utc.timestamp() * 1000))
        try:
            pointer = request.app.state.database["module4_snapshot_readiness"].find_one(
                {"_id": "active"}, max_time_ms=2_000
            )
            sm_doc = request.app.state.database["streaming_metrics"].find_one(
                {"_id": settings.trend_source_namespaces[0]},
                projection={"_id": 0, "event_time_watermark": 1},
                max_time_ms=2_000,
            )
            active_wm: datetime | None = None
            raw_wm = sm_doc.get("event_time_watermark") if isinstance(sm_doc, dict) else None
            if isinstance(raw_wm, str) and raw_wm.strip():
                try:
                    active_wm = _parse_event_time(raw_wm.strip())
                except ValueError:
                    active_wm = None
            graph_ver = pointer.get("graph_version") if isinstance(pointer, dict) else None
            model_ver = pointer.get("model_version") if isinstance(pointer, dict) else None
            g_query = {"graph_version": graph_ver} if graph_ver else {}
            top_docs = list(
                request.app.state.database["product_graph_metrics"]
                .find(
                    g_query,
                    projection={"_id": 0, "product_id": 1, "aisle_id": 1, "department_id": 1, "pagerank": 1},
                    max_time_ms=2_000,
                )
                .sort([("pagerank", -1)])
                .limit(100)
            )
            u_query: dict[str, Any] = {"als_rank": 1}
            if model_ver:
                u_query["model_version"] = model_ver
            user_docs = list(
                request.app.state.database["user_recommendations"]
                .find(u_query, projection={"_id": 0, "user_id": 1}, max_time_ms=2_000)
                .limit(500)
            )
            focus_tuple = None
            if focus_product_id is not None:
                fdoc = request.app.state.database["product_graph_metrics"].find_one(
                    {"product_id": focus_product_id, **g_query},
                    projection={"_id": 0, "product_id": 1, "aisle_id": 1, "department_id": 1},
                    max_time_ms=2_000,
                )
                if fdoc is None:
                    fdoc = request.app.state.database["batch_product_metrics"].find_one(
                        {"product_id": focus_product_id},
                        projection={"_id": 0, "product_id": 1, "aisle_id": 1, "department_id": 1},
                        max_time_ms=2_000,
                    )
                if fdoc is None:
                    return _error(
                        request,
                        404,
                        "product_not_found",
                        "Requested focus product was not found in the active catalog.",
                    )
                focus_tuple = (
                    focus_product_id,
                    int(fdoc.get("aisle_id") or 24),
                    int(fdoc.get("department_id") or 4),
                )
        except Exception as exc:
            raise DatabaseReadFailure("failed to query product catalog for scenario dispatch") from exc
        if not top_docs and focus_tuple is None:
            return _error(
                request,
                503,
                "catalog_not_ready",
                "Product catalog is not published yet for live scenario dispatch.",
            )
        cohort_users = [int(d["user_id"]) for d in user_docs if d.get("user_id") is not None]
        if not cohort_users:
            return _error(
                request,
                503,
                "catalog_not_ready",
                "User recommendation index is not published yet for live scenario dispatch.",
            )
        catalog = [
            (
                int(d["product_id"]),
                int(d.get("aisle_id") or 24),
                int(d.get("department_id") or 4),
            )
            for d in top_docs
        ]
        weights = [max(0.05, float(d.get("pagerank") or 0.1)) for d in top_docs]

        # True wall-clock event times (<= now_utc): 75% land in the just-closing window
        # [now - 45s .. now - 31s], while 25% stamp at now_utc to advance Spark's 30s
        # watermark naturally without ever drifting timestamps into the future.
        late_within = 0
        late_beyond = 0
        dup_count = 0
        poison_count = 0
        events: list[dict[str, Any]] = []
        batch_tag = uuid.uuid4().hex[:8]
        if scenario == "cancellation_undo":
            target_pid, target_aisle, target_dept = focus_tuple or catalog[0]
            anchor_tuple = next((c for c in catalog if c[0] != target_pid), (target_pid, target_aisle, target_dept))
            buy_count = max(1, (count - 2) // 2)
            cancel_count = max(1, count - 2 - buy_count)
            # Align paired purchases and cancellations inside the same [now-38s .. now-32s]
            # window so Spark's sliding window retracts net counts cleanly before finalizing.
            for idx in range(buy_count):
                buy_dt = now_utc - timedelta(seconds=36 + (idx % 3))
                buy_order = 9_100_000 + idx
                buy_user = cohort_users[idx % len(cohort_users)]
                events.append(
                    {
                        "event_id": f"cu-buy-{batch_tag}-{idx}",
                        "event_type": "purchase",
                        "order_id": buy_order,
                        "user_id": buy_user,
                        "product_id": target_pid,
                        "add_to_cart_order": 1,
                        "reordered": True,
                        "aisle_id": target_aisle,
                        "department_id": target_dept,
                        "order_dow": buy_dt.weekday(),
                        "order_hour_of_day": buy_dt.hour,
                        "event_time_epoch_ms": int(buy_dt.timestamp() * 1000),
                        "event_time_iso": buy_dt.strftime("%Y-%m-%dT%H:%M:%S.%f"),
                        "ingestion_time_epoch_ms": int(now_utc.timestamp() * 1000),
                    }
                )
                if idx < cancel_count:
                    cancel_dt = buy_dt
                    events.append(
                        {
                            "event_id": f"cu-cancel-{batch_tag}-{idx}",
                            "event_type": "cancel",
                            "order_id": buy_order,
                            "user_id": buy_user,
                            "product_id": target_pid,
                            "add_to_cart_order": 1,
                            "reordered": True,
                            "aisle_id": target_aisle,
                            "department_id": target_dept,
                            "order_dow": cancel_dt.weekday(),
                            "order_hour_of_day": cancel_dt.hour,
                            "event_time_epoch_ms": int(cancel_dt.timestamp() * 1000),
                            "event_time_iso": cancel_dt.strftime("%Y-%m-%dT%H:%M:%S.%f"),
                            "ingestion_time_epoch_ms": int(now_utc.timestamp() * 1000),
                        }
                    )
            # Advance the 30s watermark cleanly to finalize the retracted window.
            wm_dt = now_utc
            events.append(
                {
                    "event_id": f"cu-wm-{batch_tag}",
                    "event_type": "purchase",
                    "order_id": 9_199_998,
                    "user_id": cohort_users[0],
                    "product_id": anchor_tuple[0],
                    "add_to_cart_order": 1,
                    "reordered": False,
                    "aisle_id": anchor_tuple[1],
                    "department_id": anchor_tuple[2],
                    "order_dow": wm_dt.weekday(),
                    "order_hour_of_day": wm_dt.hour,
                    "event_time_epoch_ms": int(wm_dt.timestamp() * 1000),
                    "event_time_iso": wm_dt.strftime("%Y-%m-%dT%H:%M:%S.%f"),
                    "ingestion_time_epoch_ms": int(now_utc.timestamp() * 1000),
                }
            )
            poison_dt = now_utc - timedelta(seconds=2)
            events.append(
                {
                    "event_id": f"cu-poison-{batch_tag}",
                    "event_type": "invalid_action",
                    "order_id": 9_199_999,
                    "user_id": cohort_users[0],
                    "product_id": target_pid,
                    "add_to_cart_order": 1,
                    "reordered": False,
                    "aisle_id": target_aisle,
                    "department_id": target_dept,
                    "order_dow": poison_dt.weekday(),
                    "order_hour_of_day": poison_dt.hour,
                    "event_time_epoch_ms": int(poison_dt.timestamp() * 1000),
                    "event_time_iso": poison_dt.strftime("%Y-%m-%dT%H:%M:%S.%f"),
                    "ingestion_time_epoch_ms": int(now_utc.timestamp() * 1000),
                }
            )
            poison_count += 1
        elif scenario == "feed_replay":
            feed_path = settings.application_root / "data" / "synthesized" / "latest" / "events.parquet"
            if not feed_path.is_file():
                return _error(
                    request,
                    503,
                    "feed_replay_unavailable",
                    "Synthesized full event feed (events.parquet) is not mounted in this environment.",
                )
            import pyarrow.parquet as pq

            pf = pq.ParquetFile(feed_path)
            rg_idx = rng.randrange(max(1, pf.num_row_groups))
            table = pf.read_row_group(
                rg_idx,
                columns=["user_id", "order_id", "product_id", "add_to_cart_order", "reordered", "aisle_id", "department_id"],
            )
            feed_rows = table.slice(0, min(count, table.num_rows)).to_pylist()
            beyond_anchor = (
                min(now_utc - timedelta(seconds=75), active_wm - timedelta(seconds=15))
                if active_wm is not None
                else (now_utc - timedelta(seconds=150))
            )
            for idx, src_row in enumerate(feed_rows):
                slot = idx % 40
                if slot == 1:
                    ev_dt = beyond_anchor - timedelta(seconds=(idx % 15))
                    late_beyond += 1
                elif slot == 2:
                    ev_dt = now_utc - timedelta(seconds=18)
                    late_within += 1
                elif idx < int(len(feed_rows) * 0.75):
                    ev_dt = now_utc - timedelta(seconds=31 + (idx % 14))
                else:
                    ev_dt = now_utc - timedelta(seconds=idx % 3)
                ev: dict[str, Any] = {
                    "event_id": f"fr-{batch_tag}-{idx}",
                    "order_id": int(src_row["order_id"]),
                    "user_id": int(src_row["user_id"]),
                    "product_id": int(src_row["product_id"]),
                    "add_to_cart_order": max(1, int(src_row["add_to_cart_order"])),
                    "reordered": bool(src_row["reordered"]),
                    "aisle_id": max(1, int(src_row["aisle_id"])),
                    "department_id": max(1, int(src_row["department_id"])),
                    "order_dow": ev_dt.weekday(),
                    "order_hour_of_day": ev_dt.hour,
                    "event_time_epoch_ms": int(ev_dt.timestamp() * 1000),
                    "event_time_iso": ev_dt.strftime("%Y-%m-%dT%H:%M:%S.%f"),
                    "ingestion_time_epoch_ms": int(now_utc.timestamp() * 1000),
                }
                if idx % 100 == 17:
                    ev["product_id"] = "MALFORMED"
                    poison_count += 1
                events.append(ev)
                if idx % 20 == 3:
                    events.append(dict(ev))
                    dup_count += 1
        else:
            for idx in range(count):
                if focus_tuple is not None and scenario == "peak_hour_rush" and idx % 5 != 0:
                    pid, aisle_id, dept_id = focus_tuple
                elif scenario == "peak_hour_rush" and catalog and idx % 4 != 0:
                    pid, aisle_id, dept_id = catalog[idx % min(8, len(catalog))]
                elif catalog:
                    pid, aisle_id, dept_id = rng.choices(catalog, weights=weights, k=1)[0]
                else:
                    pid, aisle_id, dept_id = focus_tuple
                if scenario == "out_of_order_late":
                    if idx % 5 == 0:
                        # Strictly behind Spark's active watermark even across idle pauses (never future-dated).
                        beyond_anchor = (
                            min(now_utc - timedelta(seconds=75), active_wm - timedelta(seconds=15))
                            if active_wm is not None
                            else (now_utc - timedelta(seconds=150))
                        )
                        ev_dt = beyond_anchor - timedelta(seconds=(idx % 15))
                        late_beyond += 1
                    elif idx % 5 == 1:
                        # Late but within the 30s watermark (now - 18s).
                        ev_dt = now_utc - timedelta(seconds=18)
                        late_within += 1
                    else:
                        ev_dt = now_utc - timedelta(seconds=idx % 5)
                elif idx < int(count * 0.75):
                    ev_dt = now_utc - timedelta(seconds=31 + (idx % 14))
                else:
                    ev_dt = now_utc - timedelta(seconds=idx % 3)
                ev = {
                    "event_id": f"cr-{batch_tag}-{idx}",
                    "order_id": 9_000_000 + (idx // 4),
                    "user_id": cohort_users[idx % len(cohort_users)],
                    "product_id": pid,
                    "add_to_cart_order": (idx % 6) + 1,
                    "reordered": idx % 2 == 0,
                    "aisle_id": aisle_id,
                    "department_id": dept_id,
                    "order_dow": ev_dt.weekday(),
                    "order_hour_of_day": ev_dt.hour,
                    "event_time_epoch_ms": int(ev_dt.timestamp() * 1000),
                    "event_time_iso": ev_dt.strftime("%Y-%m-%dT%H:%M:%S.%f"),
                    "ingestion_time_epoch_ms": int(now_utc.timestamp() * 1000),
                }
                if scenario == "out_of_order_late" and idx % 20 == 7:
                    ev["product_id"] = "MALFORMED"
                    poison_count += 1
                events.append(ev)
                if scenario == "out_of_order_late" and idx % 10 == 2:
                    events.append(dict(ev))
                    dup_count += 1

        try:
            producer = KafkaProducer(
                bootstrap_servers=[s.strip() for s in settings.kafka_bootstrap_servers.split(",") if s.strip()],
                value_serializer=lambda item: json.dumps(item).encode("utf-8"),
                request_timeout_ms=5000,
            )
            try:
                pending = [producer.send(settings.kafka_topic, value=ev) for ev in events]
                for future in pending:
                    future.get(timeout=8)
            finally:
                producer.close()
        except Exception:
            return _error(
                request,
                503,
                "streaming_trigger_unavailable",
                "Kafka broker is temporarily unavailable for live scenario dispatch.",
            )
        result = {
            "status": "dispatched",
            "scenario": scenario,
            "topic": settings.kafka_topic,
            "events_sent": len(events),
            "base_events": len(events) - dup_count,
            "late_events": late_within + late_beyond,
            "within_watermark_events": late_within,
            "beyond_watermark_events": late_beyond,
            "duplicate_events": dup_count,
            "poison_events": poison_count,
            "dispatched_at": now_utc,
        }
        request.app.state.last_stream_trigger = dict(result)
        return result

    @app.get(
        "/api/v1/control-plane",
        tags=["control-room"],
    )
    def control_plane(request: Request) -> dict[str, Any]:
        snapshot = _control_plane_snapshot(request)
        snapshot["observed_at"] = datetime.now(timezone.utc)
        return snapshot

    @app.get(
        "/api/v1/cluster/status",
        response_model=ClusterStatusResponse,
        responses={503: {"model": ErrorEnvelope}},
        tags=["control-room"],
    )
    def cluster_status(request: Request) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_cluster_status(
            request.app.state.database,
            spark_master_ui_url=settings.spark_master_ui_url,
            kafka_bootstrap=settings.kafka_bootstrap_servers,
            kafka_topic=settings.kafka_topic,
            source_namespace=settings.trend_source_namespaces[0],
            max_time_ms=settings.max_time_ms,
        )
        result["control_plane"] = _control_plane_snapshot(request)
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/hybrid/serve/{user_id}",
        response_model=HybridServeResponse,
        responses={404: {"model": ErrorEnvelope}, 422: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["control-room"],
    )
    def hybrid_serve_inspector(
        request: Request,
        user_id: int = ApiPath(..., gt=0, le=9_223_372_036_854_775_807),
        source_namespace: str | None = Query(None, min_length=1, max_length=256),
        mode: Literal["hybrid", "batch_only"] = Query("hybrid"),
        alpha: float | None = Query(None, ge=0.0, le=1.0),
        beta: float | None = Query(None, ge=0.0, le=1.0),
        gamma: float | None = Query(None, ge=0.0, le=1.0),
    ) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        namespace = source_namespace or settings.trend_source_namespaces[0]
        if namespace not in settings.trend_source_namespaces:
            return _error(request, 422, "invalid_namespace", "Trend source namespace is not configured.")
        try:
            result = serve_live_hybrid_inspector(
                request.app.state.database,
                user_id=user_id,
                source_namespace=namespace,
                mode=mode,
                alpha=alpha,
                beta=beta,
                gamma=gamma,
                application_root=settings.application_root,
                max_time_ms=settings.max_time_ms,
            )
        except ValueError as exc:
            return _error(request, 422, "invalid_weights", str(exc))
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    def _active_exclusive_action(request: Request) -> str | None:
        state = request.app.state
        if state.engine_benchmark_runner.snapshot().get("running"):
            return "benchmark_engines"
        if state.checkpoint_recovery_runner.snapshot().get("running"):
            return "checkpoint_recovery"
        if state.lakehouse_maintain_runner.snapshot().get("running"):
            return "lakehouse_maintain"
        return None

    def _control_plane_snapshot(request: Request) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        return build_control_plane_snapshot(
            request.app.state.control_plane_config,
            active_owner=_active_exclusive_action(request),
            available_actions={
                "stream_trigger": bool(settings.kafka_bootstrap_servers),
                "benchmark_engines": True,
                "checkpoint_recovery": request.app.state.checkpoint_recovery_runner.is_available(),
                "lakehouse_maintain": bool(settings.kafka_bootstrap_servers),
            },
        )

    def _admission_error(request: Request, action_key: str, *, available: bool = True) -> JSONResponse | None:
        decision = evaluate_action(
            request.app.state.control_plane_config,
            action_key,
            active_owner=_active_exclusive_action(request),
            available=available,
        )
        if decision.get("allowed"):
            return None
        return _error(request, int(decision["status_code"]), str(decision["error_code"]), str(decision["reason"]))

    @app.get(
        "/api/v1/stream/dlq",
        response_model=DlqInspectResponse,
        responses={503: {"model": ErrorEnvelope}},
        tags=["control-room"],
    )
    def inspect_kafka_dlq(request: Request, limit: int = Query(10, ge=1, le=50)) -> dict[str, Any] | JSONResponse:
        settings: ApiConfig = request.app.state.api_config
        if not settings.kafka_bootstrap_servers:
            return _error(
                request,
                503,
                "streaming_dlq_unavailable",
                "Kafka bootstrap servers are not configured in this deployment.",
            )
        from kafka import KafkaConsumer, TopicPartition

        servers = [s.strip() for s in settings.kafka_bootstrap_servers.split(",") if s.strip()]
        consumer = KafkaConsumer(
            bootstrap_servers=servers,
            group_id=None,
            enable_auto_commit=False,
            consumer_timeout_ms=1000,
        )
        records: list[dict[str, Any]] = []
        total_messages = 0
        try:
            partitions = consumer.partitions_for_topic(settings.kafka_dlq_topic)
            if partitions:
                tps = [TopicPartition(settings.kafka_dlq_topic, p) for p in sorted(partitions)]
                consumer.assign(tps)
                beg = consumer.beginning_offsets(tps)
                end = consumer.end_offsets(tps)
                total_messages = sum(max(0, end[tp] - beg[tp]) for tp in tps)
                for tp in tps:
                    start_off = max(beg[tp], end[tp] - limit)
                    if end[tp] > start_off:
                        consumer.seek(tp, start_off)
                        for msg in consumer:
                            if msg.offset >= end[tp]:
                                break
                            try:
                                item = json.loads(msg.value.decode("utf-8", errors="replace"))
                            except Exception:
                                item = {}
                            if isinstance(item, dict):
                                records.append(
                                    {
                                        "topic": str(item.get("topic") or settings.kafka_topic),
                                        "partition": int(item.get("partition") if item.get("partition") is not None else msg.partition),
                                        "offset": int(item.get("offset") if item.get("offset") is not None else msg.offset),
                                        "reason": str(item.get("reason") or "invalid_payload"),
                                        "payload": str(item.get("payload") or "")[:200],
                                        "quarantined_at_utc": item.get("quarantined_at_utc"),
                                    }
                                )
                            if msg.offset + 1 >= end[tp]:
                                break
        except Exception:
            return _error(request, 503, "streaming_dlq_unavailable", "Kafka DLQ topic could not be read.")
        finally:
            consumer.close()

        records.sort(key=lambda r: (str(r.get("quarantined_at_utc") or ""), r["offset"]), reverse=True)
        return {
            "dlq_topic": settings.kafka_dlq_topic,
            "total_messages": total_messages,
            "records": records[:limit],
            "observed_at": datetime.now(timezone.utc),
        }

    @app.get(
        "/api/v1/lakehouse/tables",
        response_model=LakehouseTablesResponse,
        tags=["control-room"],
    )
    def lakehouse_tables_status(request: Request) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_lakehouse_tables_status(webhdfs_url=settings.webhdfs_url)
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/lakehouse/maintain",
        response_model=LakehouseMaintainResponse,
        tags=["control-room"],
    )
    def lakehouse_maintain_status(request: Request) -> dict[str, Any]:
        snapshot = request.app.state.lakehouse_maintain_runner.snapshot()
        snapshot["observed_at"] = datetime.now(timezone.utc)
        return snapshot

    @app.post(
        "/api/v1/lakehouse/maintain",
        response_model=LakehouseMaintainResponse,
        responses={409: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["control-room"],
    )
    def trigger_lakehouse_maintain(request: Request) -> dict[str, Any] | JSONResponse:
        settings: ApiConfig = request.app.state.api_config
        with request.app.state.exclusive_launch_lock:
            blocked = _admission_error(request, "lakehouse_maintain", available=bool(settings.kafka_bootstrap_servers))
            if blocked is not None:
                return blocked
            try:
                snapshot = request.app.state.lakehouse_maintain_runner.start()
            except RuntimeError as exc:
                return _error(request, 503, "lakehouse_maintain_unavailable", str(exc))
        snapshot["observed_at"] = datetime.now(timezone.utc)
        snapshot["control_plane"] = _control_plane_snapshot(request)
        return snapshot

    @app.get(
        "/api/v1/benchmark/engines",
        response_model=EngineBenchmarkResponse,
        tags=["control-room"],
    )
    def engine_benchmark_status(request: Request) -> dict[str, Any]:
        snapshot = request.app.state.engine_benchmark_runner.snapshot()
        snapshot["observed_at"] = datetime.now(timezone.utc)
        return snapshot

    @app.post(
        "/api/v1/benchmark/engines",
        response_model=EngineBenchmarkResponse,
        responses={409: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["control-room"],
    )
    def start_engine_benchmark(request: Request) -> dict[str, Any] | JSONResponse:
        with request.app.state.exclusive_launch_lock:
            blocked = _admission_error(request, "benchmark_engines")
            if blocked is not None:
                return blocked
            try:
                snapshot = request.app.state.engine_benchmark_runner.start()
            except FileNotFoundError:
                return _error(
                    request,
                    503,
                    "dataset_unavailable",
                    "Full cleaned Parquet dataset is not mounted in this environment.",
                )
            except RuntimeError as exc:
                return _error(request, 503, "cluster_unavailable", str(exc))
        snapshot["observed_at"] = datetime.now(timezone.utc)
        snapshot["control_plane"] = _control_plane_snapshot(request)
        return snapshot

    @app.get(
        "/api/v1/stream/stress",
        response_model=StressWaveResponse,
        tags=["control-room"],
    )
    def stress_wave_status(request: Request) -> dict[str, Any]:
        snapshot = request.app.state.stress_wave_runner.snapshot()
        snapshot["observed_at"] = datetime.now(timezone.utc)
        return snapshot

    @app.post(
        "/api/v1/stream/stress",
        response_model=StressWaveResponse,
        responses={503: {"model": ErrorEnvelope}},
        tags=["control-room"],
    )
    def trigger_stress_wave(request: Request) -> dict[str, Any] | JSONResponse:
        if request.app.state.checkpoint_recovery_runner.snapshot()["running"]:
            return _error(request, 409, "recovery_in_progress", "Wait for the recovery check before sending another workload.")
        if not request.app.state.stress_wave_runner.is_available():
            return _error(
                request,
                503,
                "streaming_trigger_disabled",
                "Kafka stress wave producer is disabled in this environment.",
            )
        try:
            snapshot = request.app.state.stress_wave_runner.start()
        except RuntimeError as exc:
            return _error(request, 503, "stress_wave_unavailable", str(exc))
        snapshot["observed_at"] = datetime.now(timezone.utc)
        return snapshot

    @app.get(
        "/api/v1/cluster/checkpoint-recovery",
        response_model=CheckpointRecoveryResponse,
        tags=["control-room"],
    )
    def checkpoint_recovery_status(request: Request) -> dict[str, Any]:
        snapshot = request.app.state.checkpoint_recovery_runner.snapshot()
        snapshot["observed_at"] = datetime.now(timezone.utc)
        return snapshot

    @app.post(
        "/api/v1/cluster/checkpoint-recovery",
        response_model=CheckpointRecoveryResponse,
        responses={409: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["control-room"],
    )
    def trigger_checkpoint_recovery(request: Request) -> dict[str, Any] | JSONResponse:
        with request.app.state.exclusive_launch_lock:
            if request.app.state.stress_wave_runner.snapshot()["running"]:
                return _error(request, 409, "stress_in_progress", "Wait for the stress observation to finish before testing recovery.")
            blocked = _admission_error(
                request,
                "checkpoint_recovery",
                available=request.app.state.checkpoint_recovery_runner.is_available(),
            )
            if blocked is not None:
                return blocked
            try:
                snapshot = request.app.state.checkpoint_recovery_runner.start()
            except RuntimeError as exc:
                return _error(request, 503, "checkpoint_recovery_unavailable", str(exc))
        snapshot["observed_at"] = datetime.now(timezone.utc)
        snapshot["control_plane"] = _control_plane_snapshot(request)
        return snapshot

    return app


app = create_app()


