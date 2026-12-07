"""Read-only FastAPI surface for verified Module 4C recommendations and trends."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timezone
import uuid
import re
from typing import Any, Callable, Literal

from fastapi import FastAPI, Path, Query, Request
from fastapi.exceptions import RequestValidationError, ResponseValidationError
from fastapi.responses import JSONResponse
from pymongo import MongoClient

from src.module4.hybrid.trend_reader import (
    TrendSnapshotIntegrityError,
    TrendSnapshotQueryError,
    TrendSnapshotRequestError,
)

from .config import ApiConfig
from .readers import read_streaming_metrics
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
    read_evidence,
    read_orders_distribution,
)
from .readers import (
    DatabaseReadFailure,
    InvalidSnapshot,
    SnapshotChanged,
    SnapshotNotFound,
    SnapshotNotReady,
    TrendSnapshotIndexUnavailable,
    ALSModelNotFound,
    ALSModelNotReady,
    ALSSnapshotChanged,
    InvalidALSSnapshot,
    read_als_snapshot,
    read_hybrid_snapshot,
    read_trend_snapshot,
)
from .schemas import (
    ErrorEnvelope,
    AlsEvaluationResponse,
    ALSRecommendationResponse,
    BatchDepartmentsResponse,
    BatchProductsResponse,
    EvidenceRegistryResponse,
    EvidenceResponse,
    HealthResponse,
    StreamingMetricsResponse,
    OrdersDistributionResponse,
    RecommendationResponse,
    TrendResponse,
)


def _request_id(request: Request) -> str:
    current = request.state.__dict__.get("request_id")
    if current is None:
        current = uuid.uuid4().hex
        request.state.request_id = current
    return current


def _error(request: Request, status: int, code: str, message: str) -> JSONResponse:
    envelope = ErrorEnvelope(
        error={"code": code, "message": message, "request_id": _request_id(request)}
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
        if database is not None:
            app.state.database = database
            app.state.mongo_client = None
            try:
                yield
            finally:
                app.state.database = None
            return

        factory = client_factory or MongoClient
        settings = app.state.api_config
        client = factory(
            settings.mongodb_uri,
            serverSelectionTimeoutMS=settings.server_selection_timeout_ms,
            connectTimeoutMS=settings.connect_timeout_ms,
            socketTimeoutMS=settings.socket_timeout_ms,
            appname="module4d-read-api",
        )
        app.state.mongo_client = client
        app.state.database = client[settings.mongo_database]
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

    _EXCEPTION_HANDLERS: tuple[tuple[type[Exception], int, str, str], ...] = (
        (RequestValidationError, 422, "invalid_request", "Request parameters are invalid."),
        (ResponseValidationError, 502, "invalid_source_document", "The stored source failed response validation."),
        (SnapshotNotFound, 404, "recommendation_snapshot_not_found", "No published snapshot was found."),
        (SnapshotNotReady, 503, "snapshot_not_ready", "The recommendation snapshot is not ready."),
        (SnapshotChanged, 409, "snapshot_changed", "The snapshot changed during the read; retry the request."),
        (InvalidSnapshot, 502, "invalid_snapshot", "The stored recommendation snapshot failed validation."),
        (DatabaseReadFailure, 503, "service_unavailable", "The data service is temporarily unavailable."),
        (ALSModelNotFound, 404, "als_model_not_found", "The requested ALS model is not the active published model."),
        (ALSModelNotReady, 503, "als_model_not_ready", "The active ALS publication is not ready."),
        (ALSSnapshotChanged, 409, "snapshot_changed", "The active model changed during the read; retry the request."),
        (InvalidALSSnapshot, 502, "invalid_source_document", "The stored ALS snapshot failed validation."),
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
        request: Request, user_id: int = Path(..., gt=0, le=9_223_372_036_854_775_807)
    ) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_hybrid_snapshot(request.app.state.database, user_id, max_time_ms=settings.max_time_ms)
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    @app.get(
        "/api/v1/als/recommendations/{user_id}",
        response_model=ALSRecommendationResponse,
        responses={
            404: {"model": ErrorEnvelope},
            409: {"model": ErrorEnvelope},
            422: {"model": ErrorEnvelope},
            502: {"model": ErrorEnvelope},
            503: {"model": ErrorEnvelope},
        },
        tags=["recommendations"],
    )
    def als_recommendations(
        request: Request,
        user_id: int = Path(..., gt=0, le=9_223_372_036_854_775_807),
        model_version: str | None = Query(None, min_length=1, max_length=80),
        limit: int = Query(20, ge=1, le=20),
    ) -> dict[str, Any]:
        """Return the active version's stored ALS rows; never compute or publish."""
        settings: ApiConfig = request.app.state.api_config
        if model_version is not None and (
            not model_version.strip()
            or model_version != model_version.strip()
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", model_version)
            or ".." in model_version
        ):
            return _error(request, 422, "invalid_model_version", "model_version has an invalid format.")
        result = read_als_snapshot(
            request.app.state.database,
            user_id,
            model_version=model_version,
            limit=limit,
            max_time_ms=settings.max_time_ms,
        )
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
        items = [
            {"product_id": row.product_id, "trend_score": row.trend_score, "trend_rank": row.trend_rank}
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

    # D1A's injected fixture app retains its accepted OpenAPI snapshot; the
    # production app and runtime smoke publish the full D1A+D1B contract.
    @app.get(
        "/api/v1/batch/products",
        response_model=BatchProductsResponse,
        responses={422: {"model": ErrorEnvelope}, 502: {"model": ErrorEnvelope}, 503: {"model": ErrorEnvelope}},
        tags=["batch analytics"],
        include_in_schema=database is None,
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
        include_in_schema=database is None,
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
        include_in_schema=database is None,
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
        include_in_schema=database is None,
    )
    def evidence_detail(
        request: Request, evidence_id: str = Path(..., min_length=1, max_length=80)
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
        include_in_schema=database is None,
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
        include_in_schema=database is None,
    )
    def als_evaluation(request: Request) -> dict[str, Any]:
        settings: ApiConfig = request.app.state.api_config
        result = read_als_evaluation(settings.application_root)
        result["observed_at"] = datetime.now(timezone.utc)
        return result

    return app


app = create_app()
