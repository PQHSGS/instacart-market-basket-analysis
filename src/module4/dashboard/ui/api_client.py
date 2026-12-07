"""Small bounded HTTP client for the fixed Module 4D read API."""

from __future__ import annotations

from datetime import datetime, timezone
import ipaddress
import json
import math
import os
import re
from typing import Any
from urllib.parse import urlsplit

from pydantic import ValidationError
import requests

from src.module4.dashboard.schemas import (
    AlsEvaluationResponse,
    ALSRecommendationResponse,
    BatchDepartmentsResponse,
    BatchProductsResponse,
    EvidenceRegistryResponse,
    EvidenceResponse,
    HealthResponse,
    OrdersDistributionResponse,
    RecommendationResponse,
    StreamingMetricsResponse,
    TrendResponse,
)


MAX_RESPONSE_BYTES = 1_048_576
CONNECT_TIMEOUT_SECONDS = 2.0
READ_TIMEOUT_SECONDS = 6.0
MAX_USER_ID = 9_223_372_036_854_775_807
MAX_TREND_AGE_SECONDS = 31_536_000
ALLOWED_DOCKER_HOSTS = frozenset({"module4d-api"})
ALLOWED_EVIDENCE_IDS = frozenset(
    {
        "module2-full-hardening-benchmarks",
        "module4c-c8a-responsiveness",
        "module4c-c8b-streaming-demo",
    }
)
EVALUATION_MODEL_IDS = ("als", "global_popularity", "personal_frequency")
EVALUATION_COHORT_IDS = ("all_official_train_users", "warm_users_and_all_truth_items")
EVALUATION_HISTORY_IDS = ("new_to_user", "reordered")
EVALUATION_METRIC_IDS = ("precision_at_k", "recall_at_k", "map_at_k", "ndcg_at_k")
EVALUATION_KS = (5, 10, 20)

_RESPONSE_MODELS = {
    "health": HealthResponse,
    "recommendations": RecommendationResponse,
    "als_recommendations": ALSRecommendationResponse,
    "trends": TrendResponse,
    "streaming_metrics": StreamingMetricsResponse,
    "batch_products": BatchProductsResponse,
    "batch_departments": BatchDepartmentsResponse,
    "evidence_registry": EvidenceRegistryResponse,
    "als_evaluation": AlsEvaluationResponse,
    "orders_distribution": OrdersDistributionResponse,
}


class ApiClientError(RuntimeError):
    """Safe, structured failure from API configuration or a read request."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        code: str = "api_unavailable",
        request_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.request_id = request_id
        self.message = message


def _safe_json(raw: bytes) -> Any:
    def reject_constant(value: str) -> None:
        raise ValueError(f"invalid JSON constant: {value}")

    return json.loads(raw.decode("utf-8"), parse_constant=reject_constant)


def _is_json_content_type(value: str | None) -> bool:
    if not value:
        return False
    media_type = value.split(";", 1)[0].strip().lower()
    return media_type == "application/json" or (
        media_type.startswith("application/") and media_type.endswith("+json")
    )


def validate_base_url(value: str) -> str:
    """Accept only a plain local or explicit internal-service API origin."""
    if not isinstance(value, str) or not value or value != value.strip() or len(value) > 512:
        raise ApiClientError("Dashboard API URL configuration is invalid.", code="invalid_api_configuration")
    try:
        parsed = urlsplit(value)
        hostname = parsed.hostname
        port = parsed.port
    except ValueError as exc:
        raise ApiClientError("Dashboard API URL configuration is invalid.", code="invalid_api_configuration") from exc
    if (
        parsed.scheme not in {"http", "https"}
        or not hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or parsed.path not in {"", "/"}
    ):
        raise ApiClientError("Dashboard API URL configuration is invalid.", code="invalid_api_configuration")
    host = hostname.lower().rstrip(".")
    try:
        is_loopback = ipaddress.ip_address(host).is_loopback
    except ValueError:
        is_loopback = host == "localhost"
    if not is_loopback and host not in ALLOWED_DOCKER_HOSTS:
        raise ApiClientError(
            "Dashboard API URL must use localhost or the configured internal API service.",
            code="invalid_api_configuration",
        )
    if port is not None and not 1 <= port <= 65535:
        raise ApiClientError("Dashboard API URL configuration is invalid.", code="invalid_api_configuration")
    return value.rstrip("/")


def validate_user_id(value: Any) -> int:
    if isinstance(value, bool):
        raise ApiClientError("Enter a positive integer user ID.", status_code=422, code="invalid_user_id")
    try:
        if isinstance(value, str):
            if not value or not value.isdecimal():
                raise ValueError
            user_id = int(value)
        elif isinstance(value, int):
            user_id = value
        else:
            raise ValueError
    except (TypeError, ValueError, OverflowError) as exc:
        raise ApiClientError("Enter a positive integer user ID.", status_code=422, code="invalid_user_id") from exc
    if not 1 <= user_id <= MAX_USER_ID:
        raise ApiClientError("Enter a positive integer user ID.", status_code=422, code="invalid_user_id")
    return user_id


def validate_trend_namespace(value: str, allowed: tuple[str, ...] | None = None) -> str:
    if (
        not isinstance(value, str)
        or not value
        or value != value.strip()
        or len(value) > 256
        or "\x00" in value
        or (allowed is not None and value not in allowed)
    ):
        raise ApiClientError("Select a configured trend source namespace.", status_code=422, code="invalid_namespace")
    return value


def validate_as_of_event_time(value: datetime | str) -> str:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    except (ValueError, OverflowError) as exc:
        raise ApiClientError("Choose a valid as-of event time.", status_code=422, code="invalid_filter") from exc
    if not isinstance(parsed, datetime) or parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ApiClientError("As-of event time must include a timezone.", status_code=422, code="invalid_filter")
    try:
        utc_value = parsed.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    except (ValueError, OverflowError) as exc:
        raise ApiClientError("Choose a valid as-of event time.", status_code=422, code="invalid_filter") from exc
    if len(utc_value) > 64:
        raise ApiClientError("Choose a valid as-of event time.", status_code=422, code="invalid_filter")
    return utc_value


def _validate_response(endpoint: str, value: Any) -> dict[str, Any]:
    if endpoint.startswith("evidence:"):
        evidence_id = endpoint.partition(":")[2]
        model = EvidenceResponse
    elif endpoint in _RESPONSE_MODELS:
        evidence_id = None
        model = _RESPONSE_MODELS[endpoint]
    else:
        raise ValueError("unknown fixed endpoint")
    try:
        model.model_validate(value)
    except ValidationError as exc:
        raise ValueError(f"{endpoint} failed schema validation: {exc}") from exc
    if not isinstance(value, dict):
        raise ValueError(f"{endpoint} response must be an object")
    if evidence_id is not None and value.get("evidence_id") != evidence_id:
        raise ValueError("evidence ID does not match the requested report")
    return value


class ApiClient:
    """Only exposes the fixed, bounded GET operations used by the MVP pages."""

    def __init__(
        self,
        base_url: str | None = None,
        *,
        session: requests.Session | None = None,
        timeout: tuple[float, float] = (CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS),
        max_response_bytes: int = MAX_RESPONSE_BYTES,
    ) -> None:
        raw_url = base_url if base_url is not None else os.environ.get("MODULE4D_API_BASE_URL", "http://127.0.0.1:8000")
        self.base_url = validate_base_url(raw_url)
        if (
            not isinstance(timeout, tuple)
            or len(timeout) != 2
            or any(not isinstance(item, (int, float)) or not math.isfinite(item) or not 0 < item <= 60 for item in timeout)
        ):
            raise ApiClientError("Dashboard API timeout configuration is invalid.", code="invalid_api_configuration")
        if type(max_response_bytes) is not int or not 1 <= max_response_bytes <= MAX_RESPONSE_BYTES:
            raise ApiClientError("Dashboard API response limit configuration is invalid.", code="invalid_api_configuration")
        self.timeout = timeout
        self.max_response_bytes = max_response_bytes
        self.session = session or requests.Session()
        try:
            self.session.trust_env = False
        except AttributeError:
            pass

    def _read_response(self, response: requests.Response) -> bytes:
        length = response.headers.get("Content-Length")
        if length:
            try:
                declared_size = int(length)
            except (TypeError, ValueError) as exc:
                raise ApiClientError("The dashboard API returned an invalid response.", status_code=response.status_code, code="invalid_response") from exc
            if declared_size < 0 or declared_size > self.max_response_bytes:
                raise ApiClientError("The dashboard API response exceeded the size limit.", status_code=response.status_code, code="response_too_large")
        chunks: list[bytes] = []
        total = 0
        for chunk in response.iter_content(chunk_size=64 * 1024):
            if not chunk:
                continue
            total += len(chunk)
            if total > self.max_response_bytes:
                raise ApiClientError("The dashboard API response exceeded the size limit.", status_code=response.status_code, code="response_too_large")
            chunks.append(chunk)
        return b"".join(chunks)

    def _get(self, path: str, *, endpoint: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        try:
            response = self.session.get(
                url, params=params, headers={"Accept": "application/json"}, timeout=self.timeout, allow_redirects=False, stream=True
            )
        except requests.Timeout as exc:
            raise ApiClientError("The dashboard API did not respond before the timeout.", code="api_timeout") from exc
        except requests.RequestException as exc:
            raise ApiClientError("The dashboard API is unavailable.", code="api_unavailable") from exc
        try:
            status = response.status_code
            if 300 <= status < 400:
                raise ApiClientError("The dashboard API returned an unexpected redirect.", status_code=status, code="unexpected_redirect")
            if not _is_json_content_type(response.headers.get("Content-Type")):
                msg = "The dashboard API returned a non-JSON error response." if status >= 400 else "The dashboard API returned an unexpected response format."
                raise ApiClientError(msg, status_code=status, code="non_json_response")
            try:
                raw = self._read_response(response)
            except requests.Timeout as exc:
                raise ApiClientError("The dashboard API did not finish its response before the timeout.", status_code=status, code="api_timeout") from exc
            except requests.RequestException as exc:
                raise ApiClientError("The dashboard API response could not be read.", status_code=status, code="api_unavailable") from exc
            try:
                payload = _safe_json(raw)
            except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, ValueError) as exc:
                raise ApiClientError("The dashboard API returned invalid JSON.", status_code=status, code="invalid_json") from exc
            if status >= 400:
                return self._raise_backend_error(status, payload)
            if status != 200:
                raise ApiClientError("The dashboard API returned an unexpected status.", status_code=status, code="invalid_response")
            try:
                return _validate_response(endpoint, payload)
            except (TypeError, ValueError, OverflowError) as exc:
                raise ApiClientError("The dashboard API response did not match its documented contract.", status_code=status, code="invalid_response") from exc
        finally:
            response.close()

    @staticmethod
    def _raise_backend_error(status: int, payload: Any) -> None:
        if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
            err = payload["error"]
            code, message, request_id = err.get("code"), err.get("message"), err.get("request_id")
            if isinstance(code, str) and isinstance(message, str) and isinstance(request_id, str):
                raise ApiClientError(message[:512], status_code=status, code=code, request_id=request_id[:128])
        raise ApiClientError("The dashboard API could not complete this request.", status_code=status, code="http_error")

    def get_health(self) -> dict[str, Any]:
        return self._get("/health", endpoint="health")

    def get_recommendations(self, user_id: int | str) -> dict[str, Any]:
        validated = validate_user_id(user_id)
        payload = self._get(f"/api/v1/recommendations/{validated}", endpoint="recommendations")
        if payload["user_id"] != validated:
            raise ApiClientError("The dashboard API returned a response for a different user ID.", status_code=502, code="invalid_response")
        return payload

    def get_als_recommendations(self, user_id: int | str, model_version: str | None = None, limit: int = 20) -> dict[str, Any]:
        validated = validate_user_id(user_id)
        if type(limit) is not int or not 1 <= limit <= 20:
            raise ApiClientError("ALS recommendation limit must be between 1 and 20.", status_code=422, code="invalid_filter")
        params: dict[str, Any] = {"limit": limit}
        if model_version is not None:
            if (
                not isinstance(model_version, str)
                or not model_version
                or model_version != model_version.strip()
                or len(model_version) > 80
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", model_version)
                or ".." in model_version
            ):
                raise ApiClientError("ALS model version has an invalid format.", status_code=422, code="invalid_model_version")
            params["model_version"] = model_version
        payload = self._get(f"/api/v1/als/recommendations/{validated}", endpoint="als_recommendations", params=params)
        if payload["user_id"] != validated:
            raise ApiClientError("The dashboard API returned a response for a different user ID.", status_code=502, code="invalid_response")
        if model_version is not None and payload["model_version"] != model_version:
            raise ApiClientError("The dashboard API returned a different ALS model version.", status_code=502, code="invalid_response")
        return payload

    def get_trends(self, source_namespace: str, as_of_event_time: datetime | str, max_event_age_seconds: int | None = None) -> dict[str, Any]:
        namespace = validate_trend_namespace(source_namespace)
        as_of = validate_as_of_event_time(as_of_event_time)
        params: dict[str, Any] = {"source_namespace": namespace, "as_of_event_time": as_of}
        if max_event_age_seconds is not None:
            if type(max_event_age_seconds) is not int or not 0 <= max_event_age_seconds <= MAX_TREND_AGE_SECONDS:
                raise ApiClientError("Maximum event age must be between 0 and 31,536,000 seconds.", status_code=422, code="invalid_filter")
            params["max_event_age_seconds"] = max_event_age_seconds
        payload = self._get("/api/v1/trends", endpoint="trends", params=params)
        if payload["source_namespace"] != namespace:
            raise ApiClientError("The dashboard API returned a different trend source namespace.", status_code=502, code="invalid_response")
        return payload

    def get_streaming_metrics(self, source_namespace: str) -> dict[str, Any]:
        namespace = validate_trend_namespace(source_namespace)
        payload = self._get("/api/v1/streaming/metrics", endpoint="streaming_metrics", params={"source_namespace": namespace})
        if payload["source_namespace"] != namespace:
            raise ApiClientError("The API returned a different metrics namespace.", status_code=502, code="invalid_response")
        return payload

    def get_batch_products(self, order: str = "purchase_count", limit: int = 20) -> dict[str, Any]:
        if not isinstance(order, str) or order not in {"purchase_count", "reorder_rate"}:
            raise ApiClientError("Choose a supported batch ranking metric.", status_code=422, code="invalid_filter")
        if type(limit) is not int or not 1 <= limit <= 50:
            raise ApiClientError("Batch product limit must be between 1 and 50.", status_code=422, code="invalid_filter")
        payload = self._get("/api/v1/batch/products", endpoint="batch_products", params={"order": order, "limit": limit})
        if payload["order"] != order:
            raise ApiClientError("The dashboard API returned a different batch ranking mode.", status_code=502, code="invalid_response")
        return payload

    def get_batch_departments(self) -> dict[str, Any]:
        return self._get("/api/v1/batch/departments", endpoint="batch_departments")

    def get_evidence_registry(self) -> dict[str, Any]:
        return self._get("/api/v1/evidence", endpoint="evidence_registry")

    def get_als_evaluation(self) -> dict[str, Any]:
        return self._get("/api/v1/evaluation/als", endpoint="als_evaluation")

    def get_evidence(self, evidence_id: str) -> dict[str, Any]:
        if not isinstance(evidence_id, str) or evidence_id not in ALLOWED_EVIDENCE_IDS:
            raise ApiClientError("Choose a registered evaluation or performance evidence report.", status_code=422, code="invalid_evidence_id")
        return self._get(f"/api/v1/evidence/{evidence_id}", endpoint=f"evidence:{evidence_id}")

    def get_orders_distribution(self) -> dict[str, Any]:
        return self._get("/api/v1/analytics/orders-distribution", endpoint="orders_distribution")
