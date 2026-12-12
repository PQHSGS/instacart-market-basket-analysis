"""Network-free HTTP tests for the Module 4D read API."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import sys

from fastapi.testclient import TestClient
import pytest

from src.module3.trend_bundle import build_document
from src.module4.hybrid.trend_reader import TrendSnapshotIntegrityError, read_verified_trend_snapshot
from src.module4.dashboard.api import create_app
from src.module4.dashboard.config import ApiConfig
from src.module4.dashboard import readers
from tests.dashboard_helpers import BASE_TIME, NAMESPACE, make_snapshot
from tests.test_dashboard_readers import ALSDatabase, Collection, Database


def _config():
    return ApiConfig("mongodb://demo-user:demo-secret@mongo.invalid:27017/d1a_test", "d1a_test", (NAMESPACE,))


def _app(database):
    return create_app(_config(), database=database)


def test_backend_configuration_requires_explicit_database_uri_and_namespace(monkeypatch):
    for key in (
        "MODULE4D_MONGODB_URI",
        "MODULE4D_MONGO_DATABASE",
        "MODULE4D_TREND_SOURCE_NAMESPACES",
    ):
        monkeypatch.delenv(key, raising=False)
    with pytest.raises(ValueError, match="MODULE4D_MONGODB_URI is required"):
        ApiConfig.from_environment()

    monkeypatch.setenv("MODULE4D_MONGODB_URI", "mongodb://demo:secret@mongo.invalid:27017/d1a_test")
    monkeypatch.setenv("MODULE4D_MONGO_DATABASE", "d1a_test")
    monkeypatch.setenv("MODULE4D_TREND_SOURCE_NAMESPACES", NAMESPACE)
    configured = ApiConfig.from_environment()
    assert configured.mongo_database == "d1a_test"
    assert NAMESPACE in configured.trend_source_namespaces
    assert "secret" not in repr(configured)

    monkeypatch.setenv("MODULE4D_MONGO_DATABASE", "other_db")
    with pytest.raises(ValueError, match="must match"):
        ApiConfig.from_environment()


def _trend_document(*, digest_valid=True, retention_seconds=0, window_end=None):
    start = BASE_TIME - timedelta(hours=2)
    end = window_end or BASE_TIME - timedelta(hours=1)
    item = {
        "window_start": start,
        "window_end": end,
        "product_id": 991,
        "purchase_count_30m": 2,
        "purchase_count_120m": 4,
        "trend_score": 0.875,
        "trend_rank": 1,
    }
    document = build_document(
        {"window_start": start, "window_end": end, "items": [item], "_row_count": 1},
        source_namespace=NAMESPACE,
        source_scope="historical_api_test",
        top_k=20,
        config_hash=hashlib.sha256(b"api trend config").hexdigest(),
        published_at=BASE_TIME,
        retention_seconds=retention_seconds,
    )
    if not digest_valid:
        document["content_sha256"] = "f" * 64
    return document


def test_trend_api_does_not_fall_back_after_newest_noncanonical_id_is_selected():
    older = _trend_document()
    newer = _trend_document(window_end=BASE_TIME - timedelta(minutes=30))
    newer["_id"] = "corrupt-newest-bundle-id"
    database = Database(trend_documents=[older, newer])

    with pytest.raises(TrendSnapshotIntegrityError):
        read_verified_trend_snapshot(
            database.trends,
            source_namespace=NAMESPACE,
            as_of_event_time=BASE_TIME,
        )

    with TestClient(_app(database)) as client:
        response = client.get(
            "/api/v1/trends",
            params={"source_namespace": NAMESPACE, "as_of_event_time": BASE_TIME.isoformat()},
        )

    assert response.status_code == 502
    assert response.json()["error"]["code"] == "invalid_source_document"


def test_health_is_liveness_only_and_does_not_touch_mongo():
    database = Database()
    with TestClient(_app(database)) as client:
        response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert database.names == []


def test_recommendation_response_has_stable_fields_and_utc_timestamps():
    _, pointer, rows, _ = make_snapshot(als_count=1, trend_count=1)
    with TestClient(_app(Database(pointer, rows))) as client:
        response = client.get("/api/v1/recommendations/71")

    assert response.status_code == 200
    body = response.json()
    assert set(body) == {
        "user_id", "serving_version", "status", "recommendation_count", "mode", "reason",
        "source", "ranking_config", "generated_at", "recommendations", "observed_at",
    }
    assert body["user_id"] == 71
    assert body["status"] == "ready"
    assert body["recommendation_count"] == 2
    assert body["recommendations"][0]["rank"] == 1
    assert any(row["from_als"] for row in body["recommendations"])
    assert any(row["from_trend"] for row in body["recommendations"])
    assert body["source"]["as_of_event_time"].endswith("Z")
    assert body["observed_at"].endswith("Z")


def test_valid_empty_hybrid_snapshot_is_http_200_with_reason():
    _, pointer, rows, _ = make_snapshot(als_count=0, trend_count=0, trend_available=False)
    with TestClient(_app(Database(pointer, rows))) as client:
        response = client.get("/api/v1/recommendations/71")
    assert response.status_code == 200
    assert response.json()["recommendations"] == []
    assert response.json()["recommendation_count"] == 0
    assert response.json()["reason"]
    assert response.json()["ranking_config"]["alpha_requested"] == 0.55


@pytest.mark.parametrize(
    "user_id,expected_status",
    [("999", 404), ("0", 422), ("bad", 422), ("9223372036854775808", 422)],
)
def test_unknown_and_invalid_users_have_explicit_envelopes(user_id, expected_status):
    with TestClient(_app(Database())) as client:
        response = client.get(f"/api/v1/recommendations/{user_id}")
    assert response.status_code == expected_status
    assert set(response.json()) == {"error"}
    assert set(response.json()["error"]) == {"code", "message", "request_id"}
    assert response.json()["error"]["request_id"]


def test_nonready_hybrid_pointer_returns_distinct_unavailable_error():
    _, pointer, rows, _ = make_snapshot()
    pointer["status"] = "publishing"
    with TestClient(_app(Database(pointer, rows))) as client:
        response = client.get("/api/v1/recommendations/71")
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "snapshot_not_ready"


def test_mongo_failure_is_503_and_redacts_uri_and_password():
    database = Database()
    database.readiness.fail_find_one = True
    with TestClient(_app(database)) as client:
        response = client.get("/api/v1/recommendations/71")
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "service_unavailable"
    body = response.text
    for secret in ("demo-secret", "private-user", "private-host", "mongodb://"):
        assert secret not in body


def test_trend_route_preserves_c5_metadata_and_scores():
    database = Database(trend_documents=[_trend_document()])
    with TestClient(_app(database)) as client:
        response = client.get(
            "/api/v1/trends",
            params={"source_namespace": NAMESPACE, "as_of_event_time": BASE_TIME.isoformat()},
        )
    assert response.status_code == 200
    body = response.json()
    assert body["available"] is True
    assert body["source_scope"] == "historical_api_test"
    assert body["content_sha256"]
    assert body["row_count"] == 1
    assert len(body["items"]) == 1
    item = body["items"][0]
    assert item["product_id"] == 991
    assert item["purchase_count_30m"] == 2
    assert item["purchase_count_120m"] == 4
    assert item["trend_score"] == 0.875
    assert item["trend_rank"] == 1
    assert item["product_name"] is None or isinstance(item["product_name"], str)
    assert database.trends.find_calls[0][0] == {
        "source_namespace": NAMESPACE,
        "window_end": {"$lte": BASE_TIME},
    }
    assert database.trends.cursors[0].sort_keys == [("window_end", -1)]
    assert database.trends.cursors[0].limit_value == 1
    assert database.trends.cursors[0].hint_value == readers.TREND_SELECTION_INDEX_NAME


def test_missing_trend_is_a_successful_explicit_unavailable_result():
    with TestClient(_app(Database())) as client:
        response = client.get(
            "/api/v1/trends",
            params={"source_namespace": NAMESPACE, "as_of_event_time": BASE_TIME.isoformat()},
        )
    assert response.status_code == 200
    assert response.json()["available"] is False
    assert response.json()["status"] == "missing"
    assert response.json()["reason"] == "no_matching_snapshot"
    assert response.json()["items"] == []


@pytest.mark.parametrize(
    "document,extra_params,expected_status,expected_reason",
    [
        (_trend_document(retention_seconds=1), {}, "expired", "snapshot_expired"),
        (
            _trend_document(),
            {"max_event_age_seconds": 0},
            "stale",
            "snapshot_event_time_stale",
        ),
    ],
)
def test_expired_and_explicitly_stale_trends_keep_c5_status_and_reason(
    document, extra_params, expected_status, expected_reason
):
    params = {"source_namespace": NAMESPACE, "as_of_event_time": BASE_TIME.isoformat(), **extra_params}
    with TestClient(_app(Database(trend_documents=[document]))) as client:
        response = client.get("/api/v1/trends", params=params)
    assert response.status_code == 200
    assert response.json()["available"] is False
    assert response.json()["status"] == expected_status
    assert response.json()["reason"] == expected_reason
    assert response.json()["items"] == []


@pytest.mark.parametrize(
    "params,code",
    [
        ({"source_namespace": "not-configured", "as_of_event_time": BASE_TIME.isoformat()}, "invalid_namespace"),
        ({"source_namespace": NAMESPACE, "as_of_event_time": "2026-10-01T12:00:00"}, "invalid_filter"),
        ({"source_namespace": NAMESPACE, "as_of_event_time": "not-a-time"}, "invalid_filter"),
        (
            {"source_namespace": NAMESPACE, "as_of_event_time": BASE_TIME.isoformat(), "max_event_age_seconds": 31_536_001},
            "invalid_request",
        ),
    ],
)
def test_trend_inputs_are_strictly_validated(params, code):
    with TestClient(_app(Database())) as client:
        response = client.get("/api/v1/trends", params=params)
    assert response.status_code == 422
    assert response.json()["error"]["code"] == code


def test_corrupted_trend_bundle_is_502_not_missing():
    with TestClient(_app(Database(trend_documents=[_trend_document(digest_valid=False)]))) as client:
        response = client.get(
            "/api/v1/trends",
            params={"source_namespace": NAMESPACE, "as_of_event_time": BASE_TIME.isoformat()},
        )
    assert response.status_code == 502
    assert response.json()["error"]["code"] == "invalid_source_document"


def test_trend_database_failure_is_503():
    database = Database()
    database.trends.fail_find = True
    with TestClient(_app(database)) as client:
        response = client.get(
            "/api/v1/trends",
            params={"source_namespace": NAMESPACE, "as_of_event_time": BASE_TIME.isoformat()},
        )
    assert response.status_code == 503


def test_missing_trend_selection_index_fails_before_query_without_disclosing_details():
    database = Database(trend_documents=[_trend_document()])
    database.trends.indexes = {"_id_": {"key": [("_id", 1)]}}
    with TestClient(_app(database)) as client:
        response = client.get(
            "/api/v1/trends",
            params={"source_namespace": NAMESPACE, "as_of_event_time": BASE_TIME.isoformat()},
        )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "trend_index_unavailable"
    assert database.trends.find_calls == []
    assert database.trends.write_calls == []
    assert "_id_" not in response.text
    assert "mongo" not in response.text.lower()


def test_trend_index_metadata_failure_is_service_unavailable_and_sanitized():
    database = Database()
    database.trends.fail_index_information = True
    with TestClient(_app(database)) as client:
        response = client.get(
            "/api/v1/trends",
            params={"source_namespace": NAMESPACE, "as_of_event_time": BASE_TIME.isoformat()},
        )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "service_unavailable"
    for secret in ("private-user", "private-host", "secret", "mongodb://"):
        assert secret not in response.text
    assert database.trends.find_calls == []


def test_unexpected_trend_validation_exception_is_not_http_200_or_leaked(monkeypatch):
    def unexpected(*_args, **_kwargs):
        raise RuntimeError("mongodb://private-user:private-password@private-host")

    monkeypatch.setattr(readers, "read_verified_trend_snapshot", unexpected)
    with TestClient(_app(Database())) as client:
        response = client.get(
            "/api/v1/trends",
            params={"source_namespace": NAMESPACE, "as_of_event_time": BASE_TIME.isoformat()},
        )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "service_unavailable"
    for secret in ("private-user", "private-password", "private-host", "mongodb://"):
        assert secret not in response.text


def test_openapi_exposes_trend_index_unavailable_response():
    schema = create_app(_config(), database=Database()).openapi()
    responses = schema["paths"]["/api/v1/trends"]["get"]["responses"]
    assert "503" in responses


def test_openapi_routes_and_no_wildcard_cors():
    with TestClient(_app(Database())) as client:
        schema = client.get("/openapi.json").json()
        health = client.get("/health")
        index = client.get("/")
    assert index.status_code == 200
    assert "Instacart Big-Data Demo Console" in index.text
    assert set(schema["paths"]) == {
        "/health",
        "/api/v1/recommendations/{user_id}",
        "/api/v1/trends",
        "/api/v1/streaming/metrics",
        "/api/v1/batch/products",
        "/api/v1/batch/departments",
        "/api/v1/analytics/orders-distribution",
        "/api/v1/evaluation/als",
        "/api/v1/evidence",
        "/api/v1/evidence/{evidence_id}",
        "/api/v1/control-room/catalog",
        "/api/v1/control-room/benchmarks",
        "/api/v1/graph/neighbors/{product_id}",
        "/api/v1/hybrid/serve/{user_id}",
        "/api/v1/control-plane",
        "/api/v1/cluster/status",
        "/api/v1/cluster/checkpoint-recovery",
        "/api/v1/stream/trigger",
        "/api/v1/stream/stress",
        "/api/v1/stream/dlq",
        "/api/v1/lakehouse/tables",
        "/api/v1/lakehouse/maintain",
        "/api/v1/benchmark/engines",
    }
    for path, item in schema["paths"].items():
        if path == "/api/v1/stream/trigger":
            assert set(item) == {"post"}
        elif path in {
            "/api/v1/benchmark/engines",
            "/api/v1/cluster/checkpoint-recovery",
            "/api/v1/lakehouse/maintain",
            "/api/v1/stream/stress",
        }:
            assert set(item) == {"get", "post"}
        else:
            assert set(item) == {"get"}
    assert "Access-Control-Allow-Origin" not in health.headers


def test_control_room_endpoints_serve_graph_hybrid_and_disabled_kafka_trigger():
    db = ALSDatabase(
        recommendations=[
            {
                "user_id": 71,
                "product_id": 501,
                "als_rank": 1,
                "als_score": 0.95,
                "model_version": "als-v42",
                "run_id": "run-42",
                "cadence_component": 0.85,
                "als_component": 0.72,
                "graph_component": 0.44,
                "global_component": 0.51,
                "ranker_model": "unified_logreg",
            }
        ],
        products=[
            {
                "_id": "graph-v42__501",
                "graph_version": "graph-v42",
                "run_id": "run-42",
                "product_id": 501,
                "product_name": "Organic Banana",
                "department": "produce",
                "pagerank": 0.9,
                "weighted_degree": 42,
                "neighbor_count": 1,
                "top_neighbors": [{"product_id": 502, "product_name": "Whole Milk", "weight": 42}],
            }
        ],
    )
    with TestClient(_app(db)) as client:
        cat = client.get("/api/v1/control-room/catalog")
        assert cat.status_code == 200
        assert cat.json()["kafka_trigger_enabled"] is False
        assert cat.json()["sample_user_ids"] == [71]

        nbrs = client.get("/api/v1/graph/neighbors/501")
        assert nbrs.status_code == 200
        assert nbrs.json()["top_neighbors"] == [{"product_id": 502, "product_name": "Whole Milk", "weight": 42}]

        hybrid = client.get("/api/v1/hybrid/serve/71")
        assert hybrid.status_code == 200
        assert hybrid.json()["items"][0]["ranker_model"] == "unified_logreg"

        trig = client.post("/api/v1/stream/trigger", json={"scenario": "feed_replay", "count": 100})
        assert trig.status_code == 503
        assert trig.json()["error"]["code"] == "stream_trigger_unavailable"

        bench_get = client.get("/api/v1/benchmark/engines")
        assert bench_get.status_code == 200
        assert bench_get.json()["memory_limit_mib"] == 2048
        assert "driver_rss_mib" in bench_get.json()["spark"]
        assert "executor_rss_mib" in bench_get.json()["spark"]

        cluster = client.get("/api/v1/cluster/status")
        assert cluster.status_code == 200
        cbody = cluster.json()
        assert "mongo" in cbody
        assert "control_plane" in cbody
        assert cbody["control_plane"]["resource_budget"]["total_cluster_cores"] == 4

        cp = client.get("/api/v1/control-plane")
        assert cp.status_code == 200
        assert cp.json()["actions"]["stream_trigger"]["class"] == "stream_mutation"

        recovery_get = client.get("/api/v1/cluster/checkpoint-recovery")
        assert recovery_get.status_code == 200
        assert recovery_get.json()["available"] is False
        assert recovery_get.json()["phase"] == "unavailable"
        assert "evidence" in recovery_get.json()

        recovery_post = client.post("/api/v1/cluster/checkpoint-recovery")
        assert recovery_post.status_code == 503
        assert recovery_post.json()["error"]["code"] == "checkpoint_recovery_unavailable"

        stress_get = client.get("/api/v1/stream/stress")
        assert stress_get.status_code == 200
        assert stress_get.json()["available"] is False
        stress_post = client.post("/api/v1/stream/stress")
        assert stress_post.status_code == 503
        assert stress_post.json()["error"]["code"] == "stress_wave_unavailable"


def test_control_room_benchmarks_normalizes_archived_asset_without_results(tmp_path):
    from pathlib import Path
    from src.module4.dashboard.evidence import read_control_room_benchmarks

    assets = tmp_path / "docs" / "assets"
    assets.mkdir(parents=True)
    src_asset = Path(__file__).resolve().parents[1] / "docs" / "assets" / "current-hardening-2026-10-03.json"
    (assets / "current-hardening-2026-10-03.json").write_text(src_asset.read_text(encoding="utf-8"), encoding="utf-8")
    loaded = read_control_room_benchmarks(tmp_path)
    arch = loaded["archived_benchmarks"]
    assert arch["join_benchmark"]["broadcast_hash"]["median_seconds"] > 0
    assert arch["partition_pruning"]["partition_filter"]["matched_rows"] > 0
    assert arch["cache_benchmark"]["cached_reuse"]["median_seconds"] > 0


def test_hybrid_serve_matches_canonical_ranker_and_reranks_from_trend_snapshot():
    from datetime import datetime, timezone
    from tests.test_dashboard_readers import Collection
    from src.module4.hybrid.config import (
        ALSRecommendation,
        HybridRankingConfig,
        ProductMetadata,
        TrendRecommendation,
        TrendSnapshot,
        VerifiedSourceContext,
    )
    from src.module4.hybrid.ranking import rank_hybrid_recommendations

    now_utc = datetime.now(timezone.utc).replace(microsecond=0)
    win_start = now_utc - timedelta(hours=2)
    win_end = now_utc - timedelta(minutes=1)
    trend_doc = build_document(
        {
            "window_start": win_start,
            "window_end": win_end,
            "items": [
                {
                    "product_id": 503,
                    "purchase_count_30m": 400,
                    "purchase_count_120m": 500,
                    "trend_score": 1.0,
                    "trend_rank": 1,
                },
                {
                    "product_id": 501,
                    "purchase_count_30m": 10,
                    "purchase_count_120m": 50,
                    "trend_score": 0.1,
                    "trend_rank": 2,
                },
            ],
            "_row_count": 2,
        },
        source_namespace=NAMESPACE,
        source_scope="historical_api_test",
        top_k=20,
        config_hash=hashlib.sha256(b"api trend config").hexdigest(),
        published_at=now_utc,
        retention_seconds=0,
    )
    db = ALSDatabase(
        recommendations=[
            {"user_id": 71, "product_id": 501, "als_rank": 1, "als_score": 0.95, "model_version": "als-v42", "run_id": "run-42", "ranker_model": "unified_logreg"},
            {"user_id": 71, "product_id": 503, "als_rank": 2, "als_score": 0.45, "model_version": "als-v42", "run_id": "run-42", "ranker_model": "unified_logreg"},
            {"user_id": 71, "product_id": 502, "als_rank": 3, "als_score": 0.15, "model_version": "als-v42", "run_id": "run-42", "ranker_model": "unified_logreg"},
        ],
        products=[
            {
                "_id": "graph-v42__501", "graph_version": "graph-v42", "run_id": "run-42",
                "product_id": 501, "product_name": "Organic Banana", "department": "produce",
                "pagerank": 0.2, "weighted_degree": 10, "neighbor_count": 1, "top_neighbors": [],
            },
            {
                "_id": "graph-v42__502", "graph_version": "graph-v42", "run_id": "run-42",
                "product_id": 502, "product_name": "Whole Milk", "department": "dairy eggs",
                "pagerank": 0.1, "weighted_degree": 5, "neighbor_count": 1, "top_neighbors": [],
            },
            {
                "_id": "graph-v42__503", "graph_version": "graph-v42", "run_id": "run-42",
                "product_id": 503, "product_name": "Sparkling Water", "department": "beverages",
                "pagerank": 0.9, "weighted_degree": 30, "neighbor_count": 1, "top_neighbors": [],
            },
        ],
    )
    db.collections["realtime_trending_windows"] = Collection([trend_doc], "realtime_trending_windows")
    with TestClient(_app(db)) as client:
        batch_only = client.get("/api/v1/hybrid/serve/71?mode=batch_only").json()
        assert batch_only["items"][0]["product_id"] == 501
        assert all(item["from_trend"] is False and item["trend_score"] == 0.0 for item in batch_only["items"])

        cat = client.get("/api/v1/control-room/catalog").json()
        assert cat["total_indexed_users"] >= 1
        assert cat["total_graph_products"] >= 3

        hybrid = client.get(f"/api/v1/hybrid/serve/71?source_namespace={NAMESPACE}&mode=hybrid").json()
        assert hybrid["trend_available"] is True
        assert hybrid["items"][0]["product_id"] == 503
        assert hybrid["items"][0]["from_trend"] is True
        assert hybrid["items"][0]["normalized_model_score"] >= 0.0

        expected = rank_hybrid_recommendations(
            71,
            [
                ALSRecommendation(user_id=71, product_id=501, als_score=0.95, als_rank=1),
                ALSRecommendation(user_id=71, product_id=503, als_score=0.45, als_rank=2),
                ALSRecommendation(user_id=71, product_id=502, als_score=0.15, als_rank=3),
            ],
            TrendSnapshot(
                available=True,
                rows=(
                    TrendRecommendation(product_id=503, trend_score=1.0, trend_rank=1, purchase_count_30m=400, purchase_count_120m=500),
                    TrendRecommendation(product_id=501, trend_score=0.1, trend_rank=2, purchase_count_30m=10, purchase_count_120m=50),
                ),
                window_start=win_start,
                window_end=win_end,
            ),
            [
                ProductMetadata(product_id=501, product_name="Organic Banana", pagerank=0.2),
                ProductMetadata(product_id=502, product_name="Whole Milk", pagerank=0.1),
                ProductMetadata(product_id=503, product_name="Sparkling Water", pagerank=0.9),
            ],
            VerifiedSourceContext(als_available=True, graph_available=True),
            config=HybridRankingConfig.from_pipeline_config(),
        )
        assert [(item["product_id"], round(item["final_score"], 6)) for item in hybrid["items"]] == [
            (rec.product_id, round(rec.final_score, 6)) for rec in expected.recommendations
        ]


def test_live_hybrid_serve_requires_ranker_model_and_tags_trend_only_items():
    from datetime import datetime, timezone
    from tests.test_dashboard_readers import Collection

    now_utc = datetime.now(timezone.utc).replace(microsecond=0)
    win_start = now_utc - timedelta(minutes=2)
    win_end = now_utc - timedelta(seconds=10)
    trend_doc = build_document(
        {
            "window_start": win_start,
            "window_end": win_end,
            "items": [
                {
                    "window_start": win_start,
                    "window_end": win_end,
                    "product_id": 599,
                    "purchase_count_30m": 300,
                    "purchase_count_120m": 320,
                    "trend_score": 1.0,
                    "trend_rank": 1,
                }
            ],
            "_row_count": 1,
        },
        source_namespace=NAMESPACE,
        source_scope="historical_api_test",
        top_k=20,
        config_hash=hashlib.sha256(b"api trend config").hexdigest(),
        published_at=now_utc,
        retention_seconds=0,
    )
    missing_ranker_db = ALSDatabase(
        recommendations=[
            {"user_id": 71, "product_id": 501, "als_rank": 1, "als_score": 0.95, "model_version": "als-v42", "run_id": "run-42"},
        ],
        products=[
            {
                "_id": "graph-v42__501", "graph_version": "graph-v42", "run_id": "run-42",
                "product_id": 501, "product_name": "Organic Banana", "department": "produce",
                "pagerank": 0.2, "weighted_degree": 10, "neighbor_count": 1, "top_neighbors": [],
            },
        ],
    )
    with TestClient(_app(missing_ranker_db)) as client:
        resp = client.get("/api/v1/hybrid/serve/71?mode=batch_only")
        assert resp.status_code == 502

    valid_db = ALSDatabase(
        recommendations=[
            {
                "user_id": 71, "product_id": 501, "als_rank": 1, "als_score": 0.95,
                "model_version": "als-v42", "run_id": "run-42", "ranker_model": "unified_logreg",
            },
        ],
        products=[
            {
                "_id": "graph-v42__501", "graph_version": "graph-v42", "run_id": "run-42",
                "product_id": 501, "product_name": "Organic Banana", "department": "produce",
                "pagerank": 0.2, "weighted_degree": 10, "neighbor_count": 1, "top_neighbors": [],
            },
            {
                "_id": "graph-v42__599", "graph_version": "graph-v42", "run_id": "run-42",
                "product_id": 599, "product_name": "Sparkling Water", "department": "beverages",
                "pagerank": 0.8, "weighted_degree": 20, "neighbor_count": 1, "top_neighbors": [],
            },
        ],
    )
    valid_db.collections["realtime_trending_windows"] = Collection([trend_doc], "realtime_trending_windows")
    with TestClient(_app(valid_db)) as client:
        resp = client.get(f"/api/v1/hybrid/serve/71?source_namespace={NAMESPACE}&mode=hybrid")
        assert resp.status_code == 200
        by_pid = {item["product_id"]: item for item in resp.json()["items"]}
        assert by_pid[501]["ranker_model"] == "unified_logreg"
        assert by_pid[599]["from_model"] is False
        assert by_pid[599]["ranker_model"] == "trending_only"


def test_engine_benchmark_returns_503_when_clean_dataset_absent(tmp_path):
    cfg = ApiConfig(
        "mongodb://demo-user:demo-secret@mongo.invalid:27017/d1a_test",
        "d1a_test",
        (NAMESPACE,),
        application_root=tmp_path,
    )
    with TestClient(create_app(cfg, database=Database())) as client:
        get_resp = client.get("/api/v1/benchmark/engines")
        assert get_resp.status_code == 200
        assert get_resp.json()["dataset_available"] is False
        assert get_resp.json()["pandas"]["status"] == "unavailable"
        assert get_resp.json()["spark"]["status"] == "unavailable"

        post_resp = client.post("/api/v1/benchmark/engines")
        assert post_resp.status_code == 503
        assert post_resp.json()["error"]["code"] == "dataset_unavailable"


def test_lifespan_closes_owned_mongo_client_once():
    class OwnedClient:
        def __init__(self):
            self.closed = 0
            self.database = Database()

        def __getitem__(self, name):
            assert name == "d1a_test"
            return self.database

        def close(self):
            self.closed += 1

    owned = OwnedClient()
    app = create_app(_config(), client_factory=lambda *args, **kwargs: owned)
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        assert owned.closed == 0
    assert owned.closed == 1


def test_api_import_and_openapi_do_not_start_spark_kafka_or_hdfs():
    import subprocess

    smoke = """
import sys
from fastapi.testclient import TestClient
from src.module4.dashboard.api import create_app
from src.module4.dashboard.config import ApiConfig

settings = ApiConfig("mongodb://127.0.0.1:27017/module4_import_smoke", "module4_import_smoke", ("smoke",))
app = create_app(settings, database=object())
with TestClient(app) as client:
    assert client.get("/openapi.json").status_code == 200
assert "pyspark" not in sys.modules
assert "src.module3.cli" not in sys.modules
assert "src.module3.streaming" not in sys.modules
"""
    result = subprocess.run(
        [sys.executable, "-c", smoke],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_hybrid_serve_weight_presets_and_invalid_weights_rejection():
    from datetime import datetime, timezone
    from tests.test_dashboard_readers import Collection

    now_utc = datetime.now(timezone.utc).replace(microsecond=0)
    trend_doc = build_document(
        {
            "window_start": now_utc - timedelta(hours=2),
            "window_end": now_utc - timedelta(minutes=1),
            "items": [
                {
                    "product_id": 503,
                    "purchase_count_30m": 400,
                    "purchase_count_120m": 500,
                    "trend_score": 1.0,
                    "trend_rank": 1,
                },
            ],
            "_row_count": 1,
        },
        source_namespace=NAMESPACE,
        source_scope="historical_api_test",
        top_k=20,
        config_hash=hashlib.sha256(b"weights test").hexdigest(),
        published_at=now_utc,
        retention_seconds=0,
    )
    db = ALSDatabase(
        recommendations=[
            {"user_id": 71, "product_id": 501, "als_rank": 1, "als_score": 0.95, "model_version": "als-v42", "run_id": "run-42", "ranker_model": "unified_logreg"},
            {"user_id": 71, "product_id": 503, "als_rank": 2, "als_score": 0.45, "model_version": "als-v42", "run_id": "run-42", "ranker_model": "unified_logreg"},
        ],
        products=[
            {"_id": "graph-v42__501", "graph_version": "graph-v42", "run_id": "run-42", "product_id": 501, "product_name": "Organic Banana", "department": "produce", "pagerank": 0.2, "weighted_degree": 10, "neighbor_count": 1, "top_neighbors": []},
            {"_id": "graph-v42__503", "graph_version": "graph-v42", "run_id": "run-42", "product_id": 503, "product_name": "Sparkling Water", "department": "beverages", "pagerank": 0.9, "weighted_degree": 30, "neighbor_count": 1, "top_neighbors": []},
        ],
    )
    db.collections["realtime_trending_windows"] = Collection([trend_doc], "realtime_trending_windows")
    with TestClient(_app(db)) as client:
        surge = client.get(
            f"/api/v1/hybrid/serve/71?source_namespace={NAMESPACE}&mode=hybrid&alpha=0.25&beta=0.15&gamma=0.60"
        )
        assert surge.status_code == 200
        body = surge.json()
        assert body["weights"] == {"model": pytest.approx(0.25), "graph": pytest.approx(0.15), "trend": pytest.approx(0.60)}
        assert body["items"][0]["product_id"] == 503

        bad = client.get(
            f"/api/v1/hybrid/serve/71?source_namespace={NAMESPACE}&mode=hybrid&alpha=0&beta=0&gamma=0"
        )
        assert bad.status_code == 422
        assert bad.json()["error"]["code"] == "invalid_weights"


@pytest.mark.parametrize("scenario,count", [("normal", 50), ("out_of_order_late", 50), ("cancellation_undo", 400), ("cancellation_undo", 401)])
def test_stream_trigger_acknowledges_quality_wave_and_aligned_cancellations(monkeypatch, scenario, count):
    import types

    sent_payloads = []

    class FakeFuture:
        def get(self, timeout=None):
            return None

    class FakeProducer:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def send(self, topic, value=None):
            sent_payloads.append((topic, value))
            return FakeFuture()

        def flush(self, timeout=None):
            return None

        def close(self):
            return None

    fake_kafka = types.ModuleType("kafka")
    fake_kafka.KafkaProducer = FakeProducer
    monkeypatch.setitem(sys.modules, "kafka", fake_kafka)

    cfg = ApiConfig(
        "mongodb://demo-user:demo-secret@mongo.invalid:27017/d1a_test",
        "d1a_test",
        (NAMESPACE,),
        kafka_bootstrap_servers="kafka:9092",
    )
    db = ALSDatabase(
        recommendations=[
            {"user_id": 71, "product_id": 501, "als_rank": 1, "als_score": 0.95, "model_version": "als-v42", "run_id": "run-42"},
        ],
        products=[
            {"_id": "graph-v42__501", "graph_version": "graph-v42", "run_id": "run-42", "product_id": 501, "product_name": "Organic Banana", "department": "produce", "aisle_id": 24, "department_id": 4, "pagerank": 0.9},
        ],
    )
    from tests.test_dashboard_readers import Collection
    db.collections["streaming_metrics"] = Collection([
        {"_id": NAMESPACE, "event_time_watermark": (datetime.now(timezone.utc) - timedelta(seconds=30)).isoformat()},
    ], "streaming_metrics")
    with TestClient(create_app(cfg, database=db)) as client:
        resp = client.post("/api/v1/stream/trigger", json={"scenario": scenario, "count": count})
        assert resp.status_code == 200
        data = resp.json()
        assert data["scenario"] == scenario
        assert data["events_sent"] == len(sent_payloads)
        if scenario == "out_of_order_late":
            assert data["late_events"] > 0
            assert data["duplicate_events"] > 0
            assert data["poison_events"] == 3
        elif scenario == "cancellation_undo":
            assert data["events_sent"] == count
            purchases = {row["order_id"]: row for _, row in sent_payloads if row["event_type"] == "purchase"}
            cancellations = [row for _, row in sent_payloads if row["event_type"] == "cancel"]
            assert len(cancellations) == (count - 2) // 2
            for cancel in cancellations:
                buy = purchases[cancel["order_id"]]
                assert cancel["event_id"] != buy["event_id"]
                assert cancel["event_time_epoch_ms"] == buy["event_time_epoch_ms"]
                assert cancel["event_time_iso"] == buy["event_time_iso"]
        else:
            assert data["events_sent"] == count
            assert len({row["order_id"] for _, row in sent_payloads}) == count
            assert all(row["add_to_cart_order"] == 1 for _, row in sent_payloads)


def test_control_room_benchmarks_projects_live_module4_summary(tmp_path):
    import json as json_mod
    from pathlib import Path
    from src.module4.dashboard.evidence import read_control_room_benchmarks

    assets = tmp_path / "docs" / "assets"
    assets.mkdir(parents=True)
    src_asset = Path(__file__).resolve().parents[1] / "docs" / "assets" / "current-hardening-2026-10-03.json"
    (assets / "current-hardening-2026-10-03.json").write_text(src_asset.read_text(encoding="utf-8"), encoding="utf-8")

    m1_dir = tmp_path / "results" / "module1" / "live"
    m1_dir.mkdir(parents=True)
    (m1_dir / "iceberg_commit.json").write_text(
        json_mod.dumps({"catalog": "lakehouse", "namespace": "instacart", "tables": {"orders": {"snapshot_id": 99}}}),
        encoding="utf-8",
    )

    m4_dir = tmp_path / "results" / "module4" / "live"
    m4_dir.mkdir(parents=True)
    (m4_dir / "performance.json").write_text(json_mod.dumps({"stages": []}), encoding="utf-8")
    summary = {
        "checkpoint": {"reused_als_model": False, "model_path": "hdfs:///instacart/models/als/als-live"},
        "als": {
            "split_summary": {"official_train_overlap": 0, "order_sets_disjoint": True},
            "ranker": {"holdout_roc_auc": 0.812, "auc_evaluation_scope": "out_of_sample_user_fold"},
            "evaluation": {"cohorts": {"all_official_train_users": {"metrics": {"unified_ranker": {"10": {"ndcg_at_k": 0.14}}}}}},
        },
    }
    (m4_dir / "summary.json").write_text(json_mod.dumps(summary), encoding="utf-8")
    loaded = read_control_room_benchmarks(tmp_path)
    assert loaded["live_lakehouse_snapshots"]["tables"]["orders"]["snapshot_id"] == 99
    assert loaded["live_module4_split"]["official_train_overlap"] == 0
    assert loaded["live_module4_split"]["order_sets_disjoint"] is True
    assert loaded["live_module4_ranker"]["auc_evaluation_scope"] == "out_of_sample_user_fold"
    assert loaded["live_module4_evaluation"]["cohorts"]["all_official_train_users"]["metrics"]["unified_ranker"]["10"]["ndcg_at_k"] == 0.14
    assert loaded["live_module4_checkpoint"]["model_path"] == "hdfs:///instacart/models/als/als-live"


def test_cold_user_hybrid_fallback_and_cluster_mutex():
    now_utc = datetime.now(timezone.utc).replace(microsecond=0)
    db = ALSDatabase(
        recommendations=[
            {
                "user_id": 71,
                "product_id": 501,
                "als_rank": 1,
                "als_score": 0.9,
                "ranker_model": "unified_logreg",
                "model_version": "als-v42",
                "run_id": "run-42",
            }
        ],
        products=[
            {
                "_id": "graph-v42__501",
                "graph_version": "graph-v42",
                "run_id": "run-42",
                "product_id": 501,
                "product_name": "Banana",
                "department": "produce",
                "neighbor_count": 1,
                "weighted_degree": 42,
                "pagerank": 0.5,
                "top_neighbors": [],
            },
            {
                "_id": "graph-v42__502",
                "graph_version": "graph-v42",
                "run_id": "run-42",
                "product_id": 502,
                "product_name": "Whole Milk",
                "department": "dairy eggs",
                "neighbor_count": 1,
                "weighted_degree": 30,
                "pagerank": 0.9,
                "top_neighbors": [],
            },
        ],
    )
    trend_doc = build_document(
        {
            "window_start": now_utc - timedelta(seconds=120),
            "window_end": now_utc,
            "items": [
                {
                    "product_id": 502,
                    "purchase_count_30m": 15,
                    "purchase_count_120m": 20,
                    "trend_score": 1.0,
                    "trend_rank": 1,
                }
            ],
            "_row_count": 1,
        },
        source_namespace=NAMESPACE,
        source_scope="historical_api_test",
        top_k=20,
        config_hash=hashlib.sha256(b"cold user test").hexdigest(),
        published_at=now_utc,
        retention_seconds=0,
    )
    db.collections["realtime_trending_windows"] = Collection([trend_doc], "realtime_trending_windows")
    with TestClient(_app(db)) as client:
        cold = client.get(f"/api/v1/hybrid/serve/999999?source_namespace={NAMESPACE}&mode=hybrid")
        assert cold.status_code == 200
        assert cold.json()["mode"] == "cold_user_trend_only"
        assert cold.json()["items"][0]["product_id"] == 502

        batch_missing = client.get(f"/api/v1/hybrid/serve/999999?source_namespace={NAMESPACE}&mode=batch_only")
        assert batch_missing.status_code == 404

        client.app.state.checkpoint_recovery_runner._state["running"] = True
        try:
            conflict = client.post("/api/v1/benchmark/engines")
            assert conflict.status_code == 409
            body = conflict.json()["error"]
            assert body["code"] == "cluster_exclusive_conflict"
            assert "shared Spark cluster" in body["message"]
        finally:
            client.app.state.checkpoint_recovery_runner._state["running"] = False


@pytest.mark.parametrize("first_action,second_route", [
    ("engine", "/api/v1/cluster/checkpoint-recovery"),
    ("engine", "/api/v1/stream/stress"),
    ("stress", "/api/v1/cluster/checkpoint-recovery"),
    ("stress", "/api/v1/benchmark/engines"),
    ("stress", "/api/v1/stream/trigger"),
    ("recovery", "/api/v1/stream/stress"),
])
def test_exclusive_action_admission_is_atomic_across_concurrent_requests(monkeypatch, first_action, second_route):
    from concurrent.futures import ThreadPoolExecutor
    from dataclasses import replace
    import threading

    entered = threading.Event()
    second_waiting = threading.Event()
    release = threading.Event()
    mutex = threading.Lock()

    class ObservedMutex:
        def __enter__(self):
            if entered.is_set():
                second_waiting.set()
            mutex.acquire()

        def __exit__(self, *exc):
            mutex.release()

    with TestClient(_app(ALSDatabase())) as client:
        state = client.app.state
        state.api_config = replace(state.api_config, kafka_bootstrap_servers="broker:9092")
        state.exclusive_launch_lock = ObservedMutex()
        runner, first_route = {
            "engine": (state.engine_benchmark_runner, "/api/v1/benchmark/engines"),
            "stress": (state.stress_wave_runner, "/api/v1/stream/stress"),
            "recovery": (state.checkpoint_recovery_runner, "/api/v1/cluster/checkpoint-recovery"),
        }[first_action]

        def set_running(value):
            if first_action == "engine":
                runner._running = value
            elif first_action == "stress":
                runner._state.running = value
            else:
                runner._state["running"] = value

        def delayed_start():
            entered.set()
            assert release.wait(5)
            with runner._lock:
                set_running(True)
            return runner.snapshot()

        monkeypatch.setattr(runner, "start", delayed_start)
        monkeypatch.setattr(state.checkpoint_recovery_runner, "is_available", lambda: True)
        monkeypatch.setattr(state.stress_wave_runner, "is_available", lambda: True)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(client.post, first_route)
            try:
                assert entered.wait(5)
                second = pool.submit(client.post, second_route, json={"scenario": "normal", "count": 50})
                assert second_waiting.wait(5)
            finally:
                release.set()
            assert first.result(timeout=5).status_code == 200
            response = second.result(timeout=5)
            assert response.status_code == 409
            assert response.json()["error"]["code"] == "cluster_exclusive_conflict"
        set_running(False)


def test_live_serving_does_not_classify_missing_batch_sources_as_a_cold_shopper():
    with TestClient(_app(Database())) as client:
        response = client.get("/api/v1/hybrid/serve/71")
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "snapshot_not_ready"


@pytest.mark.parametrize("watermark,code", [
    (None, "watermark_not_ready"),
    ("1970-01-01T00:00:00Z", "watermark_not_ready"),
    ("2099-01-01T00:00:00Z", "event_clock_conflict"),
])
def test_late_scenario_requires_a_usable_watermark_before_kafka_send(monkeypatch, watermark, code):
    from dataclasses import replace
    from unittest.mock import Mock
    import kafka

    producer = Mock()
    monkeypatch.setattr(kafka, "KafkaProducer", producer)
    db = ALSDatabase()
    db.collections["streaming_metrics"] = Collection([
        {"_id": NAMESPACE, "event_time_watermark": watermark},
    ], "streaming_metrics")
    with TestClient(create_app(replace(_config(), kafka_bootstrap_servers="broker:9092"), database=db)) as client:
        response = client.post("/api/v1/stream/trigger", json={"scenario": "out_of_order_late", "count": 50})
    assert response.status_code == 409
    assert response.json()["error"]["code"] == code
    producer.assert_not_called()
