"""Stable JSON response and error schemas for the Module 4D API."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, StrictBool, StrictInt, StrictStr


class StrictResponse(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class ErrorDetail(StrictResponse):
    code: StrictStr
    message: StrictStr
    request_id: StrictStr


class ErrorEnvelope(StrictResponse):
    error: ErrorDetail


class HealthResponse(StrictResponse):
    status: Literal["ok"]


class StreamingMetricsResponse(StrictResponse):
    available: StrictBool
    source_namespace: StrictStr
    metrics: dict[str, Any] | None
    observed_at: datetime


class RankingConfigResponse(StrictResponse):
    algorithm_version: StrictStr
    alpha_requested: FiniteFloat | None = Field(default=None, ge=0, le=1)
    beta_requested: FiniteFloat | None = Field(default=None, ge=0, le=1)
    gamma_requested: FiniteFloat | None = Field(default=None, ge=0, le=1)
    alpha_effective: FiniteFloat | None = Field(default=None, ge=0, le=1)
    beta_effective: FiniteFloat | None = Field(default=None, ge=0, le=1)
    gamma_effective: FiniteFloat | None = Field(default=None, ge=0, le=1)
    als_top_n: StrictInt = Field(ge=1, le=20)
    trend_top_m: StrictInt = Field(ge=1, le=20)
    output_top_k: StrictInt = Field(ge=1, le=20)
    epsilon: FiniteFloat = Field(gt=0)
    ranking_config_sha256: StrictStr


class RecommendationItem(StrictResponse):
    product_id: StrictInt = Field(gt=0)
    product_name: StrictStr = Field(max_length=4096)
    rank: StrictInt = Field(ge=1, le=20)
    from_als: StrictBool
    from_trend: StrictBool
    als_score: FiniteFloat | None
    trend_score: FiniteFloat | None
    pagerank_score: FiniteFloat | None = Field(default=None, ge=0)
    normalized_als_score: FiniteFloat = Field(ge=0, le=1)
    normalized_pagerank_score: FiniteFloat = Field(default=0.0, ge=0, le=1)
    normalized_trend_score: FiniteFloat = Field(ge=0, le=1)
    final_score: FiniteFloat = Field(ge=0, le=1)


class HybridSourceResponse(StrictResponse):
    source_run_id: StrictStr
    model_version: StrictStr
    graph_version: StrictStr
    trend_source_namespace: StrictStr
    trend_source_scope: StrictStr | None
    trend_window_start: datetime | None
    trend_window_end: datetime | None
    trend_content_sha256: StrictStr | None
    as_of_event_time: datetime
    input_content_sha256: StrictStr
    pointer_updated_at: datetime


class RecommendationResponse(StrictResponse):
    user_id: StrictInt = Field(gt=0)
    serving_version: StrictStr
    status: Literal["ready"]
    recommendation_count: StrictInt = Field(ge=0, le=20)
    mode: StrictStr
    reason: StrictStr | None
    source: HybridSourceResponse
    ranking_config: RankingConfigResponse
    generated_at: datetime | None
    recommendations: list[RecommendationItem] = Field(max_length=20)
    observed_at: datetime


class TrendItem(StrictResponse):
    product_id: StrictInt = Field(gt=0)
    product_name: StrictStr | None = Field(default=None, max_length=512)
    purchase_count_30m: StrictInt = Field(default=0, ge=0)
    purchase_count_120m: StrictInt = Field(default=0, ge=0)
    trend_score: FiniteFloat = Field(ge=0, le=1)
    trend_rank: StrictInt = Field(ge=1, le=20)


class TrendResponse(StrictResponse):
    available: StrictBool
    status: Literal["available", "missing", "expired", "stale"]
    reason: StrictStr | None
    source_namespace: StrictStr
    source_scope: StrictStr | None
    window_start: datetime | None
    window_end: datetime | None
    published_at: datetime | None
    expires_at: datetime | None
    schema_version: StrictInt | None
    config_hash: StrictStr | None
    content_sha256: StrictStr | None
    row_count: StrictInt = Field(ge=0, le=20)
    items: list[TrendItem] = Field(max_length=20)
    observed_at: datetime


class BatchProductItem(StrictResponse):
    product_id: StrictInt = Field(gt=0)
    purchase_count: StrictInt = Field(gt=0)
    unique_users: StrictInt = Field(gt=0)
    reorder_count: StrictInt = Field(ge=0)
    reorder_rate: FiniteFloat = Field(ge=0, le=1)
    run_id: StrictStr
    last_batch_time: datetime


class BatchDepartmentItem(StrictResponse):
    department_id: StrictInt = Field(ge=1, le=21)
    purchase_count: StrictInt = Field(gt=0)
    unique_users: StrictInt = Field(gt=0)
    reorder_rate: FiniteFloat = Field(ge=0, le=1)
    run_id: StrictStr
    last_batch_time: datetime


class BatchSource(StrictResponse):
    collection: StrictStr
    scope: Literal["prior-only item purchases"]
    run_id: StrictStr | None
    last_batch_time: datetime | None
    atomic_with_other_collections: Literal[False]


class BatchProductsResponse(StrictResponse):
    order: Literal["purchase_count", "reorder_rate"]
    items: list[BatchProductItem] = Field(max_length=50)
    source: BatchSource
    metric_definition: dict[str, StrictStr]
    observed_at: datetime


class BatchDepartmentsResponse(StrictResponse):
    items: list[BatchDepartmentItem] = Field(max_length=21)
    source: BatchSource
    metric_definition: dict[str, StrictStr]
    observed_at: datetime


class EvidenceRegistryItem(StrictResponse):
    evidence_id: StrictStr
    title: StrictStr
    kind: StrictStr
    classification: StrictStr
    source_label: StrictStr
    available: StrictBool
    status: Literal["available", "missing", "invalid"]
    sha256: StrictStr | None


class EvidenceRegistryResponse(StrictResponse):
    items: list[EvidenceRegistryItem] = Field(max_length=20)
    observed_at: datetime


class EvidenceProvenance(StrictResponse):
    artifact_key: StrictStr
    source_label: StrictStr
    classification: StrictStr
    archived: StrictBool
    sha256: StrictStr


class EvidenceResponse(StrictResponse):
    evidence_id: StrictStr
    title: StrictStr
    kind: StrictStr
    provenance: EvidenceProvenance
    data: dict[str, Any]
    observed_at: datetime


class OrderDayBin(StrictResponse):
    order_dow: StrictInt = Field(ge=0, le=6)
    order_count: StrictInt = Field(ge=0)


class OrderHourBin(StrictResponse):
    order_hour_of_day: StrictInt = Field(ge=0, le=23)
    order_count: StrictInt = Field(ge=0)


class OrdersDistributionResponse(StrictResponse):
    scope: Literal["all orders"]
    measure: Literal["order count, not item-level prior purchases"]
    total_orders: StrictInt = Field(gt=0)
    orders_by_day_of_week: list[OrderDayBin] = Field(min_length=7, max_length=7)
    orders_by_hour: list[OrderHourBin] = Field(min_length=24, max_length=24)
    provenance: EvidenceProvenance
    observed_at: datetime


class EvaluationMetric(StrictResponse):
    k: StrictInt = Field(ge=1, le=100)
    status: Literal["evaluated"]
    precision_at_k: FiniteFloat = Field(ge=0, le=1)
    recall_at_k: FiniteFloat = Field(ge=0, le=1)
    map_at_k: FiniteFloat = Field(ge=0, le=1)
    ndcg_at_k: FiniteFloat = Field(ge=0, le=1)
    evaluated_users: StrictInt = Field(gt=0)
    user_coverage: FiniteFloat | None
    catalog_coverage_rate: FiniteFloat | None
    catalog_coverage: StrictInt | None = None
    users_with_no_recommendations: StrictInt | None = None


class EvaluationCohort(StrictResponse):
    definition: StrictStr | None
    users: StrictInt = Field(gt=0)
    metrics: dict[str, dict[str, EvaluationMetric]]


class AlsEvaluationResponse(StrictResponse):
    evidence_id: StrictStr
    title: StrictStr
    provenance: EvidenceProvenance
    algorithm_scope: Literal["ALS and recorded baselines"]
    evaluation_method: dict[str, StrictStr]
    ks: list[StrictInt] = Field(min_length=3, max_length=3)
    cohorts: dict[str, EvaluationCohort]
    history_subgroups: dict[str, EvaluationCohort]
    als_vs_baseline_deltas: dict[str, dict[str, dict[str, dict[str, FiniteFloat]]]]
    official_test_truth_available: StrictBool
    truth_summary: dict[str, StrictInt]
    observed_at: datetime


class GraphNeighborItem(StrictResponse):
    product_id: StrictInt = Field(gt=0)
    product_name: StrictStr = Field(max_length=512)
    weight: StrictInt = Field(ge=1)


class GraphNeighborsResponse(StrictResponse):
    product_id: StrictInt = Field(gt=0)
    product_name: StrictStr = Field(max_length=512)
    aisle: StrictStr | None = None
    department: StrictStr | None = None
    pagerank: FiniteFloat = Field(ge=0)
    weighted_degree: StrictInt = Field(ge=0)
    neighbor_count: StrictInt = Field(ge=0)
    top_neighbors: list[GraphNeighborItem]
    query_latency_ms: FiniteFloat = Field(default=0.0, ge=0)
    observed_at: datetime


class ControlRoomCatalogResponse(StrictResponse):
    demo: dict[str, dict[str, Any]]
    sample_user_ids: list[StrictInt]
    total_indexed_users: StrictInt = Field(default=0, ge=0)
    total_graph_products: StrictInt = Field(default=0, ge=0)
    trend_namespaces: list[StrictStr]
    active_model_version: StrictStr | None
    active_graph_version: StrictStr | None
    kafka_trigger_enabled: StrictBool
    spark_master_ui_url: StrictStr | None = None
    observed_at: datetime


class HybridServeItem(StrictResponse):
    rank: StrictInt = Field(ge=1, le=20)
    product_id: StrictInt = Field(gt=0)
    product_name: StrictStr = Field(max_length=512)
    department: StrictStr | None = None
    from_model: StrictBool
    from_trend: StrictBool
    ranker_model: StrictStr
    final_score: FiniteFloat = Field(ge=0)
    normalized_model_score: FiniteFloat = Field(default=0.0, ge=0)
    trend_score: FiniteFloat = Field(ge=0)
    pagerank_norm: FiniteFloat = Field(ge=0)


class HybridServeResponse(StrictResponse):
    user_id: StrictInt = Field(gt=0)
    mode: StrictStr = "hybrid"
    model_version: StrictStr | None
    graph_version: StrictStr | None
    source_namespace: StrictStr
    trend_available: StrictBool
    trend_window_end: datetime | None
    query_latency_ms: FiniteFloat = Field(default=0.0, ge=0)
    index_used: StrictStr = "IXSCAN uq_model_user_rank"
    weights: dict[str, FiniteFloat]
    items: list[HybridServeItem]
    observed_at: datetime


class StreamTriggerRequest(StrictResponse):
    scenario: Literal["normal", "peak_hour_rush", "out_of_order_late", "cancellation_undo", "feed_replay"] = "peak_hour_rush"
    count: StrictInt = Field(default=600, ge=50, le=3000)
    focus_product_id: StrictInt | None = Field(default=None, gt=0)


class StreamTriggerResponse(StrictResponse):
    status: Literal["dispatched"]
    scenario: StrictStr
    topic: StrictStr
    events_sent: StrictInt = Field(ge=1)
    base_events: StrictInt = Field(ge=0)
    late_events: StrictInt = Field(ge=0)
    within_watermark_events: StrictInt = Field(ge=0)
    beyond_watermark_events: StrictInt = Field(ge=0)
    duplicate_events: StrictInt = Field(ge=0)
    poison_events: StrictInt = Field(default=0, ge=0)
    dispatched_at: datetime


class ControlPlaneActionStatus(StrictResponse):
    key: StrictStr
    label: StrictStr
    class_: StrictStr = Field(alias='class')
    state: StrictStr
    reason: StrictStr | None = None

    model_config = ConfigDict(extra='forbid', allow_inf_nan=False, populate_by_name=True)


class ControlPlaneResponse(StrictResponse):
    profile: StrictStr | None = None
    note: StrictStr | None = None
    resource_budget: dict[str, Any]
    active_exclusive_action: StrictStr | None = None
    actions: dict[str, dict[str, Any]]
    observed_at: datetime


class ClusterStatusResponse(StrictResponse):
    spark: dict[str, Any]
    kafka: dict[str, Any]
    mongo: dict[str, Any]
    control_plane: dict[str, Any] | None = None
    observed_at: datetime


class ControlRoomBenchmarksResponse(StrictResponse):
    artifacts: dict[str, Any]
    observed_at: datetime


class BenchmarkEngineStatus(StrictResponse):
    status: Literal["idle", "queued", "running", "crashed", "completed", "unavailable"]
    elapsed_seconds: FiniteFloat = Field(ge=0)
    jvm_startup_seconds: FiniteFloat | None = Field(default=None, ge=0)
    query_seconds: FiniteFloat | None = Field(default=None, ge=0)
    current_rss_mib: FiniteFloat | None = Field(default=None, ge=0)
    peak_rss_mib: FiniteFloat | None = Field(default=None, ge=0)
    driver_rss_mib: FiniteFloat | None = None
    executor_rss_mib: FiniteFloat | None = None
    exit_code: StrictInt | None
    summary: StrictStr | None
    logs: list[StrictStr]
    result: dict[str, StrictInt] | None = None


class EngineBenchmarkResponse(StrictResponse):
    running: StrictBool
    dataset_available: StrictBool
    memory_limit_mib: StrictInt = Field(gt=0)
    timeout_seconds: StrictInt = Field(gt=0)
    execution: Literal["sequential"]
    memory_enforcement: Literal["sampled_rss"]
    measurement_scope: StrictStr
    results_reconciled: StrictBool | None
    stream_control: Literal["unchanged", "pausing", "paused", "resumed", "resume_failed"]
    lifecycle_error: StrictStr | None
    spark_master: StrictStr
    workload: StrictStr
    pandas: BenchmarkEngineStatus
    spark: BenchmarkEngineStatus
    control_plane: dict[str, Any] | None = None
    observed_at: datetime


class CheckpointRecoveryResponse(StrictResponse):
    available: StrictBool
    running: StrictBool
    phase: Literal["idle", "seeding", "stopping", "buffering", "restarting", "reconciling", "completed", "failed", "unavailable"]
    progress_pct: StrictInt = Field(ge=0, le=100)
    target_container: StrictStr
    elapsed_seconds: FiniteFloat = Field(ge=0)
    buffered_events: StrictInt = Field(ge=0)
    logs: list[StrictStr]
    evidence: dict[str, Any] = Field(default_factory=dict)
    control_plane: dict[str, Any] | None = None
    observed_at: datetime


class StressWaveResponse(StrictResponse):
    available: StrictBool
    running: StrictBool
    phase: Literal["idle", "emitting", "draining", "completed", "timed_out", "failed", "unavailable"]
    progress_pct: StrictInt = Field(ge=0, le=100)
    elapsed_seconds: FiniteFloat = Field(ge=0)
    target_events: StrictInt = Field(ge=1)
    requested_rate_ev_s: StrictInt = Field(ge=1)
    events_sent: StrictInt = Field(ge=0)
    base_events_sent: StrictInt = Field(ge=0)
    duplicate_events_sent: StrictInt = Field(ge=0)
    poison_events_sent: StrictInt = Field(ge=0)
    emit_rate_ev_s: FiniteFloat = Field(ge=0)
    peak_kafka_lag: StrictInt = Field(ge=0)
    current_kafka_lag: StrictInt | None = Field(default=None, ge=0)
    rocksdb_peak_rows: StrictInt = Field(ge=0)
    rocksdb_evicted_rows: StrictInt = Field(ge=0)
    batches_observed: StrictInt = Field(ge=0)
    logs: list[StrictStr]
    error: StrictStr | None = None
    observed_at: datetime


class DlqRecord(StrictResponse):
    topic: StrictStr
    partition: StrictInt = Field(ge=0)
    offset: StrictInt = Field(ge=0)
    reason: StrictStr
    payload: StrictStr
    quarantined_at_utc: StrictStr | None = None


class DlqInspectResponse(StrictResponse):
    dlq_topic: StrictStr
    total_messages: StrictInt = Field(ge=0)
    records: list[DlqRecord]
    observed_at: datetime


class LakehouseTableStatus(StrictResponse):
    table: StrictStr
    exists: StrictBool
    current_snapshot_id: StrictInt | None
    total_records: StrictInt = Field(ge=0)
    total_data_files: StrictInt = Field(ge=0)
    snapshots: list[dict[str, Any]]


class LakehouseTablesResponse(StrictResponse):
    catalog: StrictStr
    namespace: StrictStr
    live_webhdfs: StrictBool
    tables: list[LakehouseTableStatus]
    observed_at: datetime


class LakehouseMaintainResponse(StrictResponse):
    available: StrictBool
    running: StrictBool
    status: Literal["idle", "running", "completed", "failed", "unavailable"]
    elapsed_seconds: FiniteFloat = Field(ge=0)
    last_sync: dict[str, Any] | None = None
    last_compact: dict[str, Any] | None = None
    logs: list[StrictStr]
    control_plane: dict[str, Any] | None = None
    observed_at: datetime
