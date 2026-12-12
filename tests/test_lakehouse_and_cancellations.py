"""Unit and Spark tests for signed cancellations, DLQ event_type, Iceberg live_events & ablation."""

from __future__ import annotations

from datetime import datetime, timezone
import json

import pytest

from src.module3.config import Config as StreamConfig
from src.module4.hybrid.config import load_ablation_weights


def test_load_ablation_weights_loads_five_valid_arms():
    arms = load_ablation_weights()
    assert len(arms) == 5
    labels = [a["label"] for a in arms]
    assert labels == ["pure_model", "model_graph", "balanced_default", "trend_heavy", "pure_trend"]
    for a in arms:
        assert abs(a["alpha"] + a["beta"] + a["gamma"] - 1.0) < 1e-9


def test_signed_cancellations_floor_counts_and_preserve_distinct_event_ids(tmp_path):
    pytest.importorskip("pyspark")
    from pyspark.sql import functions as F
    from src.common.spark import build_session
    from src.module3.parse import parse_json_records
    from src.module3.trending import build_window_counts

    cfg = StreamConfig(
        root=tmp_path.as_uri(),
        master="local[1]",
        shuffle_partitions=2,
        window_short="30 seconds",
        window_long="120 seconds",
        slide="10 seconds",
        watermark="30 seconds",
    )
    spark = build_session(cfg, app_name="test-signed-cancel")
    try:
        t_ms = int(datetime(2026, 5, 1, 12, 0, 5, tzinfo=timezone.utc).timestamp() * 1000)
        t_iso = "2026-05-01T12:00:05.000000"
        base = {
            "order_id": 1001,
            "user_id": 7,
            "product_id": 50,
            "add_to_cart_order": 1,
            "reordered": True,
            "aisle_id": 24,
            "department_id": 4,
            "order_dow": 4,
            "order_hour_of_day": 12,
            "event_time_epoch_ms": t_ms,
            "event_time_iso": t_iso,
            "ingestion_time_epoch_ms": t_ms + 100,
        }
        payloads = [
            (json.dumps({**base, "event_id": "e1", "event_type": "purchase"}),),
            (json.dumps({**base, "event_id": "e2", "order_id": 1002, "event_type": "purchase"}),),
            (json.dumps({**base, "event_id": "e1-cancel", "event_type": "cancel"}),),
            (json.dumps({**base, "event_id": "e-bad", "event_type": "invalid_action"}),),
        ]
        raw = spark.createDataFrame(payloads, "json_str string")
        cases = [
            ("valid", json.dumps({**base, "event_id": "valid", "event_type": "purchase"})),
            ("invalid_action", json.dumps({**base, "event_id": "bad-action", "event_type": "refund"})),
            ("integer_boolean", json.dumps({**base, "event_id": "bad-bool", "reordered": 1})),
            ("int_overflow", json.dumps({**base, "event_id": "bad-int", "aisle_id": 2**40})),
            ("long_overflow", json.dumps({**base, "event_id": "bad-long", "user_id": 2**70})),
        ]
        validated = parse_json_records(spark.createDataFrame(cases, "case_name string, json_str string"))
        assert {row.case_name: row.is_valid for row in validated.select("case_name", "is_valid").collect()} == {
            name: name == "valid" for name, _ in cases
        }
        parsed = parse_json_records(raw).cache()
        try:
            invalid = parsed.where(~F.col("is_valid")).collect()
            assert [r.event_id for r in invalid] == ["e-bad"]
            assert invalid[0].invalid_reason == "event_type"

            counts = build_window_counts(parsed.where(F.col("is_valid")), cfg).collect()
            assert len(counts) > 0
            assert all(row.purchase_count_120m == 1 for row in counts)
            earliest_window = min(counts, key=lambda r: r.window_end)
            assert earliest_window.purchase_count_30m == 1

            # Cancelling more than purchased floors safely at 0.
            extra_cancel = spark.createDataFrame(
                [(json.dumps({**base, "event_id": "e2-cancel", "order_id": 1002, "event_type": "cancel"}),),
                 (json.dumps({**base, "event_id": "e3-cancel", "order_id": 1003, "event_type": "cancel"}),)],
                "json_str string",
            )
            combined = parsed.where(F.col("is_valid")).drop("raw_payload", "invalid_reason", "is_valid").unionByName(
                parse_json_records(extra_cancel).where(F.col("is_valid")).drop("raw_payload", "invalid_reason", "is_valid")
            )
            zero_counts = build_window_counts(combined, cfg).collect()
            assert all(row.purchase_count_30m == 0 and row.purchase_count_120m == 0 for row in zero_counts)
        finally:
            parsed.unpersist(blocking=False)
    finally:
        spark.stop()


def test_iceberg_live_events_acid_merge_and_compaction(tmp_path):
    pytest.importorskip("pyspark")
    from src.common.spark import build_session, iceberg_table_name, read_iceberg_snapshots
    from src.module3.lakehouse_sink import compact_live_events, ensure_live_events_table, merge_live_events

    cfg = StreamConfig(root=tmp_path.as_uri(), master="local[1]", shuffle_partitions=2)
    spark = build_session(cfg, app_name="test-iceberg-live-events")
    try:
        fqn = iceberg_table_name("live_events")
        ensure_live_events_table(spark, fqn)
        # Write 3 separate small append commits to generate >=3 data files.
        for idx in (1, 2, 3):
            spark.sql(
                f"""
                INSERT INTO {fqn} VALUES
                ('evt-{idx}', {100 + idx}, 7, 50, 'purchase', true, 24, 4, 1700000000000, TIMESTAMP '2026-05-01 12:00:0{idx}')
                """
            )
        assert spark.table(fqn).count() == 3

        schema = spark.table(fqn).schema
        purchases = [row.asDict() for row in spark.table(fqn).orderBy("order_id").collect()]
        cancel = {**purchases[1], "event_id": "cancel-102", "event_type": "cancel"}
        early_cancel = {**cancel, "event_id": "cancel-104", "order_id": 104}
        merge_live_events(spark, fqn, spark.createDataFrame([purchases[1], cancel, early_cancel], schema))
        # A cancellation arriving before its purchase must remain terminal.
        late_purchase = {**early_cancel, "event_id": "late-104", "event_type": "purchase"}
        merge_live_events(spark, fqn, spark.createDataFrame([late_purchase, *purchases], schema))
        merge_live_events(spark, fqn, spark.createDataFrame([cancel, early_cancel], schema))
        assert spark.table(fqn).count() == 4
        active = spark.table(fqn).where("event_type = 'purchase'").orderBy("order_id")
        assert [row.order_id for row in active.collect()] == [101, 103]
        assert spark.table(fqn).where("event_type = 'cancel'").count() == 2

        # S3: rewrite_data_files + expire_snapshots reduces data file count cleanly.
        report = compact_live_events(spark, min_input_files=2, retain_last=2, table_fqn=fqn)
        assert report["before_records"] == 4
        assert report["after_records"] == 4
        assert report["after_data_files"] <= report["before_data_files"]
        assert report["snapshots_after"] <= 2
        assert len(read_iceberg_snapshots(spark, fqn, limit=10)) <= 2
    finally:
        spark.stop()
