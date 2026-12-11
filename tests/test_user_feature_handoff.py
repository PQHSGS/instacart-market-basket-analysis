"""Exercise the actual Module 2 prior-only feature producer and Iceberg roundtrip."""

import pytest

pytest.importorskip("pyspark")
from src.common.spark import build_session
from src.module2.analytics import metrics, tag_features
from src.module2.config import Config


def test_module2_features_roundtrip_without_train_leakage(tmp_path):
    config = Config(root=tmp_path.as_uri(), master="local[1]", shuffle_partitions=2)
    spark = build_session(config, app_name="feature-handoff")
    try:
        orders = spark.createDataFrame([(1, 7, "prior", 1, 0, 8, 0.0), (2, 7, "train", 2, 1, 9, 7.0)],
                                      "order_id int, user_id int, eval_set string, order_number int, order_dow int, "
                                      "order_hour_of_day int, days_since_prior_order double")
        prior = spark.createDataFrame([(1, 10, False), (1, 11, True)], "order_id int, product_id int, reordered boolean")
        train = spark.createDataFrame([(2, 99, False)], "order_id int, product_id int, reordered boolean")
        products = spark.createDataFrame([(10, 1), (11, 1), (99, 2)], "product_id int, department_id int")
        _, _, _, features = metrics({"orders": orders, "prior": prior, "train": train, "products": products})
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.catalog}.{config.namespace}")
        tag_features(features, "producer-run", "2026-10-18T12:00:00+00:00").writeTo(
            config.features()
        ).using("iceberg").createOrReplace()
        rows = spark.table(config.features()).where("user_id = 7").collect()
        assert len(rows) == 1
        row = rows[0]
        assert row.module2_run_id == "producer-run"
        assert row.feature_scope == "prior_only"
        assert row.purchase_count == 2
        assert row.order_count == 1
        assert row.reorder_rate == 0.5
    finally:
        spark.stop()
