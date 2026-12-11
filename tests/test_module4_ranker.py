"""Unified Stage-1 + Stage-2 Vectorized MLlib Ranker tests on bounded Spark fixtures."""

# ruff: noqa: E402 -- imports intentionally follow the optional Spark guard.

import pytest

pyspark = pytest.importorskip("pyspark")

from src.module4.als import ALSParams, fit_model
from src.module4.config import Config, session
from src.module4.data import build_prior_interactions, enrich_prior
from src.module4.graph import build_edges, build_metrics, build_vertices
from src.module4.ranker import RankerConfig, fit_and_score_unified_ranker
from src.module4.split import make_internal_holdout


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    runtime = session(Config(root=tmp_path_factory.mktemp("lakehouse").as_uri(), master="local[2]", shuffle_partitions=2))
    runtime.sparkContext.setLogLevel("WARN")
    yield runtime
    runtime.stop()


def test_unified_ranker_trains_logreg_on_prior_holdout_and_scores_with_attributions(spark, monkeypatch, tmp_path):
    orders = []
    prior = []
    train = []
    products = [(p, f"Product {p}", 1, 1) for p in range(1, 13)]
    for user in range(1, 9):
        for seq in range(1, 5):
            order_id = user * 100 + seq
            eval_set = "prior" if seq < 4 else "train"
            orders.append((order_id, user, eval_set, seq))
            chosen = [1, 2, (user % 5) + 3, ((user + seq) % 5) + 6]
            target = prior if eval_set == "prior" else train
            for cart, pid in enumerate(chosen, start=1):
                target.append((order_id, pid, cart, seq > 1))

    tables = {
        "orders": spark.createDataFrame(orders, "order_id int, user_id int, eval_set string, order_number int"),
        "prior": spark.createDataFrame(prior, "order_id int, product_id int, add_to_cart_order int, reordered boolean"),
        "train": spark.createDataFrame(train, "order_id int, product_id int, add_to_cart_order int, reordered boolean"),
        "products": spark.createDataFrame(products, "product_id int, product_name string, aisle_id int, department_id int"),
    }
    full_prior = enrich_prior(tables).cache()
    split = make_internal_holdout(full_prior)
    interactions = build_prior_interactions(full_prior).cache()
    params = ALSParams(rank=4, max_iter=3, reg_param=0.1, alpha=10.0, strength_col="strength_log")
    als_model = fit_model(interactions, params, seed=42, blocks=2)
    edges = build_edges(full_prior, min_edge_weight=2).cache()
    vertices = build_vertices(full_prior, tables["products"]).cache()
    gmetrics = build_metrics(vertices, edges, 0.15, 5).cache()
    users = full_prior.select("user_id").distinct().cache()
    user_features = spark.createDataFrame(
        [(u, 3.0 + (u % 3), 0.65) for u in range(1, 9)],
        "user_id int, avg_basket_size double, reorder_rate double",
    )
    from src.module4 import ranker

    assemble = ranker._assemble_stage1_features
    expected_edges = {tuple(row) for row in build_edges(split["training"], min_edge_weight=2).collect()}
    feature_calls = []

    def check_graph_scope(**kwargs):
        if not feature_calls:
            assert kwargs["graph_edges"] is not edges
            assert {tuple(row) for row in kwargs["graph_edges"].collect()} == expected_edges
        else:
            assert kwargs["graph_edges"] is edges
        feature_calls.append(True)
        return assemble(**kwargs)

    monkeypatch.setattr(ranker, "_assemble_stage1_features", check_graph_scope)
    try:
        out = fit_and_score_unified_ranker(
            spark=spark,
            tables=tables,
            full_prior=full_prior,
            split=split,
            selected_als=params,
            final_als_model=als_model,
            model_path=(tmp_path / "ranker").as_uri(),
            factor_users=users,
            graph_edges=edges,
            graph_metrics=gmetrics,
            config=Config(master="local[2]", shuffle_partitions=2, recommendation_k=5),
            evaluation_k=5,
            ranker_config=RankerConfig(max_iter=10, reg_param=0.05),
            full_interactions=interactions,
            user_features=user_features,
            user_features_snapshot_id=777,
        )
        recs = out["recommendations"]
        summary = out["summary"]
        try:
            assert summary["model_type"] == "unified_logreg"
            assert summary["save_load_verified"] is True
            assert summary["holdout_positive_rows"] >= 2
            assert summary["holdout_roc_auc"] is not None
            assert summary["auc_evaluation_scope"] == "out_of_sample_user_fold"
            assert summary["feature_store_source"] == "iceberg:user_features"
            assert summary["holdout_graph_scope"] == "internal_training_orders_only"
            assert len(feature_calls) == 2
            assert summary["user_features_snapshot_id"] == 777
            assert set(summary["feature_importances"]) == {
                "f_als_norm", "f_graph_affinity", "f_graph_pagerank",
                "f_reorder_recency", "f_purchase_ratio", "f_cycle_alignment",
                "f_recent_streak", "f_item_reorder_prior",
                "f_user_avg_basket", "f_user_reorder_ratio",
            }
            rows = recs.orderBy("user_id", "als_rank").collect()
            assert len(rows) == 8 * 5
            assert all(row.ranker_model == "unified_logreg" for row in rows)
            assert all(0.0 <= row.cadence_component <= 1.00001 for row in rows)
            assert all(0.0 <= row.als_component <= 1.00001 for row in rows)
            assert all(0.0 <= row.graph_component <= 1.00001 for row in rows)
        finally:
            recs.unpersist(blocking=False)
    finally:
        for df in (full_prior, interactions, edges, vertices, gmetrics, users):
            df.unpersist(blocking=False)
        for key in ("training", "validation", "validation_truth"):
            split[key].unpersist(blocking=False)
        for f in (als_model.userFactors, als_model.itemFactors):
            f.unpersist(blocking=False)
