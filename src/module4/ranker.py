"""Unified Stage-1 (History + ALS + 1-Hop GraphFrames) + Stage-2 Vectorized MLlib LogisticRegression ranker."""

from __future__ import annotations

from dataclasses import dataclass
import time
from typing import Any

import numpy as np

from ..common.runtime import REPOSITORY_ROOT, config_section, finite_number, positive_int, read_yaml_mapping
from ..common.spark import clear_job_group, hdfs_exists, stage_parquet
from .als import ALSParams, fit_model, recommend_top_k
from .baselines import popularity_products
from .config import Config
from .data import build_prior_interactions
from .graph import build_edges, build_vertices, directed_edges, pagerank

UNIFIED_FEATURE_COLS: tuple[str, ...] = (
    "f_als_norm",
    "f_graph_affinity",
    "f_graph_pagerank",
    "f_reorder_recency",
    "f_purchase_ratio",
    "f_cycle_alignment",
    "f_recent_streak",
    "f_item_reorder_prior",
    "f_user_avg_basket",
    "f_user_reorder_ratio",
)


@dataclass(frozen=True)
class RankerConfig:
    half_life_orders: int = 5
    max_iter: int = 20
    reg_param: float = 0.05
    max_train_users: int = 15000
    history_candidate_k: int = 35
    als_candidate_k: int = 20
    graph_candidate_k: int = 15
    graph_anchor_items: int = 8
    graph_neighbors_per_item: int = 10

    @classmethod
    def from_pipeline_yaml(cls) -> RankerConfig:
        root_cfg = read_yaml_mapping(REPOSITORY_ROOT / "config" / "pipeline.yaml")
        reorder_cfg = config_section(root_cfg, "models", "reorder")
        ranker_cfg = config_section(root_cfg, "models", "ranker")
        return cls(
            half_life_orders=positive_int(reorder_cfg["half_life_orders"], "models.reorder.half_life_orders"),
            max_iter=positive_int(ranker_cfg["max_iter"], "models.ranker.max_iter"),
            reg_param=finite_number(ranker_cfg["reg_param"], "models.ranker.reg_param", minimum=0.0),
            max_train_users=positive_int(ranker_cfg["max_train_users"], "models.ranker.max_train_users"),
            history_candidate_k=positive_int(ranker_cfg["history_candidate_k"], "models.ranker.history_candidate_k"),
            als_candidate_k=positive_int(ranker_cfg["als_candidate_k"], "models.ranker.als_candidate_k"),
            graph_candidate_k=positive_int(ranker_cfg["graph_candidate_k"], "models.ranker.graph_candidate_k"),
            graph_anchor_items=positive_int(ranker_cfg["graph_anchor_items"], "models.ranker.graph_anchor_items"),
            graph_neighbors_per_item=positive_int(
                ranker_cfg["graph_neighbors_per_item"], "models.ranker.graph_neighbors_per_item"
            ),
        )


def _sample_users(frame, limit: int, seed: int):
    from pyspark.sql import functions as F

    return (
        frame.select("user_id")
        .distinct()
        .orderBy(F.xxhash64(F.col("user_id"), F.lit(int(seed))), F.asc("user_id"))
        .limit(limit)
    )


def _compute_user_history_features(history_prior, users, half_life_orders: int):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    requested = users.select("user_id").distinct()
    scoped = stage_parquet(
        history_prior.select("user_id", "product_id", "order_id", "order_number")
        .join(F.broadcast(requested), "user_id", "inner")
        .groupBy("user_id", "product_id", "order_id")
        .agg(F.max("order_number").cast("double").alias("order_number")),
        "ranker_hist_scoped",
    )
    user_totals = scoped.groupBy("user_id").agg(
        F.max("order_number").alias("_u_max_order"),
        F.countDistinct("order_id").cast("double").alias("_u_total_orders"),
    )
    with_totals = scoped.join(F.broadcast(user_totals), "user_id", "inner").withColumn(
        "_basket_age", F.col("_u_max_order") - F.col("order_number")
    )
    pair_agg = with_totals.groupBy("user_id", "product_id").agg(
        F.first("_u_max_order").alias("_u_max_order"),
        F.first("_u_total_orders").alias("_u_total_orders"),
        F.count(F.lit(1)).cast("double").alias("_item_purchases"),
        F.max("order_number").alias("_last_order"),
        F.min("order_number").alias("_first_order"),
        F.sum(F.when(F.col("_basket_age") <= 2.0, 1.0).otherwise(0.0)).alias("_recent_hits"),
        F.sum(F.pow(F.lit(0.5), F.col("_basket_age") / F.lit(float(half_life_orders)))).alias("_reorder_raw"),
    )
    user_window = Window.partitionBy("user_id")
    orders_since_last = F.col("_u_max_order") - F.col("_last_order")
    mean_gap = F.when(
        F.col("_item_purchases") > 1.0,
        (F.col("_last_order") - F.col("_first_order")) / (F.col("_item_purchases") - 1.0),
    ).otherwise(F.col("_u_total_orders"))
    cycle_score = F.when(
        F.col("_item_purchases") > 1.0,
        F.lit(1.0) - F.least(F.lit(1.0), F.abs(orders_since_last - mean_gap) / F.greatest(mean_gap, F.lit(1.0))),
    ).otherwise(F.lit(0.5) * F.exp(-orders_since_last / F.lit(5.0)))
    return (
        pair_agg.withColumn("_max_reorder", F.max("_reorder_raw").over(user_window))
        .select(
            "user_id",
            "product_id",
            F.when(F.col("_max_reorder") > 0.0, F.col("_reorder_raw") / F.col("_max_reorder"))
            .otherwise(F.lit(0.0))
            .alias("f_reorder_recency"),
            F.least(F.lit(1.0), F.col("_item_purchases") / F.greatest(F.col("_u_total_orders"), F.lit(1.0))).alias(
                "f_purchase_ratio"
            ),
            cycle_score.cast("double").alias("f_cycle_alignment"),
            F.least(F.lit(1.0), F.col("_recent_hits") / F.lit(3.0)).alias("f_recent_streak"),
        )
    )


def _compute_item_priors(history_prior):
    from pyspark.sql import functions as F

    counts = history_prior.groupBy("product_id").agg(
        F.count("*").cast("double").alias("_cnt"),
        F.avg(F.col("reordered").cast("double")).alias("_reorder_rate"),
    )
    max_row = counts.agg(F.max(F.log1p(F.col("_cnt"))).alias("max_log")).first()
    max_log = float(max_row.max_log) if max_row and max_row.max_log else 0.0
    norm_log = (F.log1p(F.col("_cnt")) / F.lit(max_log)) if max_log > 0.0 else F.lit(0.0)
    return counts.select(
        "product_id",
        (F.lit(0.6) * F.coalesce(F.col("_reorder_rate"), F.lit(0.0)) + F.lit(0.4) * norm_log)
        .cast("double")
        .alias("f_item_reorder_prior"),
    )


def _compute_graph_candidates(history_features, edges, cfg: RankerConfig):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if edges is None:
        return history_features.sparkSession.createDataFrame(
            [], "user_id int, product_id int, f_graph_affinity double"
        )
    anchor_rank = Window.partitionBy("user_id").orderBy(F.desc("f_reorder_recency"), F.asc("product_id"))
    anchors = (
        history_features.withColumn("_arank", F.row_number().over(anchor_rank))
        .where(F.col("_arank") <= cfg.graph_anchor_items)
        .select("user_id", F.col("product_id").alias("src"), "f_reorder_recency")
    )
    nbr_rank = Window.partitionBy("src").orderBy(F.desc("weight"), F.asc("dst"))
    top_directed = (
        directed_edges(edges)
        .withColumn("_nrank", F.row_number().over(nbr_rank))
        .where(F.col("_nrank") <= cfg.graph_neighbors_per_item)
        .select("src", "dst", "weight")
    )
    raw = (
        anchors.join(F.broadcast(top_directed), "src", "inner")
        .groupBy("user_id", F.col("dst").alias("product_id"))
        .agg(F.sum(F.col("f_reorder_recency") * F.log1p(F.col("weight").cast("double"))).alias("_raw_aff"))
    )
    user_win = Window.partitionBy("user_id")
    cand_win = Window.partitionBy("user_id").orderBy(F.desc("f_graph_affinity"), F.asc("product_id"))
    return (
        raw.withColumn("_max_aff", F.max("_raw_aff").over(user_win))
        .withColumn(
            "f_graph_affinity",
            F.when(F.col("_max_aff") > 0.0, F.col("_raw_aff") / F.col("_max_aff")).otherwise(F.lit(0.0)),
        )
        .withColumn("_grank", F.row_number().over(cand_win))
        .where(F.col("_grank") <= cfg.graph_candidate_k)
        .select("user_id", "product_id", "f_graph_affinity")
    )


def _normalize_pagerank(graph_metrics):
    from pyspark.sql import functions as F

    if graph_metrics is None:
        return None
    raw = F.col("pagerank").cast("double")
    bounds = graph_metrics.agg(F.min(raw).alias("lo"), F.max(raw).alias("hi")).first()
    if not bounds or bounds.lo is None or bounds.hi is None or bounds.hi <= bounds.lo:
        return graph_metrics.select("product_id", F.lit(0.0).alias("f_graph_pagerank"))
    span = float(bounds.hi - bounds.lo) + 1e-12
    return graph_metrics.select(
        "product_id",
        ((raw - F.lit(float(bounds.lo))) / F.lit(span)).cast("double").alias("f_graph_pagerank"),
    )


def _compute_user_behavior_priors(prior_df):
    """Compute leak-free user basket size and reorder propensity directly from an order slice."""
    from pyspark.sql import functions as F

    return (
        prior_df.groupBy("user_id")
        .agg(
            F.countDistinct("order_id").cast("double").alias("_u_orders"),
            F.count("*").cast("double").alias("_u_purchases"),
            F.avg(F.col("reordered").cast("double")).alias("f_user_reorder_ratio"),
        )
        .withColumn(
            "f_user_avg_basket",
            F.when(F.col("_u_orders") > 0.0, F.col("_u_purchases") / F.col("_u_orders")).otherwise(F.lit(0.0)),
        )
        .select("user_id", "f_user_avg_basket", "f_user_reorder_ratio")
    )


def _assemble_stage1_features(
    *,
    history_prior,
    als_model,
    users,
    graph_edges,
    graph_metrics,
    popular_products,
    cfg: RankerConfig,
    evaluation_k: int,
    user_priors,
    precomputed_als_top=None,
):
    from pyspark import StorageLevel
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    owned_caches = []
    try:
        history_feats = stage_parquet(
            _compute_user_history_features(history_prior, users, cfg.half_life_orders),
            "ranker_history_feats",
        )
        owned_caches.append(history_feats)

        user_win = Window.partitionBy("user_id")
        hist_win = Window.partitionBy("user_id").orderBy(F.desc("f_reorder_recency"), F.asc("product_id"))
        hist_cands = (
            history_feats.withColumn("_hrank", F.row_number().over(hist_win))
            .where(F.col("_hrank") <= cfg.history_candidate_k)
            .select("user_id", "product_id")
        )

        als_k = max(cfg.als_candidate_k, 1)
        if precomputed_als_top is not None:
            als_top = precomputed_als_top.where(F.col("als_rank") <= als_k).persist(StorageLevel.MEMORY_AND_DISK)
        else:
            als_top = recommend_top_k(als_model, users, als_k)
        try:
            als_feats = stage_parquet(
                als_top.withColumn("_min_s", F.min("als_score").over(user_win))
                .withColumn("_max_s", F.max("als_score").over(user_win))
                .select(
                    "user_id",
                    "product_id",
                    F.when(
                        F.col("_max_s") > F.col("_min_s"),
                        (F.col("als_score") - F.col("_min_s")) / (F.col("_max_s") - F.col("_min_s") + F.lit(1e-12)),
                    )
                    .otherwise(F.lit(0.5))
                    .cast("double")
                    .alias("f_als_norm"),
                ),
                "ranker_als_feats",
            )
            owned_caches.append(als_feats)
        finally:
            als_top.unpersist(blocking=False)

        graph_feats = stage_parquet(_compute_graph_candidates(history_feats, graph_edges, cfg), "ranker_graph_feats")
        owned_caches.append(graph_feats)

        backfill = users.select("user_id").distinct().crossJoin(
            F.broadcast(popular_products.select("product_id").limit(evaluation_k))
        )
        candidates = (
            hist_cands.unionByName(als_feats.select("user_id", "product_id"))
            .unionByName(graph_feats.select("user_id", "product_id"))
            .unionByName(backfill)
            .distinct()
        )
        item_priors = _compute_item_priors(history_prior)
        pr_feats = _normalize_pagerank(graph_metrics)

        featured = (
            candidates.join(history_feats, ["user_id", "product_id"], "left")
            .join(als_feats, ["user_id", "product_id"], "left")
            .join(graph_feats, ["user_id", "product_id"], "left")
            .join(F.broadcast(item_priors), "product_id", "left")
            .join(F.broadcast(user_priors), "user_id", "left")
        )
        if pr_feats is not None:
            featured = featured.join(F.broadcast(pr_feats), "product_id", "left")
        else:
            featured = featured.withColumn("f_graph_pagerank", F.lit(0.0))

        fill_map = {col_name: 0.0 for col_name in UNIFIED_FEATURE_COLS}
        raw_result = featured.fillna(fill_map).select("user_id", "product_id", *UNIFIED_FEATURE_COLS)
        return stage_parquet(raw_result, "ranker_stage1_features")
    finally:
        for frame in reversed(owned_caches):
            frame.unpersist(blocking=False)


def _score_with_attributions(scored_frame, score_expr, model_tag: str, top_k: int):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    cadence_expr = (
        F.lit(0.50) * F.col("f_reorder_recency")
        + F.lit(0.30) * F.col("f_purchase_ratio")
        + F.lit(0.20) * F.col("f_recent_streak")
    )
    global_expr = F.lit(0.60) * F.col("f_graph_pagerank") + F.lit(0.40) * F.col("f_item_reorder_prior")
    with_score = (
        scored_frame.withColumn("als_score", (score_expr + F.lit(1e-6) * F.col("f_reorder_recency")).cast("double"))
        .withColumn("als_component", F.round(F.col("f_als_norm"), 6))
        .withColumn("graph_component", F.round(F.col("f_graph_affinity"), 6))
        .withColumn("cadence_component", F.round(cadence_expr, 6))
        .withColumn("global_component", F.round(global_expr, 6))
        .withColumn("ranker_model", F.lit(model_tag))
    )
    rank_win = Window.partitionBy("user_id").orderBy(F.desc("als_score"), F.asc("product_id"))
    return stage_parquet(
        with_score.withColumn("als_rank", F.row_number().over(rank_win))
        .where(F.col("als_rank") <= top_k)
        .select(
            "user_id",
            "product_id",
            "als_score",
            "als_rank",
            "als_component",
            "graph_component",
            "cadence_component",
            "global_component",
            "ranker_model",
        ),
        "ranker_scored_top_k",
    )


def fit_and_score_unified_ranker(
    *,
    spark,
    tables: dict,
    full_prior,
    split: dict,
    selected_als: ALSParams,
    final_als_model,
    model_path: str,
    factor_users,
    graph_edges,
    graph_metrics,
    config: Config,
    evaluation_k: int,
    ranker_config: RankerConfig | None = None,
    full_interactions=None,
    precomputed_als_top=None,
    user_features,
    user_features_snapshot_id: int | None = None,
) -> dict[str, Any]:
    """Fit vectorized Stage-2 Spark MLlib LogisticRegression on prior holdout, then infer across all users."""
    from pyspark import StorageLevel
    from pyspark.ml import Pipeline, PipelineModel
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.feature import StandardScaler, VectorAssembler
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    started = time.perf_counter()
    cfg = ranker_config or RankerConfig.from_pipeline_yaml()
    owned_caches = []
    final_scored = None
    retain_final = False
    spark.sparkContext.setJobGroup("module4.ranker", "Module 4 vectorized two-stage MLlib ranker", True)
    try:
        # Step 1: Fit holdout ALS + fast Co-purchase Edges strictly on sampled prior holdout
        hold_interactions = stage_parquet(build_prior_interactions(split["training"]), "ranker_hold_interactions")
        owned_caches.append(hold_interactions)
        hold_als_model = fit_model(
            hold_interactions, selected_als, config.seed, config.als_blocks, validate_interactions=False
        )
        train_users = stage_parquet(
            _sample_users(split["validation_truth"], cfg.max_train_users, config.seed),
            "ranker_train_users",
        )
        owned_caches.append(train_users)

        hold_pop = popularity_products(hold_interactions, 2 * evaluation_k).persist(StorageLevel.MEMORY_AND_DISK)
        owned_caches.append(hold_pop)
        # Full-prior artifacts contain the held-out baskets. They are valid for
        # final inference, but must never supply training-fold graph features.
        hold_edges = stage_parquet(
            build_edges(split["training"], min_edge_weight=config.graph_min_edge_weight),
            "ranker_hold_edges",
        )
        owned_caches.append(hold_edges)
        hold_graph_metrics = None
        if hold_edges.limit(1).count():
            hold_vertices = build_vertices(split["training"], tables["products"])
            hold_graph_metrics = stage_parquet(
                pagerank(
                    hold_vertices,
                    directed_edges(hold_edges),
                    config.graph_reset_probability,
                    config.graph_max_iter,
                    deduplicate_edges=False,
                    edge_partitions=config.shuffle_partitions,
                ).withColumnRenamed("id", "product_id"),
                "ranker_hold_graph_metrics",
            )
            owned_caches.append(hold_graph_metrics)

        hold_user_priors = _compute_user_behavior_priors(split["training"])
        hold_features = _assemble_stage1_features(
            history_prior=split["training"],
            als_model=hold_als_model,
            users=train_users,
            graph_edges=hold_edges,
            graph_metrics=hold_graph_metrics,
            popular_products=hold_pop,
            cfg=cfg,
            evaluation_k=evaluation_k,
            user_priors=hold_user_priors,
        )
        owned_caches.append(hold_features)

        hold_truth_pairs = (
            split["validation_truth"]
            .join(train_users, "user_id", "inner")
            .select("user_id", F.explode("ground_truth").alias("product_id"))
            .distinct()
            .withColumn("label", F.lit(1.0))
        )
        hold_raw = (
            hold_features.join(hold_truth_pairs, ["user_id", "product_id"], "left")
            .fillna({"label": 0.0})
        )
        hold_dataset = stage_parquet(hold_raw, "ranker_hold_dataset")
        owned_caches.append(hold_dataset)

        counts_row = hold_dataset.agg(
            F.count("*").alias("total_rows"),
            F.sum(F.when(F.col("label") > 0.5, 1).otherwise(0)).alias("positive_rows"),
        ).first()
        total_rows = int(counts_row.total_rows or 0)
        pos_rows = int(counts_row.positive_rows or 0)
        neg_rows = total_rows - pos_rows
        total_truth_items = int(hold_truth_pairs.count())
        stage1_recall = float(pos_rows / total_truth_items) if total_truth_items > 0 else 0.0

        if pos_rows < 2 or neg_rows < 2:
            raise ValueError(
                f"Unified ranker requires at least 2 positive and 2 negative holdout candidates (got pos={pos_rows}, neg={neg_rows})"
            )

        # Step 2: Fit vectorized Spark MLlib StandardScaler + LogisticRegression on holdout dataset
        model_tag = "unified_logreg"
        assembler = VectorAssembler(inputCols=list(UNIFIED_FEATURE_COLS), outputCol="_raw_features")
        scaler = StandardScaler(inputCol="_raw_features", outputCol="features", withMean=True, withStd=True)
        logreg = LogisticRegression(
            featuresCol="features",
            labelCol="label",
            maxIter=cfg.max_iter,
            regParam=cfg.reg_param,
        )
        ranker_pipeline = Pipeline(stages=[assembler, scaler, logreg])
        assembled_train = hold_dataset.select("user_id", *UNIFIED_FEATURE_COLS, "label").coalesce(4).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        owned_caches.append(assembled_train)
        # Compute genuine out-of-sample AUC on a deterministic 25% held-out user fold before final fit.
        val_mask = F.pmod(F.col("user_id"), F.lit(4)) == 0
        eval_val = assembled_train.where(val_mask)
        eval_train = assembled_train.where(~val_mask)
        evaluator = BinaryClassificationEvaluator(
            rawPredictionCol="rawPrediction", labelCol="label", metricName="areaUnderROC"
        )
        eval_pipeline = ranker_pipeline.fit(eval_train)
        preds_val = eval_pipeline.transform(eval_val)
        holdout_auc = float(evaluator.evaluate(preds_val))

        fitted_pipeline = ranker_pipeline.fit(assembled_train)
        if not hdfs_exists(spark, model_path):
            fitted_pipeline.write().save(model_path)
        restored_pipeline = PipelineModel.load(model_path)
        expected = fitted_pipeline.stages
        restored = restored_pipeline.stages
        if (
            expected[0].getInputCols() != restored[0].getInputCols()
            or not np.allclose(expected[1].mean.toArray(), restored[1].mean.toArray(), rtol=1e-6, atol=1e-6)
            or not np.allclose(expected[1].std.toArray(), restored[1].std.toArray(), rtol=1e-6, atol=1e-6)
            or not np.allclose(
                expected[2].coefficients.toArray(), restored[2].coefficients.toArray(), rtol=1e-6, atol=1e-6
            )
            or abs(float(expected[2].intercept) - float(restored[2].intercept)) > 1e-6
        ):
            raise ValueError("Saved ranker pipeline differs from this run's fitted pipeline")
        fitted_pipeline = restored_pipeline
        lr_model = fitted_pipeline.stages[-1]
        abs_weights = [abs(float(val)) for val in lr_model.coefficients.toArray()]
        weight_sum = sum(abs_weights) or 1.0
        feature_importances = {
            col: round(w / weight_sum, 6) for col, w in zip(UNIFIED_FEATURE_COLS, abs_weights)
        }

        for factors in (hold_als_model.userFactors, hold_als_model.itemFactors):
            if factors is not None:
                factors.unpersist(blocking=False)

        # Step 3: Build identical Stage-1 + 10-feature vector across ALL prior users and infer cleanly
        full_edges = graph_edges
        if full_edges is None:
            full_edges = stage_parquet(
                build_edges(full_prior, min_edge_weight=config.graph_min_edge_weight),
                "ranker_full_edges",
            )
            owned_caches.append(full_edges)
        full_graph_metrics = graph_metrics
        if full_graph_metrics is None and full_edges.limit(1).count():
            full_vertices = build_vertices(full_prior, tables["products"])
            full_graph_metrics = stage_parquet(
                pagerank(
                    full_vertices,
                    directed_edges(full_edges),
                    config.graph_reset_probability,
                    config.graph_max_iter,
                    deduplicate_edges=False,
                    edge_partitions=config.shuffle_partitions,
                ).withColumnRenamed("id", "product_id"),
                "ranker_full_graph_metrics",
            )
            owned_caches.append(full_graph_metrics)

        if full_interactions is None:
            full_interactions = build_prior_interactions(full_prior).persist(StorageLevel.MEMORY_AND_DISK)
            owned_caches.append(full_interactions)
        full_pop = popularity_products(full_interactions, 2 * evaluation_k).persist(StorageLevel.MEMORY_AND_DISK)
        owned_caches.append(full_pop)

        store_priors = user_features.select(
            "user_id",
            F.col("avg_basket_size").cast("double").alias("f_user_avg_basket"),
            F.col("reorder_rate").cast("double").alias("f_user_reorder_ratio"),
        )
        full_features = _assemble_stage1_features(
            history_prior=full_prior,
            als_model=final_als_model,
            users=factor_users,
            graph_edges=full_edges,
            graph_metrics=full_graph_metrics,
            popular_products=full_pop,
            cfg=cfg,
            evaluation_k=evaluation_k,
            user_priors=store_priors,
            precomputed_als_top=precomputed_als_top,
        )
        owned_caches.append(full_features)

        scored_df = fitted_pipeline.transform(full_features)
        score_expr = vector_to_array(F.col("probability")).getItem(1)

        final_scored = _score_with_attributions(scored_df, score_expr, model_tag, evaluation_k)
        retain_final = True
        return {
            "recommendations": final_scored,
            "summary": {
                "model_type": model_tag,
                "model_path": model_path,
                "save_load_verified": True,
                "feature_columns": list(UNIFIED_FEATURE_COLS),
                "feature_importances": feature_importances,
                "holdout_training_users": int(train_users.count()),
                "holdout_candidate_rows": total_rows,
                "holdout_positive_rows": pos_rows,
                "holdout_stage1_recall": round(stage1_recall, 6),
                "holdout_roc_auc": round(holdout_auc, 6) if holdout_auc is not None else None,
                "auc_evaluation_scope": "out_of_sample_user_fold",
                "feature_store_source": "iceberg:user_features",
                "holdout_graph_scope": "internal_training_orders_only",
                "user_features_snapshot_id": user_features_snapshot_id,
                "logreg_params": {
                    "max_iter": cfg.max_iter,
                    "reg_param": cfg.reg_param,
                    "half_life_orders": cfg.half_life_orders,
                },
                "duration_ms": round((time.perf_counter() - started) * 1000, 3),
            },
        }
    finally:
        clear_job_group(spark.sparkContext)
        for frame in reversed(owned_caches):
            frame.unpersist(blocking=False)
        if not retain_final and final_scored is not None:
            final_scored.unpersist(blocking=False)
