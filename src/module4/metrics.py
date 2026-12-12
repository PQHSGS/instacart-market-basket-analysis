"""Macro ranking metrics and cohort comparison summaries for Module 4."""

from __future__ import annotations

import math
from typing import Any

EVALUATION_KS = (5, 10, 20)


def _ranking_metrics_many(recommendations, truth, ks, catalog_size=None) -> dict:
    """Compute macro P/R/MAP/NDCG and coverage over non-empty truth users.

    Precision always uses ``K`` as its denominator, including when Spark returns
    fewer than K recommendations.
    """
    from pyspark.sql import functions as F

    ks = tuple(sorted(set(ks)))
    if not ks or any(not isinstance(k, int) or k < 1 for k in ks):
        raise ValueError("ks must contain positive integers")
    for name, frame, columns in (
        ("recommendations", recommendations, {"user_id", "product_id", "als_rank"}),
        ("truth", truth, {"user_id", "ground_truth"}),
    ):
        missing = columns.difference(frame.columns)
        if missing:
            raise ValueError(f"{name}: missing required columns {sorted(missing)}")

    if recommendations.groupBy("user_id", "als_rank").count().where("count > 1").limit(1).count():
        raise ValueError("recommendations contain duplicate user/rank keys")
    if recommendations.groupBy("user_id", "product_id").count().where("count > 1").limit(1).count():
        raise ValueError("recommendations contain duplicate user/product keys")

    invalid_recommendation = (
        F.col("user_id").isNull()
        | (F.col("user_id") <= 0)
        | F.col("product_id").isNull()
        | (F.col("product_id") <= 0)
        | F.col("als_rank").isNull()
        | (F.col("als_rank") < 1)
        | (F.col("als_rank") != F.col("als_rank").cast("long"))
    )
    if "als_score" in recommendations.columns:
        score = F.col("als_score").cast("double")
        invalid_recommendation = (
            invalid_recommendation | score.isNull() | F.isnan(score) | (F.abs(score) == float("inf"))
        )
    if recommendations.where(invalid_recommendation).limit(1).count():
        raise ValueError("recommendations contain invalid IDs, ranks or scores")
    if (
        recommendations.groupBy("user_id")
        .agg(F.min("als_rank").alias("first"), F.max("als_rank").alias("last"), F.count("*").alias("n"))
        .where((F.col("first") != 1) | (F.col("last") != F.col("n")))
        .limit(1).count()
    ):
        raise ValueError("recommendation ranks must be contiguous from 1 for each user")

    truth = truth.select("user_id", F.col("ground_truth").cast("array<int>").alias("ground_truth"))
    if truth.groupBy("user_id").count().where("count > 1").limit(1).count():
        raise ValueError("truth contains duplicate users")
    if truth.where(
        F.col("user_id").isNull()
        | (F.col("user_id") <= 0)
        | F.col("ground_truth").isNull()
        | (F.size("ground_truth") != F.size(F.array_distinct("ground_truth")))
        | F.exists("ground_truth", lambda value: value.isNull() | (value <= 0))
    ).limit(1).count():
        raise ValueError("truth contains invalid or duplicate product IDs")

    predicted = (
        recommendations.where(F.col("als_rank") <= max(ks))
        .where(F.col("product_id").isNotNull())
        .groupBy("user_id")
        .agg(
            F.sort_array(
                F.collect_list(F.struct(F.col("als_rank"), F.col("product_id")))
            ).alias("ranked")
        )
        .select("user_id", F.expr("transform(ranked, x -> x.product_id)").alias("predicted"))
    )
    spark = recommendations.sparkSession
    k_frame = F.broadcast(spark.createDataFrame([(k,) for k in ks], "k int"))
    evaluated = (
        truth.where(F.size("ground_truth") > 0)
        .join(predicted, "user_id", "left")
        .crossJoin(k_frame)
        .withColumn(
            "predicted",
            F.when(F.col("predicted").isNull(), F.array().cast("array<int>")).otherwise(
                F.slice(F.col("predicted").cast("array<int>"), F.lit(1), F.col("k"))
            ),
        )
        .withColumn("hits", F.size(F.array_intersect("predicted", "ground_truth")))
        .withColumn("precision_at_k", F.col("hits") / F.col("k"))
        .withColumn("recall_at_k", F.col("hits") / F.size("ground_truth"))
    )
    hits = F.transform(
        "predicted",
        lambda product, index: F.struct(
            F.when(F.array_contains(F.col("ground_truth"), product), 1.0).otherwise(0.0).alias("hit"),
            (index + 1).cast("double").alias("position"),
        ),
    )
    initial = F.struct(F.lit(0.0).alias("hits"), F.lit(0.0).alias("ap"), F.lit(0.0).alias("dcg"))
    details = F.aggregate(
        hits,
        initial,
        lambda acc, item: F.struct(
            (acc.hits + item.hit).alias("hits"),
            (acc.ap + item.hit * (acc.hits + item.hit) / item.position).alias("ap"),
            (acc.dcg + item.hit / F.log2(item.position + 1.0)).alias("dcg"),
        ),
    )
    ideal_size = F.least(F.col("k"), F.size("ground_truth"))
    ideal_dcg = F.aggregate(
        F.sequence(F.lit(1), ideal_size),
        F.lit(0.0),
        lambda acc, position: acc + 1.0 / F.log2(position + 1.0),
    )
    from pyspark import StorageLevel

    evaluated = evaluated.withColumn("ranking", details).persist(StorageLevel.MEMORY_AND_DISK)
    summaries = evaluated.groupBy("k").agg(
        F.count("*").alias("evaluated_users"),
        F.avg("precision_at_k").alias("precision_at_k"),
        F.avg("recall_at_k").alias("recall_at_k"),
        F.avg(F.col("ranking.ap") / ideal_size).alias("map_at_k"),
        F.avg(F.col("ranking.dcg") / ideal_dcg).alias("ndcg_at_k"),
        F.avg(F.size("predicted")).alias("avg_count"),
        F.min(F.size("predicted")).alias("min_count"),
        F.max(F.size("predicted")).alias("max_count"),
        F.sum(F.when(F.size("predicted") > 0, 1).otherwise(0)).alias("predicted_users"),
        F.sum(F.when(F.size("predicted") == 0, 1).otherwise(0)).alias("missing_users"),
    )
    try:
        summary_by_k = {row.k: row for row in summaries.collect()}
        freq_rows = (
            evaluated.select("k", F.explode("predicted").alias("product_id"))
            .groupBy("k", "product_id")
            .count()
            .collect()
        )
    finally:
        evaluated.unpersist(blocking=False)

    counts_by_k: dict[int, list[int]] = {}
    for row in freq_rows:
        counts_by_k.setdefault(int(row.k), []).append(int(row["count"]))

    results = {}
    for k in ks:
        summary = summary_by_k.get(k)
        applicable = summary is not None and summary.evaluated_users > 0
        item_counts = sorted(counts_by_k.get(k, []))
        predicted_products = len(item_counts)
        if catalog_size is not None and predicted_products > catalog_size:
            raise ValueError("recommendation products exceed the declared catalog size")
        popularity_gini = None
        normalized_entropy = None
        if applicable and predicted_products > 0:
            total_recs = sum(item_counts)
            if total_recs > 0:
                if predicted_products == 1:
                    popularity_gini = 0.0
                    normalized_entropy = 0.0
                else:
                    weighted_sum = sum((idx * 2 - predicted_products - 1) * count for idx, count in enumerate(item_counts, start=1))
                    popularity_gini = float(weighted_sum / (predicted_products * total_recs))
                    entropy = -sum((count / total_recs) * math.log2(count / total_recs) for count in item_counts if count > 0)
                    normalized_entropy = float(entropy / math.log2(predicted_products))
        results[str(k)] = {
            "k": int(k),
            "evaluated_users": int(summary.evaluated_users) if applicable else 0,
            "status": "evaluated" if applicable else "not_applicable_empty_cohort",
            "precision_at_k": float(summary.precision_at_k) if applicable else None,
            "recall_at_k": float(summary.recall_at_k) if applicable else None,
            "map_at_k": float(summary.map_at_k) if applicable else None,
            "ndcg_at_k": float(summary.ndcg_at_k) if applicable else None,
            "user_coverage": summary.predicted_users / summary.evaluated_users if applicable else 0.0,
            "catalog_coverage": predicted_products,
            "catalog_coverage_rate": (
                predicted_products / catalog_size if catalog_size and catalog_size > 0 else 0.0
            ),
            "popularity_gini": popularity_gini,
            "normalized_entropy": normalized_entropy,
            "average_recommendations_per_user": float(summary.avg_count or 0.0) if applicable else None,
            "min_recommendations_per_user": int(summary.min_count or 0) if applicable else None,
            "max_recommendations_per_user": int(summary.max_count or 0) if applicable else None,
            "users_with_no_recommendations": int(summary.missing_users) if applicable else 0,
        }
    return results


def ranking_metrics(recommendations, truth, k: int = 10, catalog_size: int | None = None) -> dict:
    return _ranking_metrics_many(recommendations, truth, (k,), catalog_size)[str(k)]


def evaluate_at_k(recommendations, truth, ks=EVALUATION_KS, catalog_size=None) -> dict:
    """Evaluate one recommendation frame at every requested K."""
    return _ranking_metrics_many(recommendations, truth, ks, catalog_size)


def evaluate_methods(recommendation_frames: dict[str, Any], truth, catalog_size: int, ks=EVALUATION_KS) -> dict:
    return {
        name: evaluate_at_k(frame, truth, ks, catalog_size=catalog_size)
        for name, frame in recommendation_frames.items()
    }


def evaluation_deltas(cohorts: dict[str, Any], ks=EVALUATION_KS) -> dict:
    deltas = {}
    for cohort_name, cohort in cohorts.items():
        methods = cohort["metrics"]
        als_metrics = methods.get("als", {})
        deltas[cohort_name] = {}
        for baseline_name in ("global_popularity", "personal_frequency"):
            baseline = methods.get(baseline_name, {})
            deltas[cohort_name][baseline_name] = {
                str(k): {
                    metric: (
                        als_metrics.get(str(k), {}).get(metric) - baseline.get(str(k), {}).get(metric)
                        if als_metrics.get(str(k), {}).get(metric) is not None
                        and baseline.get(str(k), {}).get(metric) is not None
                        else None
                    )
                    for metric in ("precision_at_k", "recall_at_k", "map_at_k", "ndcg_at_k")
                }
                for k in ks
            }
    return deltas
