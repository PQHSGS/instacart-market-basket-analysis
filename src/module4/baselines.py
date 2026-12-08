"""Deterministic prior-only recommendation baselines and replenishment blending."""

from __future__ import annotations

from ..common.runtime import positive_int


def popularity_products(interactions, k: int = 20):
    """Return the ``k`` most popular prior products without a single-partition Window."""
    from pyspark.sql import functions as F

    if k < 1:
        raise ValueError("k must be positive")
    top_rows = (
        interactions.groupBy("product_id")
        .agg(F.sum("purchase_count").alias("purchase_count"))
        .orderBy(F.desc("purchase_count"), F.asc("product_id"))
        .limit(k)
        .collect()
    )
    numbered = [
        (int(row.product_id), float(row.purchase_count), rank)
        for rank, row in enumerate(top_rows, start=1)
    ]
    return interactions.sparkSession.createDataFrame(
        numbered, "product_id int, als_score double, als_rank int"
    )


def global_popularity(interactions, users, k: int = 20, products=None):
    """Recommend the same prior-popular products to every requested user."""
    from pyspark.sql import functions as F

    if k < 1:
        raise ValueError("k must be positive")
    if products is None:
        products = popularity_products(interactions, k)
    return users.select("user_id").distinct().crossJoin(F.broadcast(products))


def personal_frequency(interactions, users, k: int = 20, fallback_products=None):
    """Recommend user-frequency products, filling short lists by popularity."""
    if k < 1:
        raise ValueError("k must be positive")
    if fallback_products is None:
        fallback_products = popularity_products(interactions, 2 * k)
    return _rank_personal_products(interactions, users, k, "purchase_count", fallback_products)


def recency_weighted_reorder(prior, users, k, half_life_orders, fallback_products):
    """Rank products by summing purchase weights decayed by basket age."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    half_life = positive_int(half_life_orders, "models.reorder.half_life_orders")
    history = prior.join(users.select("user_id").distinct(), "user_id", "left_semi")
    latest_order = F.max("order_number").over(Window.partitionBy("user_id"))
    scores = (
        history.withColumn("basket_age", latest_order - F.col("order_number"))
        .groupBy("user_id", "product_id")
        .agg(F.sum(F.pow(F.lit(0.5), F.col("basket_age") / half_life)).alias("reorder_score"))
    )
    return _rank_personal_products(scores, users, k, "reorder_score", fallback_products)


def _rank_personal_products(interactions, users, k, score_column, fallback_products):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    requested = users.select("user_id").distinct()
    ranking = Window.partitionBy("user_id").orderBy(F.desc(score_column), F.asc("product_id"))
    personal = (
        interactions.join(requested, "user_id", "inner")
        .withColumn("als_rank", F.row_number().over(ranking))
        .where(F.col("als_rank") <= k)
        .select(
            "user_id",
            "product_id",
            F.col(score_column).cast("double").alias("als_score"),
            "als_rank",
        )
    )
    popularity = requested.crossJoin(F.broadcast(fallback_products)).select(
        "user_id", "product_id", "als_score", F.col("als_rank").alias("popularity_rank")
    )
    candidates = popularity.join(personal.select("user_id", "product_id"), ["user_id", "product_id"], "left_anti")
    personal_counts = personal.groupBy("user_id").agg(F.count("*").alias("personal_count"))
    fallback = (
        candidates.join(personal_counts, "user_id", "left")
        .fillna({"personal_count": 0})
        .withColumn(
            "fallback_rank",
            F.row_number().over(
                Window.partitionBy("user_id").orderBy(F.asc("popularity_rank"), F.asc("product_id"))
            ),
        )
        .withColumn("als_rank", F.col("personal_count") + F.col("fallback_rank"))
        .where(F.col("als_rank") <= k)
        .select("user_id", "product_id", "als_score", "als_rank")
    )
    return personal.unionByName(fallback)


def split_truth_by_history(truth, interactions):
    """Annotate official truth with reordered and new-to-user product groups."""
    from pyspark.sql import functions as F

    history = interactions.select("user_id", "product_id").distinct()
    exploded = truth.select("user_id", F.explode("ground_truth").alias("product_id"))
    return (
        exploded.join(history.withColumn("seen", F.lit(True)), ["user_id", "product_id"], "left")
        .fillna({"seen": False})
        .groupBy("user_id")
        .agg(
            F.sort_array(F.collect_set(F.when(F.col("seen"), F.col("product_id")))).alias(
                "reordered_truth"
            ),
            F.sort_array(
                F.collect_set(F.when(~F.col("seen"), F.col("product_id")))
            ).alias("new_to_user_truth"),
        )
    )
