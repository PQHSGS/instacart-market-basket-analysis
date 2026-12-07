"""Streaming-safe aggregation and static micro-batch ranking (Proposal §18).

    Trend(p,t) = w_short * N(C_30m(p,t)) + w_long * N(C_120m(p,t))

The streaming plan has one stateful 120-minute sliding aggregation. Its short
count is conditional on the event falling in the final 30 minutes of that same
window. Min/max normalization and row-number ranking run only on the static
DataFrame supplied by ``foreachBatch``.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .config import Config, _interval_microseconds


def _window_agg(df: DataFrame, window_dur: str, slide: str, count_alias: str) -> DataFrame:
    """Count events per product in event-time windows with the given slide."""
    return (
        df.groupBy(F.window("event_time", window_dur, slide).alias("w"), "product_id")
        .agg(F.count(F.lit(1)).alias(count_alias))
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "product_id",
            count_alias,
        )
    )


def _max_normalize(df: DataFrame, value_col: str, out_col: str) -> DataFrame:
    """Max-normalize a non-negative signal per window_end into [0, 1]."""
    normalization_window = Window.partitionBy("window_end")
    return (
        df.withColumn("_max", F.max(value_col).over(normalization_window))
        .withColumn(
            out_col,
            F.when(F.col("_max") > F.lit(0.0), F.col(value_col) / F.col("_max")).otherwise(
                F.lit(0.0)
            ),
        )
        .drop("_max")
    )


def build_window_counts(events_df: DataFrame, config: Config) -> DataFrame:
    """Deduplicate by event_id, then build the production stateful aggregation.

    One event-time watermark bounds both deduplication state and window state.
    Static fixtures use equivalent deterministic event-id deduplication.
    """
    watermarked = events_df.withWatermark("event_time", config.watermark)
    if "event_id" not in events_df.columns:
        raise ValueError("event_id is required for source-event deduplication")
    deduplicated = (
        watermarked.dropDuplicatesWithinWatermark(["event_id"])
        if events_df.isStreaming
        else watermarked.dropDuplicates(["event_id"])
    )
    windowed = deduplicated.withColumn(
        "_window", F.window("event_time", config.window_long, config.slide)
    )
    aggregations = [
        F.sum(
            F.when(
                F.col("event_time")
                >= F.col("_window.end") - F.expr(f"INTERVAL {config.window_short}"),
                F.lit(1),
            ).otherwise(F.lit(0))
        )
        .cast("long")
        .alias("purchase_count_30m"),
        F.count(F.lit(1)).cast("long").alias("purchase_count_120m"),
    ]
    has_ingestion_timestamp = "ingestion_time_epoch_ms" in windowed.columns
    if has_ingestion_timestamp:
        aggregations.append(
            F.max("ingestion_time_epoch_ms").cast("long").alias("_latest_ingestion_time_epoch_ms")
        )
    selected = [
        F.col("_window.start").alias("window_start"),
        F.col("_window.end").alias("window_end"),
        "product_id",
        "purchase_count_30m",
        "purchase_count_120m",
    ]
    if has_ingestion_timestamp:
        selected.append("_latest_ingestion_time_epoch_ms")
    return windowed.groupBy("_window", "product_id").agg(*aggregations).select(*selected)


def rank_trending_batch(counts_df: DataFrame, config: Config) -> DataFrame:
    """Score and rank one static, finalized micro-batch by volume-regularized velocity.

    Velocity compares the short-window purchase rate against the enclosing
    long-window rate (regularized by log1p(short_count) so single-event noise
    cannot outrank genuine surges), blended with log-scaled long-window volume.
    """
    if counts_df.isStreaming:
        raise ValueError("rank_trending_batch requires a static foreachBatch DataFrame")

    window_ratio = float(
        _interval_microseconds(config.window_long, "window_long")
        / _interval_microseconds(config.window_short, "window_short")
    )
    scored = counts_df.withColumn(
        "_raw_velocity",
        (
            (F.col("purchase_count_30m").cast("double") * F.lit(window_ratio))
            / (F.col("purchase_count_120m").cast("double") + F.lit(1.0))
        )
        * F.log1p(F.col("purchase_count_30m").cast("double")),
    ).withColumn(
        "_raw_volume",
        F.log1p(F.col("purchase_count_120m").cast("double")),
    )
    normalized = _max_normalize(scored, "_raw_velocity", "_norm_velocity")
    normalized = _max_normalize(normalized, "_raw_volume", "_norm_volume")

    trend = normalized.withColumn(
        "trend_score",
        F.col("_norm_velocity") * F.lit(config.weight_short)
        + F.col("_norm_volume") * F.lit(config.weight_long),
    )

    # Ascending product_id makes equal-score ordering deterministic across partitions.
    rank_window = Window.partitionBy("window_end").orderBy(F.desc("trend_score"), "product_id")
    ranked = trend.withColumn("trend_rank", F.row_number().over(rank_window))

    output_columns = [
        "window_start",
        "window_end",
        "product_id",
        "purchase_count_30m",
        "purchase_count_120m",
        "trend_score",
        "trend_rank",
    ]
    if "_latest_ingestion_time_epoch_ms" in ranked.columns:
        output_columns.append("_latest_ingestion_time_epoch_ms")
    return ranked.select(*output_columns)


def select_top_k(ranked_df: DataFrame, config: Config) -> DataFrame:
    """Apply the serving bound only after full-population normalization/ranking."""
    return ranked_df.where(F.col("trend_rank") <= config.mongo_top_k_per_window)


def build_trending(events_df: DataFrame, config: Config) -> DataFrame:
    """Static serving convenience; production ranks inside ``foreachBatch``."""
    if events_df.isStreaming:
        raise ValueError("Use build_window_counts for streaming DataFrames")
    ranked = rank_trending_batch(build_window_counts(events_df, config), config)
    return select_top_k(ranked, config)
