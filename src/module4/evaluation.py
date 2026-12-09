"""Leakage-safe prior-only Hybrid evaluation and re-exported ranking APIs."""

from __future__ import annotations

from dataclasses import asdict
import math
import re

from .baselines import (  # noqa: F401
    global_popularity,
    personal_frequency,
    popularity_products,
    recency_weighted_reorder,
    split_truth_by_history,
)
from .metrics import (  # noqa: F401
    EVALUATION_KS,
    evaluate_at_k,
    evaluate_methods,
    evaluation_deltas,
    ranking_metrics,
)

PRIOR_ONLY_HYBRID_LAMBDAS = (0.0, 0.5, 0.7, 0.9, 1.0)
PRIOR_ONLY_HYBRID_KS = EVALUATION_KS
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def prior_only_hybrid_evaluation_provenance(
    source_receipt: dict,
    *,
    prior_eval_set: str,
    truth_eval_set: str,
    official_train_used_for_fit: bool,
    official_train_used_for_tuning: bool,
    mixed_module1_event_feed_used: bool,
) -> dict:
    """Validate and describe the split boundary for an offline Hybrid evaluation."""
    if prior_eval_set != "prior" or truth_eval_set != "train":
        raise ValueError("Hybrid evaluation requires prior-only features and official-train truth")
    if any(
        type(value) is not bool
        for value in (
            official_train_used_for_fit,
            official_train_used_for_tuning,
            mixed_module1_event_feed_used,
        )
    ):
        raise ValueError("evaluation provenance flags must be booleans")
    if official_train_used_for_fit or official_train_used_for_tuning:
        raise ValueError("official-train truth cannot be used for fitting or tuning")
    if mixed_module1_event_feed_used:
        raise ValueError("mixed Module 1 event feeds cannot provide leakage-safe trend provenance")
    inputs = source_receipt.get("inputs") if isinstance(source_receipt, dict) else None
    if not isinstance(inputs, dict):
        raise ValueError("source receipt is missing curated input identities")
    prior = inputs.get("order_products_prior")
    train = inputs.get("order_products_train")
    product_catalog = inputs.get("products")
    if not all(isinstance(item, dict) for item in (prior, train, product_catalog)):
        raise ValueError("source receipt must identify prior, train, and product catalog inputs")
    prior_sha = str(prior.get("sha256", "")).lower()
    train_sha = str(train.get("sha256", "")).lower()
    product_sha = str(product_catalog.get("sha256", "")).lower()
    receipt_sha = str(source_receipt.get("receipt_sha256", "")).lower()
    if not all(_SHA256.fullmatch(value) for value in (prior_sha, train_sha, product_sha, receipt_sha)):
        raise ValueError("source receipt has invalid curated input SHA-256 identity")
    return {
        "status": "provenance_validated",
        "training_features_source": "curated order_products_prior joined only to orders.eval_set='prior'",
        "trend_candidate_source": "global product frequency aggregated from prior-only interactions",
        "truth_source": "curated order_products_train joined only to orders.eval_set='train'",
        "prior_source_sha256": prior_sha,
        "official_train_source_sha256": train_sha,
        "product_catalog_source_sha256": product_sha,
        "source_receipt_sha256": receipt_sha,
        "official_train_used_for_fit": False,
        "official_train_used_for_tuning": False,
        "mixed_module1_event_feed_used": False,
        "temporal_cutoff": (
            "official Instacart eval_set partition; no synthetic event-time cutoff is inferred"
        ),
        "streaming_trend_equivalence": (
            "not claimed; this is a prior-only global-frequency trend proxy, not Module 3 temporal trends"
        ),
    }


def validate_prior_only_hybrid_evaluation(evaluation: dict, source_receipt: dict) -> None:
    """Acceptance gate for a completed, provenance-backed Hybrid evaluation."""
    if not isinstance(evaluation, dict) or evaluation.get("status") != "evaluated":
        raise ValueError("prior-only Hybrid evaluation is missing or incomplete")
    if (
        not isinstance(evaluation.get("run_id"), str)
        or not isinstance(evaluation.get("model_version"), str)
        or not isinstance(evaluation.get("source_code_sha256"), str)
        or not _SHA256.fullmatch(evaluation["source_code_sha256"])
        or not isinstance(evaluation.get("als_parameters"), dict)
        or type(evaluation.get("catalog_size")) is not int
        or evaluation["catalog_size"] < 1
        or not isinstance(evaluation.get("cold_start_summary"), dict)
    ):
        raise ValueError("Hybrid evaluation is missing reproducibility or cold-start identities")
    provenance = evaluation.get("provenance")
    if not isinstance(provenance, dict):
        raise ValueError("prior-only Hybrid evaluation provenance is missing")
    inputs = source_receipt.get("inputs") if isinstance(source_receipt, dict) else None
    if not isinstance(inputs, dict):
        raise ValueError("validated source receipt is missing curated input identities")
    prior_input = inputs.get("order_products_prior")
    train_input = inputs.get("order_products_train")
    product_input = inputs.get("products")
    if not all(isinstance(item, dict) for item in (prior_input, train_input, product_input)):
        raise ValueError("validated source receipt is missing prior, train, or catalog input identities")
    expected_hashes = {
        "prior_source_sha256": prior_input.get("sha256"),
        "official_train_source_sha256": train_input.get("sha256"),
        "product_catalog_source_sha256": product_input.get("sha256"),
        "source_receipt_sha256": source_receipt.get("receipt_sha256"),
    }
    for field, expected in expected_hashes.items():
        if (
            not isinstance(expected, str)
            or not _SHA256.fullmatch(expected.lower())
            or provenance.get(field) != expected.lower()
        ):
            raise ValueError(f"Hybrid evaluation {field} does not match the validated source receipt")
    if any(
        provenance.get(field) is not False
        for field in (
            "official_train_used_for_fit",
            "official_train_used_for_tuning",
            "mixed_module1_event_feed_used",
        )
    ):
        raise ValueError("Hybrid evaluation provenance declares leakage or a mixed event feed")
    policy = evaluation.get("candidate_policy")
    if not isinstance(policy, dict) or policy.get("lambda_values_preregistered") != list(
        PRIOR_ONLY_HYBRID_LAMBDAS
    ):
        raise ValueError("Hybrid evaluation does not contain the preregistered lambda sweep")
    if policy.get("lambda_selection") != "fixed sweep; official-train truth is not used to select a value":
        raise ValueError("Hybrid lambda selection used an unapproved policy")
    if (
        policy.get("output_top_k") != max(PRIOR_ONLY_HYBRID_KS)
        or policy.get("epsilon") != 1e-12
        or policy.get("output_order") != "descending unrounded hybrid score, then ascending product_id"
    ):
        raise ValueError("Hybrid candidate ranking configuration is incomplete")
    if "not Module 3 temporal trends" not in str(provenance.get("streaming_trend_equivalence", "")):
        raise ValueError("Hybrid evaluation must disclose that its trend proxy is not Module 3 temporal trends")
    required_methods = {
        "als",
        "trend_only_prior_frequency",
        "global_popularity",
        "personal_frequency",
        *(f"hybrid_lambda_{value:.1f}".replace(".", "_") for value in PRIOR_ONLY_HYBRID_LAMBDAS),
    }
    cohorts = evaluation.get("cohorts")
    for cohort_name in ("all_official_train_users", "warm_users_and_all_truth_items"):
        cohort = cohorts.get(cohort_name) if isinstance(cohorts, dict) else None
        metrics = cohort.get("metrics") if isinstance(cohort, dict) else None
        if not isinstance(metrics, dict) or not required_methods.issubset(metrics):
            raise ValueError(f"Hybrid evaluation cohort {cohort_name} is incomplete")
        for method in required_methods:
            method_metrics = metrics[method]
            if not isinstance(method_metrics, dict) or not {
                str(k) for k in PRIOR_ONLY_HYBRID_KS
            }.issubset(method_metrics):
                raise ValueError(f"Hybrid evaluation method {method} is missing K=5/10/20 metrics")
            for k in map(str, PRIOR_ONLY_HYBRID_KS):
                metric_row = method_metrics[k]
                if (
                    not isinstance(metric_row, dict)
                    or metric_row.get("status") != "evaluated"
                    or type(metric_row.get("evaluated_users")) is not int
                    or metric_row["evaluated_users"] < 1
                ):
                    raise ValueError(f"Hybrid evaluation method {method} K={k} has no evaluated users")
                for metric in ("precision_at_k", "recall_at_k", "map_at_k", "ndcg_at_k"):
                    value = metric_row.get(metric)
                    if (
                        isinstance(value, bool)
                        or not isinstance(value, (int, float))
                        or not math.isfinite(value)
                        or not 0.0 <= value <= 1.0
                    ):
                        raise ValueError(f"Hybrid evaluation method {method} K={k} has invalid {metric}")


def prior_frequency_trend_products(interactions, top_m: int = 20):
    """Build a deterministic Top-M trend proxy without a single-partition Window."""
    from pyspark.sql import functions as F

    if type(top_m) is not int or not 1 <= top_m <= 20:
        raise ValueError("top_m must be an integer from 1 through 20")
    required = {"product_id", "purchase_count"}
    missing = required.difference(interactions.columns)
    if missing:
        raise ValueError(f"prior interactions: missing required columns {sorted(missing)}")
    counts = interactions.groupBy("product_id").agg(
        F.sum("purchase_count").cast("double").alias("_prior_product_count")
    )
    if counts.where(
        F.col("product_id").isNull()
        | (F.col("product_id") <= 0)
        | F.col("_prior_product_count").isNull()
        | F.isnan("_prior_product_count")
        | (F.col("_prior_product_count") <= 0)
        | (F.abs("_prior_product_count") == float("inf"))
    ).limit(1).count():
        raise ValueError("prior interactions contain invalid product-frequency values")
    top_rows = counts.orderBy(F.desc("_prior_product_count"), F.asc("product_id")).limit(top_m).collect()
    if not top_rows:
        raise ValueError("prior interactions have no positive product frequency")
    max_count = float(top_rows[0]._prior_product_count)
    if max_count <= 0:
        raise ValueError("prior interactions have no positive product frequency")
    numbered = [
        (int(row.product_id), float(row._prior_product_count) / (max_count + 1e-12), rank)
        for rank, row in enumerate(top_rows, start=1)
    ]
    return interactions.sparkSession.createDataFrame(
        numbered, "product_id int, trend_score double, trend_rank int"
    )


def prior_trend_only_recommendations(users, trend_products):
    """Expand the fixed prior-only Top-M list to a cohort without reading truth labels."""
    from pyspark.sql import functions as F

    return users.select("user_id").distinct().crossJoin(F.broadcast(trend_products)).select(
        "user_id", "product_id", F.col("trend_rank").cast("long").alias("als_rank")
    )


def offline_hybrid_recommendations(
    als_recommendations,
    users,
    trend_products,
    *,
    lambda_weight: float,
    top_k: int = 20,
    epsilon: float = 1e-12,
):
    """Create one distributed, deterministic ALS plus prior-trend candidate ranking."""
    from numbers import Real
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if isinstance(lambda_weight, bool) or not isinstance(lambda_weight, Real):
        raise ValueError("lambda_weight must be finite and within [0, 1]")
    lambda_weight = float(lambda_weight)
    if not 0.0 <= lambda_weight <= 1.0 or lambda_weight != lambda_weight:
        raise ValueError("lambda_weight must be finite and within [0, 1]")
    if type(top_k) is not int or not 1 <= top_k <= 20:
        raise ValueError("top_k must be an integer from 1 through 20")
    if (
        isinstance(epsilon, bool)
        or not isinstance(epsilon, Real)
        or not math.isfinite(float(epsilon))
        or epsilon <= 0.0
    ):
        raise ValueError("epsilon must be finite and positive")
    epsilon = float(epsilon)
    required = {"user_id", "product_id", "als_score"}
    missing = required.difference(als_recommendations.columns)
    if missing:
        raise ValueError(f"ALS recommendations: missing required columns {sorted(missing)}")

    user_window = Window.partitionBy("user_id")
    als = (
        als_recommendations.withColumn("_als_min", F.min("als_score").over(user_window))
        .withColumn("_als_max", F.max("als_score").over(user_window))
        .withColumn(
            "_normalized_als",
            F.when(
                F.col("_als_max") > F.col("_als_min"),
                (F.col("als_score") - F.col("_als_min"))
                / (F.col("_als_max") - F.col("_als_min") + F.lit(epsilon)),
            ).otherwise(F.lit(0.0)),
        )
        .select("user_id", "product_id", "_normalized_als")
        .withColumn("_normalized_trend", F.lit(0.0))
    )
    max_trend_score = trend_products.agg(F.max("trend_score").alias("max_score")).first().max_score
    trend_source = trend_products.withColumn(
        "_normalized_trend",
        F.col("trend_score") / (F.lit(float(max_trend_score)) + F.lit(epsilon))
        if max_trend_score is not None and max_trend_score > 0
        else F.lit(0.0),
    )
    trend = (
        users.select("user_id").distinct().crossJoin(
            F.broadcast(trend_source.select("product_id", "_normalized_trend"))
        )
        .select("user_id", "product_id", F.lit(0.0).alias("_normalized_als"), "_normalized_trend")
    )
    if lambda_weight == 0.0:
        selected = trend
    elif lambda_weight == 1.0:
        cold_trend = trend.join(als.select("user_id").distinct(), "user_id", "left_anti")
        selected = als.unionByName(cold_trend.withColumn("_normalized_als", F.col("_normalized_trend")))
    else:
        selected = als.unionByName(trend)
    candidates = (
        selected.groupBy("user_id", "product_id")
        .agg(
            F.max("_normalized_als").alias("_normalized_als"),
            F.max("_normalized_trend").alias("_normalized_trend"),
        )
        .withColumn(
            "_final_score",
            F.lit(lambda_weight) * F.col("_normalized_als")
            + F.lit(1.0 - lambda_weight) * F.col("_normalized_trend"),
        )
    )
    rank_window = Window.partitionBy("user_id").orderBy(F.desc("_final_score"), F.asc("product_id"))
    return (
        candidates.withColumn("als_rank", F.row_number().over(rank_window))
        .where(F.col("als_rank") <= top_k)
        .select("user_id", "product_id", "als_rank")
    )


def offline_three_way_hybrid_recommendations(
    model_recommendations,
    users,
    trend_products,
    graph_metrics,
    *,
    alpha: float = 0.5,
    beta: float = 0.2,
    gamma: float = 0.3,
    top_k: int = 20,
    epsilon: float = 1e-12,
):
    """Score offline candidates with the exact production 3-way (Model + PageRank + Trend) blend."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    user_window = Window.partitionBy("user_id")
    model_norm = (
        model_recommendations.withColumn("_m_min", F.min("als_score").over(user_window))
        .withColumn("_m_max", F.max("als_score").over(user_window))
        .withColumn(
            "_normalized_model",
            F.when(
                F.col("_m_max") > F.col("_m_min"),
                (F.col("als_score") - F.col("_m_min"))
                / (F.col("_m_max") - F.col("_m_min") + F.lit(epsilon)),
            ).otherwise(F.lit(0.0)),
        )
        .select("user_id", "product_id", "_normalized_model")
        .withColumn("_normalized_trend", F.lit(0.0))
    )
    max_trend_score = trend_products.agg(F.max("trend_score").alias("max_score")).first().max_score
    trend_source = trend_products.withColumn(
        "_normalized_trend",
        F.col("trend_score") / (F.lit(float(max_trend_score)) + F.lit(epsilon))
        if max_trend_score is not None and max_trend_score > 0
        else F.lit(0.0),
    )
    trend = (
        users.select("user_id").distinct().crossJoin(
            F.broadcast(trend_source.select("product_id", "_normalized_trend"))
        )
        .select("user_id", "product_id", F.lit(0.0).alias("_normalized_model"), "_normalized_trend")
    )
    if float(gamma) == 0.0:
        selected = model_norm
    else:
        selected = model_norm.unionByName(trend)
    candidates = selected.groupBy("user_id", "product_id").agg(
        F.max("_normalized_model").alias("_normalized_model"),
        F.max("_normalized_trend").alias("_normalized_trend"),
    )
    if graph_metrics is not None:
        pr_bounds = graph_metrics.agg(
            F.min(F.col("pagerank").cast("double")).alias("lo"),
            F.max(F.col("pagerank").cast("double")).alias("hi"),
        ).first()
        lo = float(pr_bounds.lo) if pr_bounds and pr_bounds.lo is not None else 0.0
        hi = float(pr_bounds.hi) if pr_bounds and pr_bounds.hi is not None else 0.0
        if hi > lo:
            pr_expr = (F.col("pagerank").cast("double") - F.lit(lo)) / F.lit((hi - lo) + epsilon)
        elif hi > 0.0:
            pr_expr = F.lit(1.0)
        else:
            pr_expr = F.lit(0.0)
        pr_frame = graph_metrics.select("product_id", pr_expr.alias("_normalized_pr"))
        candidates = candidates.join(F.broadcast(pr_frame), "product_id", "left").fillna({"_normalized_pr": 0.0})
    else:
        candidates = candidates.withColumn("_normalized_pr", F.lit(0.0))

    has_model_users = model_recommendations.select("user_id").distinct().withColumn("_has_model", F.lit(True))
    scored = (
        candidates.join(has_model_users, "user_id", "left")
        .withColumn(
            "_final_score",
            F.when(
                F.coalesce(F.col("_has_model"), F.lit(False)),
                F.lit(float(alpha)) * F.col("_normalized_model")
                + F.lit(float(beta)) * F.col("_normalized_pr")
                + F.lit(float(gamma)) * F.col("_normalized_trend"),
            ).otherwise(F.col("_normalized_trend")),
        )
    )
    rank_window = Window.partitionBy("user_id").orderBy(F.desc("_final_score"), F.asc("product_id"))
    return (
        scored.withColumn("als_rank", F.row_number().over(rank_window))
        .where(F.col("als_rank") <= top_k)
        .select("user_id", "product_id", "als_rank")
    )


def evaluate_prior_only_hybrid(
    interactions,
    als_recommendations,
    train_truth,
    all_users,
    warm_users,
    global_baseline,
    personal_baseline,
    catalog_size,
    source_receipt,
    cold_start_summary,
    run_id,
    model_version,
    source_code_sha256,
    als_params,
    ks=PRIOR_ONLY_HYBRID_KS,
    *,
    unified_recommendations=None,
    graph_metrics=None,
):
    """Compare fixed Hybrid lambda values using only prior-derived candidates."""
    from pyspark import StorageLevel

    provenance = prior_only_hybrid_evaluation_provenance(
        source_receipt,
        prior_eval_set="prior",
        truth_eval_set="train",
        official_train_used_for_fit=False,
        official_train_used_for_tuning=False,
        mixed_module1_event_feed_used=False,
    )
    trend_products = prior_frequency_trend_products(interactions, top_m=20).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    trend_only = prior_trend_only_recommendations(all_users, trend_products).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    warm_truth = train_truth.join(warm_users, "user_id", "inner").persist(StorageLevel.MEMORY_AND_DISK)
    cohorts = {
        "all_official_train_users": (all_users, train_truth),
        "warm_users_and_all_truth_items": (warm_users, warm_truth),
    }
    result = {
        "status": "evaluated",
        "run_id": run_id,
        "model_version": model_version,
        "source_code_sha256": source_code_sha256,
        "als_parameters": asdict(als_params),
        "catalog_size": catalog_size,
        "provenance": provenance,
        "candidate_policy": {
            "als_source": (
                "prior-only Module 4A recommendations with the established prior-global-popularity "
                "fallback for users without ALS factors"
            ),
            "trend_source": "global prior-frequency Top-20 proxy",
            "candidate_union": "ALS Top-20 and the same fixed prior-only trend Top-20 for each cohort user",
            "score_normalization": "per-user min-max ALS and Top-M max-normalized prior product frequency",
            "output_order": "descending unrounded hybrid score, then ascending product_id",
            "epsilon": 1e-12,
            "output_top_k": max(ks),
            "lambda_values_preregistered": list(PRIOR_ONLY_HYBRID_LAMBDAS),
            "lambda_selection": "fixed sweep; official-train truth is not used to select a value",
        },
        "cold_start_summary": cold_start_summary,
        "cohorts": {},
        "interpretation_boundary": (
            "Metrics compare held-out official-train truth with prior-only recommendations. "
            "They do not establish that Hybrid or ALS is superior, and the frequency proxy "
            "is not equivalent to temporal Module 3 trends."
        ),
    }
    try:
        baseline_frames = {
            "als": als_recommendations,
            "trend_only_prior_frequency": trend_only,
            "global_popularity": global_baseline,
            "personal_frequency": personal_baseline,
        }
        for cohort_name, (cohort_users, cohort_truth) in cohorts.items():
            result["cohorts"][cohort_name] = {
                "users": cohort_users.select("user_id").distinct().count(),
                "metrics": {
                    name: evaluate_at_k(
                        frame.join(cohort_users, "user_id", "inner"),
                        cohort_truth,
                        ks,
                        catalog_size=catalog_size,
                    )
                    for name, frame in baseline_frames.items()
                },
            }
        for lambda_weight in PRIOR_ONLY_HYBRID_LAMBDAS:
            method_name = f"hybrid_lambda_{lambda_weight:.1f}".replace(".", "_")
            predictions = offline_hybrid_recommendations(
                als_recommendations,
                all_users,
                trend_products,
                lambda_weight=lambda_weight,
                top_k=max(ks),
            ).persist(StorageLevel.MEMORY_AND_DISK)
            try:
                for cohort_name, (cohort_users, cohort_truth) in cohorts.items():
                    result["cohorts"][cohort_name]["metrics"][method_name] = evaluate_at_k(
                        predictions.join(cohort_users, "user_id", "inner"),
                        cohort_truth,
                        ks,
                        catalog_size=catalog_size,
                    )
            finally:
                predictions.unpersist(blocking=False)
        from .hybrid.config import HybridRankingConfig

        hybrid_cfg = HybridRankingConfig.from_pipeline_config()
        three_way_sources = [("hybrid_3way_als", als_recommendations)]
        if unified_recommendations is not None:
            three_way_sources.append(("hybrid_3way_unified_ranker", unified_recommendations))
        for method_name, source_frame in three_way_sources:
            predictions = offline_three_way_hybrid_recommendations(
                source_frame,
                all_users,
                trend_products,
                graph_metrics,
                alpha=hybrid_cfg.alpha,
                beta=hybrid_cfg.beta,
                gamma=hybrid_cfg.gamma,
                top_k=max(ks),
            ).persist(StorageLevel.MEMORY_AND_DISK)
            try:
                for cohort_name, (cohort_users, cohort_truth) in cohorts.items():
                    result["cohorts"][cohort_name]["metrics"][method_name] = evaluate_at_k(
                        predictions.join(cohort_users, "user_id", "inner"),
                        cohort_truth,
                        ks,
                        catalog_size=catalog_size,
                    )
            finally:
                predictions.unpersist(blocking=False)

        for cohort in result["cohorts"].values():
            methods = cohort["metrics"]
            personal = methods.get("personal_frequency", {})
            cohort["deltas_vs_personal_frequency"] = {
                name: {
                    k: {
                        metric: (
                            values.get(k, {}).get(metric) - personal.get(k, {}).get(metric)
                            if values.get(k, {}).get(metric) is not None
                            and personal.get(k, {}).get(metric) is not None
                            else None
                        )
                        for metric in ("precision_at_k", "recall_at_k", "map_at_k", "ndcg_at_k")
                    }
                    for k in map(str, ks)
                }
                for name, values in methods.items()
                if name != "personal_frequency"
            }
        result["trend_products"] = trend_products.count()
        return result
    finally:
        warm_truth.unpersist(blocking=False)
        trend_only.unpersist(blocking=False)
        trend_products.unpersist(blocking=False)
