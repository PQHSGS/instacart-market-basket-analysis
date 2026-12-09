"""Leakage-safe prior-only Hybrid evaluation and re-exported ranking APIs."""

from __future__ import annotations

from dataclasses import asdict
import math
import re

from .baselines import (  # noqa: F401
    global_popularity,
    personal_frequency,
    popularity_products,
    split_truth_by_history,
)
from .metrics import (  # noqa: F401
    EVALUATION_KS,
    evaluate_at_k,
    evaluate_methods,
    evaluation_deltas,
    ranking_metrics,
)

PRIOR_ONLY_HYBRID_KS = EVALUATION_KS
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def prior_only_hybrid_evaluation_provenance(
    source_receipt: dict,
    *,
    prior_eval_set: str = "prior",
    truth_eval_set: str = "train",
) -> dict:
    """Validate and describe the split boundary for an offline Hybrid evaluation."""
    if prior_eval_set != "prior" or truth_eval_set != "train":
        raise ValueError("Hybrid evaluation requires prior-only features and official-train truth")
    inputs = source_receipt.get("inputs") if isinstance(source_receipt, dict) else None
    if not isinstance(inputs, dict):
        raise ValueError("source receipt is missing curated input identities")
    prior = inputs.get("order_products_prior")
    train = inputs.get("order_products_train")
    product_catalog = inputs.get("products")
    if not all(isinstance(item, dict) for item in (prior, train, product_catalog)):
        raise ValueError("source receipt must identify prior, train, and product catalog inputs")
    for label, item in (
        ("order_products_prior", prior),
        ("order_products_train", train),
        ("products", product_catalog),
    ):
        if (
            not isinstance(item.get("table"), str)
            or not item["table"].strip()
            or type(item.get("snapshot_id")) is not int
            or item["snapshot_id"] < 0
        ):
            raise ValueError(f"source receipt has invalid Iceberg snapshot identity for {label}")
    receipt_sha = str(source_receipt.get("receipt_sha256", "")).lower()
    if not _SHA256.fullmatch(receipt_sha):
        raise ValueError("source receipt has invalid SHA-256 checksum")
    return {
        "status": "provenance_validated",
        "training_features_source": "curated order_products_prior joined only to orders.eval_set='prior'",
        "trend_candidate_source": "global product frequency aggregated from prior-only interactions",
        "truth_source": "curated order_products_train joined only to orders.eval_set='train'",
        "prior_table": prior["table"],
        "prior_snapshot_id": prior["snapshot_id"],
        "official_train_table": train["table"],
        "official_train_snapshot_id": train["snapshot_id"],
        "product_catalog_table": product_catalog["table"],
        "product_catalog_snapshot_id": product_catalog["snapshot_id"],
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
    expected_snapshots = {
        "prior_snapshot_id": prior_input.get("snapshot_id"),
        "official_train_snapshot_id": train_input.get("snapshot_id"),
        "product_catalog_snapshot_id": product_input.get("snapshot_id"),
    }
    for field, expected in expected_snapshots.items():
        if type(expected) is not int or expected < 0 or provenance.get(field) != expected:
            raise ValueError(f"Hybrid evaluation {field} does not match the validated source receipt")
    receipt_sha = source_receipt.get("receipt_sha256")
    if (
        not isinstance(receipt_sha, str)
        or not _SHA256.fullmatch(receipt_sha.lower())
        or provenance.get("source_receipt_sha256") != receipt_sha.lower()
    ):
        raise ValueError("Hybrid evaluation source_receipt_sha256 does not match the validated source receipt")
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
    if not isinstance(policy, dict) or not isinstance(policy.get("weights"), dict):
        raise ValueError("Hybrid evaluation candidate_policy weights are missing")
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
        "hybrid_3way_als",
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
        .withColumn("_in_model", F.lit(True))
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
        .select(
            "user_id",
            "product_id",
            F.lit(0.0).alias("_normalized_model"),
            "_normalized_trend",
            F.lit(False).alias("_in_model"),
        )
    )
    if float(alpha) == 0.0 and float(beta) == 0.0:
        selected = trend
    else:
        selected = model_norm.unionByName(trend)
    candidates = selected.groupBy("user_id", "product_id").agg(
        F.max("_normalized_model").alias("_normalized_model"),
        F.max("_normalized_trend").alias("_normalized_trend"),
        F.max("_in_model").alias("_in_model"),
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
    candidates = candidates.join(has_model_users, "user_id", "left")
    if float(gamma) == 0.0:
        candidates = candidates.where(~F.coalesce(F.col("_has_model"), F.lit(False)) | F.col("_in_model"))
    scored = candidates.withColumn(
        "_final_score",
        F.when(
            F.coalesce(F.col("_has_model"), F.lit(False)),
            F.lit(float(alpha)) * F.col("_normalized_model")
            + F.lit(float(beta)) * F.col("_normalized_pr")
            + F.lit(float(gamma)) * F.col("_normalized_trend"),
        ).otherwise(F.col("_normalized_trend")),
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

    from .hybrid.config import HybridRankingConfig, load_ablation_weights

    hybrid_cfg = HybridRankingConfig.from_pipeline_config()
    provenance = prior_only_hybrid_evaluation_provenance(source_receipt)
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
            "score_normalization": "per-user min-max ALS, catalog PageRank min-max, and Top-M max-normalized prior product frequency",
            "output_order": "descending unrounded hybrid score, then ascending product_id",
            "epsilon": 1e-12,
            "output_top_k": max(ks),
            "weights": {"alpha": hybrid_cfg.alpha, "beta": hybrid_cfg.beta, "gamma": hybrid_cfg.gamma},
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

        sweep_source = unified_recommendations if unified_recommendations is not None else als_recommendations
        all_metrics = result["cohorts"]["all_official_train_users"]["metrics"]
        default_hybrid_key = "hybrid_3way_unified_ranker" if unified_recommendations is not None else "hybrid_3way_als"
        ablation_sweep = []
        for arm in load_ablation_weights():
            a_w, b_w, g_w = float(arm["alpha"]), float(arm["beta"]), float(arm["gamma"])
            if (
                abs(a_w - hybrid_cfg.alpha) < 1e-9
                and abs(b_w - hybrid_cfg.beta) < 1e-9
                and abs(g_w - hybrid_cfg.gamma) < 1e-9
            ):
                arm_metrics = all_metrics[default_hybrid_key]
            elif a_w == 0.0 and b_w == 0.0 and abs(g_w - 1.0) < 1e-9:
                arm_metrics = all_metrics["trend_only_prior_frequency"]
            else:
                arm_preds = offline_three_way_hybrid_recommendations(
                    sweep_source,
                    all_users,
                    trend_products,
                    graph_metrics,
                    alpha=a_w,
                    beta=b_w,
                    gamma=g_w,
                    top_k=max(ks),
                ).persist(StorageLevel.MEMORY_AND_DISK)
                try:
                    arm_metrics = evaluate_at_k(arm_preds, train_truth, ks, catalog_size=catalog_size)
                finally:
                    arm_preds.unpersist(blocking=False)
            ablation_sweep.append(
                {
                    "label": arm["label"],
                    "weights": {"alpha": a_w, "beta": b_w, "gamma": g_w},
                    "metrics": arm_metrics,
                }
            )
        result["ablation_sweep"] = ablation_sweep
        result["trend_products"] = trend_products.count()
        return result
    finally:
        warm_truth.unpersist(blocking=False)
        trend_only.unpersist(blocking=False)
        trend_products.unpersist(blocking=False)
