"""Module 4A ALS tuning, final model training, evaluation, and recommendation cohort builder."""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
import time

from ..common.runtime import (
    REPOSITORY_ROOT,
    config_section,
    read_yaml_mapping,
    redact_sensitive_text,
    save_json,
    save_redacted_json,
)
from ..common.spark import (
    clear_job_group,
    hdfs_exists,
    hdfs_read_json,
    hdfs_size_bytes,
    hdfs_write_json,
    stage_parquet,
)
from .als import (
    ALSParams,
    fit_model,
    load_model,
    model_summary,
    recommend_top_k,
    save_model,
)
from .baselines import (
    global_popularity,
    personal_frequency,
    popularity_products,
    recency_weighted_reorder,
    split_truth_by_history,
)
from .config import Config
from .data import build_prior_interactions, build_train_truth
from .evaluation import evaluate_prior_only_hybrid
from .metrics import EVALUATION_KS, evaluate_at_k, evaluate_methods, evaluation_deltas
from .ranker import fit_and_score_unified_ranker
from .split import make_internal_holdout
from .tuning import _unpersist_model, tune_als


def _log(msg: str) -> None:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now} UTC] {redact_sensitive_text(msg)}", flush=True)


def assert_recommendation_cohort(frame, requested_users, products, k: int, item_factor_count: int) -> dict:
    from pyspark.sql import functions as F

    expected_users = requested_users.select("user_id").distinct()
    actual_users = frame.select("user_id").distinct()
    missing = expected_users.join(actual_users, "user_id", "left_anti").take(1)
    unexpected = actual_users.join(expected_users, "user_id", "left_anti").take(1)
    if missing or unexpected:
        raise ValueError("recommendation user set does not match prior factor-backed users")
    target_rows = min(k, item_factor_count)
    counts = frame.groupBy("user_id").agg(
        F.count("*").alias("rows"),
        F.countDistinct("als_rank").alias("distinct_ranks"),
        F.countDistinct("product_id").alias("distinct_products"),
        F.min("als_rank").alias("min_rank"),
        F.max("als_rank").alias("max_rank"),
    )
    if counts.where(
        (F.col("rows") != target_rows)
        | (F.col("distinct_ranks") != F.col("rows"))
        | (F.col("distinct_products") != F.col("rows"))
        | (F.col("min_rank") != 1)
        | (F.col("max_rank") != F.col("rows"))
    ).limit(1).count():
        raise ValueError("recommendation ranks/products/counts do not satisfy the Top-K contract")
    if frame.where(
        F.col("user_id").isNull()
        | F.col("product_id").isNull()
        | (F.col("user_id") <= 0)
        | (F.col("product_id") <= 0)
        | F.col("als_score").isNull()
        | F.isnan("als_score")
        | (F.abs("als_score") == float("inf"))
    ).limit(1).count():
        raise ValueError("recommendation output contains invalid key/score values")
    if frame.select("product_id").distinct().join(
        F.broadcast(products.select("product_id").distinct()), "product_id", "left_anti"
    ).limit(1).count():
        raise ValueError("recommendation output references products outside catalog")
    expected_count = expected_users.count()
    actual_count = actual_users.count()
    return {
        "requested_users": expected_count,
        "generated_users": actual_count,
        "expected_rows": expected_count * target_rows,
        "actual_rows": frame.count(),
        "products_per_user": target_rows,
        "user_set_exact": True,
        "rank_product_keys_unique": True,
        "product_foreign_keys_valid": True,
    }


def run_als(
    spark,
    tables,
    prior,
    config: Config,
    run_id: str,
    model_version: str,
    input_receipt: dict,
    code_hash: str,
    output: Path,
    pilot_users: int = 5000,
    max_trials: int = 12,
    *,
    graph_edges=None,
    graph_metrics=None,
) -> dict:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    started = time.perf_counter()
    _log("[MODULE 4][PHASE 1/7] Building prior interactions & holdout split...")
    cached = []
    publish_recommendations_frame = None
    retain_publish_frame = False
    try:
        interactions = stage_parquet(build_prior_interactions(prior), "als_interactions")
        train_truth = stage_parquet(build_train_truth(tables), "als_train_truth")
        all_prior_users = stage_parquet(prior.select("user_id").distinct(), "als_prior_users")
        cached.extend((interactions, train_truth, all_prior_users))

        official_train_orders = tables["orders"].where("eval_set = 'train'").select("order_id")
        split = make_internal_holdout(prior, official_train_orders)
        save_redacted_json(output / "split_summary.json", split["summary"])

        _log(f"[MODULE 4][PHASE 2/7] Tuning ALS hyperparameters ({pilot_users} pilot users, max {max_trials} trials)...")
        tuning = tune_als(
            split,
            config,
            pilot_users,
            max_trials,
            evidence_path=output / "als_trials.json",
        )
        if tuning["status"] != "passed" or not tuning.get("selected_params"):
            raise RuntimeError(f"ALS tuning did not select a validated model: {tuning.get('reason')}")

        spark.sparkContext.setJobGroup("module4.als.final", "Module 4 final prior-only ALS model", True)
        selected = ALSParams(**tuning["selected_params"])
        _log(
            f"[MODULE 4][PHASE 3/7] Selected ALS params: rank={selected.rank}, "
            f"max_iter={selected.max_iter}, alpha={selected.alpha}"
        )
        model_path = config.model_path(model_version)
        marker_path = model_path + ".module4.json"
        expected_model_metadata = {
            "model_version": model_version,
            "params": asdict(selected),
            "seed": config.seed,
            "als_blocks": config.als_blocks,
            "source_receipt_sha256": input_receipt["receipt_sha256"],
            "source_code_sha256": code_hash,
            "interaction_users": interactions.select("user_id").distinct().count(),
            "interaction_products": interactions.select("product_id").distinct().count(),
            "interaction_rows": interactions.count(),
        }
        reused = False
        if hdfs_exists(spark, model_path):
            if not hdfs_exists(spark, marker_path):
                raise FileExistsError(
                    f"Model path exists without Module 4 metadata; refusing to overwrite: {model_path}"
                )
            if hdfs_read_json(spark, marker_path) != expected_model_metadata:
                raise ValueError("existing model version has different source/config/code metadata")
            model = load_model(model_path)
            reused = True
            _log(f"[MODULE 4][PHASE 4/7] Reused existing verified model from HDFS: {model_path}")
        else:
            _log("[MODULE 4][PHASE 3/7] Fitting final ALS model...")
            model = fit_model(interactions, selected, config.seed, config.als_blocks, validate_interactions=False)
            _log("[MODULE 4][PHASE 4/7] Verifying save/reload reproducibility on HDFS...")
            verification_user_ids = [
                r.user_id
                for r in interactions.select("user_id").distinct().orderBy("user_id").limit(5).collect()
            ]
            verification_users = spark.createDataFrame([(u,) for u in verification_user_ids], "user_id int")
            verification = recommend_top_k(model, verification_users, config.recommendation_k)
            try:
                before_save = verification.orderBy("user_id", "als_rank").collect()
            finally:
                verification.unpersist(blocking=False)
            _log(f"[MODULE 4][PHASE 4/7] Saving model to {model_path}...")
            save_model(model, model_path)
            hdfs_write_json(spark, marker_path, expected_model_metadata)
            _unpersist_model(model)
            _log("[MODULE 4][PHASE 4/7] Reloading model from HDFS and verifying Top-K matches...")
            model = load_model(model_path)
            verification = recommend_top_k(model, verification_users, config.recommendation_k)
            try:
                after_load = verification.orderBy("user_id", "als_rank").collect()
            finally:
                verification.unpersist(blocking=False)
            if len(before_save) != len(after_load) or any(
                (left.user_id, left.product_id, left.als_rank) != (right.user_id, right.product_id, right.als_rank)
                or abs(left.als_score - right.als_score) > 1e-6
                for left, right in zip(before_save, after_load)
            ):
                raise ValueError("saved/reloaded ALS recommendation verification failed")
            _log("[MODULE 4][PHASE 4/7] Save/reload verification passed with exact Top-K tolerance <= 1e-6.")

        model_report = model_summary(model, selected, config.seed, interactions, config.als_blocks)
        if model_report["user_factors"] != expected_model_metadata["interaction_users"]:
            raise ValueError("saved ALS user-factor count does not match prior interaction users")
        if model_report["product_factors"] != expected_model_metadata["interaction_products"]:
            raise ValueError("saved ALS item-factor count does not match prior interaction products")
        model_report.update(
            {
                **expected_model_metadata,
                "model_path": model_path,
                "reused_existing_model": reused,
                "save_load_verified": True,
                "save_load_recommendation_tolerance": 1e-6,
                "model_bytes": hdfs_size_bytes(spark, model_path),
            }
        )
        save_redacted_json(output / "als_model.json", model_report)

        factor_users = model.userFactors.select(F.col("id").alias("user_id")).distinct().persist(StorageLevel.MEMORY_AND_DISK)
        factor_items = model.itemFactors.select(F.col("id").alias("product_id")).distinct().persist(StorageLevel.MEMORY_AND_DISK)
        cached.extend((factor_users, factor_items))
        if (
            all_prior_users.join(factor_users, "user_id", "left_anti").limit(1).count()
            or factor_users.join(all_prior_users, "user_id", "left_anti").limit(1).count()
        ):
            raise ValueError("ALS user factors do not exactly match prior-active users")

        truth_users = train_truth.select("user_id").distinct().persist(StorageLevel.MEMORY_AND_DISK)
        cached.append(truth_users)
        truth_items = train_truth.select("user_id", F.explode("ground_truth").alias("product_id"))
        warm_truth_users = (
            truth_users.join(factor_users, "user_id", "inner")
            .join(
                truth_items.select("user_id", "product_id")
                .distinct()
                .join(factor_items, "product_id", "left_anti")
                .select("user_id")
                .distinct(),
                "user_id",
                "left_anti",
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        cached.append(warm_truth_users)
        cold_truth_items = truth_items.select("product_id").distinct().join(factor_items, "product_id", "left_anti")
        cold_truth_users = truth_items.join(cold_truth_items, "product_id").select("user_id").distinct()
        warm_truth_items = truth_items.select("product_id").distinct().join(factor_items, "product_id")
        warm_truth_users_with_item = truth_items.join(factor_items, "product_id").select("user_id").distinct()
        mixed_users = warm_truth_users_with_item.join(cold_truth_users, "user_id", "inner")

        evaluation_k = max(max(EVALUATION_KS), config.recommendation_k)
        fallback_products = popularity_products(interactions, 2 * evaluation_k).persist(StorageLevel.MEMORY_AND_DISK)
        popular_products = (
            fallback_products.where(F.col("als_rank") <= evaluation_k).persist(StorageLevel.MEMORY_AND_DISK)
        )
        cached.extend((fallback_products, popular_products))

        reorder_config = config_section(
            read_yaml_mapping(REPOSITORY_ROOT / "config" / "pipeline.yaml"), "models", "reorder"
        )
        reorder_half_life = reorder_config["half_life_orders"]

        all_factor_recommendations = recommend_top_k(model, factor_users, evaluation_k)
        cached.append(all_factor_recommendations)
        reorder_all_users = recency_weighted_reorder(
            prior, truth_users, evaluation_k, reorder_half_life, fallback_products
        ).persist(StorageLevel.MEMORY_AND_DISK)
        cached.append(reorder_all_users)

        _log("[MODULE 4][PHASE 5/7] Fitting vectorized Stage-1+Stage-2 MLlib ranker (History + ALS + 1-Hop Graph)...")
        ranker_result = fit_and_score_unified_ranker(
            spark=spark,
            tables=tables,
            full_prior=prior,
            split=split,
            selected_als=selected,
            final_als_model=model,
            factor_users=factor_users,
            graph_edges=graph_edges,
            graph_metrics=graph_metrics,
            config=config,
            evaluation_k=evaluation_k,
            full_interactions=interactions,
        )
        unified_all_users = ranker_result["recommendations"]
        cached.append(unified_all_users)
        save_redacted_json(output / "ranker_summary.json", ranker_result["summary"])

        publish_recommendations_frame = stage_parquet(
            unified_all_users.where(F.col("als_rank") <= config.recommendation_k),
            "publish_recommendations",
        )
        publication_validation = assert_recommendation_cohort(
            publish_recommendations_frame,
            all_prior_users,
            tables["products"],
            config.recommendation_k,
            model_report["product_factors"],
        )

        all_als_for_truth = all_factor_recommendations.join(truth_users, "user_id", "inner")
        no_factor_predictions = truth_users.join(
            all_als_for_truth.select("user_id").distinct(), "user_id", "left_anti"
        )
        all_als_recommendations = all_als_for_truth.unionByName(
            global_popularity(interactions, no_factor_predictions, evaluation_k, popular_products)
        ).persist(StorageLevel.MEMORY_AND_DISK)
        all_global = global_popularity(
            interactions, truth_users, evaluation_k, popular_products
        ).persist(StorageLevel.MEMORY_AND_DISK)
        all_personal = personal_frequency(
            interactions, truth_users, evaluation_k, fallback_products
        ).persist(StorageLevel.MEMORY_AND_DISK)
        cached.extend((all_als_recommendations, all_global, all_personal))

        catalog_size = tables["products"].select("product_id").distinct().count()
        truth_user_count = truth_users.count()
        users_with_factors = truth_users.join(factor_users, "user_id").count()
        all_truth_summary = {
            "users": truth_user_count,
            "users_with_user_factors": users_with_factors,
            "users_without_user_factors": truth_user_count - users_with_factors,
            "cold_truth_products": cold_truth_items.count(),
            "truth_products": truth_items.select("product_id").distinct().count(),
            "truth_products_with_item_factors": warm_truth_items.count(),
            "users_with_mixed_warm_and_cold_truth": mixed_users.count(),
        }
        cohort_reports = {
            "all_official_train_users": {
                "users": truth_user_count,
                "definition": "all users with non-empty official train truth; cold items remain in denominator",
                "metrics": evaluate_methods(
                    {
                        "unified_ranker": unified_all_users.join(truth_users, "user_id", "inner").select(
                            "user_id", "product_id", "als_score", "als_rank"
                        ),
                        "als": all_als_recommendations,
                        "global_popularity": all_global,
                        "personal_frequency": all_personal,
                    },
                    train_truth,
                    catalog_size,
                ),
            },
            "warm_users_and_all_truth_items": {
                "users": warm_truth_users.count(),
                "definition": "user factor exists and every official train truth product has an item factor",
                "metrics": evaluate_methods(
                    {
                        "unified_ranker": unified_all_users.join(warm_truth_users, "user_id", "inner").select(
                            "user_id", "product_id", "als_score", "als_rank"
                        ),
                        "als": all_factor_recommendations.join(warm_truth_users, "user_id", "inner"),
                        "global_popularity": all_global.join(warm_truth_users, "user_id", "left_semi"),
                        "personal_frequency": all_personal.join(warm_truth_users, "user_id", "left_semi"),
                    },
                    train_truth.join(warm_truth_users, "user_id", "inner"),
                    catalog_size,
                ),
            },
        }
        truth_cohorts = split_truth_by_history(train_truth, interactions).persist(StorageLevel.MEMORY_AND_DISK)
        reorder_predictions = reorder_all_users.join(truth_users, "user_id", "left_semi").persist(
            StorageLevel.MEMORY_AND_DISK
        )
        unified_predictions = (
            unified_all_users.join(truth_users, "user_id", "left_semi")
            .select("user_id", "product_id", "als_score", "als_rank")
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        cached.extend((truth_cohorts, reorder_predictions, unified_predictions))

        reorder_metrics = {
            "all_official_train_users": evaluate_at_k(
                reorder_predictions, train_truth, EVALUATION_KS, catalog_size=catalog_size
            ),
            "unified_ranker": evaluate_at_k(
                unified_predictions, train_truth, EVALUATION_KS, catalog_size=catalog_size
            ),
        }
        subgroup_reports = {}
        for subgroup, array_col in (("reordered", "reordered_truth"), ("new_to_user", "new_to_user_truth")):
            subgroup_truth = truth_cohorts.select(
                "user_id", F.col(array_col).alias("ground_truth")
            ).where(F.size("ground_truth") > 0)
            subgroup_users = subgroup_truth.select("user_id")
            reorder_metrics[subgroup] = evaluate_at_k(
                reorder_predictions, subgroup_truth, EVALUATION_KS, catalog_size=catalog_size
            )
            subgroup_reports[subgroup] = {
                "users": subgroup_users.count(),
                "metrics": evaluate_methods(
                    {
                        "als": all_als_recommendations.join(subgroup_users, "user_id", "left_semi"),
                        "global_popularity": all_global.join(subgroup_users, "user_id", "left_semi"),
                        "personal_frequency": all_personal.join(subgroup_users, "user_id", "left_semi"),
                    },
                    subgroup_truth,
                    catalog_size,
                ),
            }
        save_json(
            output / "reorder_evaluation.json",
            {
                "run_id": run_id,
                "source_code_sha256": code_hash,
                "half_life_orders": reorder_half_life,
                "fit_scope": "prior purchases only",
                "evaluation_scope": "official train baskets",
                "metrics": reorder_metrics,
            },
        )
        evaluation = {
            "ground_truth": "official order_products_train, distinct product IDs per user",
            "official_test_truth_available": False,
            "cohort_exclusion": "users with empty official train truth are excluded and counted in data report",
            "ks": list(EVALUATION_KS),
            "truth_summary": all_truth_summary,
            "cohorts": cohort_reports,
            "history_subgroups": subgroup_reports,
            "als_vs_baseline_deltas": evaluation_deltas(cohort_reports),
            "fallback": "global prior popularity for users without ALS user factors in all-user evaluation only",
        }
        hybrid_evaluation = evaluate_prior_only_hybrid(
            interactions=interactions,
            als_recommendations=all_als_recommendations,
            train_truth=train_truth,
            all_users=truth_users,
            warm_users=warm_truth_users,
            global_baseline=all_global,
            personal_baseline=all_personal,
            catalog_size=catalog_size,
            source_receipt=input_receipt,
            cold_start_summary=all_truth_summary,
            run_id=run_id,
            model_version=model_version,
            source_code_sha256=code_hash,
            als_params=selected,
            unified_recommendations=unified_all_users.join(truth_users, "user_id", "inner").select(
                "user_id", "product_id", "als_score", "als_rank"
            ),
            graph_metrics=graph_metrics,
        )
        save_redacted_json(output / "hybrid_evaluation.json", hybrid_evaluation)
        if config.recommendation_k < max(EVALUATION_KS):
            evaluation["publication_k"] = config.recommendation_k
            evaluation["evaluation_k"] = evaluation_k
        tuning["final_model"] = model_report
        retain_publish_frame = True
        return {
            "tuning": tuning,
            "ranker": ranker_result["summary"],
            "split_summary": split["summary"],
            "evaluation": evaluation,
            "hybrid_evaluation": hybrid_evaluation,
            "model": model_report,
            "recommendation_validation": publication_validation,
            "mongo": {"published": False, "skipped": True},
            "recommendations": publish_recommendations_frame,
            "duration_ms": round((time.perf_counter() - started) * 1000, 3),
        }
    finally:
        clear_job_group(spark.sparkContext)
        for frame in reversed(cached):
            frame.unpersist(blocking=False)
        if not retain_publish_frame and publish_recommendations_frame is not None:
            publish_recommendations_frame.unpersist(blocking=False)
