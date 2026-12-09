"""Seeded pilot/full-holdout ALS experiments and deterministic model selection."""

from __future__ import annotations

from dataclasses import asdict
from pathlib import Path
import time
import traceback

from ..common.runtime import (
    REPOSITORY_ROOT,
    config_section,
    read_yaml_mapping,
    redact_sensitive_text,
    safe_error_text,
    save_redacted_json,
)
from ..common.spark import clear_job_group
from .als import ALSParams, _training_frame, fit_model, recommend_top_k
from .config import Config
from .data import build_prior_interactions
from .evaluation import global_popularity, personal_frequency, popularity_products, ranking_metrics


def _sample_users(frame, limit: int | None, seed: int):
    if limit is None or limit <= 0:
        return frame.select("user_id").distinct()
    from pyspark.sql import functions as F

    users = frame.select("user_id").distinct().withColumn(
        "stable_hash", F.xxhash64("user_id", F.lit(int(seed)))
    )
    return users.orderBy("stable_hash", "user_id").limit(limit).drop("stable_hash")


def _trial_grid(max_trials: int = 12) -> list[ALSParams]:
    if not 1 <= max_trials <= 12:
        raise ValueError("max_trials must be between 1 and 12")
    custom_params = None
    pipeline_cfg = REPOSITORY_ROOT / "config" / "pipeline.yaml"
    if pipeline_cfg.exists():
        als_cfg = config_section(read_yaml_mapping(pipeline_cfg), "models", "als")
        if set(als_cfg) - {
            "rank",
            "max_iter",
            "reg_param",
            "alpha",
            "strength_col",
            "recommendation_k",
            "als_blocks",
            "shuffle_partitions",
            "pilot_users",
            "max_trials",
        }:
            raise ValueError("models.als contains unsupported settings")
        if als_cfg:
            integer_params = {}
            for name, default in (("rank", 32), ("max_iter", 10)):
                value = als_cfg.get(name, default)
                if isinstance(value, bool) or isinstance(value, float) and not value.is_integer():
                    raise ValueError(f"models.als.{name} must be an integer")
                try:
                    integer_params[name] = int(value)
                except (TypeError, ValueError, OverflowError):
                    raise ValueError(f"models.als.{name} must be an integer") from None
            for name in ("reg_param", "alpha"):
                if isinstance(als_cfg.get(name), bool):
                    raise ValueError(f"models.als.{name} must be a finite number")
            try:
                reg_param = float(als_cfg.get("reg_param", 0.1))
                alpha = float(als_cfg.get("alpha", 10.0))
            except (TypeError, ValueError, OverflowError):
                raise ValueError("models.als reg_param and alpha must be finite numbers") from None
            custom_params = ALSParams(
                **integer_params, reg_param=reg_param, alpha=alpha,
                strength_col=str(als_cfg.get("strength_col", "strength_log")),
            )

    candidates = [
        custom_params or ALSParams(),
        ALSParams(rank=16, reg_param=0.01, alpha=10.0, max_iter=5, strength_col="strength_raw"),
        ALSParams(rank=16, reg_param=0.05, alpha=10.0, max_iter=10),
        ALSParams(rank=32, reg_param=0.05, alpha=10.0, max_iter=10),
        ALSParams(rank=32, reg_param=0.1, alpha=40.0, max_iter=10),
        ALSParams(rank=64, reg_param=0.1, alpha=10.0, max_iter=10),
        ALSParams(rank=16, reg_param=0.1, alpha=10.0, max_iter=15, strength_col="strength_log"),
        ALSParams(rank=32, reg_param=0.05, alpha=40.0, max_iter=10, strength_col="strength_log"),
        ALSParams(rank=64, reg_param=0.1, alpha=40.0, max_iter=10, strength_col="strength_log"),
        ALSParams(rank=16, reg_param=0.01, alpha=40.0, max_iter=10, strength_col="strength_log"),
        ALSParams(rank=32, reg_param=0.1, alpha=10.0, max_iter=5, strength_col="strength_raw"),
        ALSParams(rank=64, reg_param=0.05, alpha=10.0, max_iter=5, strength_col="strength_raw"),
    ]
    unique = {}
    for params in candidates:
        unique.setdefault(tuple(sorted(asdict(params).items())), params)
    return list(unique.values())[:max_trials]


def _metric_summary(recommendations, truth):
    return ranking_metrics(recommendations, truth, 10)


def _trial_order(trial):
    metrics = trial.get("metrics") or {}
    return (
        metrics.get("recall_at_k") if metrics.get("recall_at_k") is not None else -1.0,
        metrics.get("precision_at_k") if metrics.get("precision_at_k") is not None else -1.0,
        -trial.get("total_runtime_ms", float("inf")),
    )


def _run_trial(
    training_frame,
    users,
    truth,
    params: ALSParams,
    config: Config,
    *,
    spark_context,
    phase: str,
    trial_id: int,
    input_interactions: int,
    input_users: int,
    input_products: int,
    job_group: str,
    job_description: str,
    pilot_trial_id: int | None = None,
    validate_interactions: bool = False,
) -> dict:
    """Execute one bounded ALS fit/recommend/evaluation trial with guaranteed cleanup."""
    trial = {
        "trial_id": trial_id,
        **({"pilot_trial_id": pilot_trial_id} if pilot_trial_id is not None else {}),
        "phase": phase,
        "params": asdict(params),
        "seed": config.seed,
        "input_interactions": input_interactions,
        "input_users": input_users,
        "input_products": input_products,
        "status": "failed",
    }
    total_started = time.perf_counter()
    model = None
    recommendations = None
    spark_context.setJobGroup(job_group, job_description, True)
    try:
        fit_started = time.perf_counter()
        model = fit_model(
            training_frame,
            params,
            config.seed,
            config.als_blocks,
            validate_interactions=validate_interactions,
        )
        trial["fit_runtime_ms"] = round((time.perf_counter() - fit_started) * 1000, 3)
        trial["user_factors"] = model.userFactors.count()
        trial["item_factors"] = model.itemFactors.count()
        recommend_started = time.perf_counter()
        recommendations = recommend_top_k(model, users, 10)
        trial["recommendation_runtime_ms"] = round((time.perf_counter() - recommend_started) * 1000, 3)
        evaluation_started = time.perf_counter()
        trial["metrics"] = _metric_summary(recommendations, truth)
        trial["evaluation_runtime_ms"] = round((time.perf_counter() - evaluation_started) * 1000, 3)
        trial["status"] = "passed"
    except Exception as exc:
        trial["error"] = safe_error_text(exc)
        trial["traceback"] = redact_sensitive_text(traceback.format_exc())
    finally:
        clear_job_group(spark_context)
        if recommendations is not None:
            recommendations.unpersist(blocking=False)
        if model is not None:
            _unpersist_model(model)
    trial["total_runtime_ms"] = round((time.perf_counter() - total_started) * 1000, 3)
    return trial


def _unpersist_model(model):
    for factors in (model.userFactors, model.itemFactors):
        if factors is not None:
            factors.unpersist(blocking=False)


def tune_als(
    split,
    config: Config,
    pilot_users: int = 5000,
    max_trials: int = 12,
    evidence_path: Path | None = None,
) -> dict:
    """Run seeded pilot trials, then validate its best three on full internal holdout."""
    if pilot_users < 1:
        raise ValueError("pilot_users must be positive")
    if not 1 <= max_trials <= 12:
        raise ValueError("max_trials must be between 1 and 12")
    trial_params = _trial_grid(max_trials)
    from pyspark import StorageLevel
    started = time.perf_counter()
    full_training = build_prior_interactions(split["training"]).persist(StorageLevel.MEMORY_AND_DISK)
    full_training_rows = full_training.count()
    full_truth = split["validation_truth"].cache()
    full_truth.count()
    users = _sample_users(full_truth, pilot_users, config.seed).cache()
    pilot_training = full_training.join(users, "user_id", "inner").cache()
    pilot_truth = full_truth.join(users, "user_id", "inner").cache()
    state = {
        "status": "running",
        "seed": config.seed,
        "pilot_sampling": {"method": "xxhash64(user_id, seed), then user_id", "seed": config.seed},
        "pilot_users_requested": pilot_users,
        "pilot_users_actual": users.count(),
        "internal_training_interactions": full_training_rows,
        "pilot_training_interactions": pilot_training.count(),
        "max_pilot_trials": max_trials,
        "pilot_trials": [],
        "full_validation_trials": [],
        "official_train_used": False,
        "executor_shuffle_config": {
            "spark_master": config.master,
            "shuffle_partitions": config.shuffle_partitions,
        },
    }

    def checkpoint():
        if evidence_path is not None:
            save_redacted_json(evidence_path, state)

    full_users = None
    try:
        checkpoint()
        if state["pilot_users_actual"] == 0:
            state.update(
                status="not_performed",
                reason="no user has at least two prior orders; internal holdout is empty",
                selected_params=None,
            )
            checkpoint()
            return state

        spark_context = pilot_training.sparkSession.sparkContext
        spark_context.setJobGroup("module4.als.pilot_baseline", "Module 4 pilot baselines", True)
        pilot_fallback = None
        try:
            pilot_fallback = popularity_products(pilot_training, 20).persist(StorageLevel.MEMORY_AND_DISK)
            pilot_top10 = pilot_fallback.where("als_rank <= 10")
            baseline_frames = {
                "global_popularity": global_popularity(pilot_training, users, 10, pilot_top10),
                "personal_frequency": personal_frequency(pilot_training, users, 10, pilot_fallback),
            }
            state["pilot_baselines"] = {
                name: _metric_summary(frame, pilot_truth) for name, frame in baseline_frames.items()
            }
        finally:
            if pilot_fallback is not None:
                pilot_fallback.unpersist(blocking=False)
            clear_job_group(spark_context)
        pilot_input_users = state["pilot_users_actual"]
        pilot_input_products = pilot_training.select("product_id").distinct().count()
        # Validate once before launching pilot grid trials.
        _training_frame(pilot_training, trial_params[0].strength_col)
        for trial_id, params in enumerate(trial_params, 1):
            trial = _run_trial(
                pilot_training, users, pilot_truth, params, config,
                spark_context=spark_context,
                phase="pilot",
                trial_id=trial_id,
                input_interactions=state["pilot_training_interactions"],
                input_users=pilot_input_users,
                input_products=pilot_input_products,
                job_group=f"module4.als.pilot.{trial_id}",
                job_description=f"Module 4 ALS pilot trial {trial_id}",
                validate_interactions=False,
            )
            state["pilot_trials"].append(trial)
            checkpoint()

        pilot_passed = [trial for trial in state["pilot_trials"] if trial["status"] == "passed"]
        if not pilot_passed:
            state.update(status="failed", reason="all pilot ALS trials failed", selected_params=None)
            checkpoint()
            return state

        shortlist = sorted(pilot_passed, key=_trial_order, reverse=True)[:3]
        state["shortlist_trial_ids"] = [trial["trial_id"] for trial in shortlist]
        full_users = full_truth.select("user_id").cache()
        spark_context.setJobGroup("module4.als.full_baseline", "Module 4 full internal baselines", True)
        full_fallback = None
        try:
            full_fallback = popularity_products(full_training, 20).persist(StorageLevel.MEMORY_AND_DISK)
            full_top10 = full_fallback.where("als_rank <= 10")
            full_baselines = {
                "global_popularity": global_popularity(full_training, full_users, 10, full_top10),
                "personal_frequency": personal_frequency(full_training, full_users, 10, full_fallback),
            }
            state["full_validation_baselines"] = {
                name: _metric_summary(frame, full_truth) for name, frame in full_baselines.items()
            }
        finally:
            if full_fallback is not None:
                full_fallback.unpersist(blocking=False)
            clear_job_group(spark_context)
        full_input_users = full_users.count()
        full_input_products = full_training.select("product_id").distinct().count()
        _training_frame(full_training, trial_params[0].strength_col)
        for full_id, pilot_trial in enumerate(shortlist, 1):
            trial = _run_trial(
                full_training, full_users, full_truth, ALSParams(**pilot_trial["params"]), config,
                spark_context=spark_context,
                phase="full_internal_validation",
                trial_id=full_id,
                pilot_trial_id=pilot_trial["trial_id"],
                input_interactions=full_training_rows,
                input_users=full_input_users,
                input_products=full_input_products,
                job_group=f"module4.als.full_validation.{full_id}",
                job_description=f"Module 4 ALS full validation trial {full_id}",
                validate_interactions=False,
            )
            state["full_validation_trials"].append(trial)
            checkpoint()
        full_passed = [trial for trial in state["full_validation_trials"] if trial["status"] == "passed"]
        if not full_passed:
            state.update(
                status="failed",
                reason="all full-size internal validation trials failed",
                selected_params=None,
            )
            checkpoint()
            return state
        selected = max(full_passed, key=_trial_order)
        state.update(
            status="passed" if len(full_passed) == len(shortlist) else "incomplete",
            selected_trial_id=selected["trial_id"],
            selected_pilot_trial_id=selected["pilot_trial_id"],
            selected_params=selected["params"],
            selection_metric="full internal Recall@10, then Precision@10, then runtime",
            shortlist_requested=len(shortlist),
            shortlist_passed=len(full_passed),
            total_runtime_ms=round((time.perf_counter() - started) * 1000, 3),
        )
        checkpoint()
        return state
    except Exception as exc:
        state.update(
            status="failed",
            reason=safe_error_text(exc),
            traceback=redact_sensitive_text(traceback.format_exc()),
        )
        checkpoint()
        raise
    finally:
        if full_users is not None:
            full_users.unpersist(blocking=False)
        users.unpersist(blocking=False)
        pilot_training.unpersist(blocking=False)
        pilot_truth.unpersist(blocking=False)
        full_truth.unpersist(blocking=False)
        full_training.unpersist(blocking=False)
        for key in ("training", "validation"):
            frame = split.get(key)
            if frame is not None and hasattr(frame, "unpersist"):
                frame.unpersist(blocking=False)
