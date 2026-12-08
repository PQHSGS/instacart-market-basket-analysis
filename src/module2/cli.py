"""One fail-fast entry point; every experiment first validates its input."""

import argparse
from dataclasses import asdict
import os
from pathlib import Path

from ..common.runtime import (
    env_report_metadata,
    new_run_id,
    redact_sensitive_text,
    safe_error_text,
    save_redacted_json,
    validate_run_id,
)
from ..common.spark import spark_conf_summary, stop_spark_safely
from .config import Config, session
from .data import read_tables, validate, require
from .analytics import analyze, publish_mongo, tag_features
from .benchmarks import benchmark_joins, benchmark_partitions, benchmark_cache
from .eventlog import parse_event_logs, attach_metrics


def main(argv=None):
    """Return 0 on success or 1 after reporting a sanitized runtime failure."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=["validate", "stats", "benchmark-joins", "benchmark-partitions", "benchmark-cache", "all"],
    )
    parser.add_argument("--root", default=None)
    parser.add_argument("--master", default=None)
    parser.add_argument("--shuffle-partitions", type=int, default=None)
    parser.add_argument("--repetitions", type=int, default=None)
    parser.add_argument("--warmups", type=int, default=None)
    parser.add_argument("--output", type=Path, default=Path("results/module2"))
    parser.add_argument("--run-id", help="Stable caller-supplied publication identity for a run-scoped retry")
    parser.add_argument("--min-support", type=int, default=None)
    parser.add_argument(
        "--source-events", type=Path, help="Also verify current local source against staging receipt"
    )
    parser.add_argument(
        "--skip-serving", action="store_true", help="Explicitly skip MongoDB publication (fixture/local runs)"
    )
    args = parser.parse_args(argv)
    if args.min_support is None:
        from ..common.runtime import REPOSITORY_ROOT, config_section, read_yaml_mapping

        args.min_support = int(
            config_section(read_yaml_mapping(REPOSITORY_ROOT / "config" / "pipeline.yaml"), "analytics")["min_support"]
        )
    require(args.min_support >= 1, "min-support must be positive")
    config_options = {"root": args.root, "master": args.master, "shuffle_partitions": args.shuffle_partitions,
                      "repetitions": args.repetitions, "warmups": args.warmups}
    config = Config.environment(**{name: value for name, value in config_options.items() if value is not None})
    run_id = args.run_id or new_run_id()
    try:
        validate_run_id(run_id, "run_id")
    except ValueError as exc:
        parser.error(str(exc))
    output = args.output / run_id
    output.mkdir(parents=True, exist_ok=False)
    report = {
        "run_id": run_id,
        "status": "running",
        "environment": env_report_metadata("MODULE2_COMMIT", config_payload=asdict(config)),
    }
    spark = None
    exit_code = 0
    try:
        spark = session(config, output / "eventlog")
        report["environment"].update(
            spark=spark.version,
            java=spark._jvm.java.lang.System.getProperty("java.version"),
            spark_conf=spark_conf_summary(spark),
        )
        tables = read_tables(spark, config)
        report["validation"] = validate(spark, config, tables)
        if args.source_events:
            from src.common.runtime import file_sha256

            require(
                file_sha256(args.source_events) == report["validation"]["source_receipt"]["source_sha256"],
                "Current source differs from the staged source",
            )
        print("[HANDOFF VALIDATION]", report["validation"]["counts"], flush=True)
        if args.command in ("all", "stats"):
            summary, outputs = analyze(spark, tables, report["validation"]["counts"], args.min_support)
            save_redacted_json(output / "analytics.json", summary)
            feature_timestamp = report["environment"]["timestamp_utc"]
            outputs["user_features"] = tag_features(outputs["user_features"], run_id, feature_timestamp)
            outputs["user_features"].write.mode("overwrite").parquet(config.features("user_features"))
            for name in (
                "batch_product_metrics",
                "department_metrics",
                "department_daily_trends",
                "department_hour_metrics",
            ):
                outputs[name].write.mode("error").parquet((output / name).resolve().as_uri())
            if not args.skip_serving:
                publish_mongo(
                    outputs, os.environ.get("MONGODB_URI", "mongodb://localhost:27017/instacart"), run_id
                )
            for frame in outputs.values():
                frame.unpersist(blocking=False)
            spark.catalog.clearCache()
            report["analytics"] = {
                "summary": "analytics.json",
                "mongo_published": not args.skip_serving,
                "user_features": config.features("user_features"),
                "feature_scope": "prior_only",
                "feature_run_id": run_id,
            }
        for command, key, function, argument in (
            ("benchmark-joins", "join_benchmark", benchmark_joins, tables),
            ("benchmark-partitions", "partition_pruning", benchmark_partitions, tables["interactions"]),
            ("benchmark-cache", "cache_benchmark", benchmark_cache, tables),
        ):
            if args.command in ("all", command):
                report[key] = function(spark, argument, config)
                print(f"[{key}] complete", flush=True)
        completed_spark = spark
        spark = None
        completed_spark.stop()
        attach_metrics(report, parse_event_logs(output / "eventlog"))
        report["status"] = "passed"
    except Exception as exc:
        exit_code = 1
        report.update(status="failed", error=safe_error_text(exc))
        print(f"[FAILED] {report['error']}", flush=True)
    finally:
        stop_error = stop_spark_safely(spark)
        if stop_error:
            exit_code = 1
            report.setdefault("cleanup_errors", []).append(f"Spark stop: {stop_error}")
            if report["status"] != "failed":
                report.update(status="failed", error=stop_error)
            print(f"[FAILED] Spark stop: {stop_error}", flush=True)
        save_redacted_json(output / "summary.json", report)
    print(redact_sensitive_text(f"[ARTIFACTS] {output.resolve()}"), flush=True)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
