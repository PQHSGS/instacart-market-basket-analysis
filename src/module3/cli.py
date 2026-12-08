"""One fail-fast entry point for the speed layer.

Mirrors module2.cli: run_id + summary.json + status + code_digest + Spark eventlog.
Subcommands:
    validate                - Kafka + Mongo connectivity only, no streaming
    run                     - streaming query until Ctrl+C or --duration-seconds
    late-demo               - run + guidance to start producer with --inject late
    benchmark-throughput    - Proposal §15.4
    benchmark-partitions    - Proposal §15.5 (caller recreates topic per arm)
    all                     - validate + benchmark-throughput + benchmark-partitions
"""

from dataclasses import asdict
from pathlib import Path

from ..common.runtime import (
    SensitiveArgumentParser,
    env_report_metadata,
    finite_number,
    new_run_id,
    positive_int,
    redact_sensitive_text,
    redact_uri,
    safe_error_text,
    save_redacted_json,
    validate_run_id,
)
from ..common.spark import spark_conf_summary, stop_spark_safely
from .config import Config, MIN_BENCHMARK_SECONDS, session
from .kafka_utils import validate_kafka, validate_mongo


def main(argv=None):
    parser = SensitiveArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=[
            "validate",
            "run",
            "late-demo",
            "benchmark-throughput",
            "benchmark-partitions",
            "all",
        ],
    )
    parser.add_argument("--root", default=None)
    parser.add_argument("--master", default=None)
    parser.add_argument("--shuffle-partitions", type=int, default=None)
    parser.add_argument("--repetitions", type=int, default=None)
    parser.add_argument("--warmups", type=int, default=None)
    parser.add_argument("--output", type=Path, default=Path("results/module3"))
    parser.add_argument("--run-id", help="Stable caller-supplied evidence identity for an isolated orchestration run")

    # Kafka
    parser.add_argument("--bootstrap-servers", default=None)
    parser.add_argument("--topic", default=None)
    parser.add_argument("--starting-offsets", default=None)
    data_loss = parser.add_mutually_exclusive_group()
    data_loss.add_argument(
        "--fail-on-data-loss",
        dest="fail_on_data_loss",
        action="store_true",
        help="Fail if requested Kafka offsets are unavailable (default)",
    )
    data_loss.add_argument(
        "--allow-data-loss",
        dest="fail_on_data_loss",
        action="store_false",
        help="Explicitly allow Spark to skip unavailable Kafka offsets",
    )
    parser.set_defaults(fail_on_data_loss=None)

    # Windows / watermark / weights
    parser.add_argument("--window-short", default=None)
    parser.add_argument("--window-long", default=None)
    parser.add_argument("--slide", default=None)
    parser.add_argument("--watermark", default=None)
    parser.add_argument("--weight-short", type=float, default=None)
    parser.add_argument("--weight-long", type=float, default=None)
    parser.add_argument("--trigger-interval", default=None)

    # Mongo
    parser.add_argument("--mongodb-uri", default=None)
    parser.add_argument("--mongo-database", default=None)
    parser.add_argument("--mongo-collection", default=None)
    parser.add_argument(
        "--mongo-top-k-per-window",
        type=int,
        default=None,
        help="Rows retained per finalized event-time window after full ranking",
    )
    parser.add_argument(
        "--ttl-seconds",
        type=int,
        default=None,
        help="Mongo TTL on updated_at (default 7 days; 0 explicitly disables retention)",
    )
    bundle_publication = parser.add_mutually_exclusive_group()
    bundle_publication.add_argument(
        "--publish-trend-bundles",
        dest="publish_trend_bundles",
        action="store_true",
        help="Also publish immutable finalized-window documents to MongoDB",
    )
    bundle_publication.add_argument(
        "--no-publish-trend-bundles",
        dest="publish_trend_bundles",
        action="store_false",
        help="Disable optional finalized-window bundle publication",
    )
    parser.set_defaults(publish_trend_bundles=None)

    parser.add_argument(
        "--trend-source-namespace",
        default=None,
        help="Stable identity for this logical source/replay; do not use a run ID",
    )
    parser.add_argument(
        "--trend-source-scope",
        default=None,
        help="Descriptive source scope (defaults to unknown_or_mixed)",
    )

    # Run / benchmark durations
    parser.add_argument("--duration-seconds", type=int, default=60,
                        help="Stream run duration in seconds (run/late-demo/benchmarks). 0 = forever (until Ctrl+C).")
    parser.add_argument(
        "--checkpoint-id",
        default=None,
        help="Stable checkpoint identity to reuse across separate run processes (default: run_id).",
    )
    parser.add_argument(
        "--checkpoint-root",
        type=Path,
        default=None,
        help="Optional isolated checkpoint volume root; defaults beneath the run output directory.",
    )
    parser.add_argument(
        "--feed",
        type=Path,
        default=Path("data/synthesized/latest"),
        help="Module 1 feed used by benchmark producer orchestration",
    )
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        default=None,
        help="Maximum Kafka records processed per micro-batch trigger",
    )
    parser.add_argument(
        "--state-store-provider",
        choices=("rocksdb", "hdfs"),
        default=None,
        help="Spark Structured Streaming state store backend",
    )
    parser.add_argument(
        "--benchmark-events",
        type=int,
        default=500,
        help="Events produced in each benchmark trial",
    )
    parser.add_argument(
        "--benchmark-rates",
        default="100,500,0",
        help="Explicit producer events/second arms; 0 means unbounded bulk",
    )

    args = parser.parse_args(argv)
    if args.command != "validate" and args.duration_seconds < 0:
        raise ValueError("duration-seconds must be non-negative; 0 means an unbounded run")
    if args.command == "late-demo" and args.duration_seconds == 0:
        raise ValueError("late-demo requires a positive --duration-seconds")
    if args.command in {"all", "benchmark-throughput", "benchmark-partitions"}:
        if args.duration_seconds < MIN_BENCHMARK_SECONDS:
            raise ValueError(f"Benchmark trials require at least {MIN_BENCHMARK_SECONDS} seconds")
        positive_int(args.benchmark_events, "benchmark-events")
    if args.command in {"all", "benchmark-throughput"}:
        try:
            target_rates = tuple(float(value) for value in args.benchmark_rates.split(","))
        except ValueError:
            raise ValueError("benchmark-rates must contain finite non-negative rates") from None
        for rate in target_rates:
            finite_number(rate, "benchmark-rates", minimum=0)

    config_options = {
        "root": args.root,
        "master": args.master,
        "shuffle_partitions": args.shuffle_partitions,
        "repetitions": args.repetitions,
        "warmups": args.warmups,
        "bootstrap_servers": args.bootstrap_servers,
        "topic": args.topic,
        "starting_offsets": args.starting_offsets,
        "fail_on_data_loss": args.fail_on_data_loss,
        "max_offsets_per_trigger": args.max_offsets_per_trigger,
        "state_store_provider": args.state_store_provider,
        "window_short": args.window_short,
        "window_long": args.window_long,
        "slide": args.slide,
        "watermark": args.watermark,
        "weight_short": args.weight_short,
        "weight_long": args.weight_long,
        "trigger_interval": args.trigger_interval,
        "mongodb_uri": args.mongodb_uri,
        "mongo_database": args.mongo_database,
        "mongo_collection": args.mongo_collection,
        "mongo_top_k_per_window": args.mongo_top_k_per_window,
        "ttl_seconds": args.ttl_seconds,
        "publish_trend_bundles": args.publish_trend_bundles,
        "trend_source_namespace": args.trend_source_namespace,
        "trend_source_scope": args.trend_source_scope,
    }
    config = Config.from_pipeline_config(**{name: value for name, value in config_options.items() if value is not None})

    run_id = args.run_id or new_run_id()
    try:
        validate_run_id(run_id)
    except ValueError as exc:
        parser.error(str(exc))
    output = args.output / run_id
    output.mkdir(parents=True, exist_ok=False)
    report = {
        "run_id": run_id,
        "status": "running",
        "environment": env_report_metadata(
            "MODULE3_COMMIT",
            config_payload={**asdict(config), "mongodb_uri": redact_uri(config.mongodb_uri)},
        ),
    }

    spark = None
    exit_code = 0
    try:
        # Validate is cheap and runs for all subcommands requiring Kafka/Mongo
        report["kafka_validation"] = validate_kafka(config)
        report["mongo_validation"] = validate_mongo(config)
        if not report["kafka_validation"].get("ok"):
            raise RuntimeError(f"Kafka validation failed: {report['kafka_validation'].get('error')}")
        if not report["mongo_validation"].get("ok"):
            raise RuntimeError(f"Mongo validation failed: {report['mongo_validation'].get('error')}")

        # For everything else we need a Spark session
        if args.command != "validate":
            from .stream import run_stream
            from .benchmark import benchmark_throughput, benchmark_kafka_partitions

            spark = session(config, output / "eventlog")
            report["environment"].update(
                spark=spark.version,
                java=spark._jvm.java.lang.System.getProperty("java.version"),
                spark_conf=spark_conf_summary(spark),
            )

        if args.command == "run":
            duration = args.duration_seconds if args.duration_seconds > 0 else None
            report["stream"] = run_stream(
                spark,
                config,
                output,
                run_id,
                duration_seconds=duration,
                checkpoint_id=args.checkpoint_id,
                checkpoint_root=args.checkpoint_root,
            )

        if args.command == "late-demo":
            from .demo import run_late_data_demo

            report["late_data_demo"] = run_late_data_demo(
                spark,
                config,
                output,
                run_id,
                duration_seconds=args.duration_seconds,
                checkpoint_id=args.checkpoint_id,
                checkpoint_root=args.checkpoint_root,
            )

        if args.command in ("all", "benchmark-throughput"):
            report["throughput_benchmark"] = benchmark_throughput(
                spark,
                config,
                output,
                duration_seconds=args.duration_seconds,
                feed=args.feed,
                event_count=args.benchmark_events,
                target_rates=target_rates,
            )
            print("[throughput_benchmark] complete", flush=True)

        if args.command in ("all", "benchmark-partitions"):
            report["partition_benchmark"] = benchmark_kafka_partitions(
                spark,
                config,
                output,
                duration_seconds=args.duration_seconds,
                feed=args.feed,
                event_count=args.benchmark_events,
            )
            print("[partition_benchmark] complete", flush=True)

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
