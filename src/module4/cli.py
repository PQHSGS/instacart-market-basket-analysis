"""End-to-end Module 4A/4B runner, validation gates and evidence writer."""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import importlib.metadata
import json
from pathlib import Path
import sys
import time
import traceback
import uuid

from ..common.mongo import mongo_client
from ..common.runtime import (
    REPOSITORY_ROOT,
    SensitiveArgumentParser,
    env_report_metadata,
    new_run_id,
    redact_arguments,
    redact_sensitive_text,
    redact_sensitive_values,
    redact_uri,
    safe_error_text,
    save_json,
    save_redacted_json,
    validate_run_id,
)
from ..common.spark import clear_job_group, spark_conf_summary, stage_parquet, stop_spark_safely
from .als_pipeline import run_als
from .config import Config, session
from .data import enrich_prior, read_inputs, read_user_features, validate_inputs, validate_source_receipts
from .graph_pipeline import run_graph
from .sink_mongo import (
    publication_lock,
    publish_graph_metrics,
    publish_recommendations,
    update_pair_readiness,
)
from .tuning import _trial_grid, tune_als  # noqa: F401


def source_digest() -> str:
    """Hash code and pinned runtime declarations that can change this run."""
    digest = hashlib.sha256()
    paths = [
        *REPOSITORY_ROOT.joinpath("src/module4").glob("*.py"),
        *REPOSITORY_ROOT.joinpath("src/module4/hybrid").glob("*.py"),
        *REPOSITORY_ROOT.joinpath("src/common").glob("*.py"),
        REPOSITORY_ROOT / "config/pipeline.yaml",
        REPOSITORY_ROOT / "scripts/module4.py",
        REPOSITORY_ROOT / "scripts/module4_smoke.py",
        REPOSITORY_ROOT / "Dockerfile",
        REPOSITORY_ROOT / "compose.yaml",
        REPOSITORY_ROOT / "requirements.txt",
        REPOSITORY_ROOT / "requirements-dev.txt",
    ]
    for path in sorted(paths, key=lambda item: item.as_posix()):
        digest.update(path.relative_to(REPOSITORY_ROOT).as_posix().encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def _safe_config(config: Config) -> dict:
    values = asdict(config)
    values["mongodb_uri"] = redact_uri(config.mongodb_uri)
    return redact_sensitive_values(values)


def _runtime_metadata(spark) -> dict:
    jar_metadata = [
        {"file": path.name, "sha512": hashlib.sha512(path.read_bytes()).hexdigest()}
        for path in sorted(Path("/opt/spark/jars").glob("graphframes*.jar"))
    ]
    try:
        graphframes_python = importlib.metadata.version("graphframes")
    except importlib.metadata.PackageNotFoundError:
        graphframes_python = None
    return {
        **spark_conf_summary(spark),
        "scala": spark._jvm.scala.util.Properties.versionNumberString(),
        "java": spark._jvm.java.lang.System.getProperty("java.version"),
        "graphframes_python": graphframes_python,
        "graphframes_jars": jar_metadata,
    }


def _mongo_preflight(config: Config, run_id: str) -> dict:
    name = f"module4_preflight_{run_id}"
    promoted_name = name + "_rename"
    with mongo_client(config.mongodb_uri) as client:
        db = client[config.mongo_database]
        try:
            db[name].insert_one({"_id": run_id, "probe": 1})
            db[name].create_index("probe", unique=True)
            db[name].rename(promoted_name)
            if db[promoted_name].count_documents({"_id": run_id}) != 1:
                raise RuntimeError("MongoDB preflight rename/read-back failed")
        finally:
            db[name].drop()
            db[promoted_name].drop()
    return {"ping": "passed", "insert_index_rename_readback": "passed"}


def _save_run_artifacts(output: Path, report: dict) -> None:
    finished = datetime.now(timezone.utc).isoformat()
    report["finished_at_utc"] = finished
    report = redact_sensitive_values(report)
    save_redacted_json(output / "summary.json", report)
    manifest = {
        **report.get("environment", {}),
        "run_id": report.get("run_id"),
        "status": report.get("status"),
        "stages": report.get("stages", {}),
        "source_receipt": report.get("validation", {}).get("source_receipt"),
        "input_source_receipt": report.get("input_source_receipt"),
        "scope": report.get("scope"),
        "acceptance_status": report.get("acceptance_status"),
        "checkpoint": report.get("checkpoint"),
        "eventlog": report.get("eventlog"),
        "error": report.get("error"),
        "started_at_utc": report.get("started_at_utc"),
        "finished_at_utc": finished,
    }
    save_redacted_json(output / "manifest.json", manifest)
    save_redacted_json(
        output / "mongo_validation.json",
        {
            "recommendations": report.get("als", {}).get("mongo", {}),
            "graph": report.get("graph", {}).get("mongo", {}),
            "pair_readiness": report.get("pair_readiness"),
        },
    )
    save_redacted_json(
        output / "performance.json",
        {
            "stages": report.get("stage_timings_ms", {}),
            "als_ms": report.get("als", {}).get("duration_ms"),
            "graph_ms": report.get("graph", {}).get("duration_ms"),
            "spark_job_groups": report.get("spark_event_metrics", {}),
        },
    )
    (output / "environment.txt").write_text(
        json.dumps(report.get("environment", {}), indent=2, sort_keys=True, default=str) + "\n",
        encoding="utf-8",
    )
    if not (output / "test-results.txt").exists():
        (output / "test-results.txt").write_text(
            "Tests were not run by the Module 4 CLI. See the runbook for the fixture/runtime commands.\n",
            encoding="utf-8",
        )
    (output / "README.md").write_text(
        f"# Module 4 evidence: {report.get('run_id')}\n\n"
        f"Status: **{report.get('status')}**.\n\n"
        f"Scope: `{report.get('scope', 'unknown')}`. Serving: `"
        f"{report.get('serving_status', 'not_run')}`.\n",
        encoding="utf-8",
    )


def build_parser():
    parser = SensitiveArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["validate", "als", "graph", "all", "user-features"])
    parser.add_argument("--root")
    parser.add_argument("--master")
    parser.add_argument("--shuffle-partitions", type=int)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--recommendation-k", type=int)
    parser.add_argument("--graph-min-edge-weight", type=int)
    parser.add_argument("--graph-reset-probability", type=float)
    parser.add_argument("--graph-max-iter", type=int)
    parser.add_argument("--graph-top-products", type=int)
    parser.add_argument("--executor-memory")
    parser.add_argument("--executor-cores", type=int)
    parser.add_argument("--total-cores", type=int)
    parser.add_argument("--als-blocks", type=int)
    parser.add_argument("--pilot-users", type=int, default=None)
    parser.add_argument("--max-trials", type=int, default=None)
    parser.add_argument("--output", type=Path, default=Path("results/module4"))
    parser.add_argument("--scope", choices=["staged_curated", "staged_fixture", "full_data"], default="staged_curated")
    parser.add_argument("--source-receipt", type=Path)
    parser.add_argument("--run-id")
    parser.add_argument("--user-id", type=int, help="User ID for the descriptive user-features command")
    parser.add_argument("--model-version")
    parser.add_argument("--graph-version")
    parser.add_argument("--skip-serving", action="store_true")
    return parser


def _run_user_features(args, config: Config) -> int:
    if args.user_id is None or args.user_id <= 0:
        raise ValueError("user-features requires a positive --user-id")
    inspection_id = validate_run_id(
        args.run_id or (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:8]),
        "run_id",
    )
    output = args.output / "user-features" / inspection_id
    output.mkdir(parents=True, exist_ok=False)
    started_at = datetime.now(timezone.utc).isoformat()
    spark = None
    exit_code = 0
    report = {"inspection_id": inspection_id, "status": "failed", "observed_at_utc": started_at}
    try:
        spark = session(config, output / "eventlog")
        result = read_user_features(spark, config, args.user_id)
        report = {
            "inspection_id": inspection_id,
            "status": result["status"],
            "scope": result["scope"],
            "observed_at_utc": started_at,
            "module2_source": result["source"],
            "user_id": result["user_id"],
            "features": result["features"],
            "model_input": False,
            "module4_source_code_sha256": source_digest(),
            "command": ["module4", "user-features", "--user-id", str(args.user_id)],
        }
    except Exception as exc:
        exit_code = 1
        report.update(status="failed", error=safe_error_text(exc))
        print(f"[FAILED] user-features: {report['error']}", flush=True)
    finally:
        if spark is not None:
            stop_error = stop_spark_safely(spark)
            if stop_error is not None:
                exit_code = 1
                report.setdefault("cleanup_errors", []).append(f"Spark stop: {stop_error}")
                report.update(status="failed")
                print(f"[FAILED] Spark stop: {stop_error}", flush=True)
        save_redacted_json(output / "user_features.json", redact_sensitive_values(report))
    print(redact_sensitive_text(f"[USER FEATURES] {output.resolve()}"), flush=True)
    return exit_code


def main(argv=None):
    args = build_parser().parse_args(argv)
    arg_values = vars(args)
    overrides = {
        key: arg_values[key]
        for key in (
            "root", "master", "shuffle_partitions", "seed", "recommendation_k",
            "graph_min_edge_weight", "graph_reset_probability", "graph_max_iter",
            "graph_top_products", "executor_memory", "executor_cores", "total_cores", "als_blocks",
        )
        if arg_values[key] is not None
    }
    config = Config.from_pipeline_config(**overrides)
    from ..common.runtime import config_section, read_yaml_mapping

    als_yaml = config_section(read_yaml_mapping(REPOSITORY_ROOT / "config" / "pipeline.yaml"), "models", "als")
    if args.pilot_users is None:
        args.pilot_users = int(als_yaml.get("pilot_users", 5000))
    if args.max_trials is None:
        args.max_trials = int(als_yaml.get("max_trials", 1))

    if args.scope == "full_data" and args.source_receipt is None:
        raise ValueError("full_data scope requires --source-receipt from the verified source download")
    if args.pilot_users < 1:
        raise ValueError("pilot_users must be positive")
    if not 1 <= args.max_trials <= 12:
        raise ValueError("max_trials must be between 1 and 12")
    if args.command in {"als", "all"}:
        _trial_grid(args.max_trials)
    if args.command == "user-features":
        return _run_user_features(args, config)

    run_id = validate_run_id(args.run_id or new_run_id(), "run_id")
    model_version = validate_run_id(args.model_version or f"als-{run_id}", "model_version")
    graph_version = validate_run_id(args.graph_version or f"graph-{run_id}", "graph_version")
    output = args.output / run_id
    output.mkdir(parents=True, exist_ok=False)
    started_at = datetime.now(timezone.utc).isoformat()
    code_hash = source_digest()
    report = {
        "run_id": run_id,
        "status": "running",
        "scope": args.scope,
        "serving_status": "skipped" if args.skip_serving else "pending",
        "started_at_utc": started_at,
        "stages": {"input_validation": "pending"},
        "stage_timings_ms": {},
        "environment": {
            **env_report_metadata("MODULE4_COMMIT", config_payload=_safe_config(config)),
            "source_code_sha256": code_hash,
            "model_version": model_version,
            "graph_version": graph_version,
            "command": redact_arguments(["module4", *(argv if argv is not None else sys.argv[1:])]),
        },
    }
    save_redacted_json(output / "manifest.json", report["environment"] | {"run_id": run_id, "status": "running"})

    spark = None
    prior = None
    als_result = None
    graph_result = None
    current_stage = "input_validation"
    exit_code = 0
    try:
        spark = session(config, output / "eventlog")
        checkpoint_path = config.root.rstrip("/") + "/checkpoints/module4/" + run_id
        staging_path = config.root.rstrip("/") + "/staging/" + run_id
        spark.sparkContext.setCheckpointDir(checkpoint_path)
        spark.conf.set("spark.it4931.staging_dir", staging_path)
        report["checkpoint"] = {"path": checkpoint_path, "ownership": run_id, "retention": "retained for audit"}
        report["environment"].update(_runtime_metadata(spark))
        report["preflight"] = (
            {"mongo": "skipped_by_request_or_validation_only"}
            if args.skip_serving or args.command == "validate"
            else {"mongo": _mongo_preflight(config, run_id)}
        )

        input_started = time.perf_counter()
        tables = read_inputs(spark, config)
        spark.sparkContext.setJobGroup("module4.input_validation", "Module 4 curated input validation", True)
        try:
            validation = validate_inputs(tables)
        finally:
            clear_job_group(spark.sparkContext)
        source_receipt = validate_source_receipts(spark, config, tables)
        if args.scope == "full_data":
            source_bytes = args.source_receipt.read_bytes()
            download_receipt = json.loads(source_bytes)
            for name, csv_name in {
                "orders": "orders.csv", "prior": "order_products__prior.csv",
                "train": "order_products__train.csv", "products": "products.csv",
            }.items():
                if download_receipt["files"][csv_name]["rows"] != validation["counts"][name]:
                    raise ValueError(f"full-data source/staged row count mismatch for {name}")
            report["input_source_receipt"] = {
                "file": str(args.source_receipt),
                "sha256": hashlib.sha256(source_bytes).hexdigest(),
                "receipt": download_receipt,
            }
        validation["schema"] = {name: frame.schema.simpleString() for name, frame in tables.items()}
        validation["source_receipt"] = source_receipt
        report["validation"] = validation
        report["stages"]["input_validation"] = "passed"
        report["stage_timings_ms"]["input_validation"] = round((time.perf_counter() - input_started) * 1000, 3)
        save_redacted_json(output / "data_validation.json", validation)

        if args.command == "validate":
            report.update(
                status="passed",
                acceptance_status="input_contract_validated",
                serving_status="not_applicable_validation_only",
                pair_readiness={"ready": False, "status": "not_requested"},
            )
        else:
            prior = stage_parquet(enrich_prior(tables), "enriched_prior")
            if args.command in {"graph", "all"}:
                current_stage = "graph_build_and_metrics"
                stage_started = time.perf_counter()
                graph_result = run_graph(
                    spark, tables, prior, config, graph_version, retain_edges=(args.command == "all")
                )
                report["graph"] = {k: v for k, v in graph_result.items() if k not in {"metrics", "edges"}}
                report["stages"]["graph_compute"] = "passed"
                report["stage_timings_ms"]["graph_compute"] = round((time.perf_counter() - stage_started) * 1000, 3)
                save_redacted_json(output / "graph_trials.json", graph_result["trials"])
                save_redacted_json(output / "graph_validation.json", graph_result["validation"])
                save_redacted_json(
                    output / "graph_metrics.json",
                    {"validation": graph_result["validation"], "top20": graph_result["top20"]},
                )
            if args.command in {"als", "all"}:
                current_stage = "als_training_and_evaluation"
                stage_started = time.perf_counter()
                als_result = run_als(
                    spark, tables, prior, config, run_id, model_version, source_receipt, code_hash,
                    output, args.pilot_users, args.max_trials,
                    graph_edges=graph_result.get("edges") if graph_result else None,
                    graph_metrics=graph_result.get("metrics") if graph_result else None,
                )
                report["als"] = {k: v for k, v in als_result.items() if k != "recommendations"}
                report["stages"]["als_compute"] = "passed"
                report["stage_timings_ms"]["als_compute"] = round((time.perf_counter() - stage_started) * 1000, 3)
                save_redacted_json(output / "split_summary.json", als_result["split_summary"])
                save_redacted_json(output / "als_trials.json", als_result["tuning"])
                save_json(output / "evaluation.json", als_result["evaluation"])
                save_redacted_json(output / "als_model.json", als_result["model"])
                save_redacted_json(output / "recommendation_validation.json", als_result["recommendation_validation"])

            if args.skip_serving:
                report["serving_status"] = "skipped_by_request"
                report["pair_readiness"] = {"ready": False, "status": "compute_only_serving_skipped", "run_id": run_id}
                report["stages"]["serving"] = "skipped"
                report.update(status="compute_passed", acceptance_status="serving_and_full_data_pending")
            else:
                def _on_stage(name: str) -> None:
                    nonlocal current_stage
                    current_stage = name

                _publish_outputs(
                    spark, config, report, run_id, model_version, graph_version,
                    als_result, graph_result, _on_stage,
                )
        save_redacted_json(output / "summary.json", report)
        print(f"[ARTIFACTS] {output.resolve()}", flush=True)
    except Exception as exc:
        exit_code = 1
        report.update(
            status="failed",
            failed_stage=current_stage,
            error=safe_error_text(exc),
            traceback=redact_sensitive_text(traceback.format_exc()),
        )
        report["stages"][current_stage] = "failed"
        if als_result is not None and als_result.get("mongo", {}).get("published"):
            report["partial_publication"] = {"recommendations": "published", "graph": "not_confirmed"}
        report["pair_readiness"] = {
            "ready": False,
            "status": "failed_or_partial_publication",
            "run_id": run_id,
            "recommendation_published": bool(als_result and als_result.get("mongo", {}).get("published")),
            "graph_published": bool(graph_result and graph_result.get("mongo", {}).get("published")),
        }
        print(f"[FAILED] {current_stage}: {safe_error_text(exc)}", flush=True)
    finally:
        if prior is not None:
            try:
                prior.unpersist(blocking=False)
            except Exception as cleanup_error:
                report.setdefault("cleanup_errors", []).append(f"prior: {safe_error_text(cleanup_error)}")
        for result, name in ((als_result, "recommendations"), (graph_result, "metrics"), (graph_result, "edges")):
            if result and result.get(name) is not None:
                try:
                    result[name].unpersist(blocking=False)
                except Exception as cleanup_error:
                    report.setdefault("cleanup_errors", []).append(f"{name}: {safe_error_text(cleanup_error)}")
        if spark is not None:
            stop_error = stop_spark_safely(spark)
            if stop_error is not None:
                report.setdefault("cleanup_errors", []).append(f"Spark stop: {stop_error}")
                if report.get("status") != "failed":
                    report.update(status="failed", error="Spark session failed to stop cleanly")
                    exit_code = 1
            _attach_eventlog_metrics(output, report)
            if report.get("eventlog", {}).get("status") == "parse_failed" and report.get("status") in {"passed", "compute_passed"}:
                report.update(status="failed", failed_stage="event_log_validation")
                exit_code = 1
        _save_run_artifacts(output, report)
    return exit_code


def _publish_outputs(spark, config, report, run_id, model_version, graph_version, als_result, graph_result, set_stage):
    both_requested = als_result is not None and graph_result is not None
    recommendation_published = False
    graph_published = False
    with publication_lock(config, run_id) as client:
        update_pair_readiness(
            client, config, run_id,
            model_version if als_result is not None else None,
            graph_version if graph_result is not None else None,
            "publishing", False, False,
        )
        try:
            if als_result is not None:
                set_stage("recommendation_publication")
                stage_started = time.perf_counter()
                spark.sparkContext.setJobGroup("module4.mongo.recommendations", "Module 4 Mongo recommendation validation", True)
                try:
                    als_mongo = publish_recommendations(
                        als_result["recommendations"], config, model_version, run_id, client=client,
                        expected_count=als_result["recommendation_validation"]["actual_rows"],
                        skip_checks=True,
                    )
                finally:
                    clear_job_group(spark.sparkContext)
                als_mongo["published"] = True
                als_result["mongo"] = als_mongo
                report["als"]["mongo"] = als_mongo
                recommendation_published = True
                report["stages"]["recommendation_publication"] = "passed"
                report["stage_timings_ms"]["recommendation_publication"] = round((time.perf_counter() - stage_started) * 1000, 3)
            if graph_result is not None:
                set_stage("graph_publication")
                stage_started = time.perf_counter()
                spark.sparkContext.setJobGroup("module4.mongo.graph", "Module 4 Mongo graph validation", True)
                try:
                    graph_mongo = publish_graph_metrics(
                        graph_result["metrics"], config, graph_version, run_id, config.graph_min_edge_weight,
                        client=client,
                        expected_count=graph_result["validation"]["vertex_count"],
                        skip_checks=True,
                    )
                finally:
                    clear_job_group(spark.sparkContext)
                graph_mongo["published"] = True
                graph_result["mongo"] = graph_mongo
                report["graph"]["mongo"] = graph_mongo
                graph_published = True
                report["stages"]["graph_publication"] = "passed"
                report["stage_timings_ms"]["graph_publication"] = round((time.perf_counter() - stage_started) * 1000, 3)
        except Exception as publication_error:
            update_pair_readiness(
                client, config, run_id,
                model_version if als_result is not None else None,
                graph_version if graph_result is not None else None,
                "failed", recommendation_published, graph_published, safe_error_text(publication_error),
            )
            raise
        both_published = recommendation_published and graph_published and both_requested
        readiness = update_pair_readiness(
            client, config, run_id,
            model_version if als_result is not None else None,
            graph_version if graph_result is not None else None,
            "ready" if both_published else "single_snapshot_ready",
            recommendation_published, graph_published,
        )
    report["pair_readiness"] = {
        "ready": both_published,
        "single_snapshot_ready": any((recommendation_published, graph_published)) and not both_requested,
        "status": "both_snapshots_validated" if both_published else "single_snapshot_validated",
        "readiness_collection": "module4_snapshot_readiness",
        "readiness_document": readiness,
        "run_id": run_id,
        "model_version": model_version if als_result is not None else None,
        "graph_version": graph_version if graph_result is not None else None,
        "recommendation_published": recommendation_published,
        "graph_published": graph_published,
        "single_writer_policy": "module4_publication_lock",
        "pair_rename_is_atomic": False,
    }
    report["stages"]["serving"] = "passed"
    report["serving_status"] = "published_and_validated"
    report.update(
        status="passed",
        acceptance_status=(
            "full_data_pair_validated"
            if report.get("scope") == "full_data" and both_published
            else "run_passed_full_data_acceptance_not_claimed"
        ),
    )


def _attach_eventlog_metrics(output: Path, report: dict) -> None:
    eventlog_directory = output / "eventlog"
    if not eventlog_directory.exists():
        report["eventlog"] = {"status": "missing", "directory": str(eventlog_directory)}
        return
    try:
        from src.module2.eventlog import parse_event_logs

        event_metrics = parse_event_logs(eventlog_directory)
        report["spark_event_metrics"] = event_metrics
        report["eventlog"] = {
            "status": "parsed",
            "directory": str(eventlog_directory.resolve()),
            "groups": sorted(event_metrics),
        }
        save_redacted_json(output / "spark_event_metrics.json", event_metrics)
    except Exception as event_error:
        report["eventlog"] = {
            "status": "parse_failed",
            "directory": str(eventlog_directory.resolve()),
            "error": safe_error_text(event_error),
        }
        report.setdefault("evidence_warnings", []).append(
            f"Spark event log metrics could not be parsed: {safe_error_text(event_error)}"
        )


if __name__ == "__main__":
    raise SystemExit(main())
