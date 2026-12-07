"""Command-line entry point for bounded Module 4C recommendation serving."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import math
import re
import sys
from typing import Sequence

from src.common.mongo import mongo_client
from src.common.runtime import (
    SensitiveArgumentParser,
    aware_utc_millisecond,
    redact_sensitive_values,
    safe_error_text,
)
from src.module4.config import Config as Module4Config

from .config import HybridRankingConfig
from .service import HybridServingResult, serve_hybrid_user


def _parse_user_id(value: str) -> int:
    if not re.fullmatch(r"[0-9]+", value):
        raise argparse.ArgumentTypeError("user ID must be a positive base-10 integer")
    user_id = int(value)
    if user_id <= 0:
        raise argparse.ArgumentTypeError("user ID must be positive")
    return user_id


def _parse_namespace(value: str) -> str:
    if not value or value != value.strip() or "\x00" in value or len(value) > 256:
        raise argparse.ArgumentTypeError("source namespace must be non-empty and stable")
    return value


def _parse_as_of_event_time(value: str) -> datetime:
    normalized = value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
    try:
        parsed = datetime.fromisoformat(normalized)
        return aware_utc_millisecond(parsed, "as_of_event_time")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def _parse_unit_weight(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("weight must be a finite number between 0 and 1") from exc
    if not math.isfinite(parsed) or not 0.0 <= parsed <= 1.0:
        raise argparse.ArgumentTypeError("weight must be a finite number between 0 and 1")
    return parsed


def _parse_max_event_age_seconds(value: str) -> timedelta:
    try:
        seconds = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("maximum event age must be a finite nonnegative number") from exc
    if not math.isfinite(seconds) or seconds < 0:
        raise argparse.ArgumentTypeError("maximum event age must be a finite nonnegative number")
    try:
        return timedelta(seconds=seconds)
    except OverflowError as exc:
        raise argparse.ArgumentTypeError("maximum event age is too large") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = SensitiveArgumentParser(prog="python3 -m src.module4.hybrid.cli")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve-user", help="serve recommendations for one user")
    serve.add_argument("--user-id", required=True, type=_parse_user_id)
    serve.add_argument("--source-namespace", required=True, type=_parse_namespace)
    serve.add_argument("--as-of-event-time", required=True, type=_parse_as_of_event_time)
    serve.add_argument("--mongodb-uri", required=True)
    serve.add_argument("--mongo-database", required=True)
    serve.add_argument("--alpha", type=_parse_unit_weight, default=None)
    serve.add_argument("--beta", type=_parse_unit_weight, default=None)
    serve.add_argument("--gamma", type=_parse_unit_weight, default=None)
    serve.add_argument("--output-top-k", type=int, default=None)
    serve.add_argument("--max-event-age-seconds", type=_parse_max_event_age_seconds)
    return parser


def _iso_utc(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _success_document(result: HybridServingResult) -> dict[str, object]:
    fallback_reason = (
        result.reason if result.mode in {"als_fallback_trend_unavailable", "no_candidates"} else None
    )
    return {
        "status": result.publication_status,
        "user_id": result.user_id,
        "serving_version": result.serving_version,
        "published_rows": result.recommendation_count,
        "ranking_mode": result.mode,
        "fallback_reason": fallback_reason,
        "source_run_id": result.source_run_id,
        "model_version": result.model_version,
        "graph_version": result.graph_version,
        "trend_source_namespace": result.trend_source_namespace,
        "trend_window_end": _iso_utc(result.trend_window_end),
        "trend_content_sha256": result.trend_content_sha256,
        "trend_availability_status": result.trend_status,
        "readiness_pointer_id": result.readiness_pointer_id,
        "as_of_event_time": _iso_utc(result.as_of_event_time),
    }


def _serve_user(arguments: argparse.Namespace) -> int:
    try:
        config = Module4Config(mongodb_uri=arguments.mongodb_uri, mongo_database=arguments.mongo_database)
        ranking_config = HybridRankingConfig.from_pipeline_config(
            alpha=arguments.alpha,
            beta=arguments.beta,
            gamma=arguments.gamma,
            output_top_k=arguments.output_top_k,
        )
        with mongo_client(config.mongodb_uri) as client:
            result = serve_hybrid_user(
                config,
                user_id=arguments.user_id,
                source_namespace=arguments.source_namespace,
                as_of_event_time=arguments.as_of_event_time,
                ranking_config=ranking_config,
                max_event_age=arguments.max_event_age_seconds,
                client=client,
            )
        output = json.dumps(
            redact_sensitive_values(_success_document(result)),
            separators=(",", ":"),
            ensure_ascii=False,
        )
    except Exception as exc:
        print(f"module4c serve-user failed: {safe_error_text(exc)}", file=sys.stderr)
        return 1
    print(output)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    if arguments.command == "serve-user":
        return _serve_user(arguments)
    parser.error("unsupported command")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
