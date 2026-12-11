"""Unified Kubernetes orchestrator CLI (plan | run | acceptance | teardown)."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Sequence

from .cluster import deploy_serving, execute_pipeline, run_acceptance, teardown_run
from .common import PipelineError, RunIdentity, SubprocessExecutor, build_mongo_secret_bundle
from .manifests import load_version_lock, render_overlay, render_pipeline_assets


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    for cmd in ("plan", "run", "acceptance", "teardown"):
        sub = subparsers.add_parser(cmd)
        sub.add_argument("--run-id", default=None, help="12-char hex run ID (generated for plan/run if omitted)")
        sub.add_argument("--context", default=None, help="Explicit kubectl context name")
        if cmd in ("plan", "run"):
            sub.add_argument("--mode", choices=("fixture", "full"), default="fixture")
            sub.add_argument("--output", type=Path, required=True, help="Empty directory path for rendered manifests")
            sub.add_argument("--version-lock", type=Path, default=None)
        if cmd == "acceptance":
            sub.add_argument("--mode", choices=("fixture", "full"), default="fixture")
            sub.add_argument("--pipeline-dir", type=Path, required=True)
        if cmd != "plan":
            sub.add_argument("--execute", action="store_true", help="Authorize cluster mutations")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        identity = RunIdentity(args.run_id, context=args.context) if args.run_id else RunIdentity.generate(context=args.context)
        executor = SubprocessExecutor()

        if args.command == "plan":
            image_overrides = None
            if args.version_lock is not None:
                lock = load_version_lock(args.version_lock)
                image_overrides = {role: item["reference"] for role, item in (lock.get("images") or {}).items()}
            overlay = render_overlay(identity.run_id, args.output, image_overrides=image_overrides, context=identity.context)
            render_pipeline_assets(identity, args.output / "pipeline", mode=args.mode, image_overrides=image_overrides)
            print(f"[K8S PLAN READY] run_id={identity.run_id} overlay={overlay}")
            return 0

        if not args.execute:
            raise PipelineError(f"{args.command} requires explicit --execute authorization")

        if args.command == "run":
            image_overrides = None
            if args.version_lock is not None:
                lock = load_version_lock(args.version_lock)
                image_overrides = {role: item["reference"] for role, item in (lock.get("images") or {}).items()}
            overlay = render_overlay(identity.run_id, args.output, image_overrides=image_overrides, context=identity.context)
            pipeline_dir = render_pipeline_assets(identity, args.output / "pipeline", mode=args.mode, image_overrides=image_overrides)
            secrets = build_mongo_secret_bundle(identity)
            deploy_serving(executor, identity, run_directory=overlay, secret_bundle=secrets, execute=True)
            execute_pipeline(executor, identity, pipeline_directory=pipeline_dir, mode=args.mode, execute=True)
            print(f"[K8S PIPELINE COMPLETED] run_id={identity.run_id} namespace={identity.namespace}")
            return 0

        if args.command == "acceptance":
            result = run_acceptance(executor, identity, pipeline_directory=args.pipeline_dir, mode=args.mode, execute=True)
            print(f"[K8S ACCEPTANCE PASSED] run_id={identity.run_id} scope={result['scope']}")
            return 0

        if args.command == "teardown":
            teardown_run(executor, identity, execute=True)
            print(f"[K8S TEARDOWN COMPLETED] run_id={identity.run_id} namespace={identity.namespace}")
            return 0
    except Exception as exc:
        print(f"k8s orchestrator failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
