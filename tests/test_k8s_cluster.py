"""Offline tests for K8s cluster orchestration, guards, acceptance collection, and teardown."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
import unittest

from scripts.k8s import orchestrator
from scripts.k8s.cluster import (
    ACCEPTANCE_SCENARIOS,
    deploy_serving,
    execute_pipeline,
    run_acceptance,
    teardown_run,
)
from scripts.k8s.common import (
    MANAGED_BY_LABEL,
    MANAGED_BY_VALUE,
    OWNER_LABEL,
    OWNER_VALUE,
    RUN_LABEL,
    CommandResult,
    PipelineError,
    RunIdentity,
    build_mongo_secret_bundle,
)
from scripts.k8s.manifests import PIPELINE_POLICY_NAMES, REQUIRED_SERVING_POLICIES, render_overlay, render_pipeline_assets


class _MockKubeExecutor:
    def __init__(self, identity: RunIdentity, *, valid_ns_labels: bool = True) -> None:
        self.identity = identity
        self.valid_ns_labels = valid_ns_labels
        self.commands: list[list[str]] = []

    def run(self, argv, *, timeout, input_text=None):
        args = list(argv)
        self.commands.append(args)
        if "get" in args and "namespace" in args:
            if any(cmd[:3] == ["kubectl", "apply", "-f"] for cmd in self.commands):
                labels = (
                    {OWNER_LABEL: OWNER_VALUE, RUN_LABEL: self.identity.run_id, MANAGED_BY_LABEL: MANAGED_BY_VALUE}
                    if self.valid_ns_labels
                    else {OWNER_LABEL: "other"}
                )
                return CommandResult(0, json.dumps({"metadata": {"name": self.identity.namespace, "labels": labels}}))
            return CommandResult(1, "", "not found")
        if "get" in args and "networkpolicies" in args:
            names = sorted(REQUIRED_SERVING_POLICIES | PIPELINE_POLICY_NAMES)
            items = [
                {
                    "metadata": {
                        "name": name,
                        "namespace": self.identity.namespace,
                        "labels": {OWNER_LABEL: OWNER_VALUE, RUN_LABEL: self.identity.run_id},
                    }
                }
                for name in names
            ]
            return CommandResult(0, json.dumps({"items": items}))
        if "get" in args and "job" in args:
            return CommandResult(0, json.dumps({"status": {"succeeded": 1}}))
        if "logs" in args:
            checks = [{"name": name, "status": "passed"} for name in sorted(ACCEPTANCE_SCENARIOS)]
            return CommandResult(0, json.dumps({"checks": checks}))
        return CommandResult(0, "")


class K8sClusterTests(unittest.TestCase):
    def test_cluster_mutations_require_explicit_execute_flag(self):
        identity = RunIdentity("0123456789ab")
        executor = _MockKubeExecutor(identity)
        bundle = build_mongo_secret_bundle(identity)
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(PipelineError):
                deploy_serving(executor, identity, run_directory=Path(tmp), secret_bundle=bundle)
            with self.assertRaises(PipelineError):
                execute_pipeline(executor, identity, pipeline_directory=Path(tmp))
            with self.assertRaises(PipelineError):
                run_acceptance(executor, identity, pipeline_directory=Path(tmp))
            with self.assertRaises(PipelineError):
                teardown_run(executor, identity)

    def test_teardown_refuses_namespace_without_ownership_labels(self):
        identity = RunIdentity("0123456789ab")
        executor = _MockKubeExecutor(identity, valid_ns_labels=False)
        executor.commands.append(["kubectl", "apply", "-f", "namespace.json"])
        with self.assertRaisesRegex(PipelineError, "ownership labels"):
            teardown_run(executor, identity, execute=True)

    def test_execute_pipeline_acceptance_and_teardown_flow(self):
        identity = RunIdentity("0123456789ab")
        executor = _MockKubeExecutor(identity)
        bundle = build_mongo_secret_bundle(identity)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "out"
            run_dir = render_overlay(identity.run_id, root)
            pdir = render_pipeline_assets(identity, root / "pipeline", mode="fixture")

            # Bypass host hardware thresholds in unit test while exercising K8s flow
            from unittest.mock import patch
            with patch("scripts.k8s.cluster.validate_host_capacity"):
                serving = deploy_serving(executor, identity, run_directory=run_dir, secret_bundle=bundle, execute=True)
            self.assertEqual(serving["status"], "serving_ready")

            pipe = execute_pipeline(executor, identity, pipeline_directory=pdir, mode="fixture", execute=True)
            self.assertEqual(len(pipe["completed_steps"]), 6)

            acc = run_acceptance(executor, identity, pipeline_directory=pdir, mode="fixture", execute=True)
            self.assertEqual(acc["scope"], "fixture_runtime_pass")

            torn = teardown_run(executor, identity, execute=True)
            self.assertEqual(torn["status"], "deleted")

    def test_orchestrator_plan_renders_without_cluster_access(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "plan-dir"
            rc = orchestrator.main(["plan", "--run-id", "0123456789ab", "--output", str(out)])
            self.assertEqual(rc, 0)
            self.assertTrue((out / "run" / "kustomization.yaml").is_file())
            self.assertTrue((out / "pipeline" / "acceptance-job.yaml").is_file())


if __name__ == "__main__":
    unittest.main()
