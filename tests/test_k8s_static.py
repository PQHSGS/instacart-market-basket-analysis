"""Static manifest rendering, configuration, NetworkPolicy, and API readiness tests."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import types
import unittest
from unittest.mock import patch

import yaml

from scripts.k8s import api_readiness, config as k8s_config, write_python_environment
from scripts.k8s.api_readiness import IndexRequirement
from scripts.k8s.common import PipelineError, RunIdentity
from scripts.k8s.manifests import (
    MANAGED_MARKER,
    PIPELINE_POLICY_NAMES,
    REQUIRED_SERVING_POLICIES,
    load_version_lock,
    render_overlay,
    render_pipeline_assets,
    validate_network_policy_inventory,
    validate_render_output_path,
)
from tests.helpers import admitted


ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / "deploy" / "k8s" / "base"


class K8sStaticTests(unittest.TestCase):
    def test_version_lock_and_k8s_config_load_cleanly(self):
        lock = load_version_lock(ROOT / "deploy" / "k8s" / "versions.lock.yaml")
        self.assertEqual(lock["schema_version"], 1)
        self.assertEqual(k8s_config.get_step_timeout("hybrid", "fixture"), 900)
        self.assertGreater(k8s_config.get_step_timeout("replay", "full"), 1800)
        self.assertEqual(k8s_config.get_models_config()["als"]["pilot_users"], 5000)

    def test_render_output_rejects_repository_and_existing_paths(self):
        with self.assertRaises(ValueError):
            validate_render_output_path(ROOT / "outside_check")
        with tempfile.TemporaryDirectory() as tmp:
            existing = Path(tmp) / "already"
            existing.mkdir()
            with self.assertRaises(FileExistsError):
                validate_render_output_path(existing)

    def test_render_overlay_and_pipeline_assets_bind_run_identity(self):
        identity = RunIdentity("0123456789ab", context="test-ctx")
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "render-out"
            run_dir = render_overlay(identity.run_id, out, trend_source_namespace="module3/custom")
            self.assertTrue((out / MANAGED_MARKER).is_file())
            api_patch = json.loads((run_dir / "api-config-patch.json").read_text(encoding="utf-8"))
            self.assertEqual(api_patch["data"]["MODULE4D_MONGO_DATABASE"], "module4d_demo_0123456789ab")
            self.assertIn("module3/custom", api_patch["data"]["MODULE4D_TREND_SOURCE_NAMESPACES"])

            pipeline_dir = render_pipeline_assets(identity, out / "pipeline", mode="fixture")
            policies = list(yaml.safe_load_all((pipeline_dir / "network-policies.yaml").read_text(encoding="utf-8")))
            self.assertEqual({p["metadata"]["name"] for p in policies}, PIPELINE_POLICY_NAMES)
            hybrid_job = next(yaml.safe_load_all((pipeline_dir / "job-hybrid.yaml").read_text(encoding="utf-8")))
            self.assertEqual(hybrid_job["spec"]["backoffLimit"], 0)
            self.assertEqual(hybrid_job["spec"]["activeDeadlineSeconds"], 900)

    def test_network_policy_inventory_validation(self):
        base_policies = [
            doc for doc in yaml.safe_load_all((BASE / "network-policies.yaml").read_text(encoding="utf-8")) if doc
        ]
        validate_network_policy_inventory(base_policies)
        with self.assertRaises(PipelineError):
            validate_network_policy_inventory(base_policies[:-1])
        self.assertEqual(len(REQUIRED_SERVING_POLICIES), 4)

    def test_api_readiness_uri_identity_and_index_checks(self):
        with self.assertRaises(RuntimeError):
            api_readiness._authenticated_username("mongodb://user:pw@host:27017/db", "other")
        self.assertEqual(
            api_readiness._authenticated_username("mongodb://reader:secret@mongo:27017/demo?authSource=demo", "demo"),
            "reader",
        )
        req = IndexRequirement((("serving_version", 1), ("user_id", 1)), unique=True)
        self.assertTrue(api_readiness._compatible_index({"key": {"serving_version": 1, "user_id": 1}, "unique": True}, req))
        self.assertFalse(api_readiness._compatible_index({"key": {"serving_version": 1}, "unique": True}, req))

    def test_k8s_runner_copies_admitted_by_dockerignore_and_env_helper(self):
        dockerignore = (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
        self.assertTrue(admitted(dockerignore, "scripts/k8s/write_python_environment.py"))
        self.assertTrue(admitted(dockerignore, "scripts/k8s/api_readiness.py"))
        with patch.object(
            write_python_environment.importlib.metadata,
            "distributions",
            return_value=[types.SimpleNamespace(metadata={"Name": "PyYAML"}, version="6.0.2")],
        ):
            env_text = write_python_environment.environment_text()
        self.assertIn("pyyaml==6.0.2", env_text)


if __name__ == "__main__":
    unittest.main()
