"""Offline tests for K8s common helpers, fixtures, image build plans, and pipeline tasks."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
import unittest

from scripts.k8s.common import (
    CommandResult,
    InputReceiptError,
    OwnershipError,
    PipelineError,
    RunIdentity,
    build_mongo_secret_bundle,
    inspect_input_directory,
    validate_full_data_storage_budget,
    validate_host_capacity,
    write_fixture,
)
from scripts.k8s.images import execute_image_builds, image_build_plan, parse_build_metadata
from scripts.k8s.manifests import render_pipeline_assets


class _RecordingExecutor:
    def __init__(self, returncode: int = 0) -> None:
        self.commands: list[list[str]] = []
        self.returncode = returncode

    def run(self, argv, *, timeout, input_text=None):
        self.commands.append(list(argv))
        return CommandResult(self.returncode, "", "")


class K8sPipelineTests(unittest.TestCase):
    def test_run_identity_validation_and_labels(self):
        with self.assertRaises(OwnershipError):
            RunIdentity("not-hex")
        identity = RunIdentity("abcdef012345")
        self.assertEqual(identity.namespace, "it4931-k8s-abcdef012345")
        self.assertEqual(identity.labels["it4931.instacart.edu/run-id"], "abcdef012345")

    def test_fixture_generation_and_six_csv_inspection(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture_dir = Path(tmp) / "fixture"
            manifest = write_fixture(fixture_dir)
            self.assertEqual(manifest["users"], 12)
            receipt = inspect_input_directory(fixture_dir)
            self.assertEqual(receipt["file_count"], 6)
            (fixture_dir / "extra.csv").write_text("x\n", encoding="utf-8")
            with self.assertRaises(InputReceiptError):
                inspect_input_directory(fixture_dir)

    def test_capacity_and_storage_budget_checks(self):
        validate_full_data_storage_budget(1024 * 1024)
        with self.assertRaises(PipelineError):
            validate_full_data_storage_budget(5 * 1024**3)
        with self.assertRaises(PipelineError):
            validate_host_capacity({"cpu_cores": 2, "memory_gib": 32, "free_disk_gib": 100})

    def test_mongo_secret_bundle_creates_distinct_roles(self):
        identity = RunIdentity("abcdef012345")
        bundle = build_mongo_secret_bundle(identity)
        self.assertEqual(
            bundle.names,
            (
                "module4d-mongo-admin",
                "module4d-mongo-accounts",
                "module4d-api-readonly",
                "module4d-mongo-publisher",
            ),
        )
        payload = json.loads(bundle.kubernetes_list_payload())
        accounts = payload["items"][1]["stringData"]
        self.assertNotEqual(accounts["read-username"], accounts["publisher-username"])
        self.assertIn("authSource=module4d_demo_abcdef012345", payload["items"][3]["stringData"]["mongodb-uri"])

    def test_image_build_plan_and_metadata_parsing(self):
        identity = RunIdentity("abcdef012345")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "src"
            meta = Path(tmp) / "meta"
            root.mkdir()
            meta.mkdir()
            cmds = image_build_plan(
                root, identity=identity, source_revision="a" * 40, metadata_directory=meta, platform="linux/amd64"
            )
            self.assertEqual(len(cmds), 3)
            executor = _RecordingExecutor()
            out = execute_image_builds(executor, cmds)
            self.assertEqual(set(out), {"k8s-runner", "ui", "pipeline"})
            parsed = parse_build_metadata(json.dumps({"containerimage.digest": "sha256:" + "1" * 64}))
            self.assertTrue(parsed["image_digest"].startswith("sha256:"))

    def test_rendered_pipeline_manifests_match_step_inventory(self):
        identity = RunIdentity("abcdef012345")
        with tempfile.TemporaryDirectory() as tmp:
            pdir = render_pipeline_assets(identity, Path(tmp) / "p", mode="full")
            self.assertTrue((pdir / "acceptance-job.yaml").is_file())
            self.assertTrue((pdir / "job-module4.yaml").is_file())


if __name__ == "__main__":
    unittest.main()
