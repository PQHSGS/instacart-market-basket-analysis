"""Container image build planning and BuildKit execution for Kubernetes deployments."""

from __future__ import annotations

import json
from pathlib import Path
import re
import subprocess
from typing import Any

from .common import CommandExecutor, PipelineError, RunIdentity

FULL_GIT_SHA = re.compile(r"[0-9a-f]{40}\Z")
PLATFORM_RE = re.compile(r"linux/(?:amd64|arm64|ppc64le|s390x)\Z")


def source_revision_evidence(repository: Path | str) -> dict[str, Any]:
    root = Path(repository)
    try:
        rev = subprocess.run(["git", "rev-parse", "--verify", "HEAD"], cwd=root, check=False, capture_output=True, text=True, timeout=30)
        status = subprocess.run(["git", "status", "--porcelain", "--untracked-files=all"], cwd=root, check=False, capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise PipelineError("Git source identity could not be inspected") from exc
    if rev.returncode or status.returncode:
        raise PipelineError("Git source identity could not be inspected")
    sha = rev.stdout.strip()
    if not FULL_GIT_SHA.fullmatch(sha):
        raise PipelineError("HEAD must resolve to a 40-char lowercase Git SHA")
    return {"source_revision": sha, "source_dirty": bool(status.stdout)}


def parse_build_metadata(metadata: str | bytes | dict[str, Any]) -> dict[str, str]:
    if isinstance(metadata, bytes):
        metadata = metadata.decode("utf-8")
    if isinstance(metadata, str):
        metadata = json.loads(metadata)
    if not isinstance(metadata, dict):
        raise PipelineError("BuildKit metadata must be a JSON object")
    digest = metadata.get("containerimage.digest")
    config_digest = metadata.get("containerimage.config.digest")
    if not isinstance(digest, str) or not digest.startswith("sha256:"):
        raise PipelineError("BuildKit containerimage.digest is missing or invalid")
    return {"image_digest": digest, "config_digest": str(config_digest or "")}


def _validate_build_inputs(source_root: Path | str, identity: RunIdentity, source_revision: str, metadata_dir: Path | str, platform: str) -> tuple[Path, Path]:
    if not FULL_GIT_SHA.fullmatch(source_revision):
        raise PipelineError("full 40-char source Git SHA is required")
    if not isinstance(identity, RunIdentity):
        raise PipelineError("validated RunIdentity is required")
    if not PLATFORM_RE.fullmatch(platform):
        raise PipelineError("supported Linux platform architecture is required")
    root = Path(source_root).resolve()
    meta = Path(metadata_dir).resolve()
    if not root.is_dir() or not meta.is_dir():
        raise PipelineError("source and metadata directories must exist")
    if root == meta or root in meta.parents:
        raise PipelineError("build metadata directory must sit outside source build context")
    return root, meta


def image_build_plan(
    source_root: Path | str,
    *,
    identity: RunIdentity,
    source_revision: str,
    metadata_directory: Path | str,
    platform: str,
) -> tuple[list[str], list[str], list[str]]:
    """Build shell-free docker buildx commands for k8s-runner (API), ui, and pipeline targets."""
    root, meta = _validate_build_inputs(source_root, identity, source_revision, metadata_directory, platform)

    def cmd(target: str, tag: str, meta_name: str) -> list[str]:
        return [
            "docker", "buildx", "build", "--file", "Dockerfile", "--target", target,
            "--build-arg", f"MODULE4_COMMIT={source_revision}",
            "--platform", platform, "--tag", f"{tag}:{identity.run_id}",
            "--metadata-file", str(meta / meta_name), "--load", str(root),
        ]

    return (
        cmd("k8s-runner", "instacart-module4d-k8s-api", "api-build-metadata.json"),
        cmd("ui", "instacart-module4d-k8s-ui", "ui-build-metadata.json"),
        cmd("pipeline", "instacart-pipeline-k8s", "pipeline-build-metadata.json"),
    )


def execute_image_builds(executor: CommandExecutor, commands: tuple[list[str], ...], *, timeout: int = 1800) -> dict[str, str]:
    results = {}
    for command in commands:
        target = command[command.index("--target") + 1]
        meta_path = command[command.index("--metadata-file") + 1]
        res = executor.run(command, timeout=timeout)
        if res.returncode != 0:
            raise PipelineError(f"docker buildx build for target {target} exited {res.returncode}")
        results[target] = meta_path
    return results
