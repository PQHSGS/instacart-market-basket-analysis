"""Kustomize overlay & pipeline manifest rendering plus NetworkPolicy/version-lock validation."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import stat
from typing import Any, Mapping, Sequence

import yaml

from src.common.runtime import REPOSITORY_ROOT

from .common import (
    MANAGED_BY_LABEL,
    MANAGED_BY_VALUE,
    OWNER_LABEL,
    OWNER_VALUE,
    PIPELINE_CLAIMS,
    PIPELINE_STEPS,
    RUN_LABEL,
    TREND_SOURCE_NAMESPACE,
    PipelineError,
    RunIdentity,
    als_model_version,
    demo_database,
    graph_version,
    pipeline_job_name,
    acceptance_job_name,
)
from .config import get_models_config, get_step_timeout

BASE_DIRECTORY = REPOSITORY_ROOT / "deploy" / "k8s" / "base"
PIPELINE_MANIFESTS = REPOSITORY_ROOT / "deploy" / "k8s" / "pipeline"
MANAGED_MARKER = ".it4931-k8s-render-root"
REQUIRED_SERVING_POLICIES = frozenset(
    {"default-deny", "allow-dns-egress", "allow-api-to-mongo", "allow-ui-to-api", "allow-api-egress", "allow-ui-egress"}
)
PIPELINE_POLICY_NAMES = frozenset(
    {
        "allow-pipeline-egress", "allow-pipeline-to-hdfs", "allow-pipeline-to-datanode",
        "allow-datanode-to-namenode", "allow-datanode-egress-to-namenode",
        "allow-kafka-controller-self", "allow-pipeline-to-kafka", "allow-pipeline-to-mongo",
        "allow-acceptance-api-egress", "allow-acceptance-to-api",
    }
)


def validate_render_output_path(output: Path) -> Path:
    candidate = Path(output).expanduser()
    if not candidate.is_absolute():
        candidate = Path.cwd() / candidate
    current = Path(candidate.anchor)
    for part in candidate.parts[1:]:
        if part == ".":
            continue
        current = current.parent if part == ".." else current / part
        try:
            if stat.S_ISLNK(current.lstat().st_mode):
                raise ValueError("render output path cannot pass through a symlink")
        except FileNotFoundError:
            continue
    destination = Path(os.path.abspath(candidate))
    if destination == Path(destination.anchor) or destination.parent == Path(destination.anchor):
        raise ValueError("render output cannot be a filesystem root or direct child")
    if not destination.parent.is_dir():
        raise FileNotFoundError("render output parent must be an existing directory")
    resolved_repo = REPOSITORY_ROOT.resolve()
    if destination == resolved_repo or resolved_repo in destination.parents or destination in resolved_repo.parents:
        raise ValueError("render output cannot overlap the repository root")
    if destination.exists():
        raise FileExistsError(f"render destination already exists: {destination}")
    return destination


def load_version_lock(path: Path | str) -> dict[str, Any]:
    try:
        value = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise PipelineError("version lock could not be read as YAML") from exc
    if not isinstance(value, dict) or value.get("schema_version") != 1:
        raise PipelineError("version lock must be a schema_version=1 mapping")
    return value


def validate_network_policy_inventory(policies: Sequence[Mapping[str, Any]], *, identity: RunIdentity | None = None) -> None:
    named: dict[str, Mapping[str, Any]] = {}
    for policy in policies:
        meta = policy.get("metadata", {}) if isinstance(policy, Mapping) else {}
        name = meta.get("name")
        if not isinstance(name, str) or name in named:
            raise PipelineError("NetworkPolicy inventory has missing or duplicate names")
        if identity is not None:
            labels = meta.get("labels", {})
            if meta.get("namespace") != identity.namespace or labels.get(OWNER_LABEL) != OWNER_VALUE or labels.get(RUN_LABEL) != identity.run_id:
                raise PipelineError(f"NetworkPolicy {name} lacks valid run ownership labels")
        named[name] = policy
    if not REQUIRED_SERVING_POLICIES.issubset(named):
        missing = sorted(REQUIRED_SERVING_POLICIES.difference(named))
        raise PipelineError(f"missing required serving NetworkPolicies: {missing}")


def render_overlay(
    run_id: str,
    output: Path,
    *,
    image_overrides: Mapping[str, str] | None = None,
    trend_source_namespace: str | None = None,
    context: str | None = None,
) -> Path:
    """Render per-run serving Kustomize overlay without altering deploy/k8s/base/."""
    identity = RunIdentity(run_id, context=context)
    destination = validate_render_output_path(output)
    if not BASE_DIRECTORY.is_dir():
        raise FileNotFoundError("Kubernetes base manifests directory missing")

    destination.mkdir(mode=0o700, exist_ok=False)
    (destination / MANAGED_MARKER).touch(exist_ok=False)
    shutil.copytree(BASE_DIRECTORY, destination / "base")
    if image_overrides:
        _pin_serving_images(destination / "base", image_overrides)

    base_resources = sorted(path.name for path in (destination / "base").glob("*.yaml"))
    (destination / "base" / "kustomization.yaml").write_text(
        json.dumps({"apiVersion": "kustomize.config.k8s.io/v1beta1", "kind": "Kustomization", "resources": base_resources}, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )

    run_directory = destination / "run"
    run_directory.mkdir()
    labels = {OWNER_LABEL: OWNER_VALUE, RUN_LABEL: identity.run_id, MANAGED_BY_LABEL: MANAGED_BY_VALUE}
    selected_ns = trend_source_namespace or f"module4d-demo-{identity.run_id}"
    trend_namespaces = f"{selected_ns},{selected_ns}-b4-{identity.run_id}" if trend_source_namespace else selected_ns

    files = {
        "kustomization.yaml": {
            "apiVersion": "kustomize.config.k8s.io/v1beta1",
            "kind": "Kustomization",
            "namespace": identity.namespace,
            "resources": ["../base", "namespace.json"],
            "labels": [{"pairs": labels, "includeSelectors": False, "includeTemplates": True}],
            "patches": [
                {"path": "api-config-patch.json", "target": {"version": "v1", "kind": "ConfigMap", "name": "module4d-api-config"}},
                {"path": "ui-config-patch.json", "target": {"version": "v1", "kind": "ConfigMap", "name": "module4d-ui-config"}},
            ],
        },
        "namespace.json": {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": identity.namespace, "labels": labels}},
        "api-config-patch.json": {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "module4d-api-config"},
            "data": {"MODULE4D_MONGO_DATABASE": demo_database(identity.run_id), "MODULE4D_TREND_SOURCE_NAMESPACES": trend_namespaces},
        },
        "ui-config-patch.json": {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "module4d-ui-config"},
            "data": {"MODULE4D_TREND_SOURCE_NAMESPACES": trend_namespaces},
        },
    }
    for name, payload in files.items():
        (run_directory / name).write_text(json.dumps(payload, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return run_directory


def _pin_serving_images(base_dir: Path, image_overrides: Mapping[str, str]) -> None:
    targets = {
        k: v
        for k, v in (
            (("StatefulSet", "module4d-mongo"), image_overrides.get("mongo")),
            (("Deployment", "module4d-api"), image_overrides.get("api_application_image")),
            (("Deployment", "module4d-ui"), image_overrides.get("ui_application_image")),
        )
        if v
    }
    for path in base_dir.glob("*.yaml"):
        docs = list(yaml.safe_load_all(path.read_text(encoding="utf-8")))
        changed = False
        for doc in docs:
            if not isinstance(doc, dict):
                continue
            key = (doc.get("kind"), doc.get("metadata", {}).get("name"))
            if key in targets:
                spec = doc.get("spec", {}).get("template", {}).get("spec", {})
                for grp in ("initContainers", "containers"):
                    for container in spec.get(grp, []):
                        container["image"] = targets[key]
                changed = True
        if changed:
            path.write_text(yaml.safe_dump_all(docs, sort_keys=False), encoding="utf-8")


def _substitute_tokens(docs: list[dict[str, Any]], tokens: Mapping[str, str]) -> list[dict[str, Any]]:
    raw = yaml.safe_dump_all(docs, sort_keys=False)
    for key, value in tokens.items():
        raw = raw.replace(key, value)
    return [doc for doc in yaml.safe_load_all(raw) if doc]


def render_pipeline_assets(
    identity: RunIdentity,
    output_directory: Path | str,
    *,
    mode: str = "fixture",
    image_overrides: Mapping[str, str] | None = None,
    source_receipt_sha256: str = "",
    as_of_event_time: datetime | None = None,
) -> Path:
    """Render run-scoped platform, step Job, and acceptance Job manifests."""
    if mode not in {"fixture", "full"}:
        raise PipelineError("mode must be fixture or full")
    dest = Path(output_directory)
    dest.mkdir(parents=True, exist_ok=True)

    overrides = image_overrides or {}
    models_cfg = get_models_config()
    as_of = (as_of_event_time or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    base_tokens = {
        "__K8S_RENDER_REQUIRED__": identity.namespace,
        "__RUN_ID__": identity.run_id,
        "__DATABASE__": demo_database(identity.run_id),
        "__KAFKA_IMAGE__": overrides.get("kafka", "apache/kafka:3.7.0"),
        "__HDFS_NAMENODE_IMAGE__": overrides.get("hdfs_namenode", "bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8"),
        "__HDFS_DATANODE_IMAGE__": overrides.get("hdfs_datanode", "bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8"),
        "__PIPELINE_IMAGE__": overrides.get("pipeline_application_image", f"instacart-pipeline-k8s:{identity.run_id}"),
        "__MODE__": mode,
        "__TREND_NAMESPACE__": TREND_SOURCE_NAMESPACE,
        "__AS_OF_EVENT_TIME__": as_of,
        "__SOURCE_RECEIPT_SHA256__": source_receipt_sha256,
        "__PILOT_USERS__": str(models_cfg["als"]["pilot_users"]),
        "__MAX_TRIALS__": str(models_cfg["als"]["max_trials"]),
        "__MODEL_VERSION__": als_model_version(identity.run_id),
        "__GRAPH_VERSION__": graph_version(identity.run_id),
    }

    for source_name, out_name in (("platform.yaml", "platform.yaml"), ("network-policies.yaml", "network-policies.yaml")):
        docs = [d for d in yaml.safe_load_all((PIPELINE_MANIFESTS / source_name).read_text(encoding="utf-8")) if d]
        rendered = _substitute_tokens(docs, base_tokens)
        if source_name == "network-policies.yaml":
            names = {d["metadata"]["name"] for d in rendered}
            if names != PIPELINE_POLICY_NAMES:
                raise PipelineError("rendered pipeline NetworkPolicies do not match expected inventory")
        (dest / out_name).write_text(yaml.safe_dump_all(rendered, sort_keys=False), encoding="utf-8")

    job_template = [d for d in yaml.safe_load_all((PIPELINE_MANIFESTS / "job.yaml").read_text(encoding="utf-8")) if d]
    for step in PIPELINE_STEPS:
        tokens = {
            **base_tokens,
            "__STEP__": step,
            "__BACKOFF_LIMIT__": "0" if step in {"replay", "hybrid"} else "1",
            "__DEADLINE_SECONDS__": str(get_step_timeout(step, mode)),
        }
        docs = _substitute_tokens(job_template, tokens)
        if docs[0]["metadata"]["name"] != pipeline_job_name(step, identity.run_id):
            raise PipelineError(f"rendered job name mismatch for {step}")
        (dest / f"job-{step}.yaml").write_text(yaml.safe_dump_all(docs, sort_keys=False), encoding="utf-8")

    acc_template = [d for d in yaml.safe_load_all((PIPELINE_MANIFESTS / "acceptance-job.yaml").read_text(encoding="utf-8")) if d]
    acc_docs = _substitute_tokens(acc_template, base_tokens)
    if acc_docs[0]["metadata"]["name"] != acceptance_job_name(identity.run_id):
        raise PipelineError("rendered acceptance job name mismatch")
    (dest / "acceptance-job.yaml").write_text(yaml.safe_dump_all(acc_docs, sort_keys=False), encoding="utf-8")

    claims = {
        doc["metadata"]["name"]: doc["spec"]["resources"]["requests"]["storage"]
        for doc in yaml.safe_load_all((dest / "platform.yaml").read_text(encoding="utf-8"))
        if doc and doc.get("kind") == "PersistentVolumeClaim"
    }
    if claims != PIPELINE_CLAIMS:
        raise PipelineError(f"rendered PVCs {claims} differ from expected {PIPELINE_CLAIMS}")
    return dest
