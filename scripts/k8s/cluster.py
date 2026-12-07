"""Run-scoped Kubernetes cluster deployment, pipeline execution, acceptance, and teardown."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Any, Mapping

import yaml

from .common import (
    OWNER_LABEL,
    OWNER_VALUE,
    PIPELINE_STEPS,
    RUN_LABEL,
    CommandExecutor,
    MongoSecretBundle,
    PipelineError,
    RunIdentity,
    acceptance_job_name,
    apply_mongo_secret_bundle,
    bootstrap_hdfs,
    checked,
    json_output,
    kubectl,
    measure_host_capacity,
    pipeline_job_name,
    sha256_json,
    validate_host_capacity,
)
from .config import get_infrastructure_timeout, get_step_timeout
from .manifests import PIPELINE_POLICY_NAMES, validate_network_policy_inventory

ACCEPTANCE_SCENARIOS = frozenset(
    {
        "input_provenance",
        "hdfs_readback",
        "kafka_delivery",
        "spark_batch_outputs",
        "spark_query_experiments",
        "spark_executor_benchmark",
        "event_time_watermark_late_data",
        "checkpoint_recovery",
        "mongo_idempotent_publication",
        "als_graph_readback",
        "hybrid_trend_change",
        "api_ui_smoke",
        "network_policy_denied_api_path",
        "storage_provenance",
    }
)


def preflight_namespace_clear(executor: CommandExecutor, identity: RunIdentity) -> dict[str, str]:
    """Verify the target run namespace does not already exist."""
    res = executor.run(kubectl(identity, "get", "namespace", identity.namespace, "-o", "json"), timeout=30)
    if res.returncode == 0:
        raise PipelineError(f"namespace {identity.namespace} already exists; refusing collision")
    return {"status": "clear", "namespace": identity.namespace}


def collect_network_policy_inventory(
    executor: CommandExecutor, identity: RunIdentity, *, include_pipeline: bool = False
) -> dict[str, Any]:
    payload = json_output(
        checked(executor, kubectl(identity, "--namespace", identity.namespace, "get", "networkpolicies", "-o", "json")),
        "NetworkPolicy inventory",
    )
    items = payload.get("items") or []
    validate_network_policy_inventory(
        [item for item in items if item.get("metadata", {}).get("name") not in PIPELINE_POLICY_NAMES],
        identity=identity,
    )
    names = {item.get("metadata", {}).get("name") for item in items if isinstance(item, Mapping)}
    if include_pipeline and not PIPELINE_POLICY_NAMES.issubset(names):
        missing = sorted(PIPELINE_POLICY_NAMES.difference(names))
        raise PipelineError(f"missing pipeline NetworkPolicies: {missing}")
    return {"status": "objects_present", "namespace": identity.namespace, "names": sorted(n for n in names if n)}


def _wait_rollout(executor: CommandExecutor, identity: RunIdentity, resource: str, timeout: int) -> None:
    checked(
        executor,
        kubectl(identity, "--namespace", identity.namespace, "rollout", "status", resource, f"--timeout={timeout}s"),
        timeout=timeout + 30,
    )


def _wait_job(executor: CommandExecutor, identity: RunIdentity, job_name: str, timeout: int) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = json_output(
            checked(executor, kubectl(identity, "--namespace", identity.namespace, "get", "job", job_name, "-o", "json"), timeout=30),
            f"Job {job_name}",
        )
        status = job.get("status", {})
        if status.get("succeeded", 0) >= 1:
            return
        if any(cond.get("type") == "Failed" and cond.get("status") == "True" for cond in status.get("conditions", [])):
            raise PipelineError(f"Job {job_name} failed in Kubernetes")
        time.sleep(5)
    raise PipelineError(f"Job {job_name} exceeded deadline ({timeout}s)")


def deploy_serving(
    executor: CommandExecutor,
    identity: RunIdentity,
    *,
    run_directory: Path,
    secret_bundle: MongoSecretBundle,
    execute: bool = False,
) -> dict[str, Any]:
    """Create run namespace, apply secrets & serving overlay, wait for rollout & API readiness."""
    if execute is not True:
        raise PipelineError("deploy_serving requires explicit execute=True authorization")
    validate_host_capacity(measure_host_capacity())
    preflight_namespace_clear(executor, identity)

    base_policies = [
        doc for doc in yaml.safe_load_all((run_directory.parent / "base" / "network-policies.yaml").read_text(encoding="utf-8")) if doc
    ]
    validate_network_policy_inventory(base_policies)

    checked(executor, kubectl(identity, "apply", "-f", str(run_directory / "namespace.json")), timeout=60)
    apply_mongo_secret_bundle(executor, identity, secret_bundle)
    checked(executor, kubectl(identity, "--namespace", identity.namespace, "apply", "-k", str(run_directory)), timeout=120)

    rollout_timeout = get_infrastructure_timeout("rollout_timeout")
    _wait_rollout(executor, identity, "statefulset/module4d-mongo", rollout_timeout)
    _wait_rollout(executor, identity, "deployment/module4d-api", rollout_timeout)
    _wait_rollout(executor, identity, "deployment/module4d-ui", rollout_timeout)

    checked(
        executor,
        kubectl(identity, "--namespace", identity.namespace, "exec", "deployment/module4d-api", "--", "python3", "/workspace/scripts/k8s/api_readiness.py"),
        timeout=30,
    )
    policies = collect_network_policy_inventory(executor, identity)
    return {
        "status": "serving_ready",
        "run_id": identity.run_id,
        "namespace": identity.namespace,
        "network_policy_inventory": policies,
    }


def execute_pipeline(
    executor: CommandExecutor,
    identity: RunIdentity,
    *,
    pipeline_directory: Path,
    mode: str = "fixture",
    execute: bool = False,
) -> dict[str, Any]:
    """Apply HDFS/Kafka platform manifests, bootstrap HDFS, and run all 6 pipeline Jobs sequentially."""
    if execute is not True:
        raise PipelineError("execute_pipeline requires explicit execute=True authorization")
    checked(executor, kubectl(identity, "--namespace", identity.namespace, "apply", "-f", str(pipeline_directory / "platform.yaml")), timeout=120)
    checked(executor, kubectl(identity, "--namespace", identity.namespace, "apply", "-f", str(pipeline_directory / "network-policies.yaml")), timeout=60)

    rollout_timeout = get_infrastructure_timeout("rollout_timeout")
    for sts in ("statefulset/hdfs-namenode", "statefulset/hdfs-datanode", "statefulset/kafka"):
        _wait_rollout(executor, identity, sts, rollout_timeout)
    bootstrap_hdfs(executor, identity)

    completed_steps = []
    for step in PIPELINE_STEPS:
        job_path = pipeline_directory / f"job-{step}.yaml"
        checked(executor, kubectl(identity, "--namespace", identity.namespace, "apply", "-f", str(job_path)), timeout=60)
        _wait_job(executor, identity, pipeline_job_name(step, identity.run_id), get_step_timeout(step, mode) + 60)
        completed_steps.append(step)

    policies = collect_network_policy_inventory(executor, identity, include_pipeline=True)
    return {
        "status": "pipeline_completed",
        "run_id": identity.run_id,
        "namespace": identity.namespace,
        "completed_steps": completed_steps,
        "network_policy_inventory": policies,
    }


def run_acceptance(
    executor: CommandExecutor,
    identity: RunIdentity,
    *,
    pipeline_directory: Path,
    mode: str = "fixture",
    execute: bool = False,
) -> dict[str, Any]:
    """Run the in-cluster B4 acceptance Job and parse its summary checks."""
    if execute is not True:
        raise PipelineError("run_acceptance requires explicit execute=True authorization")
    job_file = pipeline_directory / "acceptance-job.yaml"
    checked(executor, kubectl(identity, "--namespace", identity.namespace, "apply", "-f", str(job_file)), timeout=60)
    job_name = acceptance_job_name(identity.run_id)
    _wait_job(executor, identity, job_name, get_infrastructure_timeout("rollout_timeout"))

    logs = checked(
        executor,
        kubectl(identity, "--namespace", identity.namespace, "logs", f"job/{job_name}"),
        timeout=60,
    ).stdout
    lines = [line.strip() for line in logs.splitlines() if line.strip()]
    if not lines:
        raise PipelineError("acceptance Job produced no output")
    receipt = json.loads(lines[-1])
    check_names = {item.get("name") for item in receipt.get("checks", []) if item.get("status") == "passed"}
    if not ACCEPTANCE_SCENARIOS.issubset(check_names):
        missing = sorted(ACCEPTANCE_SCENARIOS.difference(check_names))
        raise PipelineError(f"acceptance checks incomplete: missing {missing}")
    return {
        "status": "passed",
        "scope": "fixture_runtime_pass" if mode == "fixture" else "full_data_runtime_pass",
        "run_id": identity.run_id,
        "verified_at_utc": datetime.now(timezone.utc).isoformat(),
        "acceptance_sha256": sha256_json(receipt),
        "receipt": receipt,
    }


def teardown_run(executor: CommandExecutor, identity: RunIdentity, *, execute: bool = False) -> dict[str, Any]:
    """Delete ONLY a run-owned namespace verified by label before deletion."""
    if execute is not True:
        raise PipelineError("teardown_run requires explicit execute=True authorization")
    ns = json_output(
        checked(executor, kubectl(identity, "get", "namespace", identity.namespace, "-o", "json"), timeout=30),
        f"namespace {identity.namespace}",
    )
    labels = (ns.get("metadata") or {}).get("labels") or {}
    if labels.get(OWNER_LABEL) != OWNER_VALUE or labels.get(RUN_LABEL) != identity.run_id:
        raise PipelineError(f"refusing teardown: namespace {identity.namespace} lacks valid run ownership labels")
    checked(executor, kubectl(identity, "delete", "namespace", identity.namespace, "--wait=true"), timeout=600)
    return {"status": "deleted", "namespace": identity.namespace, "run_id": identity.run_id}
