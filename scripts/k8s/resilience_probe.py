#!/usr/bin/env python3
"""Measure real Kubernetes Pod crash detection and auto-revive recovery latency."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import time
from typing import Any


def _kubectl(kubeconfig: str | None, context: str | None, namespace: str, *args: str) -> list[str]:
    cmd = ["kubectl"]
    if kubeconfig:
        cmd += ["--kubeconfig", kubeconfig]
    if context:
        cmd += ["--context", context]
    cmd += ["--namespace", namespace, *args]
    return cmd


def _run(cmd: list[str], timeout: int = 30) -> str:
    res = subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=timeout)
    return res.stdout


def _wait_for_pod_revive(
    kubeconfig: str | None,
    context: str | None,
    namespace: str,
    label_selector: str,
    expected_ready_count: int,
    terminated_name: str,
    timeout_s: int = 120,
) -> dict[str, Any]:
    started = time.monotonic()
    replacement_seen_s: float | None = None
    ready_s: float | None = None
    replacement_name: str | None = None
    last_state: str | None = None
    timeline: list[dict[str, Any]] = [
        {"t_seconds": 0.0, "phase": "Terminated", "pod": terminated_name, "detail": "kubectl delete pod --force"},
    ]

    while time.monotonic() - started < timeout_s:
        elapsed = round(time.monotonic() - started, 3)
        raw = _run(_kubectl(kubeconfig, context, namespace, "get", "pods", "-l", label_selector, "-o", "json"))
        items = json.loads(raw).get("items", [])
        active = [
            p for p in items
            if p["metadata"]["name"] != terminated_name
            and not p["metadata"].get("deletionTimestamp")
        ]
        if active and replacement_seen_s is None:
            replacement_seen_s = elapsed
            replacement_name = active[-1]["metadata"]["name"]
            entry = {"t_seconds": replacement_seen_s, "phase": "Scheduled", "pod": replacement_name, "detail": "ReplicaSet created replacement pod"}
            timeline.append(entry)
            print(f"[k8s-probe] +{entry['t_seconds']}s {entry['phase']} {replacement_name}", flush=True)
        if active:
            target = next((p for p in active if p["metadata"]["name"] == replacement_name), active[-1])
            statuses = target.get("status", {}).get("containerStatuses", [])
            waiting_reason = next((s.get("state", {}).get("waiting", {}).get("reason") for s in statuses if s.get("state", {}).get("waiting")), None)
            pod_phase = waiting_reason or target.get("status", {}).get("phase") or "Unknown"
            if pod_phase != last_state and pod_phase not in {"Pending", "Running"}:
                last_state = pod_phase
                entry = {"t_seconds": elapsed, "phase": pod_phase, "pod": target["metadata"]["name"], "detail": "Container state transition"}
                timeline.append(entry)
                print(f"[k8s-probe] +{elapsed}s {pod_phase} {target['metadata']['name']}", flush=True)
        ready_pods = [
            p for p in active
            if any(
                c.get("type") == "Ready" and c.get("status") == "True"
                for c in p.get("status", {}).get("conditions", [])
            )
        ]
        if len(ready_pods) >= expected_ready_count:
            ready_s = elapsed
            rep = replacement_name or ready_pods[-1]["metadata"]["name"]
            timeline.append({"t_seconds": ready_s, "phase": "Ready", "pod": rep, "detail": "Container running & ReadinessProbe=True"})
            print(f"[k8s-probe] +{ready_s}s Ready {rep}", flush=True)
            return {
                "terminated_pod": terminated_name,
                "replacement_pod": rep,
                "replacement_scheduled_seconds": replacement_seen_s,
                "ready_seconds": ready_s,
                "status": "revived_and_ready",
                "phase_timeline": timeline,
            }
        time.sleep(1.0)
    raise TimeoutError(f"Pod matching {label_selector} did not recover within {timeout_s}s")


def _spark_master_workers(kubeconfig: str | None, context: str | None, namespace: str) -> dict[str, Any]:
    raw = _run(
        _kubectl(
            kubeconfig,
            context,
            namespace,
            "exec",
            "deployment/spark-master",
            "--",
            "python3",
            "-c",
            "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/json/', timeout=5).read().decode())",
        )
    )
    payload = json.loads(raw)
    alive = [w for w in payload.get("workers", []) if w.get("state") == "ALIVE"]
    return {"alive_workers": len(alive), "total_cores": sum(int(w.get("cores", 0)) for w in alive)}


def run_probe(run_id: str, kubeconfig: str | None, context: str | None, output: Path) -> dict[str, Any]:
    namespace = f"it4931-k8s-{run_id}"
    worker_pods = json.loads(
        _run(_kubectl(kubeconfig, context, namespace, "get", "pods", "-l", "app.kubernetes.io/name=spark-worker", "-o", "json"))
    )["items"]
    if len(worker_pods) < 2:
        raise RuntimeError(f"expected at least 2 spark-worker pods, found {len(worker_pods)}")
    target_worker = worker_pods[0]["metadata"]["name"]

    _run(_kubectl(kubeconfig, context, namespace, "delete", "pod", target_worker, "--grace-period=0", "--force"))
    worker_revive = _wait_for_pod_revive(
        kubeconfig, context, namespace, "app.kubernetes.io/name=spark-worker", 2, target_worker
    )
    master_wait_start = time.monotonic()
    spark_state = {"alive_workers": 0, "total_cores": 0}
    while time.monotonic() - master_wait_start < 60:
        spark_state = _spark_master_workers(kubeconfig, context, namespace)
        if spark_state["alive_workers"] >= 2:
            break
        time.sleep(1.0)
    rereg_s = round((worker_revive["ready_seconds"] or 0.0) + (time.monotonic() - master_wait_start), 3)
    worker_revive["spark_master_alive_workers_after"] = spark_state["alive_workers"]
    worker_revive["spark_master_total_cores_after"] = spark_state["total_cores"]
    worker_revive["total_cluster_reregister_seconds"] = rereg_s
    worker_revive.setdefault("phase_timeline", []).append(
        {
            "t_seconds": rereg_s,
            "phase": "Registered",
            "pod": worker_revive["replacement_pod"],
            "detail": f"Spark Master ALIVE ({spark_state['alive_workers']} workers, {spark_state['total_cores']} cores)",
        }
    )
    print(f"[k8s-probe] +{rereg_s}s Registered {worker_revive['replacement_pod']}", flush=True)

    api_pods = json.loads(
        _run(_kubectl(kubeconfig, context, namespace, "get", "pods", "-l", "app.kubernetes.io/name=module4d-api", "-o", "json"))
    )["items"]
    target_api = api_pods[0]["metadata"]["name"]
    _run(_kubectl(kubeconfig, context, namespace, "delete", "pod", target_api, "--grace-period=0", "--force"))
    api_revive = _wait_for_pod_revive(
        kubeconfig, context, namespace, "app.kubernetes.io/name=module4d-api", 1, target_api
    )

    report = {
        "schema_version": 1,
        "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "namespace": namespace,
        "cluster_mode": "minikube_kubernetes_calico",
        "spark_worker_auto_revive": worker_revive,
        "api_control_room_auto_revive": api_revive,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--kubeconfig", default=None)
    parser.add_argument("--context", default="minikube")
    parser.add_argument("--output", type=Path, default=Path("docs/assets/k8s_resilience.json"))
    args = parser.parse_args()
    result = run_probe(args.run_id, args.kubeconfig, args.context, args.output)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
