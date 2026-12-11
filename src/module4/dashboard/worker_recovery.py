"""Live Spark worker kill-and-respawn failover controller over Docker Engine socket."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
import threading
import time
from typing import Any

from .cluster_http import docker_api_request, query_spark_master_json

_TARGET_SERVICE = "spark-worker-2"


@dataclass
class _FailoverState:
    phase: str = "idle"
    running: bool = False
    progress_pct: int = 0
    started_at: float | None = None
    elapsed_seconds: float = 0.0
    workers_before: int = 0
    workers_current: int = 0
    cores_before: int = 0
    cores_current: int = 0
    container_name: str | None = None
    logs: deque[str] = field(default_factory=lambda: deque(maxlen=40))
    evidence: dict[str, Any] = field(default_factory=dict)


class WorkerRecoveryRunner:
    """Trigger and track live SIGKILL -> Spark Master DEAD -> Respawn -> Re-Register."""

    def __init__(
        self,
        *,
        spark_master_ui_url: str | None = None,
        docker_socket_path: str = "/var/run/docker.sock",
    ) -> None:
        self._spark_master_ui_url = spark_master_ui_url
        self._socket_path = docker_socket_path
        self._lock = threading.Lock()
        self._state = _FailoverState()

    def is_available(self) -> bool:
        return Path(self._socket_path).exists()

    def _find_target_container(self) -> tuple[str, str]:
        status, items = docker_api_request(self._socket_path, "GET", "/containers/json?all=1", timeout=8.0)
        if status != 200 or not isinstance(items, list):
            raise RuntimeError(f"Docker container query failed (HTTP {status})")
        for item in items:
            labels = item.get("Labels") or {}
            if labels.get("com.docker.compose.service") == _TARGET_SERVICE:
                cid = str(item["Id"])
                name = str((item.get("Names") or [cid[:12]])[0]).lstrip("/")
                return cid, name
        raise RuntimeError(f"Container for service '{_TARGET_SERVICE}' not found")

    def _query_spark_workers(self) -> tuple[int, int]:
        payload = query_spark_master_json(self._spark_master_ui_url)
        if payload is not None:
            alive = [w for w in (payload.get("workers") or []) if w.get("state") == "ALIVE"]
            return len(alive), sum(int(w.get("cores") or 0) for w in alive)
        return 0, 0

    def _query_executor_placement(self) -> dict[str, Any]:
        payload = query_spark_master_json(self._spark_master_ui_url) or {}
        apps = []
        for app in list(payload.get("activeapps") or []) + list(payload.get("completedapps") or []):
            executors = []
            for ex in app.get("executors") or []:
                executors.append({
                    "id": ex.get("id"),
                    "host": ex.get("hostPort") or ex.get("host") or ex.get("worker"),
                    "state": ex.get("state"),
                    "cores": ex.get("cores"),
                })
            apps.append({
                "id": app.get("id"),
                "name": app.get("name"),
                "state": app.get("state"),
                "cores": app.get("cores"),
                "executors": executors,
            })
        return {"workers_alive": len([w for w in (payload.get("workers") or []) if w.get("state") == "ALIVE"]), "apps": apps}

    def _snapshot_locked(self) -> dict[str, Any]:
        avail = self.is_available()
        st = self._state
        elapsed = (time.monotonic() - st.started_at) if (st.running and st.started_at) else st.elapsed_seconds
        return {
            "available": avail,
            "running": st.running,
            "phase": "unavailable" if (not avail and st.phase == "idle") else st.phase,
            "progress_pct": st.progress_pct,
            "target_service": st.container_name or _TARGET_SERVICE,
            "elapsed_seconds": round(max(0.0, elapsed), 2),
            "workers_before": st.workers_before,
            "workers_current": st.workers_current,
            "cores_before": st.cores_before,
            "cores_current": st.cores_current,
            "logs": list(st.logs),
            "evidence": dict(st.evidence),
        }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def start(self) -> dict[str, Any]:
        if not self.is_available():
            raise RuntimeError("Docker Engine socket is not mounted for live worker failover control.")
        with self._lock:
            if self._state.running:
                return self._snapshot_locked()
            cid, cname = self._find_target_container()
            w_before, c_before = self._query_spark_workers()
            if w_before < 2:
                raise RuntimeError(f"Expected >=2 ALIVE Spark workers before failover, found {w_before}.")
            now = time.monotonic()
            self._state = _FailoverState(
                phase="killing",
                running=True,
                progress_pct=15,
                started_at=now,
                workers_before=w_before,
                workers_current=w_before,
                cores_before=c_before,
                cores_current=c_before,
                container_name=cname,
                evidence={"placement_before": self._query_executor_placement(), "target_service": cname},
            )
            self._state.logs.append(f"[0.00s] Baseline: {w_before} ALIVE workers ({c_before} cores) on Spark Master.")
            self._state.logs.append(f"[0.00s] Recovery drill: sending SIGKILL to {cname} ({cid[:12]}) (controlled failure injection)...")
            snap = self._snapshot_locked()

        threading.Thread(target=self._run_failover, args=(cid, cname, w_before, now), daemon=True).start()
        return snap

    def _append_log(self, t0: float, msg: str, *, phase: str | None = None, pct: int | None = None, w: int | None = None, c: int | None = None) -> None:
        with self._lock:
            st = self._state
            if phase is not None:
                st.phase = phase
            if pct is not None:
                st.progress_pct = pct
            if w is not None:
                st.workers_current = w
            if c is not None:
                st.cores_current = c
            st.elapsed_seconds = round(time.monotonic() - t0, 2)
            st.logs.append(f"[{st.elapsed_seconds:.2f}s] {msg}")

    def _run_failover(self, cid: str, cname: str, w_before: int, t0: float) -> None:
        container_started = False
        try:
            status, _ = docker_api_request(
                self._socket_path, "POST", f"/containers/{cid}/kill?signal=SIGKILL", timeout=8.0
            )
            if status not in (200, 204, 409):
                raise RuntimeError(f"Docker kill returned HTTP {status}")
            self._append_log(t0, f"Container {cname} terminated (SIGKILL). Awaiting Spark Master heartbeat drop...", phase="detecting_loss", pct=30)

            deadline = time.monotonic() + 65.0
            detected_loss = False
            while time.monotonic() < deadline:
                w_cur, c_cur = self._query_spark_workers()
                if w_cur < w_before:
                    detected_loss = True
                    with self._lock:
                        self._state.evidence["placement_after_loss"] = self._query_executor_placement()
                        self._state.evidence["worker_loss_detected"] = True
                    self._append_log(
                        t0,
                        f"Spark Master detected DEAD worker: {w_cur}/{w_before} workers ALIVE ({c_cur} cores). Executor relaunch/placement evidence captured.",
                        phase="respawning",
                        pct=55,
                        w=w_cur,
                        c=c_cur,
                    )
                    break
                time.sleep(0.5)
            if not detected_loss:
                raise TimeoutError("Spark Master did not report worker heartbeat loss within 65s")

            time.sleep(2.5)
            self._append_log(t0, f"Spawning replacement container {cname}...", phase="re_registering", pct=75)
            start_status, _ = docker_api_request(
                self._socket_path, "POST", f"/containers/{cid}/start", timeout=8.0
            )
            if start_status not in (200, 204, 304):
                raise RuntimeError(f"Docker start returned HTTP {start_status}")
            container_started = True

            reg_deadline = time.monotonic() + 45.0
            while time.monotonic() < reg_deadline:
                w_cur, c_cur = self._query_spark_workers()
                if w_cur >= w_before:
                    with self._lock:
                        self._state.evidence["placement_after_recovery"] = self._query_executor_placement()
                        self._state.evidence["recovery_verified"] = True
                        self._state.evidence["note"] = "Standalone may relaunch executors on survivors; it does not auto-rebalance healthy executors onto a returned worker."
                    self._append_log(
                        t0,
                        f"Recovery complete: {w_cur}/{w_before} workers ALIVE ({c_cur} cores restored). Placement evidence captured.",
                        phase="completed",
                        pct=100,
                        w=w_cur,
                        c=c_cur,
                    )
                    with self._lock:
                        self._state.running = False
                    return
                time.sleep(0.5)
            raise TimeoutError("Replacement Spark worker did not re-register within 45s")
        except Exception as exc:
            if not container_started:
                try:
                    docker_api_request(
                        self._socket_path, "POST", f"/containers/{cid}/start", timeout=8.0
                    )
                except Exception:
                    pass
            with self._lock:
                st = self._state
                st.phase = "failed"
                st.running = False
                st.elapsed_seconds = round(time.monotonic() - t0, 2)
                st.evidence["error"] = str(exc)
                st.logs.append(f"[{st.elapsed_seconds:.2f}s] Failover error: {exc}")
