"""Live Streaming Checkpoint Recovery drill over Docker Engine socket + Kafka + MongoDB."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import threading
import time
from typing import Any
import uuid

from .cluster_http import docker_api_request

_BUFFERED_EVENTS_COUNT = 500


def _total_offsets(offset_map: dict[str, Any] | None, topic: str) -> int:
    if not isinstance(offset_map, dict):
        return 0
    per_part = offset_map.get(topic)
    if not isinstance(per_part, dict):
        return 0
    return sum(int(v) for v in per_part.values())


@dataclass
class _RecoveryState:
    phase: str = "idle"
    running: bool = False
    progress_pct: int = 0
    started_at: float | None = None
    elapsed_seconds: float = 0.0
    target_container: str = "instacart-stream-live"
    buffered_events: int = 0
    logs: deque[str] = field(default_factory=lambda: deque(maxlen=40))
    evidence: dict[str, Any] = field(default_factory=dict)


class CheckpointRecoveryRunner:
    """Stop streaming app -> buffer events in Kafka -> resume checkpoint -> reconcile offsets."""

    def __init__(
        self,
        *,
        database: Any,
        kafka_bootstrap_servers: str | None = None,
        kafka_topic: str = "instacart-purchase-events",
        stream_container: str | None = "instacart-stream-live",
        source_namespace: str = "instacart-live",
        docker_socket_path: str = "/var/run/docker.sock",
    ) -> None:
        self._database = database
        self._kafka_bootstrap = kafka_bootstrap_servers
        self._kafka_topic = kafka_topic
        self._stream_container = stream_container or "instacart-stream-live"
        self._source_namespace = source_namespace
        self._socket_path = docker_socket_path
        self._lock = threading.Lock()
        self._state = _RecoveryState(target_container=self._stream_container)

    def is_available(self) -> bool:
        return Path(self._socket_path).exists() and bool(self._kafka_bootstrap)

    def _find_stream_container(self) -> tuple[str, str]:
        status, items = docker_api_request(self._socket_path, "GET", "/containers/json?all=1", timeout=8.0)
        if status != 200 or not isinstance(items, list):
            raise RuntimeError(f"Docker container query failed (HTTP {status})")
        for item in items:
            names = [str(n).lstrip("/") for n in (item.get("Names") or [])]
            if self._stream_container in names:
                return str(item["Id"]), self._stream_container
        raise RuntimeError(f"Streaming container '{self._stream_container}' not found")

    def _read_metrics_doc(self) -> dict[str, Any]:
        doc = self._database["streaming_metrics"].find_one(
            {"_id": self._source_namespace},
            projection={"_id": 0, "batch_id": 1, "kafka_end_offsets": 1, "event_time_watermark": 1, "state_rows_total": 1, "bundles_created": 1},
            max_time_ms=2_000,
        )
        return dict(doc) if isinstance(doc, dict) else {}

    def _snapshot_locked(self) -> dict[str, Any]:
        avail = self.is_available()
        st = self._state
        elapsed = (time.monotonic() - st.started_at) if (st.running and st.started_at) else st.elapsed_seconds
        return {
            "available": avail,
            "running": st.running,
            "phase": "unavailable" if (not avail and st.phase == "idle") else st.phase,
            "progress_pct": st.progress_pct,
            "target_container": st.target_container,
            "elapsed_seconds": round(max(0.0, elapsed), 2),
            "buffered_events": st.buffered_events,
            "logs": list(st.logs),
            "evidence": dict(st.evidence),
        }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def start(self) -> dict[str, Any]:
        if not self.is_available():
            raise RuntimeError("Docker socket and Kafka broker are required for checkpoint recovery drill.")
        with self._lock:
            if self._state.running:
                return self._snapshot_locked()
            cid, cname = self._find_stream_container()
            before = self._read_metrics_doc()
            offsets_before = _total_offsets(before.get("kafka_end_offsets"), self._kafka_topic)
            batch_before = int(before.get("batch_id") or 0)
            now = time.monotonic()
            self._state = _RecoveryState(
                phase="stopping",
                running=True,
                progress_pct=15,
                started_at=now,
                target_container=cname,
                buffered_events=0,
                evidence={
                    "batch_id_before": batch_before,
                    "offsets_before": offsets_before,
                    "buffered_events": _BUFFERED_EVENTS_COUNT,
                    "checkpoint_resumed": False,
                    "lost_offsets": None,
                },
            )
            self._state.logs.append(f"[0.00s] Baseline: batch #{batch_before}, consumed offsets={offsets_before}.")
            self._state.logs.append(f"[0.00s] Step 1/4: Stopping streaming container '{cname}'...")
            snap = self._snapshot_locked()

        threading.Thread(
            target=self._run_drill,
            args=(cid, cname, batch_before, offsets_before, now),
            daemon=True,
        ).start()
        return snap

    def _log(self, t0: float, msg: str, *, phase: str | None = None, pct: int | None = None) -> None:
        with self._lock:
            st = self._state
            if phase is not None:
                st.phase = phase
            if pct is not None:
                st.progress_pct = pct
            st.elapsed_seconds = round(time.monotonic() - t0, 2)
            st.logs.append(f"[{st.elapsed_seconds:.2f}s] {msg}")

    def _produce_offline_buffer(self, count: int) -> int:
        from kafka import KafkaProducer

        docs = list(
            self._database["product_graph_metrics"]
            .find({}, projection={"_id": 0, "product_id": 1, "aisle_id": 1, "department_id": 1}, max_time_ms=2_000)
            .limit(20)
        )
        catalog = [
            (int(d["product_id"]), int(d.get("aisle_id") or 24), int(d.get("department_id") or 4))
            for d in docs
            if d.get("product_id") is not None
        ] or [(24852, 24, 4)]
        now_utc = datetime.now(timezone.utc)
        tag = uuid.uuid4().hex[:8]
        servers = [s.strip() for s in str(self._kafka_bootstrap).split(",") if s.strip()]
        producer = KafkaProducer(
            bootstrap_servers=servers,
            value_serializer=lambda item: json.dumps(item).encode("utf-8"),
            request_timeout_ms=8000,
        )
        try:
            for idx in range(count):
                pid, aisle_id, dept_id = catalog[idx % len(catalog)]
                ev_dt = now_utc - timedelta(seconds=32 + (idx % 6)) if idx < int(count * 0.75) else now_utc
                ev = {
                    "event_id": f"ckpt-{tag}-{idx}",
                    "event_type": "purchase",
                    "order_id": 9_300_000 + (idx // 4),
                    "user_id": 1 + (idx % 200),
                    "product_id": pid,
                    "add_to_cart_order": (idx % 5) + 1,
                    "reordered": idx % 2 == 0,
                    "aisle_id": aisle_id,
                    "department_id": dept_id,
                    "order_dow": ev_dt.weekday(),
                    "order_hour_of_day": ev_dt.hour,
                    "event_time_epoch_ms": int(ev_dt.timestamp() * 1000),
                    "event_time_iso": ev_dt.strftime("%Y-%m-%dT%H:%M:%S.%f"),
                    "ingestion_time_epoch_ms": int(now_utc.timestamp() * 1000),
                }
                producer.send(self._kafka_topic, value=ev)
            producer.flush(timeout=10)
        finally:
            producer.close()
        return count

    def _run_drill(self, cid: str, cname: str, batch_before: int, offsets_before: int, t0: float) -> None:
        restarted = False
        try:
            stop_status, _ = docker_api_request(self._socket_path, "POST", f"/containers/{cid}/stop?t=15", timeout=22.0)
            if stop_status not in (200, 204, 304):
                raise RuntimeError(f"Docker stop returned HTTP {stop_status}")
            self._log(t0, f"Streaming container stopped cleanly. Step 2/4: Buffering {_BUFFERED_EVENTS_COUNT} events in Kafka while offline...", phase="buffering", pct=35)

            sent = self._produce_offline_buffer(_BUFFERED_EVENTS_COUNT)
            target_offsets = offsets_before + sent
            with self._lock:
                self._state.buffered_events = sent
                self._state.evidence["target_offsets"] = target_offsets
            self._log(t0, f"Buffered {sent} events in Kafka (target consumed offsets >= {target_offsets}). Step 3/4: Restarting '{cname}' on existing RocksDB/WAL checkpoint...", phase="restarting", pct=60)

            start_status, _ = docker_api_request(self._socket_path, "POST", f"/containers/{cid}/start", timeout=10.0)
            if start_status not in (200, 204, 304):
                raise RuntimeError(f"Docker start returned HTTP {start_status}")
            restarted = True
            self._log(t0, "Container restarted. Step 4/4: Waiting for Spark to resume checkpoint and drain buffered Kafka offsets...", phase="reconciling", pct=78)

            deadline = time.monotonic() + 90.0
            while time.monotonic() < deadline:
                cur = self._read_metrics_doc()
                cur_offsets = _total_offsets(cur.get("kafka_end_offsets"), self._kafka_topic)
                cur_batch = int(cur.get("batch_id") or 0)
                if cur_offsets >= target_offsets and cur_batch > batch_before:
                    lost = max(0, target_offsets - cur_offsets)
                    with self._lock:
                        self._state.evidence.update(
                            {
                                "batch_id_after": cur_batch,
                                "offsets_after": cur_offsets,
                                "lost_offsets": lost,
                                "checkpoint_resumed": True,
                                "state_rows_after": int(cur.get("state_rows_total") or 0),
                                "watermark_after": cur.get("event_time_watermark"),
                            }
                        )
                        self._state.running = False
                    self._log(
                        t0,
                        f"Recovery verified: resumed at batch #{cur_batch} (was #{batch_before}), consumed offsets {offsets_before} -> {cur_offsets} (0 lost offsets).",
                        phase="completed",
                        pct=100,
                    )
                    return
                time.sleep(1.5)
            raise TimeoutError(f"Streaming did not drain buffered offsets (>= {target_offsets}) within 90s after restart")
        except Exception as exc:
            if not restarted:
                try:
                    docker_api_request(self._socket_path, "POST", f"/containers/{cid}/start", timeout=10.0)
                except Exception:
                    pass
            with self._lock:
                st = self._state
                st.phase = "failed"
                st.running = False
                st.elapsed_seconds = round(time.monotonic() - t0, 2)
                st.evidence["error"] = str(exc)
                st.logs.append(f"[{st.elapsed_seconds:.2f}s] Checkpoint recovery error: {exc}")
