"""Controlled query restart with acknowledged Kafka fences and a deduplication probe."""

from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import json
from pathlib import Path
import threading
import time
from typing import Any
import uuid

from src.module3.kafka_utils import kafka_offset_bounds

from ...common.runtime import REPOSITORY_ROOT, config_section, finite_number, positive_int, read_yaml_mapping
from .cluster_http import docker_api_request


def offsets_reached(consumed: dict[str, int], target: dict[str, int]) -> bool:
    """Every acknowledged partition must pass its own next-offset fence."""
    return bool(target) and all(consumed.get(partition, -1) >= offset for partition, offset in target.items())


class CheckpointRecoveryRunner:
    """Seed unique IDs, restart the owned stream, and replay IDs to test retained state."""

    def __init__(self, *, database: Any, kafka_bootstrap_servers: str | None = None,
                 kafka_topic: str = "instacart-purchase-events", stream_container: str | None = None,
                 source_namespace: str = "instacart-live", docker_socket_path: str = "/var/run/docker.sock") -> None:
        self._database = database
        self._kafka_bootstrap = kafka_bootstrap_servers
        self._kafka_topic = kafka_topic
        self._stream_container = stream_container
        self._source_namespace = source_namespace
        self._socket_path = docker_socket_path
        self._settings = dict(config_section(read_yaml_mapping(REPOSITORY_ROOT / "config/pipeline.yaml"), "dashboard", "recovery"))
        for key in ("probe_events", "buffered_events", "timeout_seconds", "stop_timeout_seconds"):
            positive_int(self._settings[key], f"dashboard.recovery.{key}")
        finite_number(self._settings["poll_interval_seconds"], "recovery poll interval", minimum=0.01)
        self._lock = threading.Lock()
        self._started: float | None = None
        self._state: dict[str, Any] = {
            "running": False, "phase": "idle", "progress_pct": 0, "elapsed_seconds": 0.0,
            "target_container": stream_container or "", "buffered_events": 0,
            "logs": deque(maxlen=40), "evidence": {},
        }

    def is_available(self) -> bool:
        return bool(self._stream_container and self._kafka_bootstrap and Path(self._socket_path).exists())

    def _read_metrics_doc(self) -> dict[str, Any]:
        doc = self._database["streaming_metrics"].find_one(
            {"_id": self._source_namespace}, max_time_ms=2_000,
        )
        if not isinstance(doc, dict) or not doc.get("query_id"):
            raise RuntimeError("A completed streaming batch with query identity is required")
        return doc

    def _snapshot_locked(self) -> dict[str, Any]:
        available = self.is_available()
        result = {**self._state, "available": available, "logs": list(self._state["logs"]), "evidence": dict(self._state["evidence"])}
        if result["running"] and self._started is not None:
            result["elapsed_seconds"] = round(time.monotonic() - self._started, 2)
        if not available and result["phase"] == "idle":
            result["phase"] = "unavailable"
        return result

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def _log(self, message: str, *, phase: str, progress: int) -> None:
        with self._lock:
            self._state.update(phase=phase, progress_pct=progress)
            self._state["logs"].append(message)

    def start(self) -> dict[str, Any]:
        if not self.is_available():
            raise RuntimeError("This drill requires an explicitly owned Docker stream and Kafka; it is unavailable in Kubernetes/read-only deployments")
        with self._lock:
            if self._state["running"]:
                return self._snapshot_locked()
            status, info = docker_api_request(self._socket_path, "GET", f"/containers/{self._stream_container}/json")
            if status != 200 or (info.get("Config", {}).get("Labels") or {}).get("com.docker.compose.service") != "module3":
                raise RuntimeError("The configured stream container's ownership could not be verified")
            if not info["State"]["Running"]:
                raise RuntimeError("Start the stream before testing checkpoint recovery")
            before = self._read_metrics_doc()
            self._started = time.monotonic()
            self._state.update(running=True, phase="seeding", progress_pct=5, elapsed_seconds=0.0, buffered_events=0,
                               logs=deque(maxlen=40), evidence={"query_id_before": before["query_id"], "checkpoint_resumed": False,
                                                               "state_restored": False})
            threading.Thread(target=self._run_drill, args=(str(info["Id"]), before), daemon=True).start()
            return self._snapshot_locked()

    def _probe_events(self, metrics: dict[str, Any]) -> list[dict[str, Any]]:
        product = self._database["product_graph_metrics"].find_one(
            {"aisle_id": {"$gt": 0}, "department_id": {"$gt": 0}},
            projection={"_id": 0, "product_id": 1, "aisle_id": 1, "department_id": 1}, max_time_ms=2_000,
        )
        if not product:
            raise RuntimeError("Published product metadata is required for the recovery probe")
        now = datetime.now(timezone.utc)
        raw_watermark = metrics.get("event_time_watermark")
        if raw_watermark:
            watermark = datetime.fromisoformat(raw_watermark.replace("Z", "+00:00"))
            if watermark >= now:
                raise RuntimeError("The active watermark is ahead of the probe clock; start a fresh live session before recovery")
        tag = uuid.uuid4().hex
        order_base = (int(tag[:10], 16) + 1) * 1_000_000
        return [{
            "event_id": f"recovery-{tag}-{idx}", "event_type": "purchase",
            "order_id": order_base + idx, "user_id": 1, "product_id": int(product["product_id"]),
            "aisle_id": int(product["aisle_id"]), "department_id": int(product["department_id"]),
            "add_to_cart_order": 1, "reordered": False, "order_dow": now.weekday(), "order_hour_of_day": now.hour,
            "event_time_epoch_ms": int(now.timestamp() * 1000), "event_time_iso": now.strftime("%Y-%m-%dT%H:%M:%S.%f"),
            "ingestion_time_epoch_ms": int(now.timestamp() * 1000),
        } for idx in range(self._settings["probe_events"])]

    def _send(self, events: list[dict[str, Any]]) -> dict[str, int]:
        from kafka import KafkaProducer

        producer = KafkaProducer(bootstrap_servers=self._kafka_bootstrap.split(","),
                                 value_serializer=lambda item: json.dumps(item).encode(), request_timeout_ms=8000)
        fences: dict[str, int] = {}
        try:
            pending = [producer.send(self._kafka_topic, value=event) for event in events]
            for future in pending:
                receipt = future.get(timeout=10)
                partition = str(receipt.partition)
                fences[partition] = max(fences.get(partition, 0), receipt.offset + 1)
        finally:
            producer.close(timeout=10)
        return fences

    def _wait_for_offsets(self, fences: dict[str, int], query_id: str) -> dict[str, Any]:
        deadline = time.monotonic() + self._settings["timeout_seconds"]
        while time.monotonic() < deadline:
            current = self._read_metrics_doc()
            if current["query_id"] != query_id:
                raise RuntimeError("Query identity changed: the original checkpoint was not resumed")
            consumed = current.get("kafka_end_offsets", {}).get(self._kafka_topic, {})
            if offsets_reached(consumed, fences):
                return current
            time.sleep(self._settings["poll_interval_seconds"])
        raise TimeoutError("Not every acknowledged Kafka partition reached its target offset")

    def _run_drill(self, cid: str, before: dict[str, Any]) -> None:
        stopped = False
        try:
            self._log("Seed unique event IDs and wait for their completed batch.", phase="seeding", progress=10)
            _, initial_fences = kafka_offset_bounds(self._kafka_bootstrap, self._kafka_topic)
            ready = self._wait_for_offsets(initial_fences, before["query_id"])
            probe = self._probe_events(ready)
            seeded = self._wait_for_offsets(self._send(probe), before["query_id"])
            if int(seeded.get("state_rows_total", 0)) <= 0:
                raise RuntimeError("No populated state was observed before the restart")
            self._log("Seed batch committed. Stop the owned streaming query.", phase="stopping", progress=25)
            timeout = self._settings["stop_timeout_seconds"]
            # Cleanup must attempt a restart even if the stop request times out.
            stopped = True
            status, _ = docker_api_request(self._socket_path, "POST", f"/containers/{cid}/stop?t={timeout}", timeout=timeout + 5)
            if status not in {204, 304}:
                raise RuntimeError("Stream stop was not acknowledged")
            stopped_metrics = self._read_metrics_doc()
            self._log("Replay seeded IDs and queue new events while the stream is offline.", phase="buffering", progress=45)
            tag = uuid.uuid4().hex
            order_base = (int(tag[:10], 16) + 1) * 1_000_000
            new_events = [{**probe[idx % len(probe)], "event_id": f"buffer-{tag}-{idx}",
                           "order_id": order_base + idx}
                          for idx in range(self._settings["buffered_events"])]
            fences = self._send(probe + new_events)
            with self._lock:
                self._state["buffered_events"] = len(probe) + len(new_events)
                self._state["evidence"].update(batch_id_before=stopped_metrics["batch_id"],
                                               target_offsets=fences, replayed_duplicates=len(probe))
            self._log("Restart the same container with its existing checkpoint mounts.", phase="restarting", progress=60)
            status, _ = docker_api_request(self._socket_path, "POST", f"/containers/{cid}/start", timeout=15)
            if status not in {204, 304}:
                raise RuntimeError("Stream restart was not acknowledged")
            stopped = False
            self._log("Check query identity, each partition fence, and replay suppression.", phase="reconciling", progress=80)
            after = self._wait_for_offsets(fences, before["query_id"])
            # Session counters reset on restart; this is the new process's dedup count.
            suppressed = int(after.get("session_totals", {}).get("dedup_dropped_rows", 0))
            state_restored = suppressed == len(probe) and after["batch_id"] > stopped_metrics["batch_id"]
            with self._lock:
                self._state["evidence"].update(
                    query_id_after=after["query_id"], batch_id_after=after["batch_id"],
                    consumed_offsets=after["kafka_end_offsets"][self._kafka_topic], checkpoint_resumed=True,
                    duplicates_suppressed=suppressed, state_restored=state_restored,
                    state_rows_before=seeded["state_rows_total"], state_rows_after=after.get("state_rows_total"),
                    scope="Fenced input, same query identity and exact expected aggregate replay count; finalized product output is not audited.",
                )
            if not state_restored:
                raise RuntimeError("Offsets drained, but retained deduplication state was not verified; inspect watermark expiry and stream metrics")
            self._log("Checkpoint continuity and replay suppression observed. Finalized output is a separate check.", phase="completed", progress=100)
        except Exception as exc:
            self._log(str(exc), phase="failed", progress=self._state["progress_pct"])
            with self._lock:
                self._state["evidence"]["error"] = str(exc)
        finally:
            if stopped:
                try:
                    status, _ = docker_api_request(self._socket_path, "POST", f"/containers/{cid}/start", timeout=15)
                    if status not in {204, 304}:
                        raise RuntimeError("Stream restart was not acknowledged")
                except Exception:
                    with self._lock:
                        self._state["evidence"]["restart_error"] = "Stream restart failed; inspect the owned container before another experiment"
            with self._lock:
                self._state["running"] = False
                self._state["elapsed_seconds"] = round(time.monotonic() - self._started, 2)
