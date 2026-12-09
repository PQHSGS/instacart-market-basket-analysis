"""Iceberg Lakehouse metadata reader (WebHDFS) and bounded sync/compaction runner."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
import uuid

from .cluster_http import query_spark_master_json

_CORE_ICEBERG_TABLES = (
    "live_events",
    "orders",
    "interactions",
    "user_features",
    "products",
)


def _webhdfs_read_text(webhdfs_url: str, hdfs_path: str, timeout: float = 3.0) -> str | None:
    base = webhdfs_url.rstrip("/")
    rel = "/" + hdfs_path.lstrip("/")
    url = f"{base}/webhdfs/v1{rel}?op=OPEN"
    try:
        with urlopen(url, timeout=timeout) as resp:
            return resp.read(2 * 1024 * 1024).decode("utf-8")
    except (HTTPError, URLError, OSError, ValueError):
        return None


def _parse_iceberg_metadata_json(raw_json: str, table_fqn: str) -> dict[str, Any]:
    doc = json.loads(raw_json)
    raw_snaps = doc.get("snapshots") or []
    current_id = doc.get("current-snapshot-id")
    snaps_sorted = sorted(
        raw_snaps,
        key=lambda s: int(s.get("timestamp-ms") or 0),
        reverse=True,
    )
    formatted_snaps: list[dict[str, Any]] = []
    for snap in snaps_sorted[:10]:
        ts_ms = int(snap.get("timestamp-ms") or 0)
        summary = {str(k): str(v) for k, v in (snap.get("summary") or {}).items()}
        formatted_snaps.append(
            {
                "snapshot_id": int(snap["snapshot-id"]),
                "parent_id": int(snap["parent-snapshot-id"]) if snap.get("parent-snapshot-id") is not None else None,
                "operation": str(summary.get("operation") or "append"),
                "committed_at_utc": datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).isoformat(),
                "summary": summary,
            }
        )
    active = next((s for s in formatted_snaps if s["snapshot_id"] == current_id), None)
    if active is None and formatted_snaps:
        active = formatted_snaps[0]
    active_summary = (active or {}).get("summary") or {}
    return {
        "table": table_fqn,
        "exists": True,
        "current_snapshot_id": int(current_id) if current_id is not None and int(current_id) >= 0 else None,
        "total_records": int(active_summary.get("total-records") or 0),
        "total_data_files": int(active_summary.get("total-data-files") or 0),
        "snapshots": formatted_snaps,
    }


def read_lakehouse_tables_status(
    *,
    webhdfs_url: str | None,
    catalog: str = "lakehouse",
    namespace: str = "instacart",
) -> dict[str, Any]:
    """Read current Iceberg snapshot lineage and file counts across Lakehouse tables."""
    tables: list[dict[str, Any]] = []
    if webhdfs_url:
        for short_name in _CORE_ICEBERG_TABLES:
            fqn = f"{catalog}.{namespace}.{short_name}"
            meta_dir = f"/instacart/warehouse/{namespace}/{short_name}/metadata"
            hint_raw = _webhdfs_read_text(webhdfs_url, f"{meta_dir}/version-hint.text")
            parsed: dict[str, Any] | None = None
            if hint_raw is not None and hint_raw.strip().isdigit():
                hint_num = int(hint_raw.strip())
                meta_raw = _webhdfs_read_text(webhdfs_url, f"{meta_dir}/v{hint_num}.metadata.json")
                if meta_raw:
                    try:
                        parsed = _parse_iceberg_metadata_json(meta_raw, fqn)
                    except (ValueError, KeyError, TypeError):
                        parsed = None
            tables.append(
                parsed
                if parsed is not None
                else {
                    "table": fqn,
                    "exists": False,
                    "current_snapshot_id": None,
                    "total_records": 0,
                    "total_data_files": 0,
                    "snapshots": [],
                }
            )
    return {
        "catalog": catalog,
        "namespace": namespace,
        "live_webhdfs": bool(webhdfs_url),
        "tables": tables,
    }


@dataclass
class _MaintainState:
    status: str = "idle"
    running: bool = False
    started_at: float | None = None
    elapsed_seconds: float = 0.0
    last_sync: dict[str, Any] | None = None
    last_compact: dict[str, Any] | None = None
    logs: deque[str] = field(default_factory=lambda: deque(maxlen=40))


class LakehouseMaintainRunner:
    """Run bounded Spark Iceberg sync + rewrite_data_files compaction on demand."""

    def __init__(
        self,
        *,
        spark_master: str = "local[2]",
        spark_master_ui_url: str | None = None,
        kafka_bootstrap: str | None = None,
        kafka_topic: str = "instacart-purchase-events",
        hdfs_root: str = "hdfs://namenode:8020/instacart",
    ) -> None:
        self._spark_master = spark_master
        self._spark_master_ui_url = spark_master_ui_url
        self._kafka_bootstrap = kafka_bootstrap
        self._kafka_topic = kafka_topic
        self._hdfs_root = hdfs_root
        self._lock = threading.Lock()
        self._state = _MaintainState()

    def _snapshot_locked(self) -> dict[str, Any]:
        st = self._state
        elapsed = (time.monotonic() - st.started_at) if (st.running and st.started_at) else st.elapsed_seconds
        available = bool(self._kafka_bootstrap)
        return {
            "available": available,
            "running": st.running,
            "status": "unavailable" if (not available and st.status == "idle") else st.status,
            "elapsed_seconds": round(max(0.0, elapsed), 2),
            "last_sync": st.last_sync,
            "last_compact": st.last_compact,
            "logs": list(st.logs),
        }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def start(self) -> dict[str, Any]:
        if not self._kafka_bootstrap:
            raise RuntimeError("Kafka bootstrap server is required for live Iceberg sync/compaction.")
        if str(self._spark_master).startswith("spark://") and self._spark_master_ui_url:
            payload = query_spark_master_json(self._spark_master_ui_url)
            if payload is not None:
                alive_workers = [w for w in (payload.get("workers") or []) if w.get("state") == "ALIVE"]
                if len(alive_workers) < 2:
                    raise RuntimeError(
                        f"Expected >=2 ALIVE Spark workers before Iceberg maintenance, found {len(alive_workers)}."
                    )
        with self._lock:
            if self._state.running:
                return self._snapshot_locked()
            now = time.monotonic()
            self._state = _MaintainState(status="running", running=True, started_at=now)
            self._state.logs.append("[0.00s] Launching Kafka -> Iceberg sync & small-file compaction...")
            snap = self._snapshot_locked()

        threading.Thread(target=self._run_maintain, args=(now,), daemon=True).start()
        return snap

    def _log(self, t0: float, message: str) -> None:
        with self._lock:
            elapsed = round(time.monotonic() - t0, 2)
            self._state.elapsed_seconds = elapsed
            self._state.logs.append(f"[{elapsed:.2f}s] {message}")

    def _exec_cli(self, subcmd: str, run_id: str, out_base: Path, t0: float) -> dict[str, Any]:
        env = {
            **os.environ,
            "SPARK_MASTER": self._spark_master,
            "SPARK_DRIVER_HOST": socket.gethostname(),
            "MODULE3_ROOT": self._hdfs_root,
            "KAFKA_BOOTSTRAP_SERVERS": self._kafka_bootstrap or "",
        }
        cmd = [
            sys.executable, "-m", "src.module3.cli", subcmd,
            "--run-id", run_id,
            "--output", str(out_base),
            "--master", self._spark_master,
            "--root", self._hdfs_root,
            "--topic", self._kafka_topic,
        ]
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env)
        assert proc.stdout is not None
        for line in proc.stdout:
            text = line.strip()
            if text:
                self._log(t0, text[:220])
        rc = proc.wait(timeout=180)
        summary_file = out_base / run_id / "summary.json"
        if rc != 0 or not summary_file.is_file():
            raise RuntimeError(f"src.module3.cli {subcmd} failed with exit code {rc}")
        return json.loads(summary_file.read_text(encoding="utf-8"))

    def _run_maintain(self, t0: float) -> None:
        token = uuid.uuid4().hex[:8]
        out_base = Path("/tmp/lakehouse-maintain")
        out_base.mkdir(parents=True, exist_ok=True)
        try:
            sync_report = self._exec_cli("iceberg-sync", f"lhsync-{token}", out_base, t0).get("iceberg_sync")
            compact_report = self._exec_cli("iceberg-compact", f"lhcmp-{token}", out_base, t0).get("iceberg_compact")
            with self._lock:
                self._state.last_sync = sync_report
                self._state.last_compact = compact_report
                self._state.status = "completed"
                self._state.running = False
                self._state.elapsed_seconds = round(time.monotonic() - t0, 2)
                self._state.logs.append(f"[{self._state.elapsed_seconds:.2f}s] Iceberg sync + compaction complete.")
        except Exception as exc:
            with self._lock:
                self._state.status = "failed"
                self._state.running = False
                self._state.elapsed_seconds = round(time.monotonic() - t0, 2)
                self._state.logs.append(f"[{self._state.elapsed_seconds:.2f}s] Maintenance failed: {exc}")
