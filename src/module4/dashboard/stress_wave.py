"""Async sustained stress-wave producer with live Kafka lag & RocksDB eviction tracking."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import threading
import time
from typing import Any
import uuid


@dataclass
class _StressState:
    phase: str = "idle"
    running: bool = False
    progress_pct: int = 0
    started_at: float | None = None
    elapsed_seconds: float = 0.0
    target_events: int = 12_000
    events_sent: int = 0
    emit_rate_ev_s: float = 0.0
    peak_kafka_lag: int = 0
    current_kafka_lag: int = 0
    rocksdb_peak_rows: int = 0
    rocksdb_evicted_rows: int = 0
    batches_observed: int = 0
    logs: deque[str] = field(default_factory=lambda: deque(maxlen=40))
    error: str | None = None


class StressWaveRunner:
    """Emit a sustained ~2,000 ev/s wave (12,000 events) and track backpressure & RocksDB eviction."""

    def __init__(
        self,
        *,
        database: Any,
        app_root: Path,
        kafka_bootstrap_servers: str | None = None,
        kafka_topic: str = "instacart-purchase-events",
        source_namespace: str = "instacart-live",
    ) -> None:
        self._database = database
        self._app_root = app_root
        self._kafka_bootstrap = kafka_bootstrap_servers
        self._kafka_topic = kafka_topic
        self._source_namespace = source_namespace
        self._lock = threading.Lock()
        self._state = _StressState()

    def is_available(self) -> bool:
        return bool(self._kafka_bootstrap)

    def _snapshot_locked(self) -> dict[str, Any]:
        st = self._state
        elapsed = (time.monotonic() - st.started_at) if (st.running and st.started_at) else st.elapsed_seconds
        return {
            "available": self.is_available(),
            "running": st.running,
            "phase": "unavailable" if (not self.is_available() and st.phase == "idle") else st.phase,
            "progress_pct": st.progress_pct,
            "elapsed_seconds": round(max(0.0, elapsed), 2),
            "target_events": st.target_events,
            "events_sent": st.events_sent,
            "emit_rate_ev_s": round(st.emit_rate_ev_s, 1),
            "peak_kafka_lag": st.peak_kafka_lag,
            "current_kafka_lag": st.current_kafka_lag,
            "rocksdb_peak_rows": st.rocksdb_peak_rows,
            "rocksdb_evicted_rows": st.rocksdb_evicted_rows,
            "batches_observed": st.batches_observed,
            "logs": list(st.logs),
            "error": st.error,
        }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_locked()

    def start(self, *, target_events: int = 12_000, rate_ev_s: int = 2_000) -> dict[str, Any]:
        if not self.is_available():
            raise RuntimeError("Kafka broker is not configured for sustained stress wave.")
        with self._lock:
            if self._state.running:
                return self._snapshot_locked()
            now = time.monotonic()
            self._state = _StressState(
                phase="emitting",
                running=True,
                progress_pct=5,
                started_at=now,
                target_events=target_events,
            )
            self._state.logs.append(f"[0.00s] Starting sustained stress wave: {target_events:,} events @ ~{rate_ev_s:,} ev/s...")
            snap = self._snapshot_locked()

        threading.Thread(
            target=self._run_wave,
            args=(target_events, rate_ev_s, now),
            daemon=True,
        ).start()
        return snap

    def _broker_total_end_offsets(self, servers: list[str]) -> int:
        from kafka import KafkaConsumer, TopicPartition

        consumer = KafkaConsumer(bootstrap_servers=servers, request_timeout_ms=4000)
        try:
            parts = consumer.partitions_for_topic(self._kafka_topic) or set()
            if not parts:
                return 0
            tps = [TopicPartition(self._kafka_topic, p) for p in sorted(parts)]
            end = consumer.end_offsets(tps)
            return sum(int(v) for v in end.values())
        finally:
            consumer.close()

    def _metrics_snapshot(self) -> dict[str, Any]:
        doc = self._database["streaming_metrics"].find_one(
            {"_id": self._source_namespace},
            projection={"_id": 0, "batch_id": 1, "kafka_end_offsets": 1, "state_rows_total": 1, "state_rows_removed": 1},
            max_time_ms=2_000,
        )
        return dict(doc) if isinstance(doc, dict) else {}

    def _consumed_total(self, doc: dict[str, Any]) -> int:
        offsets = (doc.get("kafka_end_offsets") or {}).get(self._kafka_topic)
        return sum(int(v) for v in offsets.values()) if isinstance(offsets, dict) else 0

    def _load_seed_rows(self, count: int) -> list[tuple[int, int, int, int, int, bool]]:
        feed_path = self._app_root / "data" / "synthesized" / "latest" / "events.parquet"
        if feed_path.is_file():
            import pyarrow.parquet as pq

            pf = pq.ParquetFile(feed_path)
            rg = random.randrange(max(1, pf.num_row_groups))
            table = pf.read_row_group(
                rg,
                columns=["user_id", "order_id", "product_id", "aisle_id", "department_id", "reordered"],
            )
            rows = table.slice(0, min(count, table.num_rows)).to_pylist()
            if rows:
                return [
                    (
                        int(r["user_id"]),
                        int(r["order_id"]),
                        int(r["product_id"]),
                        max(1, int(r["aisle_id"])),
                        max(1, int(r["department_id"])),
                        bool(r["reordered"]),
                    )
                    for r in rows
                ]
        docs = list(
            self._database["product_graph_metrics"]
            .find({}, projection={"_id": 0, "product_id": 1, "aisle_id": 1, "department_id": 1}, max_time_ms=2_000)
            .limit(80)
        )
        return [
            (1 + (i % 500), 9_400_000 + (i // 4), int(d["product_id"]), int(d.get("aisle_id") or 24), int(d.get("department_id") or 4), i % 2 == 0)
            for i, d in enumerate(docs or [{"product_id": 24852, "aisle_id": 24, "department_id": 4}])
        ]

    def _run_wave(self, target_events: int, rate_ev_s: int, t0: float) -> None:
        from kafka import KafkaProducer

        servers = [s.strip() for s in str(self._kafka_bootstrap).split(",") if s.strip()]
        try:
            seed_rows = self._load_seed_rows(min(target_events, 4_000))
            base_doc = self._metrics_snapshot()
            start_batch = int(base_doc.get("batch_id") or 0)
            tag = uuid.uuid4().hex[:8]
            chunk_size = 500
            chunk_interval = chunk_size / max(200, rate_ev_s)
            producer = KafkaProducer(
                bootstrap_servers=servers,
                value_serializer=lambda item: json.dumps(item).encode("utf-8"),
                linger_ms=10,
                batch_size=65536,
                request_timeout_ms=8000,
            )
            sent = 0
            emit_t0 = time.monotonic()
            try:
                while sent < target_events:
                    c_start = time.monotonic()
                    now_utc = datetime.now(timezone.utc)
                    batch_n = min(chunk_size, target_events - sent)
                    for j in range(batch_n):
                        idx = sent + j
                        uid, oid, pid, aisle_id, dept_id, reordered = seed_rows[idx % len(seed_rows)]
                        if idx % 50 == 1:
                            ev_dt = now_utc - timedelta(seconds=95 + (idx % 20))
                        elif idx % 50 == 2:
                            ev_dt = now_utc - timedelta(seconds=18)
                        elif j < int(batch_n * 0.75):
                            ev_dt = now_utc - timedelta(seconds=31 + (j % 12))
                        else:
                            ev_dt = now_utc
                        ev: dict[str, Any] = {
                            "event_id": f"stress-{tag}-{idx}",
                            "event_type": "purchase",
                            "order_id": oid,
                            "user_id": uid,
                            "product_id": "MALFORMED" if (idx % 200 == 17) else pid,
                            "add_to_cart_order": (idx % 6) + 1,
                            "reordered": reordered,
                            "aisle_id": aisle_id,
                            "department_id": dept_id,
                            "order_dow": ev_dt.weekday(),
                            "order_hour_of_day": ev_dt.hour,
                            "event_time_epoch_ms": int(ev_dt.timestamp() * 1000),
                            "event_time_iso": ev_dt.strftime("%Y-%m-%dT%H:%M:%S.%f"),
                            "ingestion_time_epoch_ms": int(now_utc.timestamp() * 1000),
                        }
                        producer.send(self._kafka_topic, value=ev)
                        if idx % 50 == 3:
                            producer.send(self._kafka_topic, value=ev)
                    producer.flush(timeout=8)
                    sent += batch_n
                    emit_elapsed = max(0.05, time.monotonic() - emit_t0)
                    with self._lock:
                        self._state.events_sent = sent
                        self._state.emit_rate_ev_s = sent / emit_elapsed
                        self._state.progress_pct = min(55, int(5 + 50 * (sent / target_events)))
                        self._state.elapsed_seconds = round(time.monotonic() - t0, 2)
                    sleep_s = chunk_interval - (time.monotonic() - c_start)
                    if sleep_s > 0:
                        time.sleep(sleep_s)
            finally:
                producer.close()

            broker_end = self._broker_total_end_offsets(servers)
            with self._lock:
                self._state.phase = "draining"
                self._state.logs.append(
                    f"[{time.monotonic() - t0:.2f}s] Emitted {sent:,} events @ {self._state.emit_rate_ev_s:,.0f} ev/s. Tracking maxOffsetsPerTrigger lag drain & RocksDB eviction..."
                )

            deadline = time.monotonic() + 50.0
            evicted_total = 0
            last_seen_batch = start_batch
            while time.monotonic() < deadline:
                cur_doc = self._metrics_snapshot()
                consumed = self._consumed_total(cur_doc)
                lag = max(0, broker_end - consumed)
                cur_batch = int(cur_doc.get("batch_id") or 0)
                if cur_batch > last_seen_batch:
                    evicted_total += int(cur_doc.get("state_rows_removed") or 0)
                    last_seen_batch = cur_batch
                state_rows = int(cur_doc.get("state_rows_total") or 0)
                with self._lock:
                    st = self._state
                    st.current_kafka_lag = lag
                    st.peak_kafka_lag = max(st.peak_kafka_lag, lag)
                    st.rocksdb_peak_rows = max(st.rocksdb_peak_rows, state_rows)
                    st.rocksdb_evicted_rows = evicted_total
                    st.batches_observed = max(0, cur_batch - start_batch)
                    st.elapsed_seconds = round(time.monotonic() - t0, 2)
                    drain_frac = 1.0 - (lag / max(1, st.peak_kafka_lag or target_events))
                    st.progress_pct = min(98, 55 + int(43 * max(0.0, drain_frac)))
                if lag == 0 and cur_batch > start_batch:
                    with self._lock:
                        st = self._state
                        st.phase = "completed"
                        st.running = False
                        st.progress_pct = 100
                        st.elapsed_seconds = round(time.monotonic() - t0, 2)
                        st.logs.append(
                            f"[{st.elapsed_seconds:.2f}s] Drain complete: peak lag {st.peak_kafka_lag:,} -> 0 across {st.batches_observed} Spark batch(es); RocksDB peak={st.rocksdb_peak_rows:,}, evicted={st.rocksdb_evicted_rows:,}."
                        )
                    return
                time.sleep(1.5)

            with self._lock:
                st = self._state
                st.phase = "completed"
                st.running = False
                st.progress_pct = 100
                st.elapsed_seconds = round(time.monotonic() - t0, 2)
                st.logs.append(f"[{st.elapsed_seconds:.2f}s] Observation window ended: remaining lag={st.current_kafka_lag:,}, peak={st.peak_kafka_lag:,}.")
        except Exception as exc:
            with self._lock:
                st = self._state
                st.phase = "failed"
                st.running = False
                st.error = str(exc)
                st.elapsed_seconds = round(time.monotonic() - t0, 2)
                st.logs.append(f"[{st.elapsed_seconds:.2f}s] Stress wave error: {exc}")
