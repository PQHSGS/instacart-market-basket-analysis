"""Shared HTTP/Unix-socket helpers for Docker Engine and Spark Master telemetry."""

from __future__ import annotations

import http.client
import json
import socket
from typing import Any
import urllib.request


class _UnixHTTPConnection(http.client.HTTPConnection):
    """Minimal HTTP-over-Unix-socket connection for Docker Engine API calls."""

    def __init__(self, socket_path: str, timeout: float = 5.0) -> None:
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


def docker_api_request(
    socket_path: str, method: str, path: str, *, timeout: float = 5.0
) -> tuple[int, Any]:
    """Send a Docker Engine HTTP request over Unix socket and decode JSON payload."""
    conn = _UnixHTTPConnection(socket_path, timeout=timeout)
    try:
        conn.request(method, path)
        resp = conn.getresponse()
        raw = resp.read()
        payload = json.loads(raw.decode("utf-8")) if raw else None
        return resp.status, payload
    finally:
        conn.close()


def query_spark_master_json(spark_master_ui_url: str | None) -> dict[str, Any] | None:
    """Query the first reachable Spark Master Web UI `/json/` endpoint."""
    candidates = ["http://spark-master:8080/json/"]
    if spark_master_ui_url:
        candidates.append(spark_master_ui_url.rstrip("/") + "/json/")
    candidates.append("http://127.0.0.1:8080/json/")
    for url in dict.fromkeys(candidates):
        try:
            with urllib.request.urlopen(url, timeout=1.5) as resp:
                if resp.status == 200:
                    payload = json.loads(resp.read().decode("utf-8"))
                    if isinstance(payload, dict):
                        return payload
        except Exception:
            continue
    return None
