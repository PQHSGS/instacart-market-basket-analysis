#!/usr/bin/env python3
"""Run real Chromium Playwright checks against the FastAPI-served Control Room."""

from __future__ import annotations

from importlib.metadata import version as package_version
import json
import os
import re
import sys
from typing import Any
from urllib.request import urlopen

from playwright.sync_api import expect, sync_playwright


UI_URL = os.environ.get("MODULE4D_BROWSER_UI_URL", "http://127.0.0.1:18000")
API_URL = os.environ.get("MODULE4D_BROWSER_API_URL", "http://127.0.0.1:18000")


def _json_get(url: str) -> dict[str, Any]:
    with urlopen(url, timeout=10) as response:
        if response.status != 200:
            raise RuntimeError(f"API returned HTTP {response.status} for browser oracle request")
        return json.loads(response.read())


def run() -> dict[str, Any]:
    if not UI_URL.startswith(("http://127.0.0.1:", "http://localhost:")) or not API_URL.startswith(
        ("http://127.0.0.1:", "http://localhost:")
    ):
        raise RuntimeError("browser E2E requires loopback API and Control Room URLs")

    health = _json_get(f"{API_URL.rstrip('/')}/health")
    assert health == {"status": "ok"}
    catalog = _json_get(f"{API_URL.rstrip('/')}/api/v1/control-room/catalog")
    assert catalog["sample_user_ids"], "browser fixture did not publish any indexed users"

    page_errors: list[str] = []
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True, args=["--no-sandbox"])
        chromium_version = browser.version
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        page.on("pageerror", lambda error: page_errors.append(str(error)))
        page.goto(UI_URL, wait_until="networkidle", timeout=30_000)

        expect(page.get_by_role("heading", name="Instacart Big-Data Demo Console")).to_be_visible()
        expect(page.get_by_role("tab", name="Scenario A — Batch & Lakehouse Evidence")).to_have_attribute("aria-selected", "true")
        expect(page.locator("#health-pill")).to_have_text("API Online", timeout=15_000)
        expect(page.locator("#pipeline-flow-box .pipe-step").first).to_be_visible(timeout=15_000)
        expect(page.locator("#catalyst-table-wrap table")).to_be_visible(timeout=15_000)
        expect(page.locator("#spark-stages-wrap")).to_be_visible(timeout=15_000)
        expect(page.locator("#pandas-vs-spark-box")).to_contain_text("Pandas", timeout=10_000)
        expect(page.locator("#btn-live-bench")).to_be_visible(timeout=10_000)
        expect(page.locator("#lakehouse-status-box")).to_be_visible(timeout=10_000)
        expect(page.locator("#btn-lakehouse-maintain")).to_be_visible(timeout=10_000)

        page.get_by_role("tab", name="Scenario B — Streaming Correctness & Recovery Drill").click()
        expect(page.get_by_role("heading", name="Streaming Correctness & Recovery Experiment")).to_be_visible()
        page.locator("#btn-stream-refresh").click()
        page.wait_for_timeout(500)
        expect(page.locator("#kafka-lag-strip")).to_be_visible(timeout=10_000)
        expect(page.locator("#btn-stress-wave")).to_be_visible(timeout=10_000)
        expect(page.locator("#btn-checkpoint-recovery")).to_be_visible(timeout=10_000)
        expect(page.locator("#recovery-box")).to_be_visible(timeout=10_000)
        expect(page.get_by_role("heading", name="Where the compute runs — Spark workers & apps")).to_be_visible()

        page.get_by_role("tab", name="Scenario C — Serving Inspector").click()
        expect(page.get_by_role("heading", name="Serving Inspector (Batch + Graph + Streaming Merge)")).to_be_visible()
        expect(page.locator("#serving-speed-strip")).to_contain_text("Source reads + ranking", timeout=15_000)
        expect(page.locator("#shopper-id-input")).to_be_visible(timeout=10_000)
        expect(page.locator("#btn-cold-user")).to_be_visible(timeout=10_000)
        expect(page.locator("#btn-target-rush")).to_be_visible(timeout=10_000)
        expect(page.locator("#hybrid-recs-list .rec-item").first).to_be_visible(timeout=15_000)
        expect(page.locator("#hybrid-recs-list .rec-item .btn-buy").first).to_be_visible(timeout=15_000)
        page.locator("#hybrid-recs-list .rec-item").first.click()
        expect(page.locator("#graph-svg-wrap svg")).to_be_visible(timeout=15_000)

        rendered = page.locator("body").inner_text(timeout=5_000)
        if re.search(r"(?i)(mongodb(?:\+srv)?://|password|passwd|secret)", rendered):
            raise RuntimeError("browser-rendered content included a credential-like value")
        if page_errors:
            raise RuntimeError(f"browser observed JavaScript exceptions: {page_errors}")
        browser.close()

    return {
        "browser": "Chromium via Playwright",
        "playwright_python_version": package_version("playwright"),
        "chromium_version": chromium_version,
        "url": UI_URL,
        "tabs_verified": [
            "Scenario A — Batch & Lakehouse Evidence",
            "Scenario B — Streaming Correctness & Recovery Drill",
            "Scenario C — Serving Inspector",
        ],
        "sample_users_found": len(catalog["sample_user_ids"]),
        "total_indexed_users": catalog.get("total_indexed_users", 0),
        "total_graph_products": catalog.get("total_graph_products", 0),
        "javascript_exceptions": page_errors,
    }


if __name__ == "__main__":
    try:
        result = run()
    except Exception as exc:
        print(f"Module 4D browser E2E failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(1)
    print(json.dumps(result, sort_keys=True, indent=2))
