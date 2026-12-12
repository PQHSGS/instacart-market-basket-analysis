"""Real Chromium UI checks with explicit, deterministic API fixtures."""

from pathlib import Path
from urllib.parse import urlparse

import pytest

playwright = pytest.importorskip("playwright.sync_api")

from src.module4.dashboard.evidence import read_control_room_benchmarks  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "src/module4/dashboard/web"


@pytest.fixture
def console():
    with playwright.sync_playwright() as p:
        if not Path(p.chromium.executable_path).is_file():
            pytest.skip("Chromium is installed by the browser validation image")
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        state = {"sent": False, "advance": False, "model_after": "model-a"}
        item = {"product_id": 101, "product_name": "Fixture apples", "rank": 1, "from_model": True,
                "from_trend": True, "normalized_model_score": .8, "trend_score": .6, "pagerank_norm": .4, "final_score": .65}

        def route(request):
            path = urlparse(request.request.url).path
            if path == "/":
                request.fulfill(body=(WEB / "index.html").read_text(encoding="utf-8"), content_type="text/html; charset=utf-8")
                return
            if path.startswith("/static/"):
                file = WEB / path.rsplit("/", 1)[1]
                request.fulfill(body=file.read_text(encoding="utf-8"), content_type="text/javascript; charset=utf-8" if file.suffix == ".js" else "text/css; charset=utf-8")
                return
            data = {}
            if path == "/health":
                data = {"status": "ok"}
            elif path.endswith("/catalog"):
                data = {"sample_user_ids": [71], "total_indexed_users": 1, "trend_namespaces": ["ui-fixture"], "active_graph_version": "graph-a",
                        "kafka_trigger_enabled": True, "demo": {"serving": {"rush_events": 1000, "observation_seconds": .2, "poll_interval_seconds": .01},
                                                               "stress": {"target_events": 12000, "rate_ev_s": 2000}}}
            elif path.endswith("/benchmarks"):
                data = {"artifacts": read_control_room_benchmarks(ROOT)}
            elif path.endswith("/als"):
                data = {"available": False}
            elif path.endswith("/engines"):
                data = {"dataset_available": False, "running": False, "memory_limit_mib": 2048, "timeout_seconds": 180,
                        "pandas": {"status": "unavailable"}, "spark": {"status": "unavailable"}}
            elif path.endswith("/checkpoint-recovery"):
                data = {"available": False, "running": False, "phase": "unavailable"}
            elif path.endswith("/stress"):
                data = {"available": True, "running": False, "phase": "timed_out", "elapsed_seconds": 50,
                        "events_sent": 12240, "target_events": 12000, "requested_rate_ev_s": 2000,
                        "base_events_sent": 12000, "duplicate_events_sent": 240, "poison_events_sent": 60,
                        "emit_rate_ev_s": 1900, "progress_pct": 70, "peak_kafka_lag": 9000, "current_kafka_lag": 200,
                        "rocksdb_peak_rows": 4000, "rocksdb_evicted_rows": 0, "batches_observed": 3, "logs": []}
            elif path.endswith("/trigger"):
                state["sent"] = True
                data = {"events_sent": 1000}
            elif "/hybrid/serve/" in path:
                advanced = state["sent"] and state["advance"]
                data = {"user_id": 71, "model_version": state["model_after"] if advanced else "model-a", "graph_version": "graph-a",
                        "trend_window_end": "2026-12-12T12:00:10Z" if advanced else "2026-12-12T12:00:00Z",
                        "trend_available": True, "source_namespace": "ui-fixture", "mode": "hybrid", "weights": {"model": .5, "graph": .2, "trend": .3},
                        "query_latency_ms": 3.2, "index_used": "uq_model_user_rank", "items": [item]}
            elif "/graph/neighbors/" in path:
                data = {"product_id": 101, "product_name": "Fixture apples", "pagerank": .4, "neighbor_count": 0, "top_neighbors": [], "query_latency_ms": 1}
            elif path.endswith("/dlq"):
                data = {"total_messages": 0, "records": [], "dlq_topic": "fixture.dlq"}
            elif path.endswith("/tables"):
                data = {"tables": [], "live_webhdfs": False}
            elif path.endswith("/maintain"):
                data = {"available": False, "running": False}
            elif path.endswith("/status"):
                data = {"spark": {"available": False}, "kafka": {"available": False}}
            request.fulfill(json=data)

        page.route("**/*", route)
        page.goto("http://127.0.0.1:18189/", wait_until="networkidle")
        playwright.expect(page.locator("#hybrid-recs-list .rec-item")).to_have_count(1)
        yield page, state, errors
        browser.close()


def test_stale_window_timeout_cannot_claim_freshness(console):
    page, state, errors = console
    page.get_by_role("tab", name="C · Serving freshness").click()
    page.locator("#btn-target-rush").click()
    playwright.expect(page.locator("#serve-weights")).to_be_disabled()
    playwright.expect(page.locator("#rush-countdown-bar")).to_contain_text("Update not observed within")
    assert state["sent"]
    assert "UNCHANGED" not in page.locator("#rush-countdown-bar").inner_text()
    assert "Window finalized" not in page.locator("#rush-countdown-bar").inner_text()
    assert page.locator(".btn-buy").count() == 0
    assert not errors


def test_new_window_reports_the_actual_model_version(console):
    page, state, errors = console
    state.update(advance=True, model_after="model-b")
    page.get_by_role("tab", name="C · Serving freshness").click()
    page.locator("#btn-target-rush").click()
    playwright.expect(page.locator("#rush-countdown-bar")).to_contain_text("Batch model changed")
    playwright.expect(page.locator("#freshness-comparison")).to_contain_text("model-b")
    assert not errors


def test_tabs_show_honest_outcomes_and_fit_mobile(console, tmp_path):
    page, state, errors = console
    for title, name in [("A · Batch efficiency", "batch"), ("B · Streaming resilience", "streaming"), ("C · Serving freshness", "serving")]:
        page.get_by_role("tab", name=title).click()
        page.screenshot(path=str(tmp_path / f"{name}.png"), full_page=True)
        assert page.locator(".scenario-intro:visible").count() == 1
    page.get_by_role("tab", name="B · Streaming resilience").click()
    playwright.expect(page.locator("#stress-wave-box")).to_contain_text("Observation timed out")
    eviction = page.locator("#stress-wave-box .verdict-card").filter(has_text="Observed state eviction")
    assert "ok" not in eviction.get_attribute("class").split()
    page.set_viewport_size({"width": 390, "height": 844})
    page.screenshot(path=str(tmp_path / "mobile.png"), full_page=True)
    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
    assert not errors
