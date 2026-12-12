"""Chart readiness regressions; the browser workflow owns actual Chromium runs."""

from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys
import types
from unittest.mock import Mock, patch

import pytest


@pytest.fixture
def browser_checks():
    # Exercise the readiness control flow without requiring Playwright in the
    # Spark runtime. Browser integration uses the real pinned Playwright image.
    package = types.ModuleType("playwright")
    api = types.ModuleType("playwright.sync_api")
    api.Page = object
    api.expect = Mock()
    api.sync_playwright = Mock()
    path = Path(__file__).resolve().parents[1] / "scripts/dashboard/browser_e2e.py"
    spec = spec_from_file_location("browser_readiness_test", path)
    module = module_from_spec(spec)
    with patch.dict(sys.modules, {"playwright": package, "playwright.sync_api": api}):
        spec.loader.exec_module(module)
    return module


def test_browser_e2e_requires_loopback_urls(browser_checks, monkeypatch):
    monkeypatch.setattr(browser_checks, "UI_URL", "https://example.com")
    monkeypatch.setattr(browser_checks, "API_URL", "http://127.0.0.1:18000")
    with pytest.raises(RuntimeError, match="loopback"):
        browser_checks.run()

    monkeypatch.setattr(browser_checks, "UI_URL", "http://127.0.0.1:18000")
    monkeypatch.setattr(browser_checks, "API_URL", "https://api.example.com")
    with pytest.raises(RuntimeError, match="loopback"):
        browser_checks.run()


def test_browser_e2e_rejects_credential_leaks_in_rendered_dom(browser_checks, monkeypatch):
    monkeypatch.setattr(browser_checks, "UI_URL", "http://127.0.0.1:18000")
    monkeypatch.setattr(browser_checks, "API_URL", "http://127.0.0.1:18000")
    monkeypatch.setattr(
        browser_checks,
        "_json_get",
        lambda url: {"status": "ok"} if url.endswith("/health") else {"sample_user_ids": [601]},
    )
    page = Mock()
    page.locator.return_value.inner_text.return_value = "leaked mongodb://user:pass@host"
    browser = Mock(version="153.0")
    browser.new_page.return_value = page
    pw = Mock()
    pw.chromium.launch.return_value = browser
    ctx = Mock()
    ctx.__enter__ = Mock(return_value=pw)
    ctx.__exit__ = Mock(return_value=False)
    monkeypatch.setattr(browser_checks, "sync_playwright", lambda: ctx)

    with pytest.raises(RuntimeError, match="credential-like"):
        browser_checks.run()


def test_live_preflight_validates_schema_before_docker(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from scripts.dashboard import demo
    from src.module1.stage_hdfs import LANDING_FILES

    clean = tmp_path / "data/clean"
    clean.mkdir(parents=True)
    for _, filename in LANDING_FILES:
        pq.write_table(pa.table({"id": [1]}), clean / filename)
    feed = tmp_path / "data/synthesized/latest"
    feed.mkdir(parents=True)
    pq.write_table(pa.table({"id": [1]}), feed / "events.parquet")
    (tmp_path / "config").mkdir()
    (tmp_path / "config/pipeline.yaml").write_text(
        (demo.ROOT / "config/pipeline.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    monkeypatch.setattr(demo, "ROOT", tmp_path)
    actions = []
    monkeypatch.setattr(demo, "run", lambda *args, **kwargs: actions.append("docker"))
    monkeypatch.setattr(demo, "stop_live_demo", lambda **kwargs: actions.append("stop"))
    with pytest.raises(demo.DemoError, match="synthetic_date"):
        demo._ensure_full_dataset_prepared(4)
    with pytest.raises(demo.DemoError, match="synthetic_date"):
        demo.start_live_demo()
    assert actions == []

    pq.write_table(pa.table({"synthetic_date": ["2024-01-01"]}), feed / "events.parquet")
    assert demo._ensure_full_dataset_prepared(4) is None


def test_live_warmup_waits_for_watermark_and_published_trends(monkeypatch):
    from io import BytesIO
    import json
    from scripts.dashboard import demo

    replies = [
        {"events_sent": 120},
        {"metrics": {"event_time_watermark": "1970-01-01T00:00:00Z", "session_totals": {"input_rows": 120, "bundles_created": 0}}},
        {"metrics": {"event_time_watermark": "2026-05-01T12:00:00Z", "session_totals": {"input_rows": 120, "bundles_created": 1}}},
    ]
    opener = Mock(side_effect=[BytesIO(json.dumps(reply).encode()) for reply in replies])
    monkeypatch.setattr(demo.urllib.request, "urlopen", opener)
    monkeypatch.setattr(demo.time, "sleep", lambda seconds: None)
    demo._warm_live_stream(18000, {"warmup_events": 120, "timeout_seconds": 1, "poll_interval_seconds": .01})
    assert opener.call_count == 3
    assert json.loads(opener.call_args_list[0].args[0].data) == {"scenario": "normal", "count": 120}


def test_live_warmup_rejects_incomplete_acknowledgement(monkeypatch):
    from io import BytesIO
    from scripts.dashboard import demo

    monkeypatch.setattr(demo.urllib.request, "urlopen", lambda *args, **kwargs: BytesIO(b'{"events_sent":119}'))
    with pytest.raises(demo.DemoError, match="acknowledge"):
        demo._warm_live_stream(18000, {"warmup_events": 120, "timeout_seconds": 1, "poll_interval_seconds": .01})


def test_live_warmup_cannot_succeed_on_an_uninitialized_watermark(monkeypatch):
    from io import BytesIO
    import json
    from scripts.dashboard import demo

    replies = [{"events_sent": 120}, {"metrics": {"event_time_watermark": "1970-01-01T00:00:00Z"}}]
    monkeypatch.setattr(demo.urllib.request, "urlopen", Mock(side_effect=[BytesIO(json.dumps(reply).encode()) for reply in replies]))
    monkeypatch.setattr(demo.time, "monotonic", Mock(side_effect=[0, 0, 2]))
    monkeypatch.setattr(demo.time, "sleep", lambda seconds: None)
    with pytest.raises(demo.DemoError, match="not verified"):
        demo._warm_live_stream(18000, {"warmup_events": 120, "timeout_seconds": 1, "poll_interval_seconds": .01})
