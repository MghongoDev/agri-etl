"""RunContext: structured events, stats, manifest schema compatibility."""
from __future__ import annotations

import json

from agri_etl import config


def test_event_jsonl_has_core_fields(rc):
    """Events are JSONL lines with ts, run_id, event, task, and fields."""
    rc.event("http_fetch", task="extract_pages", url="https://x", bytes=10)
    rec = json.loads((rc.logs / f"events_{rc.run_id}.jsonl").read_text().strip())
    assert rec["event"] == "http_fetch"
    assert rec["run_id"] == "test123"
    assert rec["task"] == "extract_pages"
    assert rec["url"] == "https://x"


def test_phase_timing_recorded(rc):
    """A successful phase records its duration in stats."""
    with rc.phase("normalize"):
        pass
    assert "duration__normalize" in rc.stats


def test_phase_failure_recorded_and_reraised(rc):
    """A failing phase records a phase failure and re-raises."""
    try:
        with rc.phase("explode"):
            raise ValueError("kaboom")
    except ValueError:
        pass
    else:
        raise AssertionError("phase should re-raise")
    assert any(f["kind"] == "phase" and f["id"] == "explode"
               for f in rc.failures)


def test_manifest_schema_matches_original_scraper(rc):
    """The manifest keeps the original keys and reflects this run's data."""
    (rc.clean / "normalized__crops.json").write_text(
        json.dumps([{"a": 1}, {"b": 2}]))
    rc.bump("charts", 3)
    rc.record_failure("fetch", "https://x/page", "all retries failed")
    out = rc.write_manifest()
    m = json.loads(out.read_text())
    for key in ("run_id", "base_url", "started_at", "finished_at", "user_agent",
                "request_delay_seconds", "robots_txt", "license",
                "pages_scraped", "pages_failed", "rows_per_output_file",
                "stats", "failures"):
        assert key in m, f"manifest missing {key}"
    assert m["base_url"] == config.BASE_URL
    assert m["rows_per_output_file"]["normalized__crops.json"] == 2
    assert m["pages_failed"] == ["https://x/page"]
