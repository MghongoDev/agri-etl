"""HTTP layer: cache idempotency and failure accounting (no real network)."""
from __future__ import annotations

from unittest import mock

import pytest

from agri_etl.http import fetch

requests = pytest.importorskip("requests")


class Resp:
    """Minimal requests.Response stand-in for the fetch tests."""

    def __init__(self, content=b"hello", status=200):
        """Build a response with a body and an HTTP status."""
        self.content = content
        self.status_code = status

    def raise_for_status(self):
        """Raise for 4xx/5xx, matching requests' behavior."""
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def test_cache_hit_never_hits_network(rc):
    """A non-empty raw cache short-circuits the request."""
    (rc.raw / "page.html").write_bytes(b"cached-bytes")
    with mock.patch("agri_etl.http.requests.get") as g:
        assert fetch(rc, "https://x/page", "page.html") == b"cached-bytes"
    g.assert_not_called()
    assert rc.stats["cache_hits"] == 1


def test_fetch_writes_cache_and_counts(rc):
    """A successful fetch stores the body and counts one HTTP fetch."""
    with mock.patch("agri_etl.http.requests.get", return_value=Resp(b"data")):
        out = fetch(rc, "https://x/fresh", "fresh.json", expect_json=True)
    assert out == b"data"
    assert (rc.raw / "fresh.json").read_bytes() == b"data"
    assert rc.stats["http_fetches"] == 1


def test_fetch_exhausts_retries_and_records_failure(rc, monkeypatch):
    """Exhausted retries return None and record a fetch failure."""
    monkeypatch.setattr("agri_etl.http.time.sleep", lambda s: None)
    with mock.patch("agri_etl.http.requests.get",
                    side_effect=ConnectionError("boom")):
        assert fetch(rc, "https://x/dead", "dead.html") is None
    assert any(f["kind"] == "fetch" and "dead" in f["id"] for f in rc.failures)
    assert rc.stats.get("http_fetches", 0) == 0
