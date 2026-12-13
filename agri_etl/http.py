"""Cached, throttled, retrying HTTP fetch. Raw bytes land in raw/ keyed by
cache_name; a cache hit never touches the network (idempotent re-runs)."""
from __future__ import annotations

import time

import requests

from . import config
from .runctx import RunContext


class _Tolerated404(Exception):
    """Internal control flow: the caller allowed a 404 for this URL."""


def fetch(rc: RunContext, url: str, cache_name: str, expect_json: bool = False,
          allow_404: bool = False) -> bytes | None:
    """GET with raw/ cache. Returns raw bytes, or None on (logged) failure.

    A non-empty cache is authoritative: re-runs never hit the network.
    Otherwise the request is retried with linear backoff. A tolerated 404
    returns None immediately and is not counted as a failure, which lets
    optional endpoints disappear without failing the run.
    """
    cached = _read_cache(rc, cache_name)
    if cached is not None:
        return cached

    last_err: Exception | None = None
    for attempt in range(1, config.MAX_RETRIES + 1):
        try:
            return _fetch_once(rc, url, cache_name, expect_json,
                               allow_404, attempt)
        except _Tolerated404:
            return None
        except Exception as e:  # noqa: BLE001 — graceful degradation by design
            last_err = e
            rc.log(f"retry {attempt}/{config.MAX_RETRIES} failed for {url}: {e}")
            time.sleep(2 * attempt)

    rc.record_failure("fetch", url,
                      f"all {config.MAX_RETRIES} retries failed: {last_err}")
    return None


def _read_cache(rc: RunContext, cache_name: str) -> bytes | None:
    """Return cached bytes when the raw file exists and is non-empty."""
    cache = rc.raw / cache_name
    if cache.exists() and cache.stat().st_size > 0:
        rc.log(f"CACHE HIT  {cache_name}")
        rc.bump("cache_hits")
        return cache.read_bytes()
    return None


def _fetch_once(rc: RunContext, url: str, cache_name: str, expect_json: bool,
                allow_404: bool, attempt: int) -> bytes:
    """Perform one request, cache the body, and return it.

    Raises _Tolerated404 for an allowed 404 and any request/HTTP error so
    the caller can apply its retry policy. The polite delay is applied
    here so every attempt, including the first, is paced.
    """
    time.sleep(config.DELAY)
    headers = {
        "User-Agent": config.UA,
        "Accept": "application/json" if expect_json else "text/html",
    }
    response = requests.get(url, headers=headers, timeout=config.TIMEOUT)

    if response.status_code == 404 and allow_404:
        rc.log(f"404 (tolerated) {url}")
        raise _Tolerated404

    response.raise_for_status()
    _store_response(rc, response, url, cache_name, attempt)
    return response.content


def _store_response(rc: RunContext, response, url: str, cache_name: str,
                    attempt: int) -> None:
    """Persist a successful response and emit its audit event."""
    cache = rc.raw / cache_name
    cache.write_bytes(response.content)
    rc.bump("http_fetches")
    rc.event("http_fetch", url=url, cache=cache_name,
             bytes=len(response.content), attempt=attempt)
    rc.log(f"FETCHED    {url} -> {cache.name} ({len(response.content)}B, "
           f"attempt {attempt})")
