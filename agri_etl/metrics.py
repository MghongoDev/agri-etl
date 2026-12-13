"""Tiny statsd emitter (dogstatsd tag format) so the pipeline and Airflow share
one metrics stream: telegraf (:8125 UDP) -> Prometheus (:9125) -> Grafana.

No-op unless METRICS_STATSD_HOST is set (e.g. 'telegraf' inside compose)."""
from __future__ import annotations

import socket

from . import config

_sock: socket.socket | None = None
_PREFIX = "agri_etl"


def _send(payload: str) -> None:
    """Send one statsd line, or do nothing when metrics are disabled.

    The socket is created lazily and reused. Metric emission is
    fire-and-forget: an OSError (no receiver, bad host) is swallowed so
    observability can never break a pipeline run.
    """
    global _sock
    if not config.METRICS_STATSD_HOST:
        return
    try:
        if _sock is None:
            _sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        _sock.sendto(payload.encode(), (config.METRICS_STATSD_HOST,
                                        config.METRICS_STATSD_PORT))
    except OSError:
        pass  # metrics must never break the pipeline


def _tags(tags: dict) -> str:
    """Render dogstatsd tags as |#k:v,k:v, or an empty string."""
    if not tags:
        return ""
    return "|#" + ",".join(f"{k}:{v}" for k, v in tags.items())


def gauge(name: str, value: float, **tags) -> None:
    """Send a gauge (instant value) under the agri_etl prefix."""
    _send(f"{_PREFIX}.{name}:{value}|g{_tags(tags)}")


def incr(name: str, n: int = 1, **tags) -> None:
    """Send a counter increment under the agri_etl prefix."""
    _send(f"{_PREFIX}.{name}:{n}|c{_tags(tags)}")


def timing(name: str, seconds: float, **tags) -> None:
    """Send a timing in milliseconds under the agri_etl prefix."""
    _send(f"{_PREFIX}.{name}:{seconds * 1000:.0f}|ms{_tags(tags)}")
