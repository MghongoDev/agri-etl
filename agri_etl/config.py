"""Paths and knobs. All constants are env-overridable so the same package runs
on a laptop and inside the Airflow container unchanged."""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

# Load the project .env (or .env.local) so `python -m agri_etl` picks up
# Neon credentials without exporting them by hand. Existing environment
# variables win, so CI/Docker can override the file.
load_dotenv(override=False)

BASE_URL = "https://saficagriatlas.strathmore.edu"

# Identify the pipeline honestly; do not spoof a browser.
UA = os.environ.get(
    "AGRI_ETL_UA",
    "AgriAtlasETL-Bot/1.0 (data-pipeline; Airflow ETL; contact: etl-operator)",
)
# Politeness: minimum seconds between HTTP requests, per-process.
DELAY = float(os.environ.get("AGRI_ETL_DELAY", "1.5"))   # s between requests
# Per-request socket/read timeout, and attempts before a URL is failed.
TIMEOUT = int(os.environ.get("AGRI_ETL_TIMEOUT", "30"))  # per-request, seconds
MAX_RETRIES = int(os.environ.get("AGRI_ETL_MAX_RETRIES", "3"))

# Chapter pages and story slugs are the two extraction inventories. Adding a
# page/story here is the extension point for new content.
CHAPTERS = ["macro", "crops", "livestock", "trade", "priorities",
            "counties", "employment", "about", "sources"]
STORIES = [
    "fertiliser-subsidy-maize-harvest",
    "knbs-atlas-gap-methodology",
    "maize-government-money-coffee",
    "nakuru-top-county-rankings",
    "pastoralist-livestock-economy-invisible-huge",
    "tea-largest-export-margins-tightening",
]


def project_root() -> Path:
    """Repo/project root (parent of this package) unless AGRI_ETL_ROOT is set.

    AGRI_ETL_ROOT lets the same code run against a mounted data directory
    (the Airflow image uses /opt/airflow/data) while local runs default to
    the repository root. The path is resolved so relative values behave
    consistently from any working directory.
    """
    env = os.environ.get("AGRI_ETL_ROOT", "").strip()
    if env:
        return Path(env).resolve()
    return Path(__file__).resolve().parent.parent


# Derived layout: raw/ is the immutable fetch cache, clean/ holds parsed
# intermediates and normalized partitions, logs/ holds events/manifests.
ROOT = project_root()
RAW = ROOT / "raw"
CLEAN = ROOT / "clean"
LOGS = ROOT / "logs"

# Postgres warehouse connection. Every field is env-overridable so the
# package works against Compose (service names), Neon, or a local server.
WAREHOUSE = {
    "host": os.environ.get("WAREHOUSE_HOST", "warehouse"),
    "port": int(os.environ.get("WAREHOUSE_PORT", "5432")),
    "user": os.environ.get("WAREHOUSE_USER", "agri"),
    "password": os.environ.get("WAREHOUSE_PASSWORD", "agri"),
    "dbname": os.environ.get("WAREHOUSE_DB", "agri"),
}


def database_dsn() -> str | None:
    """Return the Neon DSN to use, or None for the WAREHOUSE_* path.

    DATABASE_URL_UNPOOLED (direct) is preferred because the loader runs DDL
    and session-local operations; DATABASE_URL (pooled) is the fallback for
    normal application traffic. Both are pulled by `neon deploy`.
    """
    return (os.environ.get("DATABASE_URL_UNPOOLED")
            or os.environ.get("DATABASE_URL") or "").strip() or None

# Optional integrations: empty strings disable Slack and statsd.
SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "").strip()
METRICS_STATSD_HOST = os.environ.get("METRICS_STATSD_HOST", "").strip()
METRICS_STATSD_PORT = int(os.environ.get("METRICS_STATSD_PORT", "8125"))


def ensure_dirs() -> None:
    """Create raw/, clean/, and logs/ (and raw/js, raw/validation)."""
    for d in (RAW, RAW / "js", RAW / "validation", CLEAN, LOGS):
        d.mkdir(parents=True, exist_ok=True)
