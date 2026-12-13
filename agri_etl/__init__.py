"""Kenya Agri Atlas ETL — importable pipeline package.

Modules:
    config     — paths + knobs (env-overridable)
    runctx     — RunContext: structured JSONL logs, stats, failures, manifest
    http       — cached, throttled, retrying fetch
    extract    — flight-payload / table / KAMIS-API parsers + run orchestration
    normalize  — single-record-schema builder (partitioned JSON+CSV in clean/)
    quality    — config-driven data-quality gates (dq.yml)
    warehouse  — idempotent Postgres staging loader (staging.agri_metrics)
    metrics    — dependency-free statsd (dogstatsd) emitter
    notify     — Slack webhook alerts
    pipeline   — phase composition shared by CLI and the Airflow DAG
"""

__version__ = "0.2.0"
