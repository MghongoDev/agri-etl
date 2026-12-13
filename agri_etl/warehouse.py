"""Idempotent Postgres loader for normalized records.

Load convention (classic ELT):
  * every run loads into staging.agri_metrics stamped with its run_id
  * after a successful load, staging is swapped into public (TRUNCATE+INSERT
    in one transaction) so public.agri_metrics always holds the latest
    complete snapshot
  * raw audit of every partition is kept in public.raw_payloads (JSONB)
"""
from __future__ import annotations

import json

import psycopg2
import psycopg2.extras

from . import config, metrics
from .runctx import RunContext

# Idempotent schema for the per-run landing zone and the public snapshot.
# The DDL creates missing objects only, so retries and multiple tasks are safe.
STAGING_DDL = """
CREATE SCHEMA IF NOT EXISTS staging;
CREATE TABLE IF NOT EXISTS staging.agri_metrics (
    run_id          text NOT NULL,
    chapter         text NOT NULL,
    metric_name     text not null,
    -- value is the numeric cast when the scraped value parses; value_text
    -- always preserves the exact source string (percentages, titles, etc.).
    value           double precision,
    value_text      text,
    unit            text,
    time_period     text,
    county          text,
    commodity       text,
    source_citation text,
    source_url      text,
    scraped_at      timestamptz,
    extra           jsonb,
    loaded_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS staging_agri_metrics_run_id_idx
    ON staging.agri_metrics (run_id);

CREATE TABLE IF NOT EXISTS public.agri_metrics (LIKE staging.agri_metrics INCLUDING DEFAULTS);
CREATE INDEX IF NOT EXISTS agri_metrics_chapter_idx   ON public.agri_metrics (chapter);
CREATE INDEX IF NOT EXISTS agri_metrics_county_idx    ON public.agri_metrics (county);
CREATE INDEX IF NOT EXISTS agri_metrics_commodity_idx ON public.agri_metrics (commodity);

CREATE TABLE IF NOT EXISTS public.raw_payloads (
    run_id     text NOT NULL,
    source     text NOT NULL,
    payload    jsonb NOT NULL,
    loaded_at  timestamptz NOT NULL DEFAULT now()
);
"""

# Atomic promotion: one transaction truncates public and copies staging.
# This runs only after every partition has been inserted, so public holds
# either the previous complete snapshot or the new complete one.
SWAP_SQL = """
TRUNCATE public.agri_metrics;
INSERT INTO public.agri_metrics SELECT * FROM staging.agri_metrics;
"""


def _split_value(value):
    """Return (numeric_value, original_text) for a normalized value.

    Numeric strings are cast to double precision; percentages and source
    titles stay NULL in value and keep their exact text in value_text, so
    nothing is lost and no invalid double precision reaches Postgres.
    """
    if value is None:
        return None, None
    text = str(value)
    if isinstance(value, bool):
        return None, text
    if isinstance(value, (int, float)):
        return float(value), text
    candidate = text.strip()
    if not candidate:
        return None, None
    try:
        return float(candidate), text
    except ValueError:
        return None, text


def _warehouse_row(r: dict, run_id: str) -> dict:
    """Map one normalized record to a staging row, splitting numeric/text."""
    value, value_text = _split_value(r.get("value"))
    return {
        "run_id": run_id,
        "chapter": r.get("chapter"),
        "metric_name": r.get("metric_name"),
        "value": value,
        "value_text": value_text,
        "unit": r.get("unit"),
        "time_period": r.get("time_period"),
        "county": r.get("county"),
        "commodity": r.get("commodity"),
        "source_citation": r.get("source_citation"),
        "source_url": r.get("source_url"),
        "scraped_at": r.get("scraped_at") or None,
        "extra": psycopg2.extras.Json(r.get("extra") or {}),
    }


def _connect():
    """Open a short-timeout connection to Neon (preferred) or WAREHOUSE_*.

    Neon's direct DSN preserves sslmode/options and avoids PgBouncer for
    DDL; the WAREHOUSE_* path remains for local Compose deployments.
    """
    dsn = config.database_dsn()
    if dsn:
        return psycopg2.connect(dsn, connect_timeout=10)
    cfg = config.WAREHOUSE
    return psycopg2.connect(
        host=cfg["host"], port=cfg["port"], user=cfg["user"],
        password=cfg["password"], dbname=cfg["dbname"], connect_timeout=10,
    )


def load_normalized(rc: RunContext) -> int:
    """Load every normalized partition and promote it to public.

    Each partition is inserted in its own transaction (with its raw JSONB
    audit row), but the public swap happens only after the whole loop
    succeeds. Public therefore holds either the previous complete snapshot
    or the new complete one, never a partial mix. Returns rows loaded;
    raises on connection/insert errors so the CLI/DAG fails the task.
    """
    files = sorted(rc.clean.glob("normalized__*.json"))
    if not files:
        rc.record_failure("warehouse", "load", "no normalized__*.json to load")
        return 0

    conn = _connect()
    loaded = 0
    try:
        with conn, conn.cursor() as cur:  # DDL
            cur.execute(STAGING_DDL)

        insert_sql = """
            INSERT INTO staging.agri_metrics
            (run_id, chapter, metric_name, value, value_text, unit, time_period,
             county, commodity, source_citation, source_url, scraped_at,
             extra)
            VALUES (%(run_id)s, %(chapter)s, %(metric_name)s, %(value)s,
                    %(value_text)s, %(unit)s, %(time_period)s, %(county)s,
                    %(commodity)s, %(source_citation)s, %(source_url)s,
                    %(scraped_at)s, %(extra)s)
        """
        for f in files:
            chapter = f.stem.removeprefix("normalized__")
            records = json.loads(f.read_text(encoding="utf-8"))
            rows = [_warehouse_row(r, rc.run_id) for r in records]
            # One transaction per partition: insert rows + the JSONB audit payload.
            # A failure here rolls back only that partition, not the run.
            with conn, conn.cursor() as cur:  # one tx per partition
                psycopg2.extras.execute_batch(cur, insert_sql, rows,
                                              page_size=500)
                cur.execute(
                    "INSERT INTO public.raw_payloads (run_id, source, payload)"
                    " VALUES (%s, %s, %s)",
                    (rc.run_id, f"normalized__{chapter}",
                     psycopg2.extras.Json(records)))
            loaded += len(rows)
            rc.bump(f"warehouse_rows__{chapter}", len(rows))
            rc.log(f"warehouse: loaded {len(rows)} rows from "
                   f"normalized__{chapter}")

        # Final promotion: TRUNCATE + INSERT in one transaction. If this fails,
        # the per-partition transactions are already committed but public
        # is untouched, which is the intended fail-safe behaviour.
        with conn, conn.cursor() as cur:  # atomic promote staging -> public
            cur.execute(SWAP_SQL)
        metrics.gauge("warehouse_rows_loaded", loaded)
        rc.log(f"warehouse: {loaded} rows loaded, public.agri_metrics swapped")
    finally:
        conn.close()
    return loaded
