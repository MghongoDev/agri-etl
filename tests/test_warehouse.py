"""Warehouse loader against a fake psycopg2 connection (no server needed)."""
from __future__ import annotations

import json
from unittest import mock

import pytest

from agri_etl import warehouse

psycopg2 = pytest.importorskip("psycopg2")


class FakeCursor:
    """Minimal cursor that records executed statements for assertions."""

    def __init__(self, log):
        """Store the log list the cursor appends to."""
        self.log = log

    def execute(self, sql, params=None):
        """Record the SQL statement and params; decode batch bytes."""
        if isinstance(sql, bytes):  # execute_batch joins mogrified chunks
            sql = sql.decode()
        self.log.append(("execute", sql.strip()[:60], params))

    def mogrify(self, sql, params=None):  # execute_batch needs this
        """Return the SQL as bytes, matching what execute_batch expects."""
        return sql.encode()

    def __enter__(self):
        """Return self so `with cursor() as cur` works."""
        return self

    def __exit__(self, *exc):
        """No-op; the fake never needs to roll back."""
        return False


class FakeConn:
    """Minimal connection context manager returning a FakeCursor."""

    def __init__(self):
        """Start an empty SQL log for assertions."""
        self.log = []

    def cursor(self):
        """Return a new FakeCursor sharing this connection's log."""
        return FakeCursor(self.log)

    def __enter__(self):
        """Return self so `with _connect() as conn` works."""
        return self

    def __exit__(self, *exc):
        """No-op; the fake connection is discarded."""
        return False

    def close(self):
        """No-op; the fake connection has nothing to release."""
        pass


def test_load_normalized_inserts_and_swaps(rc, normalized_crops):
    """The loader inserts staging rows and emits the public swap statement."""
    (rc.clean / "normalized__crops.json").write_text(
        json.dumps(normalized_crops))
    conn = FakeConn()
    with mock.patch.object(warehouse, "_connect", return_value=conn):
        n = warehouse.load_normalized(rc)
    assert n == 1
    sqls = [e[1] for e in conn.log if e[0] == "execute"]
    assert any("INSERT INTO staging.agri_metrics" in s for s in sqls)
    assert any("TRUNCATE public.agri_metrics" in s for s in sqls)
    assert rc.stats["warehouse_rows__crops"] == 1


def test_load_normalized_no_files_records_failure(rc):
    """An empty clean/ records a warehouse failure and loads zero rows."""
    conn = FakeConn()
    with mock.patch.object(warehouse, "_connect", return_value=conn):
        assert warehouse.load_normalized(rc) == 0
    assert any(f["kind"] == "warehouse" for f in rc.failures)


def test_split_value_numeric_and_text():
    """Numeric strings cast; percentages/titles stay text-only."""
    assert warehouse._split_value("4.6") == (4.6, "4.6")
    assert warehouse._split_value("18%") == (None, "18%")
    assert warehouse._split_value("Economic Survey 2024") == (
        None, "Economic Survey 2024")
    assert warehouse._split_value(None) == (None, None)
    assert warehouse._split_value(187) == (187.0, "187")


def test_warehouse_row_keeps_text_when_not_numeric():
    """The staging row carries NULL value and the exact original text."""
    row = warehouse._warehouse_row({
        "chapter": "counties", "metric_name": "Rank", "value": "18%",
        "unit": "%", "time_period": "2023/24", "county": "Nairobi",
        "commodity": "Maize", "source_citation": "s", "source_url": "https://x",
        "scraped_at": "2026-09-18T00:00:00+00:00", "extra": {"rank": 1},
    }, "run123")
    assert row["value"] is None
    assert row["value_text"] == "18%"
    assert row["county"] == "Nairobi"
