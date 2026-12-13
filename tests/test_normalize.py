"""Normalization: chart-point merging, period inference, CSV twin output."""
from __future__ import annotations

import csv
import json

from agri_etl.normalize import CSV_FIELDS, build_normalized


def _write_chart_sources(rc, charts, points):
    """Seed clean/ with one page's chart meta and data points."""
    (rc.clean / "charts_crops.json").write_text(json.dumps(charts))
    (rc.clean / "chart_points_crops.json").write_text(json.dumps(points))


def test_build_normalized_line_chart(rc, crops_html):
    """A line chart uses x_label as the period and coerces numeric values."""
    meta = {
        "chart_id": "teaDual", "title": "Tea production and earnings",
        "subtitle": "Kenya · KSh billion · 2023/24 · SAFIC Knowledge Base",
        "page": "crops", "type": "line", "source_text": "SAFIC · MoALD",
        "updated_at": "2026-07-03T06:29:00.259Z", "updated_by": None,
        "y_label": "KSh billion",
    }
    points = [{"chart_id": "teaDual", "series_name": "Earnings",
               "series_axis": "y1", "x_label": "2024", "value": 187,
               "sort_order": 1}]
    _write_chart_sources(rc, [meta], points)
    build_normalized(rc)

    recs = json.loads((rc.clean / "normalized__crops.json").read_text())
    assert len(recs) == 1
    r = recs[0]
    assert r["chapter"] == "crops"
    assert r["value"] == 187.0
    assert r["time_period"] == "2024"          # line chart: x_label is period
    assert r["unit"] == "Earnings" or r["unit"] == "KSh billion"
    assert r["extra"]["chart_id"] == "teaDual"
    assert rc.stats["rows_total"] == 1


def test_build_normalized_bar_chart_commodity(rc):
    """A bar chart uses x_label as the commodity and falls back to subtitle period."""
    meta = {"chart_id": "cropsByValue", "title": "Top crops by farmgate value",
            "subtitle": "Kenya · KSh billion · 2023/24", "type": "bar",
            "y_label": "KSh billion", "source_text": "MoALD"}
    points = [{"chart_id": "cropsByValue", "series_name": "KSh billion",
               "x_label": "Tea", "value": "218", "sort_order": 1}]
    _write_chart_sources(rc, [meta], points)
    build_normalized(rc)

    recs = json.loads((rc.clean / "normalized__crops.json").read_text())
    assert recs[0]["commodity"] == "Tea"       # bar chart: x_label is category
    assert recs[0]["value"] == 218.0           # numeric coercion
    # subtitle fallback period
    assert recs[0]["time_period"] == "2023/24"


def test_csv_twin_serializes_extra_as_json(rc):
    """The CSV twin keeps the canonical columns and JSON-encodes extra."""
    meta = {"chart_id": "c1", "title": "T", "subtitle": "", "type": "bar",
            "y_label": "u", "source_text": "s"}
    points = [{"chart_id": "c1", "series_name": "u", "x_label": "Tea",
               "value": 1, "sort_order": 1}]
    _write_chart_sources(rc, [meta], points)
    build_normalized(rc)

    with open(rc.clean / "normalized__crops.csv", newline="",
              encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 1
    assert set(rows[0].keys()) == set(CSV_FIELDS)
    # extra carries the full chart detail; chart_id must survive the round-trip
    assert json.loads(rows[0]["extra"])["chart_id"] == "c1"
