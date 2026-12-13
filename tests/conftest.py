"""Shared fixtures: a temp-root RunContext and realistic fake HTML/JSON."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from agri_etl.runctx import RunContext

# -- flight payload built the way Next.js serializes it -----------------------
# One chart meta object followed by its data array, using the compact
# separators the real RSC payload uses (no spaces after ':').
CHART_META = {
    "chart_id": "teaDual",
    "title": "Tea production and earnings",
    "subtitle": "Kenya · KSh billion · 2023/24 · SAFIC Knowledge Base",
    "page": "crops",
    "type": "line",
    "source_text": "SAFIC Knowledge Base · MoALD",
    "updated_at": "$D2026-07-03T06:29:00.259Z",
    "updated_by": None,
    "y_label": "KSh billion",
    "x_label": "Year",
}


def make_flight_html(inner: str) -> str:
    """Wrap a JSON fragment in a self.__next_f.push chunk (string-encoded).

    The chunk is a JSON string containing the fragment, which mirrors how
    Next.js embeds flight data in an HTML script tag.
    """
    return (f'<html><script>self.__next_f.push([1,{json.dumps(inner)}])'
            f'</script></html>')


@pytest.fixture
def rc(tmp_path: Path) -> RunContext:
    """RunContext rooted in a temp dir so tests never touch real raw//clean/."""
    return RunContext(run_id="test123", root=tmp_path)


@pytest.fixture
def crops_html() -> str:
    """A synthetic /crops page with one line chart and one data point."""
    # compact separators: the real RSC flight payload has no spaces after ':'
    meta = json.dumps(CHART_META, separators=(",", ":"))[1:-1]  # strip braces
    data = json.dumps([
        {"chart_id": "teaDual", "series_name": "Earnings", "series_axis": "y1",
         "x_label": "2024", "value": 187, "sort_order": 1},
    ], separators=(",", ":"))
    inner = '"meta":{' + meta + '},"data":' + data
    return make_flight_html(inner)


@pytest.fixture
def normalized_crops() -> list[dict]:
    """One canonical crops record, used by normalize and DQ tests."""
    return [{
        "chapter": "crops",
        "metric_name": "Tea production and earnings",
        "value": 187.0,
        "unit": "KSh billion",
        "time_period": "2024",
        "county": None,
        "commodity": None,
        "source_citation": "SAFIC Knowledge Base · MoALD",
        "source_url": "https://saficagriatlas.strathmore.edu/crops",
        "scraped_at": "2026-09-18T12:00:00+00:00",
        "extra": {"chart_id": "teaDual"},
    }]
