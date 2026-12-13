"""Extraction layer: flight payload parsing + table parsing on synthetic HTML."""
from __future__ import annotations

import json

from agri_etl.extract import (
    extract_charts,
    extract_spec_charts,
    flight_blob,
    match_bracket,
    parse_annex_tables,
    parse_sources_table,
)


def test_flight_blob_decodes_push_chunks(crops_html):
    """The concatenation of push chunks contains the chart meta."""
    blob = flight_blob(crops_html)
    assert '"chart_id":"teaDual"' in blob or '"chart_id": "teaDual"' in blob


def test_match_bracket_finds_balanced_object():
    """The matcher ignores brackets inside strings and returns the closer."""
    s = 'xx{"a":{"b":[1,2,{"c":"}"}]},"d":"["}yy'
    assert match_bracket(s, s.index("{")) == len(s) - 3


def test_extract_charts_meta_and_points(rc, crops_html):
    """One chart is parsed, its $D date is normalized, and points attach meta."""
    charts, points = extract_charts("crops", crops_html, rc)
    assert len(charts) == 1
    assert charts[0]["chart_id"] == "teaDual"
    # flight-serialized Date prefix stripped
    assert charts[0]["updated_at"].startswith("2026-")
    assert len(points) == 1
    assert points[0]["value"] == 187
    assert points[0]["_chart_meta"]["title"].startswith("Tea")


def test_extract_charts_unbalanced_meta_records_failure(rc):
    """A malformed meta object is skipped and recorded, not raised."""
    bad = '<script>self.__next_f.push([1,"{\\"meta\\":{\\"chart_id\\""])</script>'
    charts, points = extract_charts("crops", bad, rc)
    assert charts == [] and points == []
    assert any(f["kind"] == "flight" for f in rc.failures)


def test_extract_spec_charts(rc):
    """Inline /priorities spec objects are decoded from the flight blob."""
    inner = '"spec":{"id":"budget","title":"Budget","unit":"KSh M",' \
            '"views":["bar"],"labels":["2024"],"series":[{"name":"Plan",' \
            '"data":[10.5]}]}'
    html = (f'<html><script>self.__next_f.push([1,{json.dumps(inner)}])'
            f'</script></html>')
    specs = extract_spec_charts("priorities", html, rc)
    assert len(specs) == 1
    assert specs[0]["id"] == "budget"
    assert specs[0]["series"][0]["data"] == [10.5]


def test_parse_annex_tables():
    """The budget is the third cell and is parsed to KSh M."""
    html = ('<h2>Annex 3: budgets</h2>'
            '<table class="annex-tbl"><tr><th>a</th></tr>'
            '<tr><td>Extension</td><td>Train officers</td>'
            '<td>KSh 12.5 Million</td></tr></table>')
    rows = parse_annex_tables("priorities", html)
    assert rows == [{
        "section": "Annex 3: budgets",
        "sub_target": "Extension",
        "planned_output": "Train officers",
        "budget_text": "KSh 12.5 Million",
        "budget_ksh_m": 12.5,
        "page": "priorities",
    }]


def test_parse_sources_table():
    """Bibliography rows map name/publisher/coverage/href to records."""
    html = ('<table class="aa-source-table"><tr><th></th></tr>'
            '<tr><td>KNBS CPI</td><td>KNBS</td><td>2020-2025</td>'
            '<td><a href="https://knbs.or.ke">link</a></td></tr></table>')
    rows = parse_sources_table(html)
    assert rows == [{
        "source": "KNBS CPI", "publisher": "KNBS", "coverage": "2020-2025",
        "url": "https://knbs.or.ke",
    }]
