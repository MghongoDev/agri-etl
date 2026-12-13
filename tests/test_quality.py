"""DQ gates: schema enforcement, null checks, floors, relative drop detection."""
from __future__ import annotations

import json

import yaml


def _dq_file(tmp_path, **spec):
    """Write a temporary dq.yml from the given spec and return its path."""
    p = tmp_path / "dq.yml"
    p.write_text(yaml.safe_dump(spec))
    return p


def _records(n, chapter="crops", value=1.0):
    """Build n well-formed records for gate tests."""
    return [{
        "chapter": chapter, "metric_name": f"m{i}", "value": value,
        "unit": "u", "time_period": "2024", "county": None,
        "commodity": None, "source_citation": "s", "source_url": "https://x",
        "scraped_at": "2026-09-18T00:00:00+00:00", "extra": {},
    } for i in range(n)]


def test_gates_pass_on_valid_partition(rc, normalized_crops):
    """A partition meeting schema, null, and floor gates passes cleanly."""
    (rc.clean / "normalized__crops.json").write_text(
        json.dumps(normalized_crops))
    (rc.clean / "normalized__other.json").write_text(json.dumps(_records(5)))
    dq = _dq_file(rc.root, defaults={
        "required_columns": ["chapter", "metric_name", "value", "scraped_at"],
        "not_null": ["chapter", "metric_name", "scraped_at"],
        "min_rows": 1,
    }, partitions={"crops": {"min_rows": 1}})
    from agri_etl.quality import run_quality_gates
    assert run_quality_gates(rc, dq_path=dq) is True
    assert rc.failures == []


def test_gate_fails_below_row_floor(rc, normalized_crops):
    """A partition below min_rows fails with the floor in the message."""
    (rc.clean / "normalized__crops.json").write_text(json.dumps(_records(3)))
    dq = _dq_file(rc.root, defaults={"min_rows": 0}, partitions={
        "crops": {"min_rows": 50}})
    from agri_etl.quality import run_quality_gates
    assert run_quality_gates(rc, dq_path=dq) is False
    assert any("rows 3 < floor 50" in f["error"] for f in rc.failures)


def test_gate_fails_on_null_required_field(rc):
    """A null in a configured not_null field fails the gate."""
    recs = _records(2)
    recs[0]["metric_name"] = None
    (rc.clean / "normalized__crops.json").write_text(json.dumps(recs))
    dq = _dq_file(rc.root, defaults={"not_null": ["metric_name"]})
    from agri_etl.quality import run_quality_gates
    assert run_quality_gates(rc, dq_path=dq) is False


def test_relative_drop_rule_fires(rc):
    """A drop below the last-run threshold fails when counts are supplied."""
    (rc.clean / "normalized__crops.json").write_text(json.dumps(_records(80)))
    dq = _dq_file(rc.root, defaults={"min_rows_vs_last_run": 0.10},
                  last_run_row_counts={"crops": 100})
    from agri_etl.quality import run_quality_gates
    assert run_quality_gates(rc, dq_path=dq) is False
    assert any("of last run" in f["error"] for f in rc.failures)


def test_shipped_dq_config_matches_schema(rc, normalized_crops):
    """The real dq.yml should pass a valid, well-formed partition."""
    (rc.clean / "normalized__sources.json").write_text(json.dumps([{
        "chapter": "sources", "metric_name": "source_reference",
        "value": "KNBS", "unit": None, "time_period": "2020-2025",
        "county": None, "commodity": None,
        "source_citation": "KNBS — KNBS", "source_url": "https://x",
        "scraped_at": "2026-09-18T00:00:00+00:00",
        "extra": {"publisher": "KNBS"},
    }] * 6))
    from agri_etl.quality import run_quality_gates
    assert run_quality_gates(rc) is True
