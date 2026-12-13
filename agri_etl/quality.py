"""Data-quality gates over clean/normalized__*.json.

Config-driven from dq.yml: required columns + nullability per partition,
plus per-partition row-count minimums (with an absolute floor and a
relative-vs-last-run rule). Exits non-zero on any violation so Airflow
can fail the DAG before the warehouse load.
"""
from __future__ import annotations

import json
from pathlib import Path

import yaml

from . import config, metrics
from .runctx import RunContext


def _load_config(path: Path | None) -> dict:
    """Load dq.yml, or an empty spec when the file is missing.

    A missing config is treated as "no gates" rather than a crash, which
    keeps the local `dq` phase usable before the first deploy.
    """
    p = path or config.ROOT / "dq.yml"
    if not p.exists():
        return {"defaults": {}, "partitions": {}}
    return yaml.safe_load(p.read_text(encoding="utf-8")) or {}


def _check_partition(name: str, records: list[dict], spec: dict,
                     rc: RunContext) -> tuple[int, int]:
    """Run every gate for one partition and return (passed, failed) counts.

    The checks are independent so one violation does not hide the others;
    details are accumulated and attached to each failed check. Returning
    counts instead of bools lets the caller summarize the run.
    """
    defaults = spec.get("defaults", {})
    part = spec.get("partitions", {}).get(name, {})
    required = defaults.get("required_columns", []) + part.get("required_columns", [])
    not_null = defaults.get("not_null", []) + part.get("not_null", [])

    checks = {"rows": True, "required_columns": True, "not_null": True}
    details: list[str] = []

    _check_required_columns(records, required, checks, details)
    _check_not_null(records, not_null, checks, details)
    _check_row_volume(len(records), part, defaults, spec, name, checks, details)

    ok = all(checks.values())
    _record_failed_checks(rc, name, checks, details)
    rc.event("dq_partition", partition=name, rows=len(records), passed=ok,
             checks=checks, details=details)
    rc.log(f"DQ {name}: rows={len(records)} "
           f"{'PASS' if ok else 'FAIL: ' + '; '.join(details)}")
    metrics.gauge("dq_rows", len(records), partition=name)
    metrics.incr("dq_checks", 1 if ok else 0,
                 partition=name, result="pass" if ok else "fail")
    return 1 if ok else 0, 0 if ok else 1


def _check_required_columns(records: list[dict], required: list[str],
                           checks: dict[str, bool], details: list[str]) -> None:
    """Fail when the first record lacks a configured column.

    Only the first record is inspected: partitions are produced with a
    stable schema, and this keeps the check cheap. Empty partitions are
    handled by the row-floor check instead.
    """
    if not records:
        return
    missing = [c for c in required if c not in records[0]]
    if missing:
        checks["required_columns"] = False
        details.append(f"missing columns {missing}")


def _check_not_null(records: list[dict], not_null: list[str],
                    checks: dict[str, bool], details: list[str]) -> None:
    """Fail when any configured field is null in any record."""
    nulls = _null_counts(records, not_null)
    bad = {c: n for c, n in nulls.items() if n > 0}
    if bad:
        checks["not_null"] = False
        details.append(f"nulls in required fields: {_format_nulls(bad)}")


def _null_counts(records: list[dict], fields: list[str]) -> dict[str, int]:
    """Count nulls per configured field across all records."""
    return {c: sum(1 for r in records if r.get(c) is None) for c in fields}


def _format_nulls(nulls: dict[str, int]) -> str:
    """Format a {field: count} mapping as field=n, field=n."""
    return ", ".join(f"{field}={count}" for field, count in nulls.items())


def _check_row_volume(n: int, part: dict, defaults: dict, spec: dict,
                      name: str, checks: dict[str, bool],
                      details: list[str]) -> None:
    """Fail when rows are below the absolute floor or the last-run share."""
    floor = part.get("min_rows", defaults.get("min_rows", 0))
    if n < floor:
        checks["rows"] = False
        details.append(f"rows {n} < floor {floor}")

    # The relative rule is opt-in: dq.yml must supply last_run_row_counts
    # (normally merged from the previous successful run's manifest).
    last = spec.get("last_run_row_counts", {}).get(name)
    if last is not None:
        rel = part.get("min_rows_vs_last_run",
                      defaults.get("min_rows_vs_last_run", 0.0))
        if n < last * (1 - rel):
            checks["rows"] = False
            details.append(f"rows {n} < {rel:.0%} of last run ({last})")


def _record_failed_checks(rc: RunContext, name: str,
                         checks: dict[str, bool],
                         details: list[str]) -> None:
    """Record one failure entry per failed check, sharing the details."""
    for check, passed in checks.items():
        if passed:
            continue
        rc.record_failure("dq", f"{name}:{check}", "; ".join(details))


def run_quality_gates(rc: RunContext, dq_path: Path | None = None) -> bool:
    """Run all partitions; return True only when every partition passes.

    Missing or invalid JSON is a hard failure, not a skipped partition,
    so a corrupt output cannot silently pass the gate.
    """
    spec = _load_config(dq_path)
    passed = failed = 0
    files = sorted(rc.clean.glob("normalized__*.json"))
    if not files:
        rc.record_failure("dq", "normalized", "no normalized__*.json files found")
        return False

    for path in files:
        name = path.stem.removeprefix("normalized__")
        try:
            records = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as e:
            rc.record_failure("dq", name, f"invalid JSON: {e}")
            failed += 1
            continue
        passed_count, failed_count = _check_partition(name, records, spec, rc)
        passed += passed_count
        failed += failed_count

    rc.log(f"DQ summary: {passed} passed, {failed} failed")
    metrics.gauge("dq_failures_total", failed)
    return failed == 0
