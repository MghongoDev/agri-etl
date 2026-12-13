"""CLI entrypoint: run the whole pipeline or any single phase.

    python -m agri_etl run                 # full pipeline
    python -m agri_etl extract             # fetch+parse only (uses raw/ cache)
    python -m agri_etl normalize           # rebuild normalized partitions
    python -m agri_etl dq                  # quality gates over clean/
    python -m agri_etl load                # load clean/ into Postgres

Exit code 0 iff no failures — cron/Airflow can gate on it.
"""
from __future__ import annotations

import argparse

from . import config, metrics, notify, pipeline
from .runctx import RunContext

# Single-phase handlers. The "extract" composite is handled separately
# because it runs the three extract stages in a fixed order.
_PHASE_HANDLERS = {
    "extract_pages": pipeline.run_extract_pages,
    "extract_stories": pipeline.run_extract_stories,
    "extract_apis": pipeline.run_extract_apis,
    "normalize": pipeline.run_normalize,
    "dq": pipeline.run_dq,
    "load": pipeline.run_load,
}


def _run_phase(phase: str, rc: RunContext) -> None:
    """Run one CLI phase, dispatching to the pipeline composition.

    The "extract" composite runs pages, stories, then APIs in that order;
    every other phase maps to one pipeline function. Unknown phases raise
    ValueError so a typo cannot silently do nothing.
    """
    if phase == "extract":
        pipeline.run_extract_pages(rc)
        pipeline.run_extract_stories(rc)
        pipeline.run_extract_apis(rc)
        return

    handler = _PHASE_HANDLERS.get(phase)
    if handler is None:
        raise ValueError(f"unknown phase: {phase}")
    handler(rc)


def main(argv: list[str] | None = None) -> int:
    """Parse the phase, run it (or the full pipeline), and return an exit code.

    The run phase is just the six phases in dependency order. Any exception
    is recorded, alerted, and turned into a non-zero exit; the manifest is
    always written so the failure is auditable.
    """
    ap = argparse.ArgumentParser(prog="agri_etl",
                                 description="Kenya Agri Atlas ETL")
    ap.add_argument("phase", nargs="?", default="run",
                    choices=["run", "extract", "extract_pages",
                             "extract_stories", "extract_apis", "normalize",
                             "dq", "load"])
    args = ap.parse_args(argv)

    config.ensure_dirs()
    rc = RunContext()
    metrics.incr("runs_started")

    phases = (["extract_pages", "extract_stories", "extract_apis", "normalize",
               "dq", "load"] if args.phase == "run" else [args.phase])
    try:
        for phase in phases:
            _run_phase(phase, rc)
        metrics.incr("runs_completed", result="success")
    except Exception as e:  # noqa: BLE001 — final gate: report, alert, fail
        rc.record_failure("run", args.phase, str(e))
        metrics.incr("runs_completed", result="failed")
        notify.alert_failure("agri_etl.cli", args.phase, rc.run_id, str(e))
    finally:
        rc.write_manifest()

    ok = not rc.failures
    rc.log(f"done. stats={rc.stats}")
    rc.log(f"failures={len(rc.failures)}")
    return 0 if ok else 1
