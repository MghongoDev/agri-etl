"""RunContext — one object per pipeline run, shared by CLI and Airflow tasks.

Owns:
  * structured JSONL event log (logs/events_<run_id>.jsonl)
  * human-readable log line buffer (also written to logs/run_<run_id>.log)
  * stats counters + failure records (same schema as the original scraper)
  * phase timing (context manager) mirrored to statsd
  * the run manifest (logs/manifest_<run_id>.json)
"""
from __future__ import annotations

import json
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from . import config, metrics


def _now_iso() -> str:
    """Current UTC time as an ISO-8601 string with second precision."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class RunContext:
    """Per-run state shared by the CLI and Airflow tasks.

    A RunContext owns the run id, the log/event/manifest paths, the stats
    counters, and the failure list. The CLI uses one instance for the
    whole pipeline; Airflow tasks normally share the run_id but not the
    object, so manifests from later tasks can overwrite earlier ones —
    the JSONL event log is the complete cross-task record.
    """

    def __init__(self, run_id: str | None = None, root: Path | None = None) -> None:
        """Create the run directories and emit the start line.

        ``root`` overrides the project root (used by tests and probes);
        otherwise config.ROOT is used. The run id defaults to a UTC
        timestamp with seconds resolution.
        """
        config.ensure_dirs()
        self.run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.root = Path(root) if root else config.ROOT
        self.raw = self.root / "raw"
        self.clean = self.root / "clean"
        self.logs = self.root / "logs"
        self.started = time.monotonic()
        self.stats: dict = {}
        self.failures: list[dict] = []
        self.log_lines: list[str] = []
        self._jsonl = self.logs / f"events_{self.run_id}.jsonl"
        for d in (self.raw, self.clean, self.logs):
            d.mkdir(parents=True, exist_ok=True)
        self.log(f"run {self.run_id} starting (root={self.root})")

    @property
    def now_iso(self) -> str:
        """Current UTC time in ISO-8601 form."""
        return _now_iso()

    # ------------------------------------------------------------- logging --
    def log(self, msg: str) -> None:
        """Print a timestamped line and buffer it for the run log file."""
        line = f"[{_now_iso()}] {msg}"
        print(line)
        self.log_lines.append(line)

    def event(self, name: str, task: str = "pipeline", **fields) -> None:
        """Append one structured JSON event to the run's JSONL log.

        One JSON object per line makes the log streamable and easy to
        aggregate; the event carries the run id, timestamp, name, task,
        and any extra fields.
        """
        rec = {
            "ts": _now_iso(),
            "run_id": self.run_id,
            "event": name,
            "task": task,
            **fields,
        }
        with self._jsonl.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    # ---------------------------------------------------- stats / failures --
    def bump(self, key: str, n: int = 1) -> None:
        """Increment a stats counter (creating it on first use)."""
        self.stats[key] = self.stats.get(key, 0) + n

    def record_failure(self, kind: str, ident: str, error: str) -> None:
        """Record, log, emit, and metric a failure.

        The stored error is capped at 300 chars to keep manifests small;
        the log line is capped at 200. Failures are collected, not raised,
        so one bad page/item does not abort the run.
        """
        self.failures.append({"kind": kind, "id": ident, "error": str(error)[:300]})
        self.log(f"FAILURE {kind}:{ident}: {str(error)[:200]}")
        self.event("failure", kind=kind, ident=ident, error=str(error)[:300])
        metrics.incr("failures", kind=kind)

    # --------------------------------------------------------------- timing --
    @contextmanager
    def phase(self, name: str, task: str | None = None):
        """Time a pipeline phase; emit a JSONL event + statsd timing.

        On success the duration is recorded in stats and emitted as a timing.
        On failure the duration is recorded, a "phase" failure is appended,
        and the exception is re-raised so the CLI/DAG can fail the task.
        """
        t0 = time.monotonic()
        task = task or name
        self.log(f"phase {name} started")
        try:
            yield self
        except Exception as e:
            dur = time.monotonic() - t0
            self.stats[f"duration__{name}"] = round(dur, 3)
            self.record_failure("phase", name, f"{e}")
            raise
        dur = time.monotonic() - t0
        self.stats[f"duration__{name}"] = round(dur, 3)
        metrics.timing("task_duration_seconds", round(dur, 3), task=task)
        self.event("phase_done", task=task, phase=name,
                   duration_seconds=round(dur, 3))
        self.log(f"phase {name} done in {dur:.1f}s")

    # ------------------------------------------------------------- manifest --
    def write_manifest(self) -> Path:
        """Write the run manifest and the human-readable log.

        The manifest keeps the original scraper's schema for downstream
        tooling. rows_per_output_file describes the current clean/ directory,
        not only this run's outputs, and when multiple processes share a
        run_id the last writer wins; events_<run_id>.jsonl is the complete
        cross-task record.
        """
        pages = config.CHAPTERS + [f"stories/{s}" for s in config.STORIES]
        manifest = {
            "run_id": self.run_id,
            "base_url": config.BASE_URL,
            "started_at": self.run_id,
            "finished_at": _now_iso(),
            "user_agent": config.UA,
            "request_delay_seconds": config.DELAY,
            "robots_txt": "404 (no robots.txt present; self-imposed 1.5s delay)",
            "license": "CC BY 4.0 (attribution: 'Kenya Agri Atlas' + link back)",
            "pages_scraped": pages,
            "pages_failed": [f["id"] for f in self.failures if f["kind"] == "fetch"],
            "rows_per_output_file": {
                p.name: len(json.loads(p.read_text(encoding="utf-8")))
                for p in sorted(self.clean.glob("normalized__*.json"))
            },
            "stats": self.stats,
            "failures": self.failures,
        }
        out = self.logs / f"manifest_{self.run_id}.json"
        out.write_text(json.dumps(manifest, indent=2, ensure_ascii=False),
                       encoding="utf-8")
        (self.logs / f"run_{self.run_id}.log").write_text(
            "\n".join(self.log_lines) + "\n", encoding="utf-8")
        self.log(f"manifest written: {out.name}")
        return out
