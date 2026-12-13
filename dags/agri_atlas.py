"""Airflow DAG: Kenya Agri Atlas -> Postgres.

    extract_pages ─► extract_stories ─┐
                                      ├─► normalize ─► dq_gates ─► warehouse_load
    extract_apis ────────────────────┘

Each task runs one phase from agri_etl.pipeline with its own RunContext; raw/
caching makes re-runs idempotent, and dq_gates blocks the warehouse load on
bad data. Task failures fire a Slack alert (no-op when SLACK_WEBHOOK_URL is
unset).

Each task also writes manifest_<run_id>.json. Because tasks are separate
processes, the last task's manifest wins, so use
logs/events_<run_id>.jsonl for the complete cross-task record.

The file imports cleanly without Airflow installed (stub decorators keep
import-time behavior inert), so tests run anywhere. Deploy: copy this into
$AIRFLOW_HOME/dags/ with agri_etl importable (pip install -e . inside the
scheduler/worker image)."""
from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow.decorators import dag, task
    from airflow.exceptions import AirflowException
except ImportError:  # inert stubs so this module imports without Airflow
    # The stubs preserve the decorator shapes (>> wiring, @task, @dag) so
    # the module can be imported and tested in a bare Python environment.
    def dag(*_dargs, **_dkwargs):  # type: ignore[misc]
        """Stand-in for @dag: mark the function and return it."""
        def wrap(fn):
            """Mark the decorated callable as a DAG and return it."""
            fn.__is_dag__ = True
            return fn
        return wrap

    class _Stub:
        """Stand-in for an Airflow XComArg: supports >> wiring, does nothing."""
        def __rshift__(self, other):
            """Return the downstream operand so `a >> b` evaluates."""
            return other

        def __rrshift__(self, other):
            """Return self so `b >> a` also evaluates."""
            return self

    def task(*_targs, **_tkwargs):  # type: ignore[misc]
        """Stand-in for @task: call the function and return a stub XComArg."""
        def wrap(fn):
            """Return a callable that produces a no-op stub result."""
            return lambda *_a, **_k: _Stub()
        # support both @task and @task(...) usage
        if len(_targs) == 1 and callable(_targs[0]) and not _tkwargs:
            return wrap(_targs[0])
        return wrap

    class AirflowException(RuntimeError):  # type: ignore[misc]
        """Local stand-in for airflow.exceptions.AirflowException."""
        pass


try:
    from agri_etl import notify, pipeline
    from agri_etl.runctx import RunContext
except ImportError:  # inside the Airflow image
    import sys
    sys.path.insert(0, "/opt/airflow")
    from agri_etl import notify, pipeline
    from agri_etl.runctx import RunContext


def _slack_failure(context) -> None:  # pragma: no cover — Airflow callback
    """Airflow failure callback: send a Slack alert for the failed task."""
    ti = context.get("task_instance")
    notify.alert_failure(
        dag_id=getattr(ti, "dag_id", "agri_atlas"),
        task_id=getattr(ti, "task_id", "?"),
        run_id=str(getattr(ti, "run_id", "?")),
        exception=str(context.get("exception") or "unknown"),
        log_url=getattr(ti, "log_url", "") or "",
    )


DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": _slack_failure,
}


# Daily 06:00 UTC run; max_active_runs=1 prevents overlapping loads.
@dag(
    dag_id="agri_atlas",
    description="Kenya Agri Atlas -> Postgres staging warehouse",
    schedule="0 6 * * *",            # 06:00 UTC daily; adjust as needed
    start_date=datetime(2026, 9, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["agri", "etl", "postgres"],
)
def agri_atlas():
    """One task per phase; all extraction branches feed normalize."""
    @task
    def extract_pages(**context):
        """Phase: scrape chapter pages; returns the run id."""
        rc = RunContext(run_id=context["run_id"])
        pipeline.run_extract_pages(rc)
        rc.write_manifest()
        return rc.run_id

    @task
    def extract_stories(**context):
        """Phase: scrape stories; returns the run id."""
        rc = RunContext(run_id=context["run_id"])
        pipeline.run_extract_stories(rc)
        rc.write_manifest()
        return rc.run_id

    @task
    def extract_apis(**context):
        """Phase: scrape API/Modelling payloads; returns the run id."""
        rc = RunContext(run_id=context["run_id"])
        pipeline.run_extract_apis(rc)
        rc.write_manifest()
        return rc.run_id

    @task
    def normalize(**context):
        """Phase: rebuild normalized partitions; returns the run id."""
        rc = RunContext(run_id=context["run_id"])
        pipeline.run_normalize(rc)
        rc.write_manifest()
        return rc.run_id

    @task
    def dq_gates(**context):
        """Phase: run DQ gates; raises AirflowException on any failure."""
        # Convert the pipeline's RuntimeError into an Airflow failure so the
        # task is marked failed and the load is skipped.
        rc = RunContext(run_id=context["run_id"])
        try:
            pipeline.run_dq(rc)
        except RuntimeError as e:
            raise AirflowException(str(e)) from e
        rc.write_manifest()
        return rc.run_id

    @task
    def warehouse_load(**context):
        """Phase: load normalized partitions and return rows loaded."""
        rc = RunContext(run_id=context["run_id"])
        loaded = pipeline.run_load(rc)
        rc.write_manifest()
        return {"run_id": rc.run_id, "rows_loaded": loaded}

    # Wiring: extraction is parallel, then normalize -> dq -> load.
    pages = extract_pages()
    stories = extract_stories()
    apis = extract_apis()

    norm = normalize()
    for upstream in (pages, stories, apis):
        upstream >> norm

    dq = dq_gates()
    norm >> dq

    load = warehouse_load()
    dq >> load


dag_instance = agri_atlas()
