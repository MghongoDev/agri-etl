"""The Airflow DAG must import cleanly everywhere and wire the graph."""
from __future__ import annotations

import importlib.util
from pathlib import Path


def _load_dag_module():
    """Load dags/agri_atlas.py as a module, with or without Airflow."""
    path = Path(__file__).resolve().parents[1] / "dags" / "agri_atlas.py"
    spec = importlib.util.spec_from_file_location("agri_atlas_dag", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_dag_imports_without_airflow():
    """The DAG module imports using the inert stubs when Airflow is absent."""
    mod = _load_dag_module()  # must not raise
    assert hasattr(mod, "dag_instance") or hasattr(mod, "agri_atlas")


def test_dag_module_exposes_phase_pipeline():
    """The DAG delegates to the expected pipeline phase functions."""
    mod = _load_dag_module()
    for fn in ("run_extract_pages", "run_normalize", "run_dq", "run_load"):
        assert callable(getattr(mod.pipeline, fn))
