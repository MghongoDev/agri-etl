"""Pipeline phases shared by the CLI entrypoint and the Airflow DAG.

Each phase takes the RunContext so logs/stats/failures stay coherent whether
the whole pipeline runs as one process or as separate Airflow tasks.
"""
from __future__ import annotations

from . import config, extract, normalize, quality, warehouse
from .runctx import RunContext


def run_extract_pages(rc: RunContext) -> None:
    """Phase: fetch and parse every chapter page into clean/."""
    with rc.phase("extract_pages"):
        for page in config.CHAPTERS:
            extract.scrape_page(rc, page)


def run_extract_stories(rc: RunContext) -> None:
    """Phase: fetch every story and archive its flight payload."""
    with rc.phase("extract_stories"):
        for slug in config.STORIES:
            extract.scrape_story(rc, slug)


def run_extract_apis(rc: RunContext) -> None:
    """Phase: archive /Modelling.html and sweep the KAMIS API endpoints."""
    with rc.phase("extract_apis"):
        extract.archive_modelling(rc)
        extract.scrape_apis(rc)


def run_normalize(rc: RunContext) -> None:
    """Phase: rebuild normalized partitions from clean/ intermediates."""
    with rc.phase("normalize"):
        normalize.build_normalized(rc)


def run_dq(rc: RunContext) -> None:
    """Phase: run the DQ gates; raise so the CLI/DAG fails on any violation."""
    with rc.phase("dq_gates"):
        if not quality.run_quality_gates(rc):
            raise RuntimeError("data-quality gates failed — see DQ events")


def run_load(rc: RunContext) -> int:
    """Phase: load normalized partitions into the warehouse and swap public.

    Returns the number of rows loaded; the loader raises if the connection
    or any insert fails, which the CLI/DAG surface as a task failure.
    """
    with rc.phase("warehouse_load"):
        return warehouse.load_normalized(rc)
