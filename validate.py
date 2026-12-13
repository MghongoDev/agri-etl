#!/usr/bin/env python3
"""Deprecated legacy entrypoint: 5-figure live-site spot-check.

Kept so old muscle memory (`python3 validate.py`) still works, but the
checks are the original hardcoded ones and superseded by the DQ gates
(dq.yml) that now run inside the pipeline itself.
"""
import sys

from agri_etl.cli import main

if __name__ == "__main__":
    print("[validate] NOTE: superseded by the dq_gates task in the DAG; "
          "this shim runs the full pipeline instead.\n")
    sys.exit(main(sys.argv[1:] or ["run"]))
