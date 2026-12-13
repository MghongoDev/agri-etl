#!/usr/bin/env python3
"""Backwards-compatible shim: the original monolith moved into agri_etl/.

    python3 scraper.py           ==  python3 -m agri_etl run
    python3 validate.py          ==  live-site spot-check (legacy, deprecated)

The original single-file implementation is preserved in
legacy_scraper_monolith.py.bak for reference.
"""
import sys

from agri_etl.cli import main

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:] or ["run"]))
