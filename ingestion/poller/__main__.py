"""Poller entry point: ``python -m ingestion.poller [--max-calls N]``."""

from __future__ import annotations

import sys

from ingestion.poller.poll import main

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
