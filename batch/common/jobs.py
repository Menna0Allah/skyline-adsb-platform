"""Plumbing every batch job shares: arguments, paths, Spark session, count reporting.

Every job takes ``--dt YYYY-MM-DD`` and overwrites only that day's partition(s), so running it
again for the same day gives the same result (CLAUDE.md §6, idempotent jobs).
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import date, timedelta
from typing import Any, NoReturn

from pyspark.sql import SparkSession

DEFAULT_DATA_ROOT = "hdfs://namenode:8020/data"

# Folders under the data root (ARCHITECTURE §3.6, DATA_CONTRACTS §11)
RAW_LIVE = "raw/live"
RAW_OFFICIAL = "raw/official"
CLEAN_POSITIONS = "clean/positions"


def parse_day(text: str) -> str:
    """``--dt`` value: a real calendar day, returned as ``YYYY-MM-DD``."""
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"--dt must be YYYY-MM-DD, got {text!r}") from exc


def neighbour_days(day: str) -> list[str]:
    """The day before, the day itself and the day after (rows near midnight can sit in either)."""
    d = date.fromisoformat(day)
    return [(d + timedelta(days=k)).isoformat() for k in (-1, 0, 1)]


def base_parser(description: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--dt", required=True, type=parse_day, help="day to process (UTC)")
    parser.add_argument(
        "--data-root",
        default=os.environ.get("ADSB_DATA_ROOT", DEFAULT_DATA_ROOT),
        help=f"root of the data lake (default {DEFAULT_DATA_ROOT})",
    )
    return parser


def path(data_root: str, folder: str) -> str:
    return f"{data_root.rstrip('/')}/{folder}"


def spark_session(app_name: str, conf: dict[str, str] | None = None) -> SparkSession:
    """The job's session. Settings come from spark-defaults.conf; ``conf`` overrides some per job.

    Executor settings given here still apply in YARN cluster mode: the executors are requested
    only once this session's SparkContext exists.
    """
    builder = SparkSession.builder.appName(app_name)
    for key, value in (conf or {}).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def report(job: str, **counts: Any) -> None:
    """One machine-readable line per job run (``make spark-logs`` / the YARN driver log)."""
    print(f"adsb-job {job}: " + json.dumps(counts, sort_keys=True), flush=True)


def fail(job: str, message: str, code: int = 1) -> NoReturn:
    """Print the reason and exit. One print is enough: in YARN cluster mode Spark sends the Python
    driver's stdout and stderr both to the container's stdout (``make spark-logs``)."""
    print(f"adsb-job {job}: FAILED {message}", flush=True)
    raise SystemExit(code)
