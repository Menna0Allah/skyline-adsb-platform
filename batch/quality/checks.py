"""The data-quality checks of one day (DATA_CONTRACTS §12): what is measured and what passes.

Pure Python, no Spark: ``run_checks`` measures, this module judges. A check fails when its
measurement is missing (e.g. a ratio of an empty table): no data never counts as good data.
"""

from __future__ import annotations

import operator
from collections.abc import Callable
from dataclasses import dataclass

ERROR = "error"  # the run fails (the Airflow task goes red)
WARN = "warn"  # recorded only

COMPARATORS: dict[str, Callable[[float, float], bool]] = {
    ">=": operator.ge,
    "<=": operator.le,
    "<": operator.lt,
    "==": operator.eq,
}


@dataclass(frozen=True)
class Check:
    table: str
    name: str
    comparator: str
    threshold: float
    severity: str
    description: str

    @property
    def key(self) -> str:
        return f"{self.table}.{self.name}"


@dataclass(frozen=True)
class Measurement:
    observed: float | None
    details: str = ""


@dataclass(frozen=True)
class Result:
    check: Check
    observed: float | None
    passed: bool
    details: str


def passes(observed: float | None, comparator: str, threshold: float) -> bool:
    if observed is None:
        return False
    return COMPARATORS[comparator](observed, threshold)


def judge(check: Check, measurement: Measurement | None) -> Result:
    if measurement is None:
        return Result(check, None, False, "not measured")
    ok = passes(measurement.observed, check.comparator, check.threshold)
    return Result(check, measurement.observed, ok, measurement.details)


def failed_errors(results: list[Result]) -> list[Result]:
    return [r for r in results if not r.passed and r.check.severity == ERROR]


CHECKS: list[Check] = [
    # raw official archive
    Check(
        "raw_official_positions", "row_count", ">=", 100_000, ERROR, "rows of day D (all instances)"
    ),
    # clean positions
    Check("clean_positions", "row_count", ">=", 100_000, ERROR, "rows of day D"),
    Check("clean_positions", "aircraft", ">=", 200, ERROR, "distinct hex"),
    Check(
        "clean_positions",
        "null_ratio_required",
        "==",
        0,
        ERROR,
        "share of rows with hex, event_ts, lat or lon NULL",
    ),
    Check(
        "clean_positions", "null_ratio_alt", "<=", 0.20, WARN, "share of rows with alt_baro_ft NULL"
    ),
    Check(
        "clean_positions",
        "outside_region_ratio",
        "==",
        0,
        ERROR,
        "share of official rows outside REGION_BBOX",
    ),
    Check(
        "clean_positions",
        "alt_out_of_range_ratio",
        "<=",
        0.001,
        WARN,
        "share of rows with alt_baro_ft outside -1,500 … 60,000 ft",
    ),
    Check(
        "clean_positions",
        "gs_out_of_range_ratio",
        "<=",
        0.001,
        WARN,
        "share of rows with gs_kt outside 0 … 1,000 kt",
    ),
    Check(
        "clean_positions",
        "off_day_ratio",
        "==",
        0,
        ERROR,
        "share of rows whose event_ts is not on D",
    ),
    Check(
        "clean_positions",
        "duplicate_rate",
        "<",
        0.005,
        ERROR,
        "share of rows repeating an earlier (hex, event_ts)",
    ),
    Check(
        "clean_positions",
        "freshness_hours",
        ">=",
        23,
        ERROR,
        "hours from D 00:00 UTC to the newest position (the day is complete)",
    ),
    # flights
    Check("flights", "row_count", ">=", 100, ERROR, "flights that start on D"),
    Check("flights", "negative_duration", "==", 0, ERROR, "flights with end_ts < start_ts"),
    Check(
        "flights", "off_day_ratio", "==", 0, ERROR, "share of flights whose start_ts is not on D"
    ),
    Check("flights", "origin_ratio", ">=", 0.10, WARN, "share of flights with an origin airport"),
    # curated
    Check(
        "daily_kpis",
        "missing_totals",
        "==",
        0,
        ERROR,
        "of the 6 'all' totals, how many are missing",
    ),
    Check(
        "daily_kpis",
        "flights_total_mismatch",
        "==",
        0,
        ERROR,
        "|flights_total - rows of flights| (the two must agree)",
    ),
    Check("reconcile", "row_count", "==", 2, ERROR, "one row each for live and replay"),
    # live feed
    Check("raw_live_positions", "row_count", ">=", 1, WARN, "rows of day D (no live data in dev)"),
]


def with_thresholds(checks: list[Check], overrides: dict[str, float]) -> list[Check]:
    """Same checks, with ``{"<table>.<name>": threshold}`` replaced (``--threshold``)."""
    known = {c.key for c in checks}
    unknown = sorted(set(overrides) - known)
    if unknown:
        raise ValueError(f"unknown check(s): {', '.join(unknown)}")
    return [
        Check(
            c.table,
            c.name,
            c.comparator,
            overrides.get(c.key, c.threshold),
            c.severity,
            c.description,
        )
        for c in checks
    ]
