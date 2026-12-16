"""Spark job ``data_quality``: measure one day's tables, write ``adsb.dq_results``, fail on errors.

    spark-submit … batch/quality/run_checks.py --dt 2026-12-13 [--run-id …] [--threshold k=v …]

Runs after the day's jobs (``daily_kpis``). Every check of ``checks.CHECKS`` gets one row in
``quality/results/dt=D`` (a re-run replaces the day). The results are written **first**; then the
job exits with an error when a check of severity ``error`` failed, so the Airflow task fails and the
reason stays queryable (``make beeline``). Thresholds: DATA_CONTRACTS §12; ``--threshold
clean_positions.row_count=50000`` changes one for a run.
"""

from __future__ import annotations

import os
import time
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from batch.common import jobs
from batch.common.schemas import (
    CLEAN,
    DAILY_KPIS,
    DQ_RESULTS,
    FLIGHTS,
    RAW_LIVE_READ,
    RAW_OFFICIAL_READ,
    RECONCILE,
)
from batch.jobs.daily_kpis import TOTALS
from batch.quality.checks import (
    CHECKS,
    Check,
    Measurement,
    Result,
    failed_errors,
    judge,
    with_thresholds,
)
from ingestion.common.geo import BBox

JOB = "data_quality"
HOUR_MS = 3_600_000
Measured = dict[str, Measurement]


def _with_dt(schema: StructType) -> StructType:
    if "dt" in schema.fieldNames():
        return schema
    return StructType([*schema.fields, StructField("dt", StringType())])


def _day(
    spark: SparkSession, data_root: str, folder: str, schema: StructType, day: str
) -> DataFrame:
    df = jobs.read_parquet(spark, jobs.path(data_root, folder), _with_dt(schema))
    return df.where(F.col("dt") == day)


def _ratio(part: int | None, total: int) -> Measurement:
    if not total:
        return Measurement(None, "no rows")
    part = part or 0
    return Measurement(part / total, f"{part} of {total} rows")


def _off_day(ts_col: str, day: str):
    return F.to_date(F.timestamp_millis(F.col(ts_col))) != F.lit(day).cast("date")


def measure_clean(df: DataFrame, day: str, bbox: BBox) -> Measured:
    inside = F.col("lat").between(bbox.min_lat, bbox.max_lat) & F.col("lon").between(
        bbox.min_lon, bbox.max_lon
    )
    required_null = (
        F.col("hex").isNull()
        | F.col("event_ts").isNull()
        | F.col("lat").isNull()
        | F.col("lon").isNull()
    )
    flag = lambda cond: F.sum(F.when(cond, 1).otherwise(0))  # noqa: E731
    r = df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("hex").alias("aircraft"),
        flag(required_null).alias("required_null"),
        flag(F.col("alt_baro_ft").isNull()).alias("alt_null"),
        F.sum(F.when(F.col("origin") == "official", 1).otherwise(0)).alias("official"),
        flag((F.col("origin") == "official") & ~F.coalesce(inside, F.lit(False))).alias("outside"),
        flag(~F.col("alt_baro_ft").between(-1500, 60000)).alias("alt_out"),
        flag(~F.col("gs_kt").between(0, 1000)).alias("gs_out"),
        flag(_off_day("event_ts", day)).alias("off_day"),
        F.countDistinct("hex", "event_ts").alias("distinct_hex_ts"),
        F.max("event_ts").alias("newest"),
    ).first()
    rows = r["rows"]
    official = r["official"] or 0
    newest = r["newest"]
    fresh = (
        Measurement(
            round((newest - jobs.day_start_ms(day)) / HOUR_MS, 3), f"newest event_ts {newest}"
        )
        if newest is not None
        else Measurement(None, "no rows")
    )
    return {
        "row_count": Measurement(rows),
        "aircraft": Measurement(r["aircraft"]),
        "null_ratio_required": _ratio(r["required_null"], rows),
        "null_ratio_alt": _ratio(r["alt_null"], rows),
        "outside_region_ratio": (
            Measurement(
                r["outside"] / official, f"{r['outside']} of {official} official rows, {bbox}"
            )
            if official
            else Measurement(0.0, "no official rows")
        ),
        "alt_out_of_range_ratio": _ratio(r["alt_out"], rows),
        "gs_out_of_range_ratio": _ratio(r["gs_out"], rows),
        "off_day_ratio": _ratio(r["off_day"], rows),
        "duplicate_rate": _ratio(rows - (r["distinct_hex_ts"] or 0), rows),
        "freshness_hours": fresh,
    }


def measure_flights(df: DataFrame, day: str) -> Measured:
    r = df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(F.col("end_ts") < F.col("start_ts"), 1).otherwise(0)).alias("negative"),
        F.sum(F.when(_off_day("start_ts", day), 1).otherwise(0)).alias("off_day"),
        F.count("origin_icao").alias("with_origin"),
    ).first()
    rows = r["rows"]
    return {
        "row_count": Measurement(rows),
        "negative_duration": Measurement(r["negative"] or 0),
        "off_day_ratio": _ratio(r["off_day"], rows),
        "origin_ratio": _ratio(r["with_origin"], rows),
    }


def measure_kpis(df: DataFrame, flights_rows: int) -> Measured:
    totals = {
        r["metric"]: r["value"]
        for r in df.where(F.col("dimension") == "all").select("metric", "value").collect()
    }
    missing = [t for t in TOTALS if t not in totals]
    flights_total = totals.get("flights_total")
    return {
        "missing_totals": Measurement(len(missing), ", ".join(missing)),
        "flights_total_mismatch": (
            Measurement(abs(flights_total - flights_rows), f"{flights_total} vs {flights_rows}")
            if flights_total is not None
            else Measurement(None, "flights_total missing")
        ),
    }


def measure(spark: SparkSession, data_root: str, day: str, bbox: BBox) -> dict[str, Measured]:
    clean = _day(spark, data_root, jobs.CLEAN_POSITIONS, CLEAN, day)
    flights = measure_flights(_day(spark, data_root, jobs.FLIGHTS, FLIGHTS, day), day)
    return {
        "raw_official_positions": {
            "row_count": Measurement(
                _day(spark, data_root, jobs.RAW_OFFICIAL, RAW_OFFICIAL_READ, day).count()
            )
        },
        "clean_positions": measure_clean(clean, day, bbox),
        "flights": flights,
        "daily_kpis": measure_kpis(
            _day(spark, data_root, jobs.DAILY_KPIS, DAILY_KPIS, day),
            int(flights["row_count"].observed),
        ),
        "reconcile": {
            "row_count": Measurement(_day(spark, data_root, jobs.RECONCILE, RECONCILE, day).count())
        },
        "raw_live_positions": {
            "row_count": Measurement(
                _day(spark, data_root, jobs.RAW_LIVE, RAW_LIVE_READ, day).count()
            )
        },
    }


def evaluate(measured: dict[str, Measured], checks: list[Check]) -> list[Result]:
    return [judge(c, measured.get(c.table, {}).get(c.name)) for c in checks]


def results_frame(spark: SparkSession, results: list[Result], run_id: str) -> DataFrame:
    now = int(time.time() * 1000)
    rows = [
        (
            run_id,
            r.check.name,
            r.check.table,
            None if r.observed is None else float(r.observed),
            float(r.check.threshold),
            r.check.comparator,
            r.passed,
            r.check.severity,
            r.details,
            now,
        )
        for r in results
    ]
    return spark.createDataFrame(rows, DQ_RESULTS)


def run_job(
    spark: SparkSession,
    *,
    day: str,
    data_root: str,
    bbox: BBox,
    run_id: str,
    checks: list[Check] | None = None,
) -> dict[str, Any]:
    started = time.time()
    results = evaluate(measure(spark, data_root, day, bbox), checks or CHECKS)
    out = jobs.path(data_root, jobs.DQ_RESULTS)
    jobs.write_partition(
        spark,
        results_frame(spark, results, run_id),
        out,
        {"dt": day},
        ["target_table", "check_name"],
    )
    for r in results:
        if not r.passed:
            print(
                f"adsb-job {JOB}: {r.check.severity.upper()} {r.check.key} observed={r.observed} "
                f"expected {r.check.comparator} {r.check.threshold} ({r.details})",
                flush=True,
            )
    errors = failed_errors(results)
    counts = {
        "dt": day,
        "run_id": run_id,
        "checks": len(results),
        "passed": sum(r.passed for r in results),
        "failed_error": len(errors),
        "failed_warn": sum(not r.passed for r in results) - len(errors),
        "output": f"{out}/dt={day}",
        "seconds": round(time.time() - started, 1),
    }
    jobs.report(JOB, **counts)
    if errors:
        jobs.fail(
            JOB, f"{len(errors)} error check(s) failed: " + ", ".join(r.check.key for r in errors)
        )
    return counts


def parse_threshold(text: str) -> tuple[str, float]:
    key, _, value = text.partition("=")
    return key.strip(), float(value)


def main(argv: list[str] | None = None) -> int:
    parser = jobs.base_parser("data-quality checks of one day -> dq_results")
    parser.add_argument("--run-id", default=f"manual-{int(time.time() * 1000)}")
    parser.add_argument(
        "--bbox", default=os.environ.get("REGION_BBOX"), help="default $REGION_BBOX"
    )
    parser.add_argument(
        "--threshold",
        action="append",
        default=[],
        type=parse_threshold,
        help="<table>.<check>=<value>",
    )
    args = parser.parse_args(argv)
    if not args.bbox:
        parser.error("--bbox (or REGION_BBOX) is required")
    checks = with_thresholds(CHECKS, dict(args.threshold))
    spark = jobs.spark_session(f"adsb-{JOB}-{args.dt}")
    run_job(
        spark,
        day=args.dt,
        data_root=args.data_root,
        bbox=BBox.parse(args.bbox),
        run_id=args.run_id,
        checks=checks,
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
