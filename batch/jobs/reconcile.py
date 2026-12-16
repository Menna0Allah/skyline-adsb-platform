"""Spark job ``reconcile``: how much of the official archive did our own feed see? (ADR-0014)

    spark-submit … reconcile.py --dt 2026-12-13 [--live-dts 2026-12-16,2026-12-17]

Unit: distinct (hex, UTC minute) pairs on day D. Official pairs come from ``raw_official_positions``
(every instance, partitions D-1..D+1, ``event_ts`` on D). Two sources are compared with them:

- ``live``: ``raw_live_positions`` rows with ``source`` = live | receiver, minute of ``event_ts``;
- ``replay``: rows with ``source`` = replay, minute of ``source_event_ts`` (the original archive
  time; a replay runs days later, so ``event_ts`` and the ``dt`` folder are the replay's own time).

Because a replay can sit in any ``dt`` folder, all of ``raw/live`` is read unless ``--live-dts``
names the folders. Output: ``curated/reconcile/dt=D``, one row per source (always both). Besides the
whole-day coverage, ``window_coverage_pct`` counts only the *active* minutes: those in which the
source saw at least one aircraft. A replay run in several short sessions covers little of the day
but ~100 % of its active minutes; the gaps between sessions do not count as missed.
``window_start_ts`` / ``window_end_ts`` are the first and last active minute.
"""

from __future__ import annotations

import time
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from batch.common import jobs
from batch.common.schemas import RAW_LIVE_READ, RAW_OFFICIAL_READ, RECONCILE

JOB = "reconcile"
MINUTE_MS = 60_000
SOURCES = {"live": ("live", "receiver"), "replay": ("replay",)}


def _on_day(ts_col: str, day: str):
    return F.to_date(F.timestamp_millis(F.col(ts_col))) == F.lit(day).cast("date")


def official_pairs(spark: SparkSession, data_root: str, day: str) -> DataFrame:
    df = jobs.read_parquet(spark, jobs.path(data_root, jobs.RAW_OFFICIAL), RAW_OFFICIAL_READ)
    return (
        df.where(F.col("dt").isin(jobs.neighbour_days(day)))
        .where(_on_day("event_ts", day))
        .select("hex", (F.col("event_ts") / MINUTE_MS).cast("long").alias("minute"))
        .distinct()
    )


def source_pairs(
    spark: SparkSession, data_root: str, day: str, live_dts: list[str] | None
) -> dict[str, DataFrame]:
    df = jobs.read_parquet(spark, jobs.path(data_root, jobs.RAW_LIVE), RAW_LIVE_READ)
    if live_dts:
        df = df.where(F.col("dt").isin(live_dts))
    out = {}
    for name, values in SOURCES.items():
        ts = "source_event_ts" if name == "replay" else "event_ts"
        out[name] = (
            df.where(F.col("source").isin(*values))
            .where(F.col(ts).isNotNull() & _on_day(ts, day))
            .select("hex", (F.col(ts) / MINUTE_MS).cast("long").alias("minute"))
            .distinct()
        )
    return out


def compare(official: DataFrame, observed: DataFrame, source: str, computed_at: int) -> tuple:
    """One ``reconcile`` row (column order of ``RECONCILE``)."""
    observed = observed.cache()  # counted, joined and aggregated below
    n_official = official.count()
    n_observed = observed.count()
    matched = official.join(observed, ["hex", "minute"], "inner").count()
    lo, hi = observed.agg(F.min("minute"), F.max("minute")).first()
    if lo is None:
        window_official, window_pct, start, end = 0, None, None, None
    else:
        active = observed.select("minute").distinct()
        window_official = official.join(active, "minute", "left_semi").count()
        window_pct = round(100.0 * matched / window_official, 3) if window_official else None
        start, end = lo * MINUTE_MS, hi * MINUTE_MS
    pct = round(100.0 * matched / n_official, 3) if n_official else None
    observed.unpersist()
    return (
        source,
        n_official,
        n_observed,
        matched,
        n_observed - matched,
        pct,
        start,
        end,
        window_official,
        window_pct,
        computed_at,
    )


def build(
    spark: SparkSession, data_root: str, day: str, live_dts: list[str] | None = None
) -> DataFrame:
    official = official_pairs(spark, data_root, day).cache()
    if official.isEmpty():
        official.unpersist()
        jobs.fail(JOB, f"no official rows for {day}: run ingest_official first")
    computed_at = int(time.time() * 1000)
    rows = [
        compare(official, observed, name, computed_at)
        for name, observed in source_pairs(spark, data_root, day, live_dts).items()
    ]
    official.unpersist()
    return spark.createDataFrame(rows, RECONCILE)


def run_job(
    spark: SparkSession, *, day: str, data_root: str, live_dts: list[str] | None = None
) -> dict[str, Any]:
    started = time.time()
    df = build(spark, data_root, day, live_dts)
    out = jobs.path(data_root, jobs.RECONCILE)
    rows = {r["source"]: r.asDict() for r in df.collect()}
    jobs.write_partition(spark, df, out, {"dt": day}, ["source"])
    counts: dict[str, Any] = {
        "dt": day,
        "official_hex_minutes": rows["live"]["official_hex_minutes"],
    }
    for name, r in rows.items():
        counts[f"{name}_matched"] = r["matched_hex_minutes"]
        counts[f"{name}_coverage_pct"] = r["coverage_pct"]
        counts[f"{name}_window_coverage_pct"] = r["window_coverage_pct"]
    counts.update(output=f"{out}/dt={day}", seconds=round(time.time() - started, 1))
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = jobs.base_parser("coverage of live / replay vs the official archive")
    parser.add_argument(
        "--live-dts", help="comma-separated raw/live dt folders to read (default: all)"
    )
    args = parser.parse_args(argv)
    live_dts = [jobs.parse_day(d) for d in args.live_dts.split(",")] if args.live_dts else None
    spark = jobs.spark_session(f"adsb-{JOB}-{args.dt}")
    jobs.report(JOB, **run_job(spark, day=args.dt, data_root=args.data_root, live_dts=live_dts))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
