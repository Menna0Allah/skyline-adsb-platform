"""Spark job ``clean_positions``: one day of deduplicated positions (ADR-0010, ADR-0014).

    spark-submit … clean_positions.py --dt 2026-12-13

Inputs for day D (UTC date of ``event_ts``):

- official rows: ``raw/official`` partitions dt = D-1, D, D+1 of **every** instance (a row near
  midnight can sit in the neighbouring archive day), filtered to ``event_ts`` on day D;
- live rows: ``raw/live`` partition dt = D with ``source`` = ``live`` or ``receiver``. Replayed rows
  (``source = replay``) are **left out**: they are copies of the official archive with a shifted
  clock and would count every flight twice (ADR-0014).

Dedupe, the same two rules as the realtime job (ADR-0010):

1. **exact**: one row per ``(hex, event_id)``. Which copy is kept: official before live, and
   among official instances prod-0, then staging-0, then mlatonly-0, then any other.
2. **near-duplicate**: per aircraft in ``event_ts`` order, a row with **exactly** the same lat/lon
   as the last *kept* row and ``event_ts`` at most 2,000 ms later is dropped. As in Flink's
   ``DedupeRule``, the comparison is with the last kept row, so in a chain of copies 0 s, 1.5 s,
   3 s at the same spot the 3 s row is kept (3 s after the last kept one).

Output: ``clean/positions/dt=D`` (table ``adsb.clean_positions``), column ``origin`` = official |
live. Re-running a day overwrites only that partition. Counts in/out per rule are printed.
"""

from __future__ import annotations

import time
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from batch.common import jobs
from batch.common.schemas import CLEAN_COLUMNS, POSITION_COLUMNS, RAW_LIVE_READ, RAW_OFFICIAL_READ

JOB = "clean_positions"
NEAR_DUPLICATE_MS = 2_000  # ADR-0010, same as the realtime job's --near-duplicate-ms
LIVE_SOURCES = ("live", "receiver")
# Lower = preferred when two rows have the same event_id (rule 1).
INSTANCE_PRIORITY = {"prod-0": 0, "staging-0": 1, "mlatonly-0": 2}
OTHER_INSTANCE_PRIORITY = 5
LIVE_PRIORITY = 9


def read_parquet(spark: SparkSession, path: str, schema) -> DataFrame:
    """Parquet with partition folders, or an empty frame when the folder has no files yet."""
    try:
        return spark.read.schema(schema).parquet(path)
    except Exception as exc:
        if "PATH_NOT_FOUND" in str(exc) or "Path does not exist" in str(exc):
            return spark.createDataFrame([], schema)
        raise


def day_filter(day: str) -> Column:
    """``event_ts`` (epoch ms) falls on ``day`` (UTC; the session time zone is UTC)."""
    return F.to_date(F.timestamp_millis(F.col("event_ts"))) == F.lit(day).cast("date")


def official_rows(spark: SparkSession, data_root: str, day: str) -> DataFrame:
    df = read_parquet(spark, jobs.path(data_root, jobs.RAW_OFFICIAL), RAW_OFFICIAL_READ)
    priority = F.lit(OTHER_INSTANCE_PRIORITY)
    for instance, value in INSTANCE_PRIORITY.items():
        priority = F.when(F.col("instance") == instance, F.lit(value)).otherwise(priority)
    return (
        df.where(F.col("dt").isin(jobs.neighbour_days(day)))
        .where(day_filter(day))
        .select(*POSITION_COLUMNS, F.lit("official").alias("origin"), priority.alias("priority"))
    )


def live_rows(spark: SparkSession, data_root: str, day: str) -> DataFrame:
    df = read_parquet(spark, jobs.path(data_root, jobs.RAW_LIVE), RAW_LIVE_READ)
    return (
        df.where(F.col("dt") == day)
        .where(F.col("source").isin(*LIVE_SOURCES))
        .where(day_filter(day))
        .select(
            *POSITION_COLUMNS, F.lit("live").alias("origin"), F.lit(LIVE_PRIORITY).alias("priority")
        )
    )


def dedupe_exact(df: DataFrame) -> DataFrame:
    """Rule 1: one row per (hex, event_id), the most preferred copy."""
    w = Window.partitionBy("hex", "event_id").orderBy("priority", "origin")
    return df.withColumn("_n", F.row_number().over(w)).where("_n = 1").drop("_n")


def dedupe_near(df: DataFrame, window_ms: int = NEAR_DUPLICATE_MS) -> DataFrame:
    """Rule 2: drop rows at the same lat/lon within ``window_ms`` of the last kept row.

    1. Order each aircraft's rows by time and cut them into *runs*: consecutive rows at exactly
       the same lat/lon. The first row of a run is always kept (the last kept row before it is
       at another position).
    2. Inside a run, walk the times in order and keep a row only if it is more than
       ``window_ms`` after the last kept one (``aggregate`` = a fold over the sorted array).
    """
    order = Window.partitionBy("hex").orderBy("event_ts", "priority", "event_id")
    same_spot = (F.col("lat") == F.lag("lat").over(order)) & (
        F.col("lon") == F.lag("lon").over(order)
    )
    runs = df.withColumn("_new_run", F.when(same_spot, 0).otherwise(1)).withColumn(
        "_run", F.sum("_new_run").over(order.rowsBetween(Window.unboundedPreceding, 0))
    )
    kept_ids = (
        runs.groupBy("hex", "_run")
        .agg(F.array_sort(F.collect_list(F.struct("event_ts", "priority", "event_id"))).alias("r"))
        .select(
            "hex",
            F.explode(F.expr(f"""aggregate(
                          slice(r, 2, size(r)),
                          named_struct('ids', array(r[0].event_id), 'last', r[0].event_ts),
                          (acc, x) -> IF(x.event_ts - acc.last <= {int(window_ms)},
                                         acc,
                                         named_struct('ids', concat(acc.ids, array(x.event_id)),
                                                      'last', x.event_ts)),
                          acc -> acc.ids)""")).alias("event_id"),
        )
    )
    return df.join(kept_ids, ["hex", "event_id"], "left_semi")


def build(spark: SparkSession, data_root: str, day: str) -> tuple[DataFrame, dict[str, Any]]:
    """The clean rows of ``day`` (persisted) and the counts of every step."""
    official = official_rows(spark, data_root, day)
    live = live_rows(spark, data_root, day)
    union = official.unionByName(live).persist(StorageLevel.MEMORY_AND_DISK)
    in_official = union.where(F.col("origin") == "official").count()
    in_live = union.count() - in_official

    exact = dedupe_exact(union).persist(StorageLevel.MEMORY_AND_DISK)
    after_exact = exact.count()
    clean = dedupe_near(exact).select(*CLEAN_COLUMNS).persist(StorageLevel.MEMORY_AND_DISK)
    kept = clean.count()
    union.unpersist()
    exact.unpersist()

    by_origin = {r["origin"]: r["count"] for r in clean.groupBy("origin").count().collect()}
    counts = {
        "dt": day,
        "in_official": in_official,
        "in_live": in_live,
        "dropped_exact": in_official + in_live - after_exact,
        "dropped_near": after_exact - kept,
        "kept": kept,
        "kept_official": by_origin.get("official", 0),
        "kept_live": by_origin.get("live", 0),
        "aircraft": clean.select("hex").distinct().count(),
    }
    return clean, counts


def run_job(spark: SparkSession, *, day: str, data_root: str) -> dict[str, Any]:
    started = time.time()
    clean, counts = build(spark, data_root, day)
    out = jobs.path(data_root, jobs.CLEAN_POSITIONS)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    (
        clean.withColumn("dt", F.lit(day))
        .coalesce(1)
        .sortWithinPartitions("hex", "event_ts")
        .write.mode("overwrite")
        .partitionBy("dt")
        .parquet(out)
    )
    clean.unpersist()
    counts["output"] = f"{out}/dt={day}"
    counts["seconds"] = round(time.time() - started, 1)
    return counts


def main(argv: list[str] | None = None) -> int:
    args = jobs.base_parser("official + live positions -> deduplicated clean_positions").parse_args(
        argv
    )
    spark = jobs.spark_session(f"adsb-{JOB}-{args.dt}")
    jobs.report(JOB, **run_job(spark, day=args.dt, data_root=args.data_root))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
