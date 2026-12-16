"""Spark job ``daily_kpis``: the numbers of one day, in long format (table ``adsb.daily_kpis``).

    spark-submit … daily_kpis.py --dt 2026-12-13

One row per (metric, dimension) with a ``value``: the same shape as InfluxDB ``adsb_daily`` /
``daily_kpis`` (ARCHITECTURE §3.8), so ``publish_kpis`` copies the rows as they are. Inputs:
``flights/dt=D``, ``clean_positions/dt=D`` and, when it exists, ``reconcile/dt=D`` (so ``reconcile``
runs first). Metrics (DATA_CONTRACTS §11.2):

- ``flights_total`` / ``aircraft_total`` / ``positions_total`` / ``avg_flight_duration_min`` /
  ``military_flights`` / ``emergency_flights``: dimension ``all``;
- ``departures`` / ``arrivals``: dimension = origin / destination airport ICAO;
- ``top_route`` (``HECA-OMDB``), ``flights_by_airline`` (ICAO prefix), ``flights_by_aircraft_type``:
  top 20 each;
- ``flights_by_hour``: ``00`` … ``23``, start hour in **Africa/Cairo** time, all 24 hours;
- ``coverage_pct`` / ``window_coverage_pct``: dimension ``live`` | ``replay``, from ``reconcile``.
"""

from __future__ import annotations

import time
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from batch.common import jobs
from batch.common.schemas import CLEAN, DAILY_KPIS, FLIGHTS, RECONCILE

JOB = "daily_kpis"
TOP_N = 20
# Metrics with dimension "all" (the data-quality job checks that each one exists)
TOTALS = (
    "flights_total",
    "aircraft_total",
    "positions_total",
    "avg_flight_duration_min",
    "military_flights",
    "emergency_flights",
)
ALL = "all"


def _with_dt(schema: StructType) -> StructType:
    return StructType([*schema.fields, StructField("dt", StringType())])


def _day(
    spark: SparkSession, data_root: str, folder: str, schema: StructType, day: str
) -> DataFrame:
    df = jobs.read_parquet(spark, jobs.path(data_root, folder), _with_dt(schema))
    return df.where(F.col("dt") == day).drop("dt")


def _grouped(flights: DataFrame, metric: str, dim: Any, top: int | None = None) -> DataFrame:
    counted = flights.where(dim.isNotNull()).groupBy(dim.alias("dimension")).count()
    if top:
        counted = counted.orderBy(F.desc("count"), "dimension").limit(top)
    return counted.select(
        F.lit(metric).alias("metric"), "dimension", F.col("count").cast("double").alias("value")
    )


def kpis(flights: DataFrame, positions: DataFrame, reconcile: DataFrame) -> DataFrame:
    """Every KPI row of the day (without ``computed_at``)."""
    totals = flights.agg(
        F.count(F.lit(1)).alias("flights_total"),
        F.avg(F.col("duration_s") / 60).alias("avg_flight_duration_min"),
        F.sum(F.col("is_military").cast("int")).alias("military_flights"),
        F.sum(F.col("had_emergency").cast("int")).alias("emergency_flights"),
    ).join(
        positions.agg(
            F.count(F.lit(1)).alias("positions_total"),
            F.countDistinct("hex").alias("aircraft_total"),
        )
    )
    stacked = totals.select(
        F.explode(
            F.array(
                *[
                    F.struct(F.lit(n).alias("metric"), F.col(n).cast("double").alias("value"))
                    for n in TOTALS
                ]
            )
        ).alias("kv")
    ).select(
        F.col("kv.metric").alias("metric"),
        F.lit(ALL).alias("dimension"),
        F.coalesce(F.col("kv.value"), F.lit(0.0)).alias("value"),
    )

    route = F.when(
        F.col("origin_icao").isNotNull() & F.col("destination_icao").isNotNull(),
        F.concat_ws("-", "origin_icao", "destination_icao"),
    )
    local_hour = F.date_format(
        F.from_utc_timestamp(F.timestamp_millis("start_ts"), jobs.LOCAL_TZ), "HH"
    )
    hours = flights.sparkSession.createDataFrame([(f"{h:02d}",) for h in range(24)], ["dimension"])
    by_hour = hours.join(
        flights.groupBy(local_hour.alias("dimension")).count(), "dimension", "left"
    ).select(
        F.lit("flights_by_hour").alias("metric"),
        "dimension",
        F.coalesce(F.col("count"), F.lit(0)).cast("double").alias("value"),
    )
    coverage = (
        reconcile.select(
            F.explode(
                F.array(
                    F.struct(
                        F.lit("coverage_pct").alias("metric"), F.col("coverage_pct").alias("value")
                    ),
                    F.struct(
                        F.lit("window_coverage_pct").alias("metric"),
                        F.col("window_coverage_pct").alias("value"),
                    ),
                )
            ).alias("kv"),
            "source",
        )
        .select(
            F.col("kv.metric").alias("metric"),
            F.col("source").alias("dimension"),
            F.col("kv.value").cast("double").alias("value"),
        )
        .where("value IS NOT NULL")
    )

    parts = [
        stacked,
        _grouped(flights, "departures", F.col("origin_icao")),
        _grouped(flights, "arrivals", F.col("destination_icao")),
        _grouped(flights, "top_route", route, TOP_N),
        _grouped(flights, "flights_by_airline", F.col("airline_icao"), TOP_N),
        _grouped(flights, "flights_by_aircraft_type", F.col("aircraft_type"), TOP_N),
        by_hour,
        coverage,
    ]
    out = parts[0]
    for part in parts[1:]:
        out = out.unionByName(part)
    return out


def build(spark: SparkSession, data_root: str, day: str) -> DataFrame:
    flights = _day(spark, data_root, jobs.FLIGHTS, FLIGHTS, day)
    positions = _day(spark, data_root, jobs.CLEAN_POSITIONS, CLEAN, day)
    reconcile = _day(spark, data_root, jobs.RECONCILE, RECONCILE, day)
    if positions.isEmpty():
        jobs.fail(JOB, f"no clean_positions for {day}: run clean_positions and build_flights first")
    computed_at = int(time.time() * 1000)
    return (
        kpis(flights, positions, reconcile)
        .withColumn("computed_at", F.lit(computed_at))
        .select(*DAILY_KPIS.fieldNames())
    )


def run_job(spark: SparkSession, *, day: str, data_root: str) -> dict[str, Any]:
    started = time.time()
    df = build(spark, data_root, day).cache()
    rows = df.count()
    totals = {r["metric"]: r["value"] for r in df.where(F.col("dimension") == ALL).collect()}
    out = jobs.path(data_root, jobs.DAILY_KPIS)
    jobs.write_partition(spark, df, out, {"dt": day}, ["metric", "dimension"])
    df.unpersist()
    return {
        "dt": day,
        "rows": rows,
        **{k: round(v, 2) for k, v in sorted(totals.items())},
        "output": f"{out}/dt={day}",
        "seconds": round(time.time() - started, 1),
    }


def main(argv: list[str] | None = None) -> int:
    args = jobs.base_parser("flights + clean positions + reconcile -> daily_kpis").parse_args(argv)
    spark = jobs.spark_session(f"adsb-{JOB}-{args.dt}")
    jobs.report(JOB, **run_job(spark, day=args.dt, data_root=args.data_root))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
