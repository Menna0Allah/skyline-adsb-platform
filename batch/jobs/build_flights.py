"""Spark job ``build_flights``: clean positions → one row per flight (table ``adsb.flights``).

    spark-submit … build_flights.py --dt 2026-12-13

A flight is a run of one aircraft's positions with no gap longer than **20 min**, the same rule as
the realtime job's HBase flights (ADR-0011), so both can be compared. Flights belong to the UTC day
of their first position (``dt`` = day of ``start_ts``).

Midnight: the job reads ``clean_positions`` of D-1, D and D+1. A flight that began on D-1 and goes
on after midnight is not counted again on D, and a flight of D that lands after midnight gets its
real end, once D+1 exists. The nightly DAG therefore also rebuilds D-1 (DATA_CONTRACTS §11.2).

Per flight: callsign / registration / type = the most frequent value (ties: the smallest);
airline = 3-letter ICAO prefix of a callsign like ``MSR123`` (registrations used as callsigns give
NULL, DATA_CONTRACTS §6); military = ``db_flags`` bit 1 on any row; emergency = squawk
7500/7600/7700 or an ``emergency`` other than ``none`` on any row. Origin = the nearest large or
medium airport within 15 km of the flight's **first** position, destination = the same for its
**last** position, each only when that position is *low* (on the ground or ≤ 3,000 ft), else NULL.
(Until 2026-12-17 the first / last low position *anywhere* in the flight was used: a departure that
left the region still climbing got its own climb-out as destination, e.g. 657 "LLBG-LLBG" style
flights above 10,000 ft on 2026-12-13.)
"""

from __future__ import annotations

import time
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from batch.common import airports, jobs
from batch.common.schemas import CLEAN, FLIGHTS_COLUMNS

JOB = "build_flights"
GAP_MS = 20 * 60 * 1000  # ADR-0011, same as the realtime FlightSessionizer
LOW_ALT_FT = 3000
EMERGENCY_SQUAWKS = ("7500", "7600", "7700")
CALLSIGN_AIRLINE_RE = r"^([A-Z]{3})[0-9]"

CLEAN_READ = StructType([*CLEAN.fields, StructField("dt", StringType())])


def clean_rows(spark: SparkSession, data_root: str, day: str) -> DataFrame:
    df = jobs.read_parquet(spark, jobs.path(data_root, jobs.CLEAN_POSITIONS), CLEAN_READ)
    return df.where(F.col("dt").isin(jobs.neighbour_days(day))).drop("dt")


def most_frequent(col: str) -> Column:
    """Most frequent non-null value; ties go to the smallest value (deterministic)."""
    return F.expr(f"mode({col}, true)")


def sessionize(positions: DataFrame) -> DataFrame:
    """Add ``flight_no`` per hex: +1 whenever the gap to the previous position is > 20 min."""
    order = Window.partitionBy("hex").orderBy("event_ts", "event_id")
    gap = F.col("event_ts") - F.lag("event_ts").over(order)
    new_flight = F.when(gap.isNull() | (gap > GAP_MS), 1).otherwise(0)
    return positions.withColumn("_new", new_flight).withColumn(
        "flight_no", F.sum("_new").over(order.rowsBetween(Window.unboundedPreceding, 0))
    )


def flight_rows(sessions: DataFrame, airport_list: DataFrame) -> DataFrame:
    """One row per (hex, flight_no) with every ``flights`` column."""
    key = ["hex", "flight_no"]
    is_low = F.coalesce(F.col("on_ground"), F.lit(False)) | (F.col("alt_baro_ft") <= LOW_ALT_FT)
    pos = F.struct("lat", "lon", F.coalesce(is_low, F.lit(False)).alias("low"))
    emergency_row = F.col("squawk").isin(*EMERGENCY_SQUAWKS) | (
        F.col("emergency").isNotNull() & (F.col("emergency") != "none")
    )
    base = (
        sessions.groupBy(*key)
        .agg(
            F.min("event_ts").alias("start_ts"),
            F.max("event_ts").alias("end_ts"),
            F.count(F.lit(1)).alias("positions"),
            F.max("alt_baro_ft").alias("max_alt_ft"),
            F.min_by(pos, "event_ts").alias("_first"),
            F.max_by(pos, "event_ts").alias("_last"),
            most_frequent("flight").alias("callsign"),
            most_frequent("registration").alias("registration"),
            most_frequent("aircraft_type").alias("aircraft_type"),
            F.max(F.coalesce((F.col("db_flags").bitwiseAND(1) == 1), F.lit(False))).alias(
                "is_military"
            ),
            F.max(F.coalesce(emergency_row, F.lit(False))).alias("had_emergency"),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )  # read again for the airport lookups below

    # Airports only where the flight starts / ends low: not from a climb-out or an approach
    # in the middle of a flight that was first seen, or last seen, at altitude.
    ends = base.select(
        *key,
        F.when(F.col("_first.low"), F.col("_first.lat")).alias("o_lat"),
        F.when(F.col("_first.low"), F.col("_first.lon")).alias("o_lon"),
        F.when(F.col("_last.low"), F.col("_last.lat")).alias("d_lat"),
        F.when(F.col("_last.low"), F.col("_last.lon")).alias("d_lon"),
    )
    origin = airports.nearest_airport(ends, airport_list, key, "o_lat", "o_lon", "origin_icao")
    destination = airports.nearest_airport(
        ends, airport_list, key, "d_lat", "d_lon", "destination_icao"
    )

    airline = F.regexp_extract(F.col("callsign"), CALLSIGN_AIRLINE_RE, 1)
    return (
        base.join(origin, key, "left")
        .join(destination, key, "left")
        .select(
            F.concat_ws("#", "hex", F.col("start_ts").cast("string")).alias("flight_key"),
            "hex",
            "callsign",
            "registration",
            "aircraft_type",
            F.when(airline != "", airline).alias("airline_icao"),
            "start_ts",
            "end_ts",
            ((F.col("end_ts") - F.col("start_ts")) / 1000).cast("long").alias("duration_s"),
            "positions",
            F.col("max_alt_ft").cast("int").alias("max_alt_ft"),
            F.col("_first.lat").alias("first_lat"),
            F.col("_first.lon").alias("first_lon"),
            F.col("_last.lat").alias("last_lat"),
            F.col("_last.lon").alias("last_lon"),
            "origin_icao",
            "destination_icao",
            "is_military",
            "had_emergency",
        )
    )


def build(spark: SparkSession, data_root: str, day: str, airports_csv: str) -> DataFrame:
    """The flights that start on ``day`` (UTC), in ``flights`` column order."""
    sessions = sessionize(clean_rows(spark, data_root, day))
    flights = flight_rows(sessions, airports.load_airports(spark, airports_csv))
    on_day = F.to_date(F.timestamp_millis("start_ts")) == F.lit(day).cast("date")
    return flights.where(on_day).select(*FLIGHTS_COLUMNS)


def run_job(spark: SparkSession, *, day: str, data_root: str, airports_csv: str) -> dict[str, Any]:
    started = time.time()
    flights = build(spark, data_root, day, airports_csv).persist(StorageLevel.MEMORY_AND_DISK)
    stats = flights.agg(
        F.count(F.lit(1)).alias("flights"),
        F.countDistinct("hex").alias("aircraft"),
        F.sum("positions").alias("positions"),
        F.count("origin_icao").alias("with_origin"),
        F.count("destination_icao").alias("with_destination"),
        F.sum(F.col("is_military").cast("int")).alias("military"),
        F.sum(F.col("had_emergency").cast("int")).alias("emergency"),
    ).first()
    out = jobs.path(data_root, jobs.FLIGHTS)
    jobs.write_partition(spark, flights, out, {"dt": day}, ["hex", "start_ts"])
    flights.unpersist()
    counts = {k: (v or 0) for k, v in stats.asDict().items()}
    counts.update(dt=day, output=f"{out}/dt={day}", seconds=round(time.time() - started, 1))
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = jobs.base_parser("clean_positions -> flights (20-min gap rule)")
    parser.add_argument("--airports", help="airports.csv (default <data-root>/reference/…)")
    args = parser.parse_args(argv)
    airports_csv = args.airports or jobs.path(args.data_root, jobs.AIRPORTS_CSV)
    spark = jobs.spark_session(f"adsb-{JOB}-{args.dt}")
    jobs.report(
        JOB, **run_job(spark, day=args.dt, data_root=args.data_root, airports_csv=airports_csv)
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
