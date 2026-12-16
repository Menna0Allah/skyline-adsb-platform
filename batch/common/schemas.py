"""Spark schemas of the tables the batch jobs read and write (batch/sql, DATA_CONTRACTS §11).

Column names, order and types match the Hive DDL exactly, so Hive reads what Spark writes.
Partition columns (``dt``, ``hour``, ``instance``) are folder names, not file columns: they are
listed separately and added only where a reader needs them.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# The position fields every table shares, in DDL order (event v1 without bookkeeping fields).
POSITION_FIELDS: list[StructField] = [
    StructField("event_id", StringType()),
    StructField("hex", StringType()),
    StructField("flight", StringType()),
    StructField("registration", StringType()),
    StructField("aircraft_type", StringType()),
    StructField("category", StringType()),
    StructField("db_flags", IntegerType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("alt_baro_ft", IntegerType()),
    StructField("on_ground", BooleanType()),
    StructField("gs_kt", DoubleType()),
    StructField("track_deg", DoubleType()),
    StructField("baro_rate_fpm", IntegerType()),
    StructField("squawk", StringType()),
    StructField("emergency", StringType()),
    StructField("source_type", StringType()),
    StructField("event_ts", LongType()),
]
POSITION_COLUMNS: list[str] = [f.name for f in POSITION_FIELDS]

# adsb.raw_official_positions (12_raw_official_positions.sql): file columns.
RAW_OFFICIAL = StructType([*POSITION_FIELDS, StructField("ingest_ts", LongType())])
# ... and as read back with its partition folders.
RAW_OFFICIAL_READ = StructType(
    [*RAW_OFFICIAL.fields, StructField("dt", StringType()), StructField("instance", StringType())]
)

# adsb.raw_live_positions (10_raw_live_positions.sql, written by Flink job 2): the columns
# clean_positions needs, plus the partition folders. Parquet reads only these columns.
RAW_LIVE_READ = StructType(
    [
        *POSITION_FIELDS,
        StructField("source", StringType()),
        StructField("source_event_ts", LongType()),
        StructField("dt", StringType()),
        StructField("hour", StringType()),
    ]
)

# adsb.clean_positions (20_clean_positions.sql): file columns (+ partition dt when written).
CLEAN = StructType([*POSITION_FIELDS, StructField("origin", StringType())])
CLEAN_COLUMNS: list[str] = [f.name for f in CLEAN.fields]

# adsb.flights (30_flights.sql)
FLIGHTS = StructType(
    [
        StructField("flight_key", StringType()),
        StructField("hex", StringType()),
        StructField("callsign", StringType()),
        StructField("registration", StringType()),
        StructField("aircraft_type", StringType()),
        StructField("airline_icao", StringType()),
        StructField("start_ts", LongType()),
        StructField("end_ts", LongType()),
        StructField("duration_s", LongType()),
        StructField("positions", LongType()),
        StructField("max_alt_ft", IntegerType()),
        StructField("first_lat", DoubleType()),
        StructField("first_lon", DoubleType()),
        StructField("last_lat", DoubleType()),
        StructField("last_lon", DoubleType()),
        StructField("origin_icao", StringType()),
        StructField("destination_icao", StringType()),
        StructField("is_military", BooleanType()),
        StructField("had_emergency", BooleanType()),
    ]
)
FLIGHTS_COLUMNS: list[str] = FLIGHTS.fieldNames()

# adsb.reconcile (32_reconcile.sql)
RECONCILE = StructType(
    [
        StructField("source", StringType()),
        StructField("official_hex_minutes", LongType()),
        StructField("observed_hex_minutes", LongType()),
        StructField("matched_hex_minutes", LongType()),
        StructField("extra_hex_minutes", LongType()),
        StructField("coverage_pct", DoubleType()),
        StructField("window_start_ts", LongType()),
        StructField("window_end_ts", LongType()),
        StructField("window_official_hex_minutes", LongType()),
        StructField("window_coverage_pct", DoubleType()),
        StructField("computed_at", LongType()),
    ]
)

# adsb.daily_kpis (31_daily_kpis.sql)
DAILY_KPIS = StructType(
    [
        StructField("metric", StringType()),
        StructField("dimension", StringType()),
        StructField("value", DoubleType()),
        StructField("computed_at", LongType()),
    ]
)

# adsb.dq_results (40_dq_results.sql)
DQ_RESULTS = StructType(
    [
        StructField("run_id", StringType()),
        StructField("check_name", StringType()),
        StructField("target_table", StringType()),
        StructField("observed", DoubleType()),
        StructField("threshold", DoubleType()),
        StructField("comparator", StringType()),
        StructField("passed", BooleanType()),
        StructField("severity", StringType()),
        StructField("details", StringType()),
        StructField("checked_at", LongType()),
    ]
)
