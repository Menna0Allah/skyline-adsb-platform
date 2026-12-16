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
