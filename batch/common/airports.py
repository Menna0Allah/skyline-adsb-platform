"""Nearest airport within 15 km for Spark: the rule of Flink job 1's enrichment (DATA_CONTRACTS §6).

Airports = OurAirports ``large_airport`` + ``medium_airport`` (``hdfs:///data/reference/…/airports.csv``,
``make reference-hdfs``). Code = ``icao_code``, else a 4-character ``gps_code``, else ``ident``.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

AIRPORT_TYPES = ("large_airport", "medium_airport")
AIRPORT_RADIUS_KM = 15.0
EARTH_RADIUS_KM = 6371.0088
# A box around each point that surely contains the 15 km circle (1° lat ≈ 111 km; lon shrinks
# with latitude: at 60° 15 km ≈ 0.27°). Points outside it are skipped before the haversine.
BOX_LAT_DEG = 0.15
BOX_LON_DEG = 0.30


def load_airports(spark: SparkSession, csv_path: str) -> DataFrame:
    """``airport_code``, ``airport_lat``, ``airport_lon`` of the large and medium airports."""
    raw = spark.read.option("header", True).option("escape", '"').csv(csv_path)
    gps4 = F.when(F.length(F.trim("gps_code")) == 4, F.trim("gps_code"))
    code = F.coalesce(F.nullif(F.trim("icao_code"), F.lit("")), gps4, F.col("ident"))
    return (
        raw.where(F.col("type").isin(*AIRPORT_TYPES))
        .select(
            code.alias("airport_code"),
            F.col("latitude_deg").cast("double").alias("airport_lat"),
            F.col("longitude_deg").cast("double").alias("airport_lon"),
        )
        .where("airport_lat IS NOT NULL AND airport_lon IS NOT NULL")
    )


def haversine_km(lat1: Column, lon1: Column, lat2: Column, lon2: Column) -> Column:
    """Great-circle distance in km."""
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = (
        F.sin(dlat / 2) ** 2
        + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    )
    return 2 * EARTH_RADIUS_KM * F.asin(F.sqrt(a))


def nearest_airport(
    points: DataFrame, airports: DataFrame, key: list[str], lat: str, lon: str, out: str
) -> DataFrame:
    """``key`` columns + ``out`` = code of the nearest airport within 15 km of (lat, lon), or NULL.

    ``points`` has one row per key. The airport list is small (a few thousand rows), so it is
    broadcast and joined with a box condition first.
    """
    a = F.broadcast(airports)
    near = points.join(
        a,
        (F.abs(F.col(lat) - F.col("airport_lat")) <= BOX_LAT_DEG)
        & (F.abs(F.col(lon) - F.col("airport_lon")) <= BOX_LON_DEG),
        "inner",
    ).withColumn(
        "_km", haversine_km(F.col(lat), F.col(lon), F.col("airport_lat"), F.col("airport_lon"))
    )
    best = Window.partitionBy(*key).orderBy("_km", "airport_code")
    chosen = (
        near.where(F.col("_km") <= AIRPORT_RADIUS_KM)
        .withColumn("_n", F.row_number().over(best))
        .where("_n = 1")
        .select(*key, F.col("airport_code").alias(out))
    )
    return points.select(*key).join(chosen, key, "left")
