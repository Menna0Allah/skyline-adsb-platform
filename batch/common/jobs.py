"""Plumbing every batch job shares: arguments, paths, Spark session, count reporting.

Every job takes ``--dt YYYY-MM-DD`` and overwrites only that day's partition(s), so running it
again for the same day gives the same result (CLAUDE.md §6, idempotent jobs).
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, date, datetime, timedelta
from typing import Any, NoReturn

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

DEFAULT_DATA_ROOT = "hdfs://namenode:8020/data"

# Folders under the data root (ARCHITECTURE §3.6, DATA_CONTRACTS §11)
RAW_LIVE = "raw/live"
RAW_LIVE_INVALID = "raw/live_invalid"
COMPACTION_STAGE = "raw/_compaction"  # outside every table's folder: Hive never reads it
RAW_OFFICIAL = "raw/official"
CLEAN_POSITIONS = "clean/positions"
FLIGHTS = "curated/flights"
DAILY_KPIS = "curated/daily_kpis"
RECONCILE = "curated/reconcile"
DQ_RESULTS = "quality/results"
AIRPORTS_CSV = "reference/ourairports/airports.csv"

# Display time zone of the dashboards (CLAUDE.md §6); stored times stay UTC.
LOCAL_TZ = "Africa/Cairo"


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


def day_start_ms(day: str) -> int:
    """00:00 UTC of ``day`` in epoch ms."""
    d = date.fromisoformat(day)
    return int(datetime(d.year, d.month, d.day, tzinfo=UTC).timestamp() * 1000)


def write_partition(
    spark: SparkSession,
    df: DataFrame,
    out: str,
    partition: dict[str, str],
    sort_by: list[str],
) -> None:
    """Replace exactly one partition (e.g. ``{"dt": day}``) of the Parquet table at ``out``.

    One sorted file. Spark's dynamic overwrite replaces only the partition present in the data, so
    an **empty** result would leave an old partition behind: then the folder is deleted instead,
    so a re-run always ends with what this run computed.
    """
    folder = out.rstrip("/") + "/" + "/".join(f"{k}={v}" for k, v in partition.items())
    if df.isEmpty():
        delete_path(spark, folder)
        return
    for key, value in partition.items():
        df = df.withColumn(key, F.lit(value))
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    (
        df.coalesce(1)
        .sortWithinPartitions(*sort_by)
        .write.mode("overwrite")
        .partitionBy(*partition)
        .parquet(out)
    )


class HadoopFs:
    """The few Hadoop FileSystem calls the jobs need (HDFS on the cluster, file:// in tests)."""

    def __init__(self, spark: SparkSession, any_path: str) -> None:
        self._jvm = spark.sparkContext._jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()
        self._fs = self._path(any_path).getFileSystem(conf)

    def _path(self, path_: str) -> Any:
        return self._jvm.org.apache.hadoop.fs.Path(path_)

    def exists(self, path_: str) -> bool:
        return bool(self._fs.exists(self._path(path_)))

    def delete(self, path_: str) -> bool:
        """Delete a file or folder (recursively); False if it was absent."""
        p = self._path(path_)
        return bool(self._fs.exists(p) and self._fs.delete(p, True))

    def mkdirs(self, path_: str) -> None:
        self._fs.mkdirs(self._path(path_))

    def rename(self, src: str, dst: str) -> None:
        """Move ``src`` to ``dst`` (atomic on HDFS); the parent of ``dst`` is created first."""
        target = self._path(dst)
        self._fs.mkdirs(target.getParent())
        if not self._fs.rename(self._path(src), target):
            raise OSError(f"rename failed: {src} -> {dst}")

    def list(self, folder: str) -> list[tuple[str, bool, int]]:
        """(name, is_dir, bytes) of every entry in ``folder``; [] if it does not exist."""
        p = self._path(folder)
        if not self._fs.exists(p):
            return []
        return [
            (s.getPath().getName(), bool(s.isDirectory()), int(s.getLen()))
            for s in self._fs.listStatus(p)
        ]


def delete_path(spark: SparkSession, path: str) -> bool:
    """Delete a file or folder (recursively) through Hadoop's FileSystem; False if it was absent."""
    return HadoopFs(spark, path).delete(path)


def read_parquet(spark: SparkSession, path_: str, schema: StructType) -> DataFrame:
    """Parquet with partition folders, or an empty frame when the folder has no data yet."""
    try:
        return spark.read.schema(schema).parquet(path_)
    except AnalysisException as exc:
        if "PATH_NOT_FOUND" in str(exc) or "Path does not exist" in str(exc):
            return spark.createDataFrame([], schema)
        raise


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
