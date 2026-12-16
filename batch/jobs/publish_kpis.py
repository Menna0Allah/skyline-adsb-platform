"""Spark job ``publish_kpis``: one day of ``adsb.daily_kpis`` → InfluxDB bucket ``adsb_daily``.

    spark-submit … publish_kpis.py --dt 2026-12-13

Measurement ``daily_kpis``, tags ``metric`` + ``dimension``, field ``value``, time = 00:00 UTC of
the day (ARCHITECTURE §3.8, DATA_CONTRACTS §11.3). A day has a few hundred rows, so the driver
sends them itself over InfluxDB's HTTP API (standard library only: the cluster's Python has no
InfluxDB client).

Idempotent: the day's ``daily_kpis`` points are **deleted first**, then written again. A plain
re-write would overwrite equal keys but leave behind a key that dropped out (an airline that left
the top 20). Settings come from the environment: ``INFLUXDB_URL``, ``INFLUXDB_ORG``,
``INFLUXDB_BUCKET_DAILY`` and ``INFLUXDB_TOKEN`` (write ``adsb_daily``; never printed). In YARN
cluster mode they reach the driver as ``spark.yarn.appMasterEnv.*`` (``spark-job.sh``,
``adsb_lib.spark``).
"""

from __future__ import annotations

import json
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from batch.common import jobs
from batch.common.schemas import DAILY_KPIS

JOB = "publish_kpis"
MEASUREMENT = "daily_kpis"
BATCH_LINES = 5000
RETRIES = 3
TIMEOUT_S = 30


class InfluxError(RuntimeError):
    """A request InfluxDB refused or that failed after the retries."""


@dataclass(frozen=True)
class InfluxTarget:
    url: str
    org: str
    bucket: str
    token: str

    @classmethod
    def from_env(cls) -> InfluxTarget:
        missing = [
            k
            for k in ("INFLUXDB_URL", "INFLUXDB_ORG", "INFLUXDB_BUCKET_DAILY", "INFLUXDB_TOKEN")
            if not os.environ.get(k)
        ]
        if missing:
            jobs.fail(JOB, f"missing environment: {', '.join(missing)}")
        return cls(
            os.environ["INFLUXDB_URL"],
            os.environ["INFLUXDB_ORG"],
            os.environ["INFLUXDB_BUCKET_DAILY"],
            os.environ["INFLUXDB_TOKEN"],
        )

    def __repr__(self) -> str:  # never show the token
        return f"InfluxTarget(url={self.url!r}, org={self.org!r}, bucket={self.bucket!r})"


def escape_tag(value: str) -> str:
    """Line-protocol tag key/value escaping: comma, equals sign and space get a backslash."""
    return value.replace("\\", "\\\\").replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ")


def to_line(metric: str, dimension: str, value: float, ts_ms: int) -> str:
    tags = f"metric={escape_tag(metric)},dimension={escape_tag(dimension or 'none')}"
    return f"{MEASUREMENT},{tags} value={float(value)!r} {ts_ms}"


def day_range(day: str) -> tuple[str, str]:
    """First and last nanosecond of ``day`` (UTC), RFC 3339 (InfluxDB deletes both ends)."""
    d = date.fromisoformat(day).isoformat()
    return f"{d}T00:00:00Z", f"{d}T23:59:59.999999999Z"


def _request(target: InfluxTarget, path: str, body: bytes, content_type: str) -> None:
    query = urllib.parse.urlencode({"org": target.org, "bucket": target.bucket, "precision": "ms"})
    req = urllib.request.Request(
        f"{target.url.rstrip('/')}{path}?{query}",
        data=body,
        method="POST",
        headers={"Authorization": f"Token {target.token}", "Content-Type": content_type},
    )
    for attempt in range(1, RETRIES + 1):
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT_S) as resp:
                resp.read()
                return
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:300]
            if exc.code < 500 and exc.code != 429:  # our mistake: retrying will not help
                raise InfluxError(f"{path}: HTTP {exc.code} {detail}") from exc
            error = f"HTTP {exc.code} {detail}"
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            error = str(exc)
        if attempt == RETRIES:
            raise InfluxError(f"{path}: failed after {RETRIES} attempts: {error}")
        time.sleep(2**attempt)


def delete_day(target: InfluxTarget, day: str) -> None:
    start, stop = day_range(day)
    body = {
        "start": start,
        "stop": stop,
        "predicate": f'_measurement="{MEASUREMENT}"',
    }
    _request(target, "/api/v2/delete", json.dumps(body).encode(), "application/json")


def write_lines(target: InfluxTarget, lines: list[str]) -> int:
    for i in range(0, len(lines), BATCH_LINES):
        body = "\n".join(lines[i : i + BATCH_LINES]).encode()
        _request(target, "/api/v2/write", body, "text/plain; charset=utf-8")
    return len(lines)


def day_lines(spark: SparkSession, data_root: str, day: str) -> list[str]:
    schema = StructType([*DAILY_KPIS.fields, StructField("dt", StringType())])
    df = jobs.read_parquet(spark, jobs.path(data_root, jobs.DAILY_KPIS), schema)
    rows = df.where(F.col("dt") == day).select("metric", "dimension", "value").collect()
    ts = jobs.day_start_ms(day)
    return [
        to_line(r["metric"], r["dimension"], r["value"], ts)
        for r in sorted(rows, key=lambda r: (r["metric"], r["dimension"] or ""))
        if r["value"] is not None and math.isfinite(r["value"])
    ]


def run_job(
    spark: SparkSession, *, day: str, data_root: str, target: InfluxTarget
) -> dict[str, Any]:
    started = time.time()
    lines = day_lines(spark, data_root, day)
    if not lines:
        jobs.fail(JOB, f"no daily_kpis rows for {day}: run daily_kpis first")
    try:
        delete_day(target, day)
        written = write_lines(target, lines)
    except InfluxError as exc:
        jobs.fail(JOB, str(exc))
    return {
        "dt": day,
        "points": written,
        "bucket": target.bucket,
        "measurement": MEASUREMENT,
        "seconds": round(time.time() - started, 1),
    }


def main(argv: list[str] | None = None) -> int:
    args = jobs.base_parser("daily_kpis -> InfluxDB adsb_daily").parse_args(argv)
    target = InfluxTarget.from_env()
    spark = jobs.spark_session(f"adsb-{JOB}-{args.dt}")
    jobs.report(JOB, **run_job(spark, day=args.dt, data_root=args.data_root, target=target))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
