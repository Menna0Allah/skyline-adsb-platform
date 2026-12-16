"""Spark job ``ingest_official``: one adsb.lol archive release → region rows on HDFS (ADR-0014).

    spark-submit … ingest_official.py --dt 2026-12-13 --instance prod-0

Reads the release tar (``v2026.12.13-planes-readsb-prod-0.tar`` or its ``.tar.aa/.ab`` parts) from
the archive folder mounted read-only into the nodemanager (``/data/archive``), keeps the trace rows
inside ``REGION_BBOX`` and writes them to ``<data-root>/raw/official/dt=<dt>/instance=<instance>/``
(table ``adsb.raw_official_positions``).

How the work is split: a tar can only be read from start to end, so it cannot be cut into byte
ranges like a text file. Instead ``--shards`` tasks (default 4 = 2 executors × 2 cores) each stream
the whole tar, but each one gunzips and parses only the traces whose ``crc32(hex) % shards`` is its
own number. Reading is cheap; parsing ~60,000 JSON traces is the slow part, and that runs in
parallel. Nothing is extracted to disk.

Rows are mapped by the replayer's own code (``ingestion.replayer.trace_mapping``), so official and
replayed rows have identical fields; here ``event_ts`` is the original position time and
``event_id`` is computed from it (DATA_CONTRACTS §3.2, §3.4).

Safety: a release with fewer than ``--min-traces`` trace files (e.g. the empty 2026-12-10
staging-0 release, DATA_CONTRACTS §2) fails the job and writes nothing. Re-running a day
overwrites only that ``dt``/``instance`` partition.
"""

from __future__ import annotations

import gzip
import json
import os
import re
import time
import zlib
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from batch.common import jobs
from batch.common.schemas import RAW_OFFICIAL
from ingestion.common.geo import BBox
from ingestion.common.ids import make_event_id
from ingestion.replayer.archive import MultiPartReader, find_release_parts, iter_trace_members
from ingestion.replayer.trace_mapping import has_row_in_bbox, iter_templates

JOB = "ingest_official"
DEFAULT_ARCHIVE_DIR = "/data/archive"
DEFAULT_SHARDS = 4
# A normal prod-0 day has ~60k trace files; fewer means a broken release (as in replay-prepare).
DEFAULT_MIN_TRACES = 1000
INSTANCE_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,31}$")
# The parsing runs in Python workers, outside the executor JVM: less heap, more overhead. Each
# executor container is 1.5 GiB (512m + 1024m), so the job takes ~4.3 GiB of the 6 GiB YARN pool and
# fits next to Flink job 2 (ADR-0014). YARN's pmem check kills a container that outgrows its size.
EXECUTOR_CONF = {"spark.executor.memory": "512m", "spark.executor.memoryOverhead": "1024m"}

Row = tuple[Any, ...]


@dataclass
class ShardStats:
    """What one shard saw; summed over shards with Spark accumulators."""

    traces: int = 0  # trace files belonging to this shard
    traces_in_region: int = 0  # ... with at least one position inside the bbox (= aircraft)
    rows: int = 0  # region rows written


def shard_of(hex_: str, shards: int) -> int:
    """Stable shard number of an aircraft (the same in every task and every run)."""
    return zlib.crc32(hex_.encode("ascii")) % shards


def template_to_row(template: dict[str, Any], ingest_ts: int) -> Row:
    """Replayer template → ``raw_official_positions`` row (column order of ``RAW_OFFICIAL``)."""
    event_ts = int(template["source_event_ts"])
    t = template
    return (
        make_event_id(t["hex"], event_ts, t["lat"], t["lon"]),
        t["hex"],
        t["flight"],
        t["registration"],
        t["aircraft_type"],
        t["category"],
        t["db_flags"],
        float(t["lat"]),
        float(t["lon"]),
        t["alt_baro_ft"],
        t["on_ground"],
        t["gs_kt"],
        t["track_deg"],
        t["baro_rate_fpm"],
        t["squawk"],
        t["emergency"],
        t["source_type"],
        event_ts,
        ingest_ts,
    )


def scan_shard(
    members: Iterable[tuple[str, bytes]],
    bbox: BBox,
    shard: int,
    shards: int,
    ingest_ts: int,
    stats: ShardStats,
) -> Iterator[Row]:
    """Rows of the traces that belong to ``shard``. Pure Python: unit-tested without Spark."""
    for hex_, payload in members:
        if shard_of(hex_, shards) != shard:
            continue
        stats.traces += 1
        raw = gzip.decompress(payload) if payload[:2] == b"\x1f\x8b" else payload
        doc = json.loads(raw)
        if not has_row_in_bbox(doc, bbox):
            continue
        stats.traces_in_region += 1
        for template in iter_templates(doc, bbox):
            stats.rows += 1
            yield template_to_row(template, ingest_ts)


def read_release(
    spark: SparkSession,
    parts: list[str],
    bbox: BBox,
    shards: int,
    ingest_ts: int,
) -> tuple[DataFrame, dict[str, Any]]:
    """DataFrame of the release's region rows + the accumulators that count while it is computed."""
    sc = spark.sparkContext
    acc = {name: sc.accumulator(0) for name in ("traces", "traces_in_region", "rows")}
    bbox_text = str(bbox)

    def run(shard_numbers: Iterator[int]) -> Iterator[Row]:
        box = BBox.parse(bbox_text)
        for shard in shard_numbers:
            stats = ShardStats()
            reader = MultiPartReader([Path(p) for p in parts])
            try:
                yield from scan_shard(
                    iter_trace_members(reader), box, shard, shards, ingest_ts, stats
                )
            finally:
                reader.close()
            acc["traces"].add(stats.traces)
            acc["traces_in_region"].add(stats.traces_in_region)
            acc["rows"].add(stats.rows)

    rdd = sc.parallelize(range(shards), shards).mapPartitions(run)
    return spark.createDataFrame(rdd, RAW_OFFICIAL), acc


def run_job(
    spark: SparkSession,
    *,
    day: str,
    instance: str,
    archive_dir: str,
    data_root: str,
    bbox: BBox,
    shards: int = DEFAULT_SHARDS,
    min_traces: int = DEFAULT_MIN_TRACES,
) -> dict[str, Any]:
    """Ingest one release; returns the counts. Raises ``SystemExit`` on a missing/broken release."""
    if not INSTANCE_RE.match(instance):
        jobs.fail(JOB, f"invalid --instance {instance!r}", code=2)
    try:
        parts = [str(p) for p in find_release_parts(Path(archive_dir), day, instance)]
    except FileNotFoundError as exc:
        jobs.fail(JOB, f"{exc} (download it first: RUNBOOK §3, Phase 6)", code=2)

    started = time.time()
    ingest_ts = int(started * 1000)
    df, acc = read_release(spark, parts, bbox, shards, ingest_ts)
    # Keep the rows: the count below fills the accumulators, the write then reuses the rows.
    df = df.persist(StorageLevel.MEMORY_AND_DISK)
    rows = df.count()
    traces = acc["traces"].value
    if traces < min_traces:
        df.unpersist()
        jobs.fail(
            JOB,
            f"release {day} {instance} has {traces} trace files (< {min_traces}): "
            "incomplete release, nothing written",
        )

    out = jobs.path(data_root, jobs.RAW_OFFICIAL)
    # Overwrite only the partition(s) present in the data: dt=<day>/instance=<instance>.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    (
        df.withColumn("dt", F.lit(day))
        .withColumn("instance", F.lit(instance))
        .coalesce(1)
        .sortWithinPartitions("hex", "event_ts")
        .write.mode("overwrite")
        .partitionBy("dt", "instance")
        .parquet(out)
    )
    counts = {
        "dt": day,
        "instance": instance,
        "parts": len(parts),
        "archive_bytes": sum(os.path.getsize(p) for p in parts),
        "traces": traces,
        "aircraft_in_region": acc["traces_in_region"].value,
        "rows": rows,
        "output": f"{out}/dt={day}/instance={instance}",
        "seconds": round(time.time() - started, 1),
    }
    df.unpersist()
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = jobs.base_parser("adsb.lol archive release -> raw_official_positions (region only)")
    parser.add_argument("--instance", required=True, help="release instance, e.g. prod-0")
    parser.add_argument("--archive-dir", default=DEFAULT_ARCHIVE_DIR)
    parser.add_argument(
        "--bbox",
        default=os.environ.get("REGION_BBOX"),
        help="min_lat,min_lon,max_lat,max_lon (default: $REGION_BBOX)",
    )
    parser.add_argument("--shards", type=int, default=DEFAULT_SHARDS)
    parser.add_argument("--min-traces", type=int, default=DEFAULT_MIN_TRACES)
    args = parser.parse_args(argv)
    if not args.bbox:
        parser.error("--bbox (or REGION_BBOX) is required")

    spark = jobs.spark_session(f"adsb-{JOB}-{args.dt}-{args.instance}", EXECUTOR_CONF)
    counts = run_job(
        spark,
        day=args.dt,
        instance=args.instance,
        archive_dir=args.archive_dir,
        data_root=args.data_root,
        bbox=BBox.parse(args.bbox),
        shards=args.shards,
        min_traces=args.min_traces,
    )
    jobs.report(JOB, **counts)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
