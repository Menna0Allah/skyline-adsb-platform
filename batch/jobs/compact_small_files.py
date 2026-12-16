"""Spark job ``compact_small_files``: rewrite a closed day of job 2's hours into ≤ 4 files each.

    spark-submit … compact_small_files.py --dt 2026-12-15

Flink job 2 finishes a Parquet file per active hour on every checkpoint (~12 small files an hour,
DATA_CONTRACTS §10). For every ``dt=D/hour=HH`` of ``raw/live`` and ``raw/live_invalid`` with more
than 4 files, this job writes the same rows as 1–4 files (~128 MiB each), sorted by
(``kafka_partition``, ``kafka_offset``), and swaps them in. The Hive partition path does not change.

Safety, step by step (stage = ``raw/_compaction/<table>/dt=D/hour=HH/``):

1. write ``stage/new``, read it back: same row count, else stop;
2. write ``stage/manifest`` = the original file names. From here on the hour is *committed*;
3. move each original file into ``stage/old``, move each new file into the hour, delete the stage.

Only the listed originals are moved, so a file job 2 finishes meanwhile (a late event) stays. A
crash after step 2 is finished by the next run (roll forward); a crash before it is undone (the
stage is deleted). Skipped: hours with ≤ 4 files (a re-run does nothing), hours with an in-progress
file of job 2 (still being written, or an orphan: ``make archive-orphans``), and today or later
(job 2 still writes there).
"""

from __future__ import annotations

import math
import time
from collections import Counter
from datetime import UTC, date, datetime
from typing import Any

from pyspark.sql import SparkSession

from batch.common import jobs

JOB = "compact_small_files"
TABLES = (jobs.RAW_LIVE, jobs.RAW_LIVE_INVALID)
MAX_FILES = 4
TARGET_FILE_BYTES = 128 * 1024 * 1024
SORT_COLUMNS = ("kafka_partition", "kafka_offset")


def is_data_file(name: str) -> bool:
    return name.endswith(".parquet") and not name.startswith((".", "_"))


def is_in_progress(name: str) -> bool:
    return name.startswith(".") and ".inprogress" in name


class HourCompactor:
    def __init__(self, spark: SparkSession, data_root: str, fs: jobs.HadoopFs) -> None:
        self.spark = spark
        self.root = data_root.rstrip("/")
        self.fs = fs

    def stage(self, table: str, day: str, hour: str) -> str:
        name = table.split("/")[-1]
        return f"{self.root}/{jobs.COMPACTION_STAGE}/{name}/dt={day}/{hour}"

    def _manifest(self, stage: str) -> list[str] | None:
        if not self.fs.exists(f"{stage}/manifest"):
            return None
        return [r.value for r in self.spark.read.text(f"{stage}/manifest").collect()]

    def _swap(self, folder: str, stage: str, originals: list[str]) -> None:
        """Step 3; safe to repeat after a crash at any point of it."""
        for name in originals:
            if self.fs.exists(f"{folder}/{name}"):
                self.fs.rename(f"{folder}/{name}", f"{stage}/old/{name}")
        for name, is_dir, _ in self.fs.list(f"{stage}/new"):
            if not is_dir and is_data_file(name):
                self.fs.rename(f"{stage}/new/{name}", f"{folder}/{name}")
        self.fs.delete(stage)

    def recover(self, folder: str, stage: str) -> str | None:
        """Finish (or undo) what a crashed run left in the stage; returns what was done."""
        if not self.fs.exists(stage):
            return None
        originals = self._manifest(stage)
        if originals is None:
            self.fs.delete(stage)
            return "undone"
        self._swap(folder, stage, originals)
        return "finished"

    def compact(self, table: str, day: str, hour: str) -> tuple[str, int, int, int]:
        """(outcome, files before, files after, rows) for one hour folder."""
        folder = f"{self.root}/{table}/dt={day}/{hour}"
        stage = self.stage(table, day, hour)
        recovered = self.recover(folder, stage)
        entries = self.fs.list(folder)
        if any(is_in_progress(n) for n, _, _ in entries):
            return "in_progress", 0, 0, 0
        files = [(n, size) for n, is_dir, size in entries if not is_dir and is_data_file(n)]
        if len(files) <= MAX_FILES:
            return ("recovered" if recovered else "small"), len(files), len(files), 0

        total = sum(size for _, size in files)
        n_out = min(MAX_FILES, max(1, math.ceil(total / TARGET_FILE_BYTES)))
        df = self.spark.read.parquet(*[f"{folder}/{n}" for n, _ in files])
        rows = df.count()
        sort = [c for c in SORT_COLUMNS if c in df.columns]
        df.repartition(n_out).sortWithinPartitions(*sort).write.mode("overwrite").parquet(
            f"{stage}/new"
        )
        written = self.spark.read.parquet(f"{stage}/new").count()
        if written != rows:
            self.fs.delete(stage)
            raise RuntimeError(f"{folder}: wrote {written} rows, read {rows}: nothing changed")
        originals = [n for n, _ in files]
        self.spark.createDataFrame([(n,) for n in originals], "value string").coalesce(
            1
        ).write.text(f"{stage}/manifest")
        self._swap(folder, stage, originals)
        after = sum(1 for n, d, _ in self.fs.list(folder) if not d and is_data_file(n))
        return "compacted", len(files), after, rows


def run_job(
    spark: SparkSession, *, day: str, data_root: str, today: str | None = None
) -> dict[str, Any]:
    started = time.time()
    today = today or datetime.now(UTC).date().isoformat()
    if date.fromisoformat(day) >= date.fromisoformat(today):
        jobs.fail(JOB, f"{day} is not closed yet (today is {today} UTC): job 2 still writes it")
    fs = jobs.HadoopFs(spark, data_root)
    worker = HourCompactor(spark, data_root, fs)
    outcomes: Counter[str] = Counter()
    before = after = rows = 0
    for table in TABLES:
        day_folder = f"{data_root.rstrip('/')}/{table}/dt={day}"
        hours = sorted(
            n for n, is_dir, _ in fs.list(day_folder) if is_dir and n.startswith("hour=")
        )
        for hour in hours:
            outcome, b, a, r = worker.compact(table, day, hour)
            outcomes[outcome] += 1
            before, after, rows = before + b, after + a, rows + r
            if outcome != "small":
                print(
                    f"adsb-job {JOB}: {table}/dt={day}/{hour} {outcome} {b} -> {a} files",
                    flush=True,
                )
        day_stage = worker.stage(table, day, "").rstrip("/")
        if not fs.list(day_stage):  # every hour swapped in: drop the empty stage folder
            fs.delete(day_stage)
    return {
        "dt": day,
        "hours": sum(outcomes.values()),
        **{f"hours_{k}": v for k, v in sorted(outcomes.items())},
        "files_before": before,
        "files_after": after,
        "rows_rewritten": rows,
        "seconds": round(time.time() - started, 1),
    }


def main(argv: list[str] | None = None) -> int:
    args = jobs.base_parser("job 2's raw live hours -> <= 4 files each").parse_args(argv)
    spark = jobs.spark_session(f"adsb-{JOB}-{args.dt}")
    jobs.report(JOB, **run_job(spark, day=args.dt, data_root=args.data_root))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
