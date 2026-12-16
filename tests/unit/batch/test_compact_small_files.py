"""compact_small_files: ≤ 4 files per hour, same rows, safe skips, crash recovery."""

from __future__ import annotations

from pathlib import Path

import pytest
from batch_fixtures import DAY

from batch.common import jobs
from batch.jobs import compact_small_files as job

TODAY = "2026-12-16"


def write_hour(
    spark, root: Path, table: str, hour: str, files: int, rows_per_file: int = 50
) -> Path:
    folder = root / table / f"dt={DAY}" / f"hour={hour}"
    n = files * rows_per_file
    df = spark.range(n).selectExpr(
        "cast(id % 6 as int) as kafka_partition",
        "id as kafka_offset",
        "concat('h', cast(id % 7 as string)) as hex",
    )
    df.repartition(files).write.mode("overwrite").parquet(f"file://{folder}")
    for extra in folder.glob("_SUCCESS*"):
        extra.unlink()
    for extra in folder.glob(".part-*.crc"):
        extra.unlink()
    return folder


def data_files(folder: Path) -> list[str]:
    return sorted(p.name for p in folder.iterdir() if job.is_data_file(p.name))


def rows(spark, folder: Path) -> list[tuple]:
    df = spark.read.parquet(f"file://{folder}")
    return sorted((r.kafka_partition, r.kafka_offset, r.hex) for r in df.collect())


def test_compacts_only_what_needs_it(spark, tmp_path: Path) -> None:
    busy = write_hour(spark, tmp_path, "raw/live", "08", files=12)
    small = write_hour(spark, tmp_path, "raw/live", "09", files=3)
    open_hour = write_hour(spark, tmp_path, "raw/live", "10", files=6)
    (open_hour / ".part-abc-0-7.parquet.inprogress.123").write_bytes(b"x")
    invalid = write_hour(spark, tmp_path, "raw/live_invalid", "08", files=5)
    expected = {f: rows(spark, f) for f in (busy, small, open_hour, invalid)}
    small_files = data_files(small)

    counts = job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), today=TODAY)
    assert counts["hours"] == 4
    assert (counts["hours_compacted"], counts["hours_small"], counts["hours_in_progress"]) == (
        2,
        1,
        1,
    )
    assert counts["rows_rewritten"] == 12 * 50 + 5 * 50
    assert len(data_files(busy)) == 1 and len(data_files(invalid)) == 1  # tiny: one file each
    assert data_files(small) == small_files  # untouched
    assert len(data_files(open_hour)) == 6  # untouched while job 2 writes it
    for folder, before in expected.items():
        assert rows(spark, folder) == before
    assert not (tmp_path / "raw" / "_compaction" / "live" / f"dt={DAY}").exists()

    again = job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), today=TODAY)
    assert again.get("hours_compacted", 0) == 0 and again["hours_small"] == 3


def test_refuses_today(spark, tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        job.run_job(spark, day=TODAY, data_root=tmp_path.as_uri(), today=TODAY)


def test_crash_during_swap_is_finished_by_the_next_run(spark, tmp_path: Path, monkeypatch) -> None:
    busy = write_hour(spark, tmp_path, "raw/live", "08", files=8)
    expected = rows(spark, busy)
    real_rename = jobs.HadoopFs.rename
    calls = {"n": 0}

    def crash_after_three(self, src: str, dst: str) -> None:
        calls["n"] += 1
        if calls["n"] > 3:
            raise OSError("simulated crash")
        real_rename(self, src, dst)

    monkeypatch.setattr(jobs.HadoopFs, "rename", crash_after_three)
    with pytest.raises(OSError):
        job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), today=TODAY)
    assert len(data_files(busy)) == 5  # 3 of 8 originals already moved out

    monkeypatch.setattr(jobs.HadoopFs, "rename", real_rename)
    counts = job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), today=TODAY)
    assert counts["hours_recovered"] == 1
    assert len(data_files(busy)) == 1 and rows(spark, busy) == expected


def test_crash_before_commit_is_undone(spark, tmp_path: Path) -> None:
    busy = write_hour(spark, tmp_path, "raw/live", "08", files=6)
    expected = rows(spark, busy)
    stage = tmp_path / "raw" / "_compaction" / "live" / f"dt={DAY}" / "hour=08" / "new"
    spark.range(3).write.parquet(f"file://{stage}")  # half-written, no manifest
    counts = job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), today=TODAY)
    assert counts["hours_compacted"] == 1 and rows(spark, busy) == expected
