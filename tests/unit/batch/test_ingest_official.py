"""ingest_official: tar → region rows, split across shards, written as one dt/instance partition."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pytest
from batch_fixtures import DAY, REGION, trace_files, write_release

from batch.common.schemas import RAW_OFFICIAL
from batch.jobs import ingest_official as job
from ingestion.common.geo import BBox
from ingestion.replayer.archive import MultiPartReader, find_release_parts, iter_trace_members
from ingestion.replayer.trace_mapping import finalize, iter_templates

INGEST_TS = 1_797_200_000_000
CAIRO_BOX = BBox.parse("29.0,30.0,31.5,33.0")  # a smaller region inside REGION


def expected_rows(bbox: BBox = REGION) -> tuple[int, int, set[str]]:
    """(aircraft in region, rows, event_ids) straight from the replayer's mapping."""
    aircraft, ids = 0, set()
    rows = 0
    for path in trace_files():
        doc = json.loads(gzip.decompress(path.read_bytes()))
        templates = list(iter_templates(doc, bbox))
        aircraft += bool(templates)
        for t in templates:
            rows += 1
            ids.add(finalize(t, t["source_event_ts"], INGEST_TS)["event_id"])
    return aircraft, rows, ids


def scan(
    folder: Path, shard: int, shards: int, bbox: BBox = REGION
) -> tuple[list[tuple], job.ShardStats]:
    parts = find_release_parts(folder.parent, DAY, "prod-0")
    stats = job.ShardStats()
    reader = MultiPartReader(parts)
    try:
        rows = list(
            job.scan_shard(iter_trace_members(reader), bbox, shard, shards, INGEST_TS, stats)
        )
    finally:
        reader.close()
    return rows, stats


def test_fixtures_have_region_rows() -> None:
    aircraft, rows, ids = expected_rows()
    assert aircraft == len(trace_files())  # the fixtures were picked from the region
    assert rows > 100 and len(ids) == rows


def test_rows_outside_the_region_are_dropped(tmp_path: Path) -> None:
    folder = write_release(tmp_path, DAY, "prod-0")
    _, all_stats = scan(folder, 0, 1)
    rows, stats = scan(folder, 0, 1, bbox=CAIRO_BOX)
    aircraft, n_rows, _ = expected_rows(CAIRO_BOX)
    assert stats.traces == all_stats.traces  # every trace is read ...
    assert 0 < stats.traces_in_region == aircraft < all_stats.traces_in_region  # ... fewer match
    assert 0 < len(rows) == n_rows < all_stats.rows
    assert all(CAIRO_BOX.contains(r[7], r[8]) for r in rows)  # lat, lon


def test_shards_together_equal_one_pass(tmp_path: Path) -> None:
    folder = write_release(tmp_path, DAY, "prod-0")
    whole, whole_stats = scan(folder, 0, 1)
    pieces, traces = [], 0
    for shard in range(4):
        rows, stats = scan(folder, shard, 4)
        pieces += rows
        traces += stats.traces
    assert sorted(pieces) == sorted(whole)
    assert traces == whole_stats.traces == len(trace_files())


def test_rows_match_the_replayer_mapping(tmp_path: Path) -> None:
    folder = write_release(tmp_path, DAY, "prod-0")
    rows, stats = scan(folder, 0, 1)
    aircraft, n_rows, ids = expected_rows()
    assert stats.traces_in_region == aircraft and stats.rows == n_rows == len(rows)
    assert {r[0] for r in rows} == ids  # event_id: same formula as every other producer
    names = RAW_OFFICIAL.fieldNames()
    for row in rows:
        r = dict(zip(names, row, strict=True))
        assert REGION.contains(r["lat"], r["lon"])
        assert r["ingest_ts"] == INGEST_TS
        assert r["event_ts"] // 86_400_000 * 86_400_000 == 1_797_120_000_000  # 2026-12-13 UTC


def test_shard_of_is_stable() -> None:
    assert job.shard_of("4b1814", 4) == job.shard_of("4b1814", 4)
    assert {job.shard_of(f"{n:06x}", 4) for n in range(64)} == {0, 1, 2, 3}


def test_run_job_writes_one_partition_and_is_idempotent(spark, tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    write_release(archive, DAY, "prod-0", split_bytes=400_000)  # .tar.aa, .tar.ab, …
    root = (tmp_path / "lake").as_uri()
    kwargs = dict(
        day=DAY,
        instance="prod-0",
        archive_dir=str(archive),
        data_root=root,
        bbox=REGION,
        shards=3,
        min_traces=1,
    )

    counts = job.run_job(spark, **kwargs)
    aircraft, rows, ids = expected_rows()
    assert counts["parts"] > 1
    assert counts["traces"] == len(trace_files())
    assert counts["aircraft_in_region"] == aircraft and counts["rows"] == rows

    out = tmp_path / "lake" / "raw" / "official" / f"dt={DAY}" / "instance=prod-0"
    assert out.is_dir()
    df = spark.read.parquet(f"file://{out}")  # as_uri() would escape the "="
    assert df.schema.fieldNames() == RAW_OFFICIAL.fieldNames()
    assert df.count() == rows
    assert {r.event_id for r in df.select("event_id").collect()} == ids

    job.run_job(spark, **kwargs)  # again: same partition replaced, not appended
    assert spark.read.parquet(f"file://{out}").count() == rows


def test_too_few_traces_fails_and_writes_nothing(spark, tmp_path: Path) -> None:
    archive = tmp_path / "archive"
    write_release(archive, DAY, "staging-0")
    with pytest.raises(SystemExit) as exc:
        job.run_job(
            spark,
            day=DAY,
            instance="staging-0",
            archive_dir=str(archive),
            data_root=(tmp_path / "lake").as_uri(),
            bbox=REGION,
            min_traces=1000,
        )
    assert exc.value.code == 1
    assert not (tmp_path / "lake").exists()


def test_missing_release_fails(spark, tmp_path: Path) -> None:
    with pytest.raises(SystemExit) as exc:
        job.run_job(
            spark,
            day=DAY,
            instance="prod-0",
            archive_dir=str(tmp_path),
            data_root=(tmp_path / "lake").as_uri(),
            bbox=REGION,
        )
    assert exc.value.code == 2


def test_bad_instance_is_refused(spark, tmp_path: Path) -> None:
    with pytest.raises(SystemExit) as exc:
        job.run_job(
            spark,
            day=DAY,
            instance="../etc",
            archive_dir=str(tmp_path),
            data_root=(tmp_path / "lake").as_uri(),
            bbox=REGION,
        )
    assert exc.value.code == 2
