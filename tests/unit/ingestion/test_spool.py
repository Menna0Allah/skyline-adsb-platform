"""Spool writer: whole lines, hourly files per producer, retention."""

from __future__ import annotations

import calendar

import pytest

from ingestion.common.spool import SpoolWriter, spool_file_name

T0 = calendar.timegm((2026, 12, 15, 10, 59, 58, 0, 0, 0))  # 10:59:58 UTC


def test_file_name_uses_utc_hour() -> None:
    assert spool_file_name("replay", T0) == "replay-20261215-10.ndjson"


def test_writes_whole_lines_and_rotates_hourly(tmp_path, clock) -> None:
    clock.t = T0
    with SpoolWriter(tmp_path, "replay", clock=clock, fsync_interval_s=0) as writer:
        assert writer.write_lines(['{"a":1}', '{"a":2}']) == 2
        first = writer.current_path
        clock.t += 5  # 11:00:03 → new file
        writer.write_lines(['{"a":3}'])
        second = writer.current_path
    assert first.name == "replay-20261215-10.ndjson"
    assert second.name == "replay-20261215-11.ndjson"
    assert first.read_text() == '{"a":1}\n{"a":2}\n'
    assert second.read_text() == '{"a":3}\n'
    assert writer.lines_written == 3 and writer.current_path is None


def test_appends_to_existing_file(tmp_path, clock) -> None:
    clock.t = T0
    for value in ("1", "2"):
        with SpoolWriter(tmp_path, "live", clock=clock) as writer:
            writer.write_lines([value])
    assert (tmp_path / "live-20261215-10.ndjson").read_text() == "1\n2\n"


def test_rejects_embedded_newline_and_bad_producer(tmp_path, clock) -> None:
    with SpoolWriter(tmp_path, "replay", clock=clock) as writer, pytest.raises(ValueError):
        writer.write_lines(["a\nb"])
    with pytest.raises(ValueError):
        SpoolWriter(tmp_path, "Replay-1")


def test_retention_deletes_only_old_files_of_same_producer(tmp_path, clock) -> None:
    for name in (
        "replay-20261214-08.ndjson",  # ended 09:00 the day before → older than 24 h
        "replay-20261214-11.ndjson",  # ended 12:00 the day before → still kept
        "live-20261201-00.ndjson",  # other producer → never touched
        "notes.txt",
    ):
        (tmp_path / name).write_text("x\n")
    clock.t = T0
    with SpoolWriter(tmp_path, "replay", clock=clock, retention_h=24) as writer:
        writer.write_lines(["y"])
    left = sorted(p.name for p in tmp_path.iterdir())
    assert left == [
        "live-20261201-00.ndjson",
        "notes.txt",
        "replay-20261214-11.ndjson",
        "replay-20261215-10.ndjson",
    ]


def test_fsync_interval(tmp_path, clock, monkeypatch) -> None:
    calls = []
    monkeypatch.setattr("ingestion.common.spool.os.fsync", lambda fd: calls.append(fd))
    clock.t = T0
    writer = SpoolWriter(tmp_path, "replay", clock=clock, fsync_interval_s=1.0)
    writer.write_lines(["1"])  # first write → fsync
    writer.write_lines(["2"])  # same instant → no fsync
    clock.t += 1.5
    writer.write_lines(["3"])  # interval passed → fsync
    assert len(calls) == 2
    writer.close()
    assert len(calls) == 3
