"""Replayer: archive streaming, prepare step and the timed replay loop (fake clock)."""

from __future__ import annotations

import gzip
import io
import json
import tarfile
from types import SimpleNamespace

import pytest
from conftest import DAY_START_S, FakeClock, all_trace_files

from ingestion.common.config import BBox
from ingestion.common.event import validate_event
from ingestion.common.spool import SpoolWriter
from ingestion.replayer import __main__ as cli
from ingestion.replayer import replay as replay_mod
from ingestion.replayer.archive import MultiPartReader, find_release_parts, iter_trace_members
from ingestion.replayer.prepare import prepare_day
from ingestion.replayer.replay import Replayer, iter_prepared, parse_start_time
from ingestion.replayer.scenarios import load_scenario

DATE, INSTANCE = "2026-12-13", "prod-0"
REGION = BBox.parse("21.0,24.0,37.5,37.0")
DAY_START_MS = int(DAY_START_S * 1000)


def build_release(folder, split_at: int | None = 300_000) -> list:
    """A miniature release with the real layout: heatmap first, then traces, split in parts."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:

        def add(name: str, data: bytes) -> None:
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))

        add("./heatmap/00.bin.ttf", b"\0" * 1000)
        tar.addfile(tarfile.TarInfo("./traces/46"), None)  # directory-like entry
        for path in all_trace_files():
            hex_ = path.stem.removeprefix("trace_full_")
            add(f"./traces/{hex_[-2:]}/{path.name}", path.read_bytes())
        add("./README.txt", b"readme")
    data = buf.getvalue()
    folder.mkdir(parents=True, exist_ok=True)
    stem = f"v{DATE.replace('-', '.')}-planes-readsb-{INSTANCE}.tar"
    if split_at is None:
        (folder / stem).write_bytes(data)
        return [folder / stem]
    parts = [data[i : i + split_at] for i in range(0, len(data), split_at)]
    paths = []
    for idx, chunk in enumerate(parts):
        path = folder / f"{stem}.a{chr(ord('a') + idx)}"
        path.write_bytes(chunk)
        paths.append(path)
    return paths


@pytest.fixture(scope="module")
def prepared(tmp_path_factory):
    root = tmp_path_factory.mktemp("replay")
    build_release(root / "archive" / f"{DATE}-{INSTANCE}")
    manifest = prepare_day(
        date=DATE,
        instance=INSTANCE,
        archive_dir=root / "archive",
        out_dir=root / "replay",
        bbox=REGION,
        min_traces=1,
        progress_every=5,
    )
    return root, manifest


# -- archive -------------------------------------------------------------------------------


def test_multipart_reader_and_member_filter(tmp_path) -> None:
    parts = build_release(tmp_path / f"{DATE}-{INSTANCE}")
    assert len(parts) >= 3
    found = find_release_parts(tmp_path, DATE, INSTANCE)
    assert found == parts
    reader = MultiPartReader(found)
    members = list(iter_trace_members(reader))
    assert reader.bytes_read == reader.total_bytes
    assert len(members) == 20
    assert all(payload[:2] == b"\x1f\x8b" for _, payload in members)


def test_find_single_part_and_missing(tmp_path) -> None:
    single = build_release(tmp_path, split_at=None)
    assert find_release_parts(tmp_path, DATE, INSTANCE) == single
    with pytest.raises(FileNotFoundError):
        find_release_parts(tmp_path, "2026-01-01", INSTANCE)
    with pytest.raises(ValueError):
        MultiPartReader([])


# -- prepare -------------------------------------------------------------------------------


def test_prepare_manifest(prepared) -> None:
    root, manifest = prepared
    assert manifest["traces_total"] == 20
    assert manifest["day_start_ms"] == DAY_START_MS
    assert manifest["bbox"] == str(REGION)
    assert 0 < manifest["aircraft_in_region"] <= 20
    assert sum(manifest["rows_per_hour"].values()) == manifest["rows_in_region"]
    out = root / "replay" / f"{DATE}-{INSTANCE}"
    assert (
        json.loads((out / "manifest.json").read_text())["rows_in_region"]
        == manifest["rows_in_region"]
    )
    assert not list((root / "replay").glob(".*.tmp"))


def test_prepared_rows_are_sorted_and_inside_region(prepared) -> None:
    root, manifest = prepared
    rows = list(iter_prepared(root / "replay" / f"{DATE}-{INSTANCE}", 0))
    assert len(rows) == manifest["rows_in_region"]
    keys = [(r["source_event_ts"], r["hex"]) for r in rows]
    assert keys == sorted(keys)
    assert all(REGION.contains(r["lat"], r["lon"]) for r in rows)


def test_prepare_rejects_incomplete_release(tmp_path) -> None:
    build_release(tmp_path / "archive" / f"{DATE}-{INSTANCE}")
    with pytest.raises(RuntimeError, match="incomplete release"):
        prepare_day(
            date=DATE,
            instance=INSTANCE,
            archive_dir=tmp_path / "archive",
            out_dir=tmp_path / "out",
            bbox=REGION,
            min_traces=1000,
        )
    assert not (tmp_path / "out" / f"{DATE}-{INSTANCE}").exists()


# -- replay --------------------------------------------------------------------------------


def run_replay(prepared, tmp_path, **kwargs):
    root, manifest = prepared
    clock = FakeClock(start=1797300000.0)
    writer = SpoolWriter(tmp_path / "spool", "replay", clock=clock)
    replayer = Replayer(
        set_dir=root / "replay" / f"{DATE}-{INSTANCE}",
        writer=writer,
        clock=clock,
        sleep=clock.sleep,
        **kwargs,
    )
    stats = replayer.run()
    writer.close()
    events = []
    for path in sorted((tmp_path / "spool").glob("*.ndjson")):
        events += [json.loads(line) for line in path.read_text().splitlines()]
    return stats, events, clock, manifest


def test_full_day_at_max_speed(prepared, tmp_path) -> None:
    stats, events, _clock, manifest = run_replay(prepared, tmp_path, speed=60)
    assert stats.events_written == len(events) == manifest["rows_in_region"]
    assert stats.cycles == 1
    start_ms = 1797300000000
    ts = [e["event_ts"] for e in events]
    assert ts == sorted(ts)
    for e in events[:50]:
        # event_ts tracks the wall clock: start + (source − day start) / speed
        expected = start_ms + (e["source_event_ts"] - DAY_START_MS) / 60
        assert abs(e["event_ts"] - expected) <= 1
        assert e["ingest_ts"] >= e["event_ts"] - 1
    assert len({e["event_id"] for e in events}) == len(events)
    invalid = [e for e in events if validate_event(e)]
    assert stats.events_invalid == len(invalid)
    assert stats.max_lag_s < 1


def test_duration_and_max_events_limits(prepared, tmp_path) -> None:
    _stats, events, _, manifest = run_replay(prepared, tmp_path / "a", speed=60, duration_s=720)
    # 720 s at x60 = the first 12 h of the day
    assert 0 < len(events) < manifest["rows_in_region"]
    assert events[-1]["event_ts"] <= 1797300000000 + 720_000
    _, events, _, _ = run_replay(prepared, tmp_path / "b", speed=60, max_events=7, batch_max=3)
    assert len(events) == 7


def test_start_time_skips_earlier_rows(prepared, tmp_path) -> None:
    _, events, _, _ = run_replay(prepared, tmp_path, speed=60, start_time="12:00")
    assert events and min(e["source_event_ts"] for e in events) >= DAY_START_MS + 12 * 3_600_000


def test_loop_restarts_the_day(prepared, tmp_path) -> None:
    _root, manifest = prepared
    stats, events, _, _ = run_replay(
        prepared, tmp_path, speed=60, loop=True, max_events=manifest["rows_in_region"] + 10
    )
    assert stats.cycles == 2
    assert len({e["event_id"] for e in events}) == len(events)  # new event_ts → new ids


def test_scenario_events_are_merged_in_time_order(prepared, tmp_path) -> None:
    stats, events, _, _ = run_replay(
        prepared, tmp_path, speed=10, duration_s=900, scenario=load_scenario("demo")
    )
    demo = [e for e in events if e["flight"] and e["flight"].startswith("DEMO")]
    assert stats.scenario_events == len(demo) > 0
    assert [e["event_ts"] for e in events] == sorted(e["event_ts"] for e in events)
    first_7700 = next(e for e in demo if e["squawk"] == "7700")
    assert first_7700["event_ts"] == 1797300000000 + (120 + 60) * 1000


def test_stop_request(prepared, tmp_path) -> None:
    root, _ = prepared
    clock = FakeClock(start=1797300000.0)
    writer = SpoolWriter(tmp_path, "replay", clock=clock)
    replayer = Replayer(
        set_dir=root / "replay" / f"{DATE}-{INSTANCE}",
        writer=writer,
        speed=1,
        clock=clock,
        sleep=lambda s: replayer.request_stop(),
    )
    stats = replayer.run()
    assert stats.events_written < 10


def test_bad_inputs(prepared, tmp_path) -> None:
    root, _ = prepared
    with pytest.raises(ValueError):
        parse_start_time("25:00")
    assert parse_start_time("01:30") == 5_400_000
    writer = SpoolWriter(tmp_path, "replay")
    with pytest.raises(ValueError):
        Replayer(set_dir=root / "replay" / f"{DATE}-{INSTANCE}", writer=writer, speed=100)
    with pytest.raises(FileNotFoundError, match="replay-prepare"):
        Replayer(set_dir=tmp_path / "nothing", writer=writer, speed=1)


def test_cli_prepare_and_run(prepared, tmp_path, monkeypatch, capsys) -> None:
    _root, _ = prepared
    archive = tmp_path / "archive"
    build_release(archive / f"{DATE}-{INSTANCE}")
    monkeypatch.setenv("ARCHIVE_DIR", str(archive))
    monkeypatch.setenv("REPLAY_DATA_DIR", str(tmp_path / "replay"))
    monkeypatch.setenv("SPOOL_DIR", str(tmp_path / "spool"))
    monkeypatch.setenv("REGION_BBOX", "21.0,24.0,37.5,37.5")  # differs from prepare → warning
    assert cli.main(["prepare", "--date", DATE, "--workers", "1", "--min-traces", "1"]) == 0
    assert json.loads(capsys.readouterr().out)["traces_total"] == 20

    monkeypatch.setenv("REGION_BBOX", "21.0,24.0,37.5,37.0")
    fake = FakeClock(start=1797300000.0)
    monkeypatch.setattr(replay_mod, "time", SimpleNamespace(time=fake, sleep=fake.sleep))
    assert cli.main(["run", "--date", DATE, "--speed", "60", "--max-events", "5"]) == 0
    assert json.loads(capsys.readouterr().out)["events_written"] == 5
    assert cli.main([]) == 2


def test_trace_payload_may_be_plain_json(tmp_path) -> None:
    from ingestion.replayer import prepare as prep

    prep._init_worker(str(REGION))
    doc = {
        "icao": "abc123",
        "timestamp": DAY_START_S,
        "trace": [[0, 30, 31, 100, 1, 1, 0, 0, None, "x"] + [None] * 4],
    }
    _hex, rows, templates, start = prep.process_member(("abc123", json.dumps(doc).encode()))
    assert (rows, len(templates), start) == (1, 1, DAY_START_MS)
    gz = gzip.compress(json.dumps(dict(doc, trace=[])).encode())
    assert prep.process_member(("abc123", gz))[2] == []
