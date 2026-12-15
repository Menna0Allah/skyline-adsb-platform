"""``prepare``: turn one archive day into a small, time-sorted regional replay set (ADR-0009).

Reads the 3+ GB release **once** (streaming, nothing extracted), keeps only aircraft with at
least one position inside ``REGION_BBOX``, and writes::

    <replay_data_dir>/<date>-<instance>/
        manifest.json            counts, bbox, day start, per-hour rows
        hour-00.ndjson.gz …      templates (events without replay-time fields), sorted by time

Afterwards ``replay`` starts in seconds instead of re-reading the whole tar every time.
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import multiprocessing as mp
import os
import shutil
import time
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import IO, Any

from ingestion.common.config import BBox, ReplayerSettings
from ingestion.common.logs import setup_logging
from ingestion.replayer.archive import MultiPartReader, find_release_parts, iter_trace_members
from ingestion.replayer.trace_mapping import has_row_in_bbox, iter_templates

log = logging.getLogger("replayer.prepare")

MANIFEST = "manifest.json"
PREPARE_FORMAT = 1
# A normal prod-0 day has ~60k trace files; fewer than this means a broken release (§2.5).
DEFAULT_MIN_TRACES = 1000
HOUR_MS = 3_600_000

_BBOX: BBox | None = None  # set in each worker process


def _init_worker(bbox_text: str) -> None:
    global _BBOX
    _BBOX = BBox.parse(bbox_text)


MemberResult = tuple[str, int, list[dict[str, Any]], int | None]


def process_member(item: tuple[str, bytes]) -> MemberResult:
    """Worker: gunzip + parse one trace → (hex, rows_total, templates_in_region, day_start_ms)."""
    hex_, payload = item
    assert _BBOX is not None
    raw = gzip.decompress(payload) if payload[:2] == b"\x1f\x8b" else payload
    doc = json.loads(raw)
    rows = len(doc.get("trace", ()))
    if not has_row_in_bbox(doc, _BBOX):
        return hex_, rows, [], None
    day_start_ms = round(float(doc["timestamp"]) * 1000)
    return hex_, rows, list(iter_templates(doc, _BBOX)), day_start_ms


def hour_file_name(hour: int) -> str:
    return f"hour-{hour:02d}.ndjson.gz"


def prepare_day(
    *,
    date: str,
    instance: str,
    archive_dir: Path,
    out_dir: Path,
    bbox: BBox,
    workers: int = 1,
    min_traces: int = DEFAULT_MIN_TRACES,
    progress_every: int = 5000,
) -> dict[str, Any]:
    """Build the replay set for one day. Returns the manifest."""
    parts = find_release_parts(archive_dir, date, instance)
    target = out_dir / f"{date}-{instance}"
    work = out_dir / f".{date}-{instance}.tmp"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    log.info(
        "prepare started",
        extra={"parts": [p.name for p in parts], "bbox": str(bbox), "workers": workers},
    )

    started = time.monotonic()
    reader = MultiPartReader(parts)
    buckets: dict[int, IO[str]] = {}
    stats = {"traces_total": 0, "rows_total": 0, "aircraft_in_region": 0, "rows_in_region": 0}
    day_start_ms: int | None = None
    try:
        for _hex, rows, templates, start_ms in _map_members(
            iter_trace_members(reader), bbox, workers
        ):
            stats["traces_total"] += 1
            stats["rows_total"] += rows
            if templates:
                stats["aircraft_in_region"] += 1
                stats["rows_in_region"] += len(templates)
                day_start_ms = day_start_ms if day_start_ms is not None else start_ms
                assert day_start_ms is not None
                for tpl in templates:
                    hour = max(0, (tpl["source_event_ts"] - day_start_ms) // HOUR_MS)
                    fh = buckets.get(hour)
                    if fh is None:
                        fh = buckets[hour] = (work / f"unsorted-{hour:02d}.ndjson").open(
                            "w", encoding="utf-8"
                        )
                    fh.write(json.dumps(tpl, separators=(",", ":")) + "\n")
            if stats["traces_total"] % progress_every == 0:
                log.info(
                    "prepare progress",
                    extra={
                        **stats,
                        "read_pct": round(100 * reader.bytes_read / reader.total_bytes, 1),
                    },
                )
    finally:
        reader.close()
        for fh in buckets.values():
            fh.close()

    if stats["traces_total"] < min_traces:
        shutil.rmtree(work, ignore_errors=True)
        raise RuntimeError(
            f"release has only {stats['traces_total']} trace files (< {min_traces}): "
            "incomplete release, see DATA_CONTRACTS §2.1"
        )

    rows_per_hour = {}
    for hour in sorted(buckets):
        rows_per_hour[f"{hour:02d}"] = _sort_bucket(
            work / f"unsorted-{hour:02d}.ndjson", work / hour_file_name(hour)
        )

    manifest = {
        "format": PREPARE_FORMAT,
        "date": date,
        "instance": instance,
        "bbox": str(bbox),
        "day_start_ms": day_start_ms,
        "parts": [p.name for p in parts],
        **stats,
        "rows_per_hour": rows_per_hour,
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "duration_s": round(time.monotonic() - started, 1),
    }
    (work / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    shutil.rmtree(target, ignore_errors=True)
    os.replace(work, target)
    log.info("prepare finished", extra={"out": str(target), **stats})
    return manifest


def _map_members(
    members: Iterable[tuple[str, bytes]], bbox: BBox, workers: int
) -> Iterator[MemberResult]:
    if workers <= 1:
        _init_worker(str(bbox))
        yield from map(process_member, members)
        return
    # Pool.imap would read the whole tar into its task queue if parsing is slower than the
    # disk; feeding fixed-size batches keeps memory bounded (~workers × 256 small files).
    batch_size = workers * 256
    with mp.get_context("fork").Pool(  # pragma: no cover - exercised by the real prepare run
        workers, initializer=_init_worker, initargs=(str(bbox),)
    ) as pool:
        batch: list[tuple[str, bytes]] = []
        for item in members:
            batch.append(item)
            if len(batch) >= batch_size:
                yield from pool.map(process_member, batch, chunksize=32)
                batch = []
        if batch:
            yield from pool.map(process_member, batch, chunksize=32)


def _sort_bucket(src: Path, dst: Path) -> int:
    """Sort one hour by (source_event_ts, hex) and gzip it. Returns the row count."""
    with src.open(encoding="utf-8") as fh:
        rows = [json.loads(line) for line in fh]
    rows.sort(key=lambda r: (r["source_event_ts"], r["hex"]))
    with gzip.open(dst, "wt", encoding="utf-8", compresslevel=6) as out:
        for row in rows:
            out.write(json.dumps(row, separators=(",", ":")) + "\n")
    src.unlink()
    return len(rows)


def main(argv: list[str] | None = None) -> int:
    settings = ReplayerSettings()
    parser = argparse.ArgumentParser(prog="replayer prepare", description=__doc__)
    parser.add_argument("--date", default=settings.replay_date, required=not settings.replay_date)
    parser.add_argument("--instance", default=settings.replay_instance)
    parser.add_argument("--archive-dir", type=Path, default=settings.archive_dir)
    parser.add_argument("--out-dir", type=Path, default=settings.replay_data_dir)
    parser.add_argument("--workers", type=int, default=settings.replay_prepare_workers)
    parser.add_argument("--min-traces", type=int, default=DEFAULT_MIN_TRACES)
    args = parser.parse_args(argv)

    setup_logging("replayer", settings.log_level)
    manifest = prepare_day(
        date=args.date,
        instance=args.instance,
        archive_dir=args.archive_dir,
        out_dir=args.out_dir,
        bbox=settings.bbox,
        workers=args.workers,
        min_traces=args.min_traces,
    )
    print(json.dumps({k: v for k, v in manifest.items() if k != "rows_per_hour"}, indent=2))
    return 0
