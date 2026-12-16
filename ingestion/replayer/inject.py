"""Phase 3 acceptance helper: ``python -m ingestion.replayer inject --fixtures DIR``.

Writes known-bad and duplicated events into the spool (producer ``acceptance``), so the
demo can show that Flink job 1

* sends every **invalid** fixture (``DIR/invalid/*.json``) to ``adsb.positions.dlq`` with an
  ``error_reason``, and
* counts a **duplicated** event once: one valid position (``DIR/valid/replay_airborne.json``,
  moved to "now" and to hex ``017ff9`` / callsign ``DEMODUP1``) is written ``--copies`` times
  with the same ``event_id``.

The events go through the normal path (spool → Flume → Kafka), not straight into Kafka.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any

from ingestion.common.config import ReplayerSettings
from ingestion.common.event import make_event_id, to_json_line, validate_event
from ingestion.common.logs import setup_logging
from ingestion.common.spool import SpoolWriter

DUP_HEX = "017ff9"
DUP_FLIGHT = "DEMODUP1"
DUP_LAT, DUP_LON = 30.30, 31.00  # north of Cairo, inside the region


def invalid_lines(fixture_dir: Path) -> list[str]:
    """The ``event`` of every invalid fixture, serialized as-is (unknown fields kept)."""
    files = sorted((fixture_dir / "invalid").glob("*.json"))
    return [to_json_line(json.loads(f.read_text(encoding="utf-8"))["event"]) for f in files]


def duplicate_event(fixture_dir: Path, now_ms: int) -> dict[str, Any]:
    """A valid replay event at ``now_ms`` with a fresh, correct ``event_id``."""
    event = json.loads((fixture_dir / "valid" / "replay_airborne.json").read_text("utf-8"))
    event_ts = now_ms - 1000
    event.update(
        hex=DUP_HEX,
        flight=DUP_FLIGHT,
        registration="SU-DM9",
        lat=DUP_LAT,
        lon=DUP_LON,
        event_ts=event_ts,
        ingest_ts=now_ms,
        source_event_ts=event_ts,
    )
    event["event_id"] = make_event_id(DUP_HEX, event_ts, DUP_LAT, DUP_LON)
    error = validate_event(event)
    if error:
        raise ValueError(f"duplicate fixture is not valid: {error}")
    return event


def build_lines(fixture_dir: Path, now_ms: int, copies: int) -> tuple[list[str], list[str]]:
    """Return (invalid lines, duplicate lines)."""
    dup = to_json_line(duplicate_event(fixture_dir, now_ms))
    return invalid_lines(fixture_dir), [dup] * copies


def main(argv: list[str] | None = None) -> int:
    settings = ReplayerSettings()
    parser = argparse.ArgumentParser(prog="replayer inject", description=__doc__)
    parser.add_argument("--fixtures", type=Path, required=True, help="tests/fixtures/events")
    parser.add_argument("--copies", type=int, default=3)
    args = parser.parse_args(argv)

    setup_logging("replayer", settings.log_level)
    bad, dups = build_lines(args.fixtures, int(time.time() * 1000), args.copies)
    with SpoolWriter(
        settings.spool_dir,
        "acceptance",
        fsync_interval_s=0,
        retention_h=settings.spool_retention_h,
    ) as writer:
        writer.write_lines(bad + dups)
    print(
        json.dumps(
            {"invalid_written": len(bad), "duplicates_written": len(dups), "dup_hex": DUP_HEX}
        )
    )
    return 0
