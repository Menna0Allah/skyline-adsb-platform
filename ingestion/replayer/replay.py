"""``run``: replay a prepared day into the spool at ×``speed``.

Timing (DATA_CONTRACTS §3.4)::

    target_wall_ms = replay_start_wall_ms + (source_event_ts - replay_start_source_ms) / speed
    event_ts       = target_wall_ms          (the moment the event is due)

So ``event_ts`` always tracks the wall clock, whatever the speed: at ×10 aircraft simply
move 10× faster. This keeps every event inside the Flink time window [now − 2 h, now + 5 min].
``source_event_ts`` keeps the original archive time.
"""

from __future__ import annotations

import argparse
import gzip
import heapq
import json
import logging
import signal
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ingestion.common import metrics
from ingestion.common.config import ReplayerSettings
from ingestion.common.event import to_json_line, validate_event
from ingestion.common.logs import setup_logging
from ingestion.common.spool import SpoolWriter
from ingestion.replayer import scenarios
from ingestion.replayer.prepare import MANIFEST
from ingestion.replayer.trace_mapping import finalize

log = logging.getLogger("replayer")

DAY_MS = 86_400_000
_MAX_SLEEP_S = 0.5  # wake up at least this often to notice a stop request


def parse_start_time(text: str) -> int:
    """``HH:MM`` → milliseconds after midnight."""
    hours, minutes = (int(p) for p in text.split(":"))
    if not (0 <= hours < 24 and 0 <= minutes < 60):
        raise ValueError(f"start time must be HH:MM, got {text!r}")
    return (hours * 60 + minutes) * 60_000


def load_manifest(set_dir: Path) -> dict[str, Any]:
    path = set_dir / MANIFEST
    if not path.is_file():
        raise FileNotFoundError(
            f"{path} not found: run `make replay-prepare DATE=…` for this day first"
        )
    return json.loads(path.read_text(encoding="utf-8"))


def iter_prepared(set_dir: Path, from_source_ms: int) -> Iterator[dict[str, Any]]:
    """Templates of a prepared day in time order, starting at ``from_source_ms``."""
    for path in sorted(set_dir.glob("hour-*.ndjson.gz")):
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                tpl = json.loads(line)
                if tpl["source_event_ts"] >= from_source_ms:
                    yield tpl


@dataclass
class ReplayStats:
    events_written: int = 0
    events_invalid: int = 0
    scenario_events: int = 0
    cycles: int = 0
    max_lag_s: float = 0.0
    invalid_samples: list[str] = field(default_factory=list)


class Replayer:
    def __init__(
        self,
        *,
        set_dir: Path,
        writer: SpoolWriter,
        speed: float,
        start_time: str = "00:00",
        loop: bool = False,
        scenario: dict[str, Any] | None = None,
        duration_s: float | None = None,
        max_events: int | None = None,
        batch_max: int = 2000,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not 0 < speed <= 60:
            raise ValueError("speed must be in (0, 60]")
        self.set_dir = set_dir
        self.manifest = load_manifest(set_dir)
        self.writer = writer
        self.speed = speed
        self.start_offset_ms = parse_start_time(start_time)
        self.loop = loop
        self.scenario = scenario
        self.duration_s = duration_s
        self.max_events = max_events
        self.batch_max = batch_max
        self._clock = clock
        self._sleep = sleep
        self._stop = False
        self.stats = ReplayStats()

    def request_stop(self, *_: object) -> None:
        self._stop = True

    # -- schedule ----------------------------------------------------------------------------

    def _day_schedule(self, start_wall_ms: int) -> Iterator[tuple[float, int, dict[str, Any]]]:
        """(target_wall_ms, order, template) for the archive day, cycling if ``loop``."""
        day_start = int(self.manifest["day_start_ms"])
        start_src = day_start + self.start_offset_ms
        cycle_len_ms = (day_start + DAY_MS - start_src) / self.speed
        cycle_wall = float(start_wall_ms)
        while True:
            self.stats.cycles += 1
            for tpl in iter_prepared(self.set_dir, start_src):
                src = tpl["source_event_ts"]
                metrics.REPLAY_PROGRESS.set((src - start_src) / (day_start + DAY_MS - start_src))
                yield cycle_wall + (src - start_src) / self.speed, 1, tpl
            if not self.loop:
                return
            cycle_wall += cycle_len_ms

    def _scenario_schedule(self, start_wall_ms: int) -> Iterator[tuple[float, int, dict[str, Any]]]:
        if self.scenario is None:
            return
        for event in scenarios.build_events(self.scenario, start_wall_ms):
            yield float(event["event_ts"]), 0, event

    # -- main loop ---------------------------------------------------------------------------

    def run(self) -> ReplayStats:
        start_wall_ms = int(self._clock() * 1000)
        deadline_ms = start_wall_ms + self.duration_s * 1000 if self.duration_s else None
        schedule = heapq.merge(
            self._day_schedule(start_wall_ms),
            self._scenario_schedule(start_wall_ms),
            key=lambda item: (item[0], item[1]),
        )
        log.info(
            "replay started",
            extra={
                "date": self.manifest["date"],
                "instance": self.manifest["instance"],
                "speed": self.speed,
                "start_offset_ms": self.start_offset_ms,
                "loop": self.loop,
                "scenario": bool(self.scenario),
            },
        )
        batch: list[str] = []
        for target_ms, order, payload in schedule:
            if deadline_ms is not None and target_ms > deadline_ms:
                break
            if self.max_events is not None and self._total(batch) >= self.max_events:
                break
            now_ms = self._clock() * 1000
            if target_ms > now_ms:
                self._flush(batch)
                if not self._wait_until(target_ms):
                    break
                now_ms = self._clock() * 1000
            lag_s = max(0.0, (now_ms - target_ms) / 1000)
            self.stats.max_lag_s = max(self.stats.max_lag_s, lag_s)
            metrics.REPLAY_LAG.set(lag_s)

            event_ts = round(target_ms)
            if order == 0:  # scenario event: already complete
                event = dict(payload, ingest_ts=int(now_ms))
                self.stats.scenario_events += 1
            else:
                event = finalize(payload, event_ts, int(now_ms))
            self._check(event)
            batch.append(to_json_line(event))
            if len(batch) >= self.batch_max:
                self._flush(batch)
            if self._stop:
                break
        self._flush(batch)
        log.info("replay finished", extra=vars(self.stats))
        return self.stats

    def _total(self, batch: list[str]) -> int:
        return self.stats.events_written + len(batch)

    def _wait_until(self, target_ms: float) -> bool:
        """Sleep until ``target_ms``. Returns False if a stop was requested meanwhile."""
        while not self._stop:
            remaining = (target_ms - self._clock() * 1000) / 1000
            if remaining <= 0:
                return True
            self._sleep(min(remaining, _MAX_SLEEP_S))
        return False

    def _check(self, event: dict[str, Any]) -> None:
        error = validate_event(event)
        if error is None:
            return
        self.stats.events_invalid += 1
        metrics.EVENTS_INVALID.labels("replay").inc()
        if len(self.stats.invalid_samples) < 5:
            self.stats.invalid_samples.append(f"{event.get('hex')}: {error}")
            log.warning("invalid event written (Flink will DLQ it)", extra={"error": error})

    def _flush(self, batch: list[str]) -> None:
        if not batch:
            return
        written = self.writer.write_lines(batch)
        self.stats.events_written += written
        metrics.EVENTS_WRITTEN.labels("replay").inc(written)
        batch.clear()


def main(argv: list[str] | None = None) -> int:
    settings = ReplayerSettings()
    parser = argparse.ArgumentParser(prog="replayer run", description=__doc__)
    parser.add_argument("--date", default=settings.replay_date, required=not settings.replay_date)
    parser.add_argument("--instance", default=settings.replay_instance)
    parser.add_argument("--speed", type=float, default=settings.replay_speed)
    parser.add_argument("--start", default=settings.replay_start_time, help="HH:MM (UTC)")
    parser.add_argument("--loop", action="store_true")
    parser.add_argument("--scenario", default="", help="scenario name, e.g. demo")
    parser.add_argument("--duration-s", type=float, default=None)
    parser.add_argument("--max-events", type=int, default=None)
    args = parser.parse_args(argv)

    setup_logging("replayer", settings.log_level)
    metrics.start_metrics_server(settings.metrics_port)
    set_dir = settings.replay_data_dir / f"{args.date}-{args.instance}"
    manifest = load_manifest(set_dir)
    if manifest["bbox"] != str(settings.bbox):
        log.warning(
            "prepared bbox differs from REGION_BBOX; re-run prepare to apply the new region",
            extra={"prepared": manifest["bbox"], "configured": str(settings.bbox)},
        )

    with SpoolWriter(
        settings.spool_dir,
        "replay",
        fsync_interval_s=settings.spool_fsync_interval_s,
        retention_h=settings.spool_retention_h,
    ) as writer:
        replayer = Replayer(
            set_dir=set_dir,
            writer=writer,
            speed=args.speed,
            start_time=args.start,
            loop=args.loop,
            scenario=scenarios.load_scenario(args.scenario) if args.scenario else None,
            duration_s=args.duration_s,
            max_events=args.max_events,
            clock=time.time,
            sleep=time.sleep,
        )
        signal.signal(signal.SIGTERM, replayer.request_stop)
        signal.signal(signal.SIGINT, replayer.request_stop)
        stats = replayer.run()
    print(json.dumps({k: v for k, v in vars(stats).items() if k != "invalid_samples"}))
    return 0
