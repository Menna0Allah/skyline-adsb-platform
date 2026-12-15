"""Poller: adsb.lol area queries → spool (CLAUDE.md §3, DATA_CONTRACTS §1.2).

Rules it enforces:
1. a rolling 24 h request budget persisted on disk (every attempt counts);
2. on ``429``: wait ``Retry-After`` seconds (+ up to 10 % jitter);
3. on ``5xx`` / network error: exponential backoff 1 s → 2 s → 4 s … capped at 5 min;
4. a descriptive ``User-Agent`` and the optional ``x-api-key`` header;
5. query points are used in rotation, one request per ``ADSB_POLL_INTERVAL_S``.

The HTTP call is injected (``ApiClient``), so tests never touch the network.
"""

from __future__ import annotations

import argparse
import email.utils
import json
import logging
import random
import signal
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import requests

from ingestion.common import metrics
from ingestion.common.config import PollerSettings, QueryPoint
from ingestion.common.event import to_json_line, validate_event
from ingestion.common.logs import setup_logging
from ingestion.common.spool import SpoolWriter
from ingestion.poller.api_mapping import map_response
from ingestion.poller.budget import RequestBudget

log = logging.getLogger("poller")

BACKOFF_BASE_S = 1.0
BACKOFF_CAP_S = 300.0
_MAX_SLEEP_S = 1.0


@dataclass
class HttpResult:
    status: int  # 0 = network error / timeout
    body: dict[str, Any] | None = None
    retry_after_s: float | None = None
    text: str = ""


def backoff_delay(failures: int, base: float = BACKOFF_BASE_S, cap: float = BACKOFF_CAP_S) -> float:
    """1, 2, 4, 8 … seconds for the 1st, 2nd, 3rd … consecutive failure, capped."""
    if failures < 1:
        return 0.0
    return min(cap, base * 2 ** (failures - 1))


def parse_retry_after(value: str | None, now: float | None = None) -> float | None:
    """``Retry-After`` is either delta-seconds or an HTTP date (RFC 9110 §10.2.3)."""
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    now = time.time() if now is None else now
    return max(0.0, when.timestamp() - now)


class ApiClient:
    def __init__(
        self,
        base_url: str,
        *,
        user_agent: str,
        api_key: str = "",
        timeout_s: float = 20.0,
        session: requests.Session | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s
        self.session = session or requests.Session()
        self.session.headers.update({"User-Agent": user_agent, "Accept": "application/json"})
        if api_key:
            self.session.headers["x-api-key"] = api_key

    def point_url(self, point: QueryPoint) -> str:
        return f"{self.base_url}/v2/point/{point.lat}/{point.lon}/{point.radius_nm}"

    def get_point(self, point: QueryPoint) -> HttpResult:
        try:
            resp = self.session.get(self.point_url(point), timeout=self.timeout_s)
        except requests.RequestException as exc:
            return HttpResult(status=0, text=type(exc).__name__)
        retry_after = parse_retry_after(resp.headers.get("Retry-After"))
        if resp.status_code != 200:
            return HttpResult(resp.status_code, retry_after_s=retry_after, text=resp.text[:200])
        try:
            body = resp.json()
        except ValueError:
            return HttpResult(status=0, text="invalid JSON body")
        return HttpResult(200, body=body)


@dataclass
class PollStats:
    attempts: int = 0
    ok: int = 0
    rate_limited: int = 0
    errors: int = 0
    events_written: int = 0
    events_invalid: int = 0
    no_position: int = 0
    outcomes: list[str] = field(default_factory=list)


class Poller:
    def __init__(
        self,
        *,
        client: ApiClient,
        budget: RequestBudget,
        writer: SpoolWriter,
        points: list[QueryPoint],
        interval_s: float,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        jitter: Callable[[float, float], float] = random.uniform,
    ) -> None:
        if not points:
            raise ValueError("at least one query point is required")
        self.client = client
        self.budget = budget
        self.writer = writer
        self.points = points
        self.interval_s = interval_s
        self._clock = clock
        self._sleep = sleep
        self._jitter = jitter
        self._stop = False
        self._failures = 0
        self._next_point = 0
        self.stats = PollStats()
        metrics.API_BUDGET_LIMIT.set(budget.limit)

    def request_stop(self, *_: object) -> None:
        self._stop = True

    def poll_once(self) -> tuple[str, float]:
        """Make one request (if the budget allows). Returns (outcome, seconds to wait next)."""
        wait = self.budget.seconds_until_available()
        if wait > 0:
            log.warning("daily budget exhausted", extra={"wait_s": round(wait)})
            return "budget_exhausted", wait
        if not self.budget.try_acquire():  # pragma: no cover - race with the check above
            return "budget_exhausted", self.interval_s

        point = self.points[self._next_point]
        self._next_point = (self._next_point + 1) % len(self.points)
        self.stats.attempts += 1
        result = self.client.get_point(point)
        metrics.API_BUDGET_REMAINING.set(self.budget.remaining())

        if result.status == 200 and result.body is not None:
            self._failures = 0
            written = self._write(result.body)
            self.stats.ok += 1
            log.info(
                "poll ok",
                extra={
                    "point": vars(point),
                    "events": written,
                    "budget_left": self.budget.remaining(),
                },
            )
            return self._outcome("ok"), self.interval_s

        if result.status == 429:
            self.stats.rate_limited += 1
            wait = result.retry_after_s if result.retry_after_s is not None else self.interval_s
            wait += self._jitter(0, wait * 0.1)
            log.warning("rate limited (429)", extra={"retry_after_s": wait, "body": result.text})
            return self._outcome("rate_limited"), max(wait, self.interval_s)

        self.stats.errors += 1
        if result.status == 0 or result.status >= 500:
            self._failures += 1
            wait = backoff_delay(self._failures)
            log.warning(
                "request failed, backing off",
                extra={"status": result.status, "error": result.text, "backoff_s": wait},
            )
            return self._outcome("server_error" if result.status else "network_error"), wait
        log.error("request rejected", extra={"status": result.status, "body": result.text})
        return self._outcome("client_error"), self.interval_s

    def run(self, max_calls: int | None = None, duration_s: float | None = None) -> PollStats:
        deadline = self._clock() + duration_s if duration_s else None
        log.info(
            "poller started",
            extra={
                "points": [vars(p) for p in self.points],
                "interval_s": self.interval_s,
                "budget_limit": self.budget.limit,
                "budget_left": self.budget.remaining(),
            },
        )
        while not self._stop:
            if max_calls is not None and self.stats.attempts >= max_calls:
                break
            if deadline is not None and self._clock() >= deadline:
                break
            _, wait = self.poll_once()
            if max_calls is not None and self.stats.attempts >= max_calls:
                break
            self._wait(wait, deadline)
        log.info(
            "poller finished", extra={k: v for k, v in vars(self.stats).items() if k != "outcomes"}
        )
        return self.stats

    # -- internals ---------------------------------------------------------------------------

    def _outcome(self, outcome: str) -> str:
        metrics.API_REQUESTS.labels(outcome).inc()
        self.stats.outcomes.append(outcome)
        return outcome

    def _write(self, body: dict[str, Any]) -> int:
        result = map_response(body, ingest_ts=int(self._clock() * 1000))
        if result.no_position:
            self.stats.no_position += result.no_position
            metrics.EVENTS_DROPPED.labels("live", "no_position").inc(result.no_position)
        lines = []
        for event in result.events:
            error = validate_event(event)
            if error is not None:
                self.stats.events_invalid += 1
                metrics.EVENTS_INVALID.labels("live").inc()
                log.warning("invalid event written (Flink will DLQ it)", extra={"error": error})
            lines.append(to_json_line(event))
        written = self.writer.write_lines(lines) if lines else 0
        self.stats.events_written += written
        metrics.EVENTS_WRITTEN.labels("live").inc(written)
        return written

    def _wait(self, seconds: float, deadline: float | None) -> None:
        end = self._clock() + seconds
        if deadline is not None:
            end = min(end, deadline)
        while not self._stop:
            remaining = end - self._clock()
            if remaining <= 0:
                return
            self._sleep(min(remaining, _MAX_SLEEP_S))


def main(argv: list[str] | None = None) -> int:
    settings = PollerSettings()
    parser = argparse.ArgumentParser(prog="poller", description=__doc__)
    parser.add_argument("--max-calls", type=int, default=None, help="stop after N API calls")
    parser.add_argument("--duration-s", type=float, default=None)
    parser.add_argument("--interval-s", type=float, default=settings.adsb_poll_interval_s)
    args = parser.parse_args(argv)

    setup_logging("poller", settings.log_level)
    if settings.source_mode != "live":
        log.error(
            "SOURCE_MODE is not 'live': refusing to call the API",
            extra={"source_mode": settings.source_mode},
        )
        return 2
    metrics.start_metrics_server(settings.metrics_port)
    client = ApiClient(
        settings.adsb_api_base_url,
        user_agent=settings.adsb_user_agent,
        api_key=settings.adsb_api_key,
        timeout_s=settings.adsb_request_timeout_s,
    )
    budget = RequestBudget(settings.adsb_budget_file, settings.adsb_daily_request_budget)
    with SpoolWriter(
        settings.spool_dir,
        "live",
        fsync_interval_s=settings.spool_fsync_interval_s,
        retention_h=settings.spool_retention_h,
    ) as writer:
        poller = Poller(
            client=client,
            budget=budget,
            writer=writer,
            points=settings.query_points,
            interval_s=args.interval_s,
        )
        signal.signal(signal.SIGTERM, poller.request_stop)
        signal.signal(signal.SIGINT, poller.request_stop)
        stats = poller.run(max_calls=args.max_calls, duration_s=args.duration_s)
    print(json.dumps({k: v for k, v in vars(stats).items() if k != "outcomes"}))
    return 0
