"""Poller loop: budget, Retry-After, backoff, rotation. The HTTP layer is faked."""

from __future__ import annotations

import json

import pytest
import requests
from conftest import API_DIR, load_json

from ingestion.common.config import QueryPoint
from ingestion.common.spool import SpoolWriter
from ingestion.poller import poll
from ingestion.poller.budget import RequestBudget
from ingestion.poller.poll import (
    ApiClient,
    HttpResult,
    Poller,
    backoff_delay,
    parse_retry_after,
)

CAIRO = load_json(API_DIR / "v2_point_cairo_250nm.json")
POINTS = [QueryPoint(30.05, 31.24, 250), QueryPoint(34.5, 32.5, 250)]


class FakeClient:
    def __init__(self, results: list[HttpResult]) -> None:
        self.results = list(results)
        self.calls: list[QueryPoint] = []

    def get_point(self, point: QueryPoint) -> HttpResult:
        self.calls.append(point)
        return self.results.pop(0)


def make_poller(tmp_path, clock, results, limit=10, interval=180.0):
    client = FakeClient(results)
    budget = RequestBudget(tmp_path / "budget.json", limit, clock=clock)
    writer = SpoolWriter(tmp_path / "spool", "live", clock=clock)
    poller = Poller(
        client=client,
        budget=budget,
        writer=writer,
        points=POINTS,
        interval_s=interval,
        clock=clock,
        sleep=clock.sleep,
        jitter=lambda a, b: 0.0,
    )
    return poller, client, writer


def spool_lines(tmp_path) -> list[dict]:
    lines = []
    for path in sorted((tmp_path / "spool").glob("*.ndjson")):
        lines += [json.loads(line) for line in path.read_text().splitlines()]
    return lines


def test_ok_response_writes_events_and_rotates_points(tmp_path, clock) -> None:
    poller, client, writer = make_poller(tmp_path, clock, [HttpResult(200, CAIRO)] * 3)
    stats = poller.run(max_calls=3)
    writer.close()
    assert stats.attempts == 3 and stats.ok == 3 and stats.events_written == 93
    assert client.calls == [POINTS[0], POINTS[1], POINTS[0]]
    assert len(spool_lines(tmp_path)) == 93
    assert sum(clock.sleeps) == pytest.approx(360)  # two intervals between three calls


def test_429_waits_retry_after(tmp_path, clock) -> None:
    poller, _, _ = make_poller(tmp_path, clock, [HttpResult(429, retry_after_s=600, text="1h")])
    outcome, wait = poller.poll_once()
    assert outcome == "rate_limited" and wait == 600


def test_429_without_header_waits_one_interval(tmp_path, clock) -> None:
    poller, _, _ = make_poller(tmp_path, clock, [HttpResult(429)], interval=90)
    assert poller.poll_once() == ("rate_limited", 90)


def test_server_errors_back_off_exponentially_then_reset(tmp_path, clock) -> None:
    results = [
        HttpResult(503),
        HttpResult(0, text="Timeout"),
        HttpResult(500),
        HttpResult(200, CAIRO),
    ]
    poller, _, _ = make_poller(tmp_path, clock, results)
    waits = [poller.poll_once() for _ in range(4)]
    assert [w[1] for w in waits] == [1, 2, 4, 180]
    assert [w[0] for w in waits] == ["server_error", "network_error", "server_error", "ok"]
    assert poller._failures == 0


def test_client_error_waits_interval(tmp_path, clock) -> None:
    poller, _, _ = make_poller(tmp_path, clock, [HttpResult(404, text="nope")])
    assert poller.poll_once() == ("client_error", 180)


def test_budget_exhausted_makes_no_request(tmp_path, clock) -> None:
    poller, client, _ = make_poller(tmp_path, clock, [HttpResult(200, CAIRO)], limit=1)
    poller.poll_once()
    outcome, wait = poller.poll_once()
    assert outcome == "budget_exhausted" and wait == pytest.approx(86_400)
    assert len(client.calls) == 1


def test_duration_limit_and_stop(tmp_path, clock) -> None:
    poller, client, _ = make_poller(tmp_path, clock, [HttpResult(200, CAIRO)] * 5, interval=60)
    poller.run(duration_s=150)
    assert len(client.calls) == 3  # t=0, 60, 120
    poller.request_stop()
    assert poller.run().attempts == 3  # stopped: no new call


def test_no_position_is_counted(tmp_path, clock) -> None:
    body = {"now": CAIRO["now"], "ac": [{"hex": "abc123", "type": "mode_s"}]}
    poller, _, _ = make_poller(tmp_path, clock, [HttpResult(200, body)])
    poller.poll_once()
    assert poller.stats.no_position == 1 and poller.stats.events_written == 0


def test_invalid_event_is_still_written(tmp_path, clock) -> None:
    body = {"now": CAIRO["now"], "ac": [dict(CAIRO["ac"][0], gs=900.0)]}
    poller, _, writer = make_poller(tmp_path, clock, [HttpResult(200, body)])
    poller.poll_once()
    writer.close()
    assert poller.stats.events_invalid == 1 and len(spool_lines(tmp_path)) == 1


def test_backoff_delay_caps() -> None:
    assert [backoff_delay(n) for n in range(0, 5)] == [0, 1, 2, 4, 8]
    assert backoff_delay(20) == 300


def test_parse_retry_after() -> None:
    assert parse_retry_after(None) is None
    assert parse_retry_after("120") == 120
    assert parse_retry_after("Wed, 16 Dec 2026 00:00:10 GMT", now=1797379200.0) == 10
    assert parse_retry_after("soon") is None


class FakeResponse:
    def __init__(self, status, body=None, headers=None, text=""):
        self.status_code, self._body, self.headers, self.text = status, body, headers or {}, text

    def json(self):
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


class FakeSession:
    def __init__(self, response):
        self.headers: dict[str, str] = {}
        self.response = response
        self.urls: list[str] = []

    def get(self, url, timeout):
        self.urls.append(url)
        if isinstance(self.response, Exception):
            raise self.response
        return self.response


def test_api_client_headers_url_and_results() -> None:
    session = FakeSession(FakeResponse(200, CAIRO))
    client = ApiClient("https://api.example/", user_agent="ua/1", api_key="k", session=session)
    result = client.get_point(POINTS[0])
    assert session.urls == ["https://api.example/v2/point/30.05/31.24/250"]
    assert session.headers["User-Agent"] == "ua/1" and session.headers["x-api-key"] == "k"
    assert result.status == 200 and result.body is CAIRO

    session.response = FakeResponse(429, headers={"Retry-After": "30"}, text="1min")
    assert client.get_point(POINTS[0]) == HttpResult(429, None, 30.0, "1min")

    session.response = FakeResponse(200, ValueError("bad"))
    assert client.get_point(POINTS[0]).status == 0

    session.response = requests.ConnectionError("down")
    assert client.get_point(POINTS[0]) == HttpResult(0, text="ConnectionError")


def test_api_client_without_key_sends_no_key_header() -> None:
    session = FakeSession(FakeResponse(200, CAIRO))
    ApiClient("https://api.example", user_agent="ua", session=session)
    assert "x-api-key" not in session.headers


def test_main_refuses_when_not_live(monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("SOURCE_MODE", "replay")
    monkeypatch.setenv("SPOOL_DIR", str(tmp_path))
    assert poll.main([]) == 2


def test_main_runs_with_max_calls(monkeypatch, tmp_path, capsys) -> None:
    monkeypatch.setenv("SOURCE_MODE", "live")
    monkeypatch.setenv("SPOOL_DIR", str(tmp_path / "spool"))
    monkeypatch.setenv("ADSB_BUDGET_FILE", str(tmp_path / "budget.json"))
    monkeypatch.setattr(poll.ApiClient, "get_point", lambda self, p: HttpResult(200, CAIRO))
    assert poll.main(["--max-calls", "1"]) == 0
    assert json.loads(capsys.readouterr().out)["events_written"] == 31
