"""Config parsing and JSON logging."""

from __future__ import annotations

import json
import logging

import pytest

from ingestion.common.config import BBox, PollerSettings, QueryPoint, ReplayerSettings
from ingestion.common.logs import JsonFormatter, setup_logging


def test_bbox_parse_and_contains() -> None:
    box = BBox.parse("21.0, 24.0, 37.5, 37.0")
    assert box.contains(30.05, 31.24) and not box.contains(40, 31) and not box.contains(None, 31)
    assert str(box) == "21.0,24.0,37.5,37.0"
    for bad in ("1,2,3", "30,30,20,40"):
        with pytest.raises(ValueError):
            BBox.parse(bad)


def test_query_points() -> None:
    pts = QueryPoint.parse_many("30.05,31.24,250; 34.5,32.5,100;")
    assert pts == [QueryPoint(30.05, 31.24, 250), QueryPoint(34.5, 32.5, 100)]
    for bad in ("", "30,31,251", "95,31,100"):
        with pytest.raises(ValueError):
            QueryPoint.parse_many(bad)


def test_settings_from_env(monkeypatch) -> None:
    monkeypatch.setenv("ADSB_QUERY_POINTS", "30,31,200")
    monkeypatch.setenv("ADSB_DAILY_REQUEST_BUDGET", "5")
    monkeypatch.setenv("INGEST_METRICS_PORT", "9101")
    monkeypatch.setenv("REPLAY_SPEED", "30")
    poller = PollerSettings()
    assert poller.query_points == [QueryPoint(30, 31, 200)]
    assert poller.adsb_daily_request_budget == 5 and poller.metrics_port == 9101
    assert ReplayerSettings().replay_speed == 30
    assert poller.bbox.contains(30.05, 31.24)
    monkeypatch.setenv("REGION_BBOX", "1,2")
    with pytest.raises(ValueError):
        ReplayerSettings()


def test_json_log_lines(capsys) -> None:
    log = setup_logging("test-svc", "INFO")
    log.info("hello", extra={"events": 3})
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        log.exception("failed")
    lines = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    assert lines[0]["msg"] == "hello" and lines[0]["events"] == 3
    assert lines[0]["service"] == "test-svc" and lines[0]["ts"].endswith("Z")
    assert "RuntimeError: boom" in lines[1]["exc"]
    assert isinstance(logging.getLogger().handlers[0].formatter, JsonFormatter)
