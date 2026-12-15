"""Demo scenarios must trigger the three Flink alert rules of ARCHITECTURE §3.3."""

from __future__ import annotations

import itertools

import pytest

from ingestion.common.event import validate_event
from ingestion.replayer.scenarios import build_events, load_scenario

START = 1797300000000


@pytest.fixture(scope="module")
def events():
    return build_events(load_scenario("demo"), START)


def by_flight(events, flight):
    return [e for e in events if e["flight"] == flight]


def test_all_events_valid_and_unique(events) -> None:
    assert all(validate_event(e) is None for e in events)
    assert len({e["event_id"] for e in events}) == len(events)
    assert [e["event_ts"] for e in events] == sorted(e["event_ts"] for e in events)


def test_emergency_squawk(events) -> None:
    track = by_flight(events, "DEMO7700")
    assert track[0]["event_ts"] == START + 120_000 and track[0]["squawk"] == "2000"
    emergency = [e for e in track if e["squawk"] == "7700"]
    assert emergency[0]["event_ts"] == START + 180_000
    assert all(e["emergency"] == "general" for e in emergency)


def test_rapid_descent_has_two_consecutive_reports_below_minus_5000(events) -> None:
    rates = [e["baro_rate_fpm"] for e in by_flight(events, "DEMODSC1")]
    assert any(a < -5000 and b < -5000 for a, b in itertools.pairwise(rates))
    alts = [e["alt_baro_ft"] for e in by_flight(events, "DEMODSC1")]
    assert alts[0] == 37000 and min(alts) >= 17000 and alts[-1] == 17000


def test_holding_turns_360_within_6_minutes_at_constant_altitude(events) -> None:
    track = by_flight(events, "DEMOHLD1")
    assert {e["alt_baro_ft"] for e in track} == {15000}
    window = [e for e in track if e["event_ts"] < track[0]["event_ts"] + 360_000]
    turned = 0.0
    for a, b in itertools.pairwise(window):
        turned += abs((b["track_deg"] - a["track_deg"] + 180) % 360 - 180)
    assert turned >= 360


def test_unknown_kind_is_rejected(tmp_path) -> None:
    path = tmp_path / "bad.yaml"
    path.write_text("aircraft:\n  - kind: loop_the_loop\n")
    with pytest.raises(ValueError, match="unknown scenario kind"):
        load_scenario(str(path))
