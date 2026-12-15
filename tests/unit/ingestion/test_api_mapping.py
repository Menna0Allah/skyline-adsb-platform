"""adsb.lol API response → event mapping (DATA_CONTRACTS §1.5, §3.3), on recorded fixtures."""

from __future__ import annotations

import pytest
from conftest import API_DIR, EVENTS_DIR, load_json

from ingestion.common.event import validate_event
from ingestion.poller.api_mapping import map_aircraft, map_response

INGEST = 1797300000000


@pytest.mark.parametrize(
    ("fixture", "count"),
    [
        ("v2_point_cairo_250nm.json", 31),
        ("v2_point_eastmed_250nm.json", 82),
        ("v2_sqk_7700.json", 0),
    ],
)
def test_fixture_responses_map_to_valid_events(fixture, count) -> None:
    result = map_response(load_json(API_DIR / fixture), INGEST)
    assert len(result.events) == count and result.no_position == 0
    assert all(validate_event(e) is None for e in result.events)


@pytest.mark.parametrize("example", ["api_airborne.json", "api_on_ground.json"])
def test_reproduces_example_events(example) -> None:
    expected = load_json(EVENTS_DIR / "valid" / example)
    events = map_response(load_json(API_DIR / "v2_point_cairo_250nm.json"), INGEST).events
    assert next(e for e in events if e["hex"] == expected["hex"]) == expected


def test_overlapping_circles_currently_differ_by_one_ms() -> None:
    # Same position seen through two circles: `now - seen_pos` differs by 1 ms between the
    # responses, so the event_ids differ. Documented in DATA_CONTRACTS §1.5 (open issue).
    cairo = map_response(load_json(API_DIR / "v2_point_cairo_250nm.json"), INGEST).events
    east = map_response(load_json(API_DIR / "v2_point_eastmed_250nm.json"), INGEST).events
    a = next(e for e in cairo if e["hex"] == "4d2420")
    b = next(e for e in east if e["hex"] == "4d2420")
    assert (a["lat"], a["lon"]) == (b["lat"], b["lon"])
    assert abs(a["event_ts"] - b["event_ts"]) <= 1


NOW = 1797270608500


def test_last_position_and_its_seen_pos() -> None:
    ac = {
        "hex": "ABC123",
        "type": "adsb_icao",
        "lastPosition": {"lat": 30.1, "lon": 31.2, "seen_pos": 75.5},
    }
    event = map_aircraft(ac, NOW, INGEST)
    assert (event["lat"], event["lon"]) == (30.1, 31.2)
    assert event["event_ts"] == NOW - 75500
    assert event["hex"] == "abc123"


def test_no_position_is_dropped_and_counted() -> None:
    body = {
        "now": NOW,
        "ac": [{"hex": "abc123", "type": "mode_s"}, {"hex": "abc124", "lastPosition": {}}],
    }
    result = map_response(body, INGEST)
    assert result.events == [] and result.no_position == 2


def test_track_falls_back_to_true_heading_and_flight_is_trimmed() -> None:
    ac = {
        "hex": "~1a2b3c",
        "type": "tisb_icao",
        "lat": 30.0,
        "lon": 31.0,
        "seen_pos": 0,
        "alt_baro": 12000,
        "true_heading": 365.0,
        "flight": "        ",
        "gs": 250,
        "baro_rate": -1024.4,
        "squawk": "7700",
        "emergency": "general",
        "dbFlags": 1,
    }
    event = map_aircraft(ac, NOW, INGEST)
    assert event["hex"] == "~1a2b3c"
    assert event["track_deg"] == pytest.approx(5.0)
    assert event["flight"] is None
    assert event["gs_kt"] == 250.0 and isinstance(event["gs_kt"], float)
    assert event["baro_rate_fpm"] == -1024
    assert (event["squawk"], event["emergency"], event["db_flags"]) == ("7700", "general", 1)
    assert validate_event(event) is None


def test_missing_ac_list() -> None:
    assert map_response({"now": NOW}, INGEST).events == []
