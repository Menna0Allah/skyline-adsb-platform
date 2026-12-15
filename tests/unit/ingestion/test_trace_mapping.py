"""Archive trace → event mapping (DATA_CONTRACTS §2.5, §3.4)."""

from __future__ import annotations

import pytest
from conftest import EVENTS_DIR, all_trace_files, load_json, load_trace

from ingestion.common.config import BBox
from ingestion.common.event import validate_event
from ingestion.common.mapping import blank_to_none, map_altitude, map_track
from ingestion.replayer.trace_mapping import finalize, has_row_in_bbox, iter_templates

REGION = BBox.parse("21.0,24.0,37.5,37.0")


def _doc(rows, **extra):
    base = {"icao": "ABC123", "timestamp": 1797120000.0, "r": "SU-XYZ", "t": "B738", "dbFlags": 1}
    base.update(extra)
    base["trace"] = rows
    return base


def _row(
    t, lat, lon, alt=10000, gs=300.0, track=90.0, flags=0, rate=0, details=None, st="adsb_icao"
):
    return [t, lat, lon, alt, gs, track, flags, rate, details, st, None, None, None, None]


def test_reproduces_replay_example_event() -> None:
    expected = load_json(EVENTS_DIR / "valid" / "replay_airborne.json")
    templates = list(iter_templates(load_trace("trace_full_010246.json")))
    tpl = next(t for t in templates if t["source_event_ts"] == expected["source_event_ts"])
    shift = expected["event_ts"] - expected["source_event_ts"]
    event = finalize(tpl, tpl["source_event_ts"] + shift, expected["ingest_ts"])
    assert event == expected


def test_all_fixture_traces_match_phase0_evidence() -> None:
    # Task 0.6: 32,420 events from the 20 traces, exactly one schema violation (gs 807.9 kt).
    events, errors = 0, []
    for path in all_trace_files():
        for tpl in iter_templates(load_trace(path.name)):
            events += 1
            error = validate_event(finalize(tpl, tpl["source_event_ts"], tpl["source_event_ts"]))
            if error:
                errors.append(error)
    assert events == 32_420
    assert len(errors) == 1 and errors[0].startswith("gs_kt")


def test_callsign_and_squawk_are_carried_forward() -> None:
    rows = [
        _row(0, 30, 31),
        _row(1, 30, 31, details={"flight": "MSR123  ", "squawk": "1234", "category": "A3"}),
        _row(2, 30, 31),
        _row(3, 30, 31, details={"squawk": "7700", "emergency": "general"}),
        _row(4, 30, 31, details={"flight": "  "}),
    ]
    out = list(iter_templates(_doc(rows)))
    assert out[0]["flight"] is None and out[0]["squawk"] is None
    assert out[2]["flight"] == "MSR123" and out[2]["squawk"] == "1234"
    assert out[3]["squawk"] == "7700" and out[3]["emergency"] == "general"
    assert out[3]["flight"] == "MSR123" and out[3]["category"] == "A3"
    assert out[4]["flight"] is None  # blank callsign clears it


def test_details_outside_region_still_carry_into_region() -> None:
    rows = [_row(0, 50, 10, details={"flight": "DLH1"}), _row(1, 30, 31)]
    out = list(iter_templates(_doc(rows), REGION))
    assert len(out) == 1 and out[0]["flight"] == "DLH1"


def test_ground_null_altitude_and_null_position() -> None:
    rows = [
        _row(0, 30, 31, alt="ground", track=None),
        _row(1, 30, 31, alt=None),
        _row(2, None, None),
    ]
    out = list(iter_templates(_doc(rows)))
    assert len(out) == 2  # row without position skipped
    assert (out[0]["alt_baro_ft"], out[0]["on_ground"], out[0]["track_deg"]) == (0, True, None)
    assert (out[1]["alt_baro_ft"], out[1]["on_ground"]) == (None, False)


def test_geometric_rate_flag_uses_details_baro_rate() -> None:
    rows = [
        _row(0, 30, 31, flags=4, rate=-640, details={"baro_rate": -512}),
        _row(1, 30, 31, flags=4, rate=-640),
        _row(2, 30, 31, flags=0, rate=-640.4),
    ]
    out = list(iter_templates(_doc(rows)))
    assert [o["baro_rate_fpm"] for o in out] == [-512, None, -640]


def test_static_fields_and_time() -> None:
    out = next(iter(iter_templates(_doc([_row(23.08, 30, 31, track=370.5)], r="", dbFlags=None))))
    assert out["hex"] == "abc123"
    assert out["registration"] is None and out["aircraft_type"] == "B738"
    assert out["db_flags"] is None
    assert out["track_deg"] == pytest.approx(10.5)
    assert out["source_event_ts"] == 1797120023080
    assert out["source"] == "replay" and "event_ts" not in out


def test_bbox_filter_and_prefilter() -> None:
    inside, outside = _row(0, 30, 31), _row(1, 50, 10)
    assert has_row_in_bbox(_doc([outside, inside]), REGION)
    assert not has_row_in_bbox(_doc([outside, _row(2, None, None)]), REGION)
    assert len(list(iter_templates(_doc([outside, inside]), REGION))) == 1


def test_finalize_adds_time_fields_without_mutating() -> None:
    tpl = next(iter_templates(_doc([_row(0, 30, 31)])))
    event = finalize(tpl, 1797300000000, 1797300000500)
    assert "event_ts" not in tpl
    assert event["event_ts"] == 1797300000000 and event["ingest_ts"] == 1797300000500
    assert len(event["event_id"]) == 40 and validate_event(event) is None


def test_shared_helpers() -> None:
    assert blank_to_none("  ") is None and blank_to_none(" A ") == "A" and blank_to_none(5) == 5
    assert map_altitude("ground") == (0, True)
    assert map_altitude(1234.6) == (1235, False)
    assert map_altitude(None) == (None, False)
    assert map_track(None) is None and map_track(360.0) == 0.0
