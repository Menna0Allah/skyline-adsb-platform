"""The pydantic model must agree with the canonical JSON Schema on every example event."""

from __future__ import annotations

import json

import jsonschema
import pytest
from conftest import EVENTS_DIR, load_json

from ingestion.common.event import (
    FIELD_ORDER,
    PositionEvent,
    load_canonical_schema,
    make_event_id,
    to_json_line,
    validate_event,
)

SCHEMA = load_canonical_schema()
VALIDATOR = jsonschema.Draft202012Validator(SCHEMA)
VALID = sorted((EVENTS_DIR / "valid").glob("*.json"))
INVALID = sorted((EVENTS_DIR / "invalid").glob("*.json"))


def test_model_fields_match_schema() -> None:
    assert list(FIELD_ORDER) == list(SCHEMA["properties"])
    required = {n for n, f in PositionEvent.model_fields.items() if f.is_required()}
    assert required == set(SCHEMA["required"])


@pytest.mark.parametrize("path", VALID, ids=lambda p: p.stem)
def test_valid_examples_pass_both(path) -> None:
    event = load_json(path)
    assert VALIDATOR.is_valid(event)
    assert validate_event(event) is None


@pytest.mark.parametrize("path", INVALID, ids=lambda p: p.stem)
def test_invalid_examples_fail_both(path) -> None:
    event = load_json(path)["event"]
    assert not VALIDATOR.is_valid(event)
    assert validate_event(event) is not None


@pytest.mark.parametrize("path", VALID, ids=lambda p: p.stem)
def test_event_id_matches_examples(path) -> None:
    e = load_json(path)
    assert make_event_id(e["hex"], e["event_ts"], e["lat"], e["lon"]) == e["event_id"]


def test_event_id_canonical_string() -> None:
    # DATA_CONTRACTS §3.2 example string
    import hashlib

    expected = hashlib.sha1(b"010246|1797300023080|26.714676|50.440772").hexdigest()
    assert make_event_id("010246", 1797300023080, 26.714676, 50.440772) == expected
    # exactly 6 decimals: tiny float noise does not change the id
    assert make_event_id("010246", 1, 26.7146760000001, 50.44077199999) == make_event_id(
        "010246", 1, 26.714676, 50.440772
    )


def test_to_json_line_is_compact_and_ordered() -> None:
    event = load_json(VALID[0])
    shuffled = dict(reversed(list(event.items())))
    line = to_json_line(shuffled)
    assert "\n" not in line and ", " not in line
    assert list(json.loads(line)) == list(FIELD_ORDER)


def test_to_json_line_keeps_unknown_fields_last() -> None:
    event = dict(load_json(VALID[0]), extra_field=1)
    assert list(json.loads(to_json_line(event)))[-1] == "extra_field"


def test_to_json_line_rejects_nan() -> None:
    event = dict(load_json(VALID[0]), gs_kt=float("nan"))
    with pytest.raises(ValueError):
        to_json_line(event)


def test_validate_event_reports_field() -> None:
    event = dict(load_json(VALID[0]), gs_kt=807.9)
    assert validate_event(event).startswith("gs_kt:")
