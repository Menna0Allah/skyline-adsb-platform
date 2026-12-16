"""The acceptance injector writes every invalid fixture plus N identical valid events."""

from __future__ import annotations

import json

from conftest import EVENTS_DIR

from ingestion.common.event import validate_event
from ingestion.replayer import inject

NOW = 1797300000000


def test_invalid_lines_all_fail_validation() -> None:
    bad, _ = inject.build_lines(EVENTS_DIR, NOW, copies=3)
    assert len(bad) == len(list((EVENTS_DIR / "invalid").glob("*.json"))) == 8
    for line in bad:
        assert validate_event(json.loads(line)) is not None


def test_duplicates_are_identical_valid_and_current() -> None:
    _, dups = inject.build_lines(EVENTS_DIR, NOW, copies=3)
    assert len(dups) == 3 and len(set(dups)) == 1
    event = json.loads(dups[0])
    assert validate_event(event) is None
    assert event["hex"] == inject.DUP_HEX
    assert event["event_ts"] == NOW - 1000
