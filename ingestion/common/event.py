"""Position event v1: the one contract shared by the poller, the replayer and the Flink jobs.

The canonical contract is the JSON Schema in ``schemas/position_event.v1.schema.json``
(docs/DATA_CONTRACTS.md §3). The pydantic model below mirrors it field by field so Python
code gets typed access and fast validation; ``tests/unit/ingestion/test_event.py`` proves
the two agree on every example event.

Producers do **not** drop invalid events: they write them to the spool anyway and count
them, so the Flink job can route them to the DLQ with an ``error_reason`` (ARCHITECTURE §3.3).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

# These live in ingestion.common.ids (stdlib only, also used by the Spark jobs) and are re-exported
# here, so `from ingestion.common.event import make_event_id` keeps working.
from ingestion.common.ids import MIN_EPOCH_MS, SCHEMA_VERSION, make_event_id

__all__ = [
    "FIELD_ORDER",
    "MIN_EPOCH_MS",
    "SCHEMA_PATH",
    "SCHEMA_VERSION",
    "PositionEvent",
    "load_canonical_schema",
    "make_event_id",
    "to_json_line",
    "validate_event",
]

SCHEMA_PATH = Path(__file__).parent / "schemas" / "position_event.v1.schema.json"

Source = Literal["live", "replay", "receiver"]
Emergency = Literal[
    "none", "general", "lifeguard", "minfuel", "nordo", "unlawful", "downed", "reserved"
]
EpochMs = Annotated[int, Field(ge=MIN_EPOCH_MS)]


class PositionEvent(BaseModel):
    """One aircraft position (schema v1). Field order = wire order."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    schema_version: Literal[1]
    event_id: Annotated[str, Field(pattern=r"^[0-9a-f]{40}$")]
    hex: Annotated[str, Field(pattern=r"^~?[0-9a-f]{6}$")]
    flight: Annotated[str, Field(min_length=1, max_length=8)] | None = None
    registration: Annotated[str, Field(min_length=1, max_length=16)] | None = None
    aircraft_type: Annotated[str, Field(min_length=1, max_length=8)] | None = None
    category: Annotated[str, Field(pattern=r"^[A-D][0-7]$")] | None = None
    db_flags: Annotated[int, Field(ge=0, le=255)] | None = None
    lat: Annotated[float, Field(ge=-90, le=90)]
    lon: Annotated[float, Field(ge=-180, le=180)]
    alt_baro_ft: Annotated[int, Field(ge=-1500, le=60000)] | None = None
    on_ground: bool
    gs_kt: Annotated[float, Field(ge=0, le=800)] | None = None
    track_deg: Annotated[float, Field(ge=0, lt=360)] | None = None
    baro_rate_fpm: Annotated[int, Field(ge=-30000, le=30000)] | None = None
    squawk: Annotated[str, Field(pattern=r"^[0-7]{4}$")] | None = None
    emergency: Emergency | None = None
    source_type: Annotated[str, Field(pattern=r"^[a-z0-9_]{1,32}$")]
    event_ts: EpochMs
    ingest_ts: EpochMs
    source: Source
    source_event_ts: EpochMs | None = None


# Wire order of the fields, used by to_json_line so every producer writes identical lines.
FIELD_ORDER: tuple[str, ...] = tuple(PositionEvent.model_fields)


def validate_event(event: dict[str, Any]) -> str | None:
    """Return ``None`` when the event is valid, else a short ``field: message`` error."""
    try:
        PositionEvent.model_validate(event)
    except ValidationError as exc:
        first = exc.errors()[0]
        where = ".".join(str(p) for p in first["loc"]) or "(root)"
        return f"{where}: {first['msg']}"
    return None


def to_json_line(event: dict[str, Any]) -> str:
    """Serialize one event as a compact NDJSON line (no trailing newline), fields in wire order."""
    ordered = {k: event[k] for k in FIELD_ORDER if k in event}
    # Unknown keys are kept (at the end) so the DLQ path can still see them.
    ordered.update({k: v for k, v in event.items() if k not in ordered})
    return json.dumps(ordered, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def load_canonical_schema() -> dict[str, Any]:
    with SCHEMA_PATH.open(encoding="utf-8") as fh:
        return json.load(fh)


if __name__ == "__main__":  # pragma: no cover - developer helper
    # `python -m ingestion.common.event` prints the JSON Schema generated from the pydantic model.
    print(json.dumps(PositionEvent.model_json_schema(), indent=2))
