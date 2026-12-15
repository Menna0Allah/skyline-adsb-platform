"""Archive trace (``trace_full_<hex>.json``) → position event v1 (DATA_CONTRACTS §2.3–2.5, §3.4).

Pure functions, no I/O, so they are easy to test and could be reused by Spark ``ingest_official``.

A *template* is an event without the time fields that depend on when it is replayed
(``event_ts``, ``ingest_ts``, ``event_id``). :func:`finalize` adds them.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from ingestion.common.config import BBox
from ingestion.common.event import SCHEMA_VERSION, make_event_id
from ingestion.common.mapping import blank_to_none, map_altitude, map_track, round_int

# Trace row columns (DATA_CONTRACTS §2.4)
T_OFFSET, LAT, LON, ALT, GS, TRACK, FLAGS, VERT_RATE, DETAILS, SOURCE_TYPE = range(10)
ROW_LEN = 14

FLAG_STALE = 1
FLAG_NEW_LEG = 2
FLAG_GEOM_RATE = 4
FLAG_GEOM_ALT = 8

# Values carried forward from sparse `details` objects, per aircraft.
_CARRIED = ("flight", "squawk", "emergency", "category")


def has_row_in_bbox(doc: dict[str, Any], bbox: BBox) -> bool:
    """Cheap pre-filter: does any row of the trace fall inside the region?"""
    for row in doc.get("trace", ()):
        lat, lon = row[LAT], row[LON]
        if lat is not None and lon is not None and bbox.contains(lat, lon):
            return True
    return False


def iter_templates(doc: dict[str, Any], bbox: BBox | None = None) -> Iterator[dict[str, Any]]:
    """Yield one template per trace row that has a position (and is inside ``bbox`` if given).

    ``details`` values are carried forward over **all** rows, including rows outside the
    region, so an aircraft entering the region already has its callsign and squawk.
    """
    hex_ = str(doc["icao"]).lower()
    base_s = float(doc["timestamp"])
    registration = blank_to_none(doc.get("r"))
    aircraft_type = blank_to_none(doc.get("t"))
    db_flags = doc.get("dbFlags")
    carried: dict[str, Any] = dict.fromkeys(_CARRIED)

    for row in doc.get("trace", ()):
        details = row[DETAILS] if len(row) > DETAILS else None
        if isinstance(details, dict):
            for key in _CARRIED:
                if key in details:
                    carried[key] = blank_to_none(details[key])

        lat, lon = row[LAT], row[LON]
        if lat is None or lon is None:
            continue
        if bbox is not None and not bbox.contains(lat, lon):
            continue

        flags = row[FLAGS] or 0
        if flags & FLAG_GEOM_RATE:
            rate = details.get("baro_rate") if isinstance(details, dict) else None
        else:
            rate = row[VERT_RATE]
        alt_ft, on_ground = map_altitude(row[ALT])
        gs = row[GS]

        yield {
            "schema_version": SCHEMA_VERSION,
            "hex": hex_,
            "flight": carried["flight"],
            "registration": registration,
            "aircraft_type": aircraft_type,
            "category": carried["category"],
            "db_flags": db_flags,
            "lat": lat,
            "lon": lon,
            "alt_baro_ft": alt_ft,
            "on_ground": on_ground,
            "gs_kt": None if gs is None else float(gs),
            "track_deg": map_track(row[TRACK]),
            "baro_rate_fpm": round_int(rate),
            "squawk": carried["squawk"],
            "emergency": carried["emergency"],
            "source_type": row[SOURCE_TYPE] if len(row) > SOURCE_TYPE else None,
            "source": "replay",
            "source_event_ts": round((base_s + row[T_OFFSET]) * 1000),
        }


def finalize(template: dict[str, Any], event_ts: int, ingest_ts: int) -> dict[str, Any]:
    """Add the replay-time fields to a template and return a complete event."""
    event = dict(template)
    event["event_ts"] = event_ts
    event["ingest_ts"] = ingest_ts
    event["event_id"] = make_event_id(event["hex"], event_ts, event["lat"], event["lon"])
    return event
