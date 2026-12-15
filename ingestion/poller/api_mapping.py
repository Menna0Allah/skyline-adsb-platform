"""adsb.lol API response (``V2Response_Model``) → position events v1 (DATA_CONTRACTS §1.5, §3.3).

Pure functions, no I/O.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

from ingestion.common.event import SCHEMA_VERSION, make_event_id
from ingestion.common.mapping import blank_to_none, map_altitude, map_track, round_int


@dataclass
class MappingResult:
    events: list[dict[str, Any]] = field(default_factory=list)
    no_position: int = 0


def map_aircraft(
    ac: dict[str, Any],
    now_ms: int,
    ingest_ts: int,
    source: Literal["live", "receiver"] = "live",
) -> dict[str, Any] | None:
    """Map one ``V2Response_AcItem``. Returns ``None`` when it has no position at all."""
    lat, lon, seen_pos = ac.get("lat"), ac.get("lon"), ac.get("seen_pos")
    if lat is None or lon is None:
        last = ac.get("lastPosition") or {}
        lat, lon, seen_pos = last.get("lat"), last.get("lon"), last.get("seen_pos")
        if lat is None or lon is None:
            return None

    hex_ = str(ac["hex"]).lower()
    event_ts = now_ms - round((seen_pos or 0) * 1000)
    alt_ft, on_ground = map_altitude(ac.get("alt_baro"))
    track = ac.get("track")
    if track is None:
        track = ac.get("true_heading")
    gs = ac.get("gs")

    return {
        "schema_version": SCHEMA_VERSION,
        "event_id": make_event_id(hex_, event_ts, lat, lon),
        "hex": hex_,
        "flight": blank_to_none(ac.get("flight")),
        "registration": blank_to_none(ac.get("r")),
        "aircraft_type": blank_to_none(ac.get("t")),
        "category": blank_to_none(ac.get("category")),
        "db_flags": ac.get("dbFlags"),
        "lat": lat,
        "lon": lon,
        "alt_baro_ft": alt_ft,
        "on_ground": on_ground,
        "gs_kt": None if gs is None else float(gs),
        "track_deg": map_track(track),
        "baro_rate_fpm": round_int(ac.get("baro_rate")),
        "squawk": blank_to_none(ac.get("squawk")),
        "emergency": blank_to_none(ac.get("emergency")),
        "source_type": ac.get("type"),
        "event_ts": event_ts,
        "ingest_ts": ingest_ts,
        "source": source,
        "source_event_ts": None,
    }


def map_response(response: dict[str, Any], ingest_ts: int) -> MappingResult:
    """Map a whole API response. ``now`` (ms) is the time base for every ``event_ts``."""
    result = MappingResult()
    now_ms = int(response["now"])
    for ac in response.get("ac") or ():
        event = map_aircraft(ac, now_ms, ingest_ts)
        if event is None:
            result.no_position += 1
        else:
            result.events.append(event)
    return result
