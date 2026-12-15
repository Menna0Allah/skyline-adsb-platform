"""Synthetic demo incidents injected into a replay (``--scenario demo``, ARCHITECTURE §3.1).

The archive sample has no emergencies, so the demo adds made-up aircraft whose callsigns
start with ``DEMO``. Each one is shaped to trigger one Flink alert rule (ARCHITECTURE §3.3):

* ``emergency_squawk``: cruising, then squawks 7700 → critical alert
* ``rapid_descent``: baro rate −6,000 fpm for minutes (rule: < −5,000 fpm on 2 reports) → warning
* ``holding``: racetrack at constant altitude, 360°+ of turning within 6 min → info

Times are **seconds after the replay starts** on the wall clock, so the incidents appear at
the same moment whatever ``--speed`` is used.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from ingestion.common.event import make_event_id

SCENARIO_DIR = Path(__file__).parent / "scenarios"
NM_PER_DEG_LAT = 60.0


@dataclass
class _State:
    lat: float
    lon: float
    alt_ft: float
    gs_kt: float
    track_deg: float
    rate_fpm: float = 0.0
    squawk: str = "2000"
    emergency: str = "none"

    def advance(self, dt_s: float, turn_rate_dps: float = 0.0) -> None:
        """Move along the current track (flat-earth step, fine for a few minutes)."""
        dist_nm = self.gs_kt * dt_s / 3600.0
        rad = math.radians(self.track_deg)
        self.lat += dist_nm * math.cos(rad) / NM_PER_DEG_LAT
        self.lon += dist_nm * math.sin(rad) / (NM_PER_DEG_LAT * math.cos(math.radians(self.lat)))
        self.alt_ft += self.rate_fpm * dt_s / 60.0
        self.track_deg = (self.track_deg + turn_rate_dps * dt_s) % 360


def _emergency_squawk(p: dict[str, Any], dt: float) -> list[tuple[float, _State]]:
    s = _State(p["lat"], p["lon"], p.get("alt_ft", 36000), p.get("gs_kt", 450), p["track_deg"])
    out = []
    for i in range(int(p.get("duration_s", 600) / dt) + 1):
        t = i * dt
        if t >= p.get("squawk_after_s", 60):
            s.squawk, s.emergency = p.get("squawk", "7700"), p.get("emergency", "general")
        out.append((t, _copy(s)))
        s.advance(dt)
    return out


def _rapid_descent(p: dict[str, Any], dt: float) -> list[tuple[float, _State]]:
    s = _State(p["lat"], p["lon"], p.get("alt_ft", 37000), p.get("gs_kt", 460), p["track_deg"])
    level_off = p.get("level_off_ft", 17000)
    out = []
    for i in range(int(p.get("duration_s", 480) / dt) + 1):
        t = i * dt
        descending = t >= p.get("descend_after_s", 60) and s.alt_ft > level_off
        s.rate_fpm = p.get("rate_fpm", -6000) if descending else 0.0
        out.append((t, _copy(s)))
        s.advance(dt)
        s.alt_ft = max(s.alt_ft, level_off) if descending else s.alt_ft
    return out


def _holding(p: dict[str, Any], dt: float) -> list[tuple[float, _State]]:
    """Racetrack: straight leg, 180° standard-rate turn (3°/s), straight leg, 180° turn …"""
    s = _State(p["lat"], p["lon"], p.get("alt_ft", 15000), p.get("gs_kt", 220), p["track_deg"])
    leg_s, turn_dps = p.get("leg_s", 60), p.get("turn_dps", 3.0)
    lap_s = 2 * leg_s + 2 * (180 / turn_dps)
    out = []
    for i in range(int(p.get("duration_s", 720) / dt) + 1):
        t = i * dt
        phase = t % lap_s
        half = lap_s / 2
        turning = (phase % half) >= leg_s
        out.append((t, _copy(s)))
        s.advance(dt, turn_dps if turning else 0.0)
    return out


_KINDS = {
    "emergency_squawk": _emergency_squawk,
    "rapid_descent": _rapid_descent,
    "holding": _holding,
}


def _copy(s: _State) -> _State:
    return _State(**vars(s))


def load_scenario(name_or_path: str) -> dict[str, Any]:
    path = Path(name_or_path)
    if not path.suffix:
        path = SCENARIO_DIR / f"{name_or_path}.yaml"
    with path.open(encoding="utf-8") as fh:
        scenario = yaml.safe_load(fh)
    for ac in scenario["aircraft"]:
        if ac["kind"] not in _KINDS:
            raise ValueError(f"unknown scenario kind {ac['kind']!r} (known: {sorted(_KINDS)})")
    return scenario


def build_events(
    scenario: dict[str, Any], start_wall_ms: int, ingest_ts: int | None = None
) -> list[dict[str, Any]]:
    """All scenario events, with ``event_ts`` = start + offset. Sorted by ``event_ts``."""
    dt = float(scenario.get("interval_s", 5))
    events = []
    for ac in scenario["aircraft"]:
        for t, s in _KINDS[ac["kind"]](ac, dt):
            event_ts = start_wall_ms + round((ac["start_s"] + t) * 1000)
            lat, lon = round(s.lat, 6), round(s.lon, 6)
            events.append(
                {
                    "schema_version": 1,
                    "event_id": make_event_id(ac["hex"], event_ts, lat, lon),
                    "hex": ac["hex"],
                    "flight": ac["flight"],
                    "registration": ac.get("registration"),
                    "aircraft_type": ac.get("aircraft_type"),
                    "category": ac.get("category", "A3"),
                    "db_flags": 0,
                    "lat": lat,
                    "lon": lon,
                    "alt_baro_ft": round(s.alt_ft),
                    "on_ground": False,
                    "gs_kt": float(s.gs_kt),
                    "track_deg": round(s.track_deg % 360, 2),
                    "baro_rate_fpm": round(s.rate_fpm),
                    "squawk": s.squawk,
                    "emergency": s.emergency,
                    "source_type": "adsb_icao",
                    "event_ts": event_ts,
                    "ingest_ts": ingest_ts if ingest_ts is not None else event_ts,
                    "source": "replay",
                    "source_event_ts": None,
                }
            )
    events.sort(key=lambda e: (e["event_ts"], e["hex"]))
    return events
