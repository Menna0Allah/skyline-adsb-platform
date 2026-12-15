"""Small value conversions shared by the API mapping and the trace mapping (DATA_CONTRACTS §3)."""

from __future__ import annotations

from typing import Any


def blank_to_none(value: Any) -> Any:
    """Trim strings; an empty string becomes ``None``. Other values pass through."""
    if isinstance(value, str):
        value = value.strip()
        return value or None
    return value


def round_int(value: Any) -> int | None:
    return None if value is None else round(value)


def map_altitude(alt: Any) -> tuple[int | None, bool]:
    """``"ground"`` → (0, True); number → (int, False); null → (None, False)."""
    if alt == "ground":
        return 0, True
    if alt is None:
        return None, False
    return round(alt), False


def map_track(track: Any) -> float | None:
    """Degrees normalised to [0, 360)."""
    return None if track is None else float(track) % 360
