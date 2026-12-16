"""Region bounding box (``REGION_BBOX``). Standard library only.

Shared by the producers and the Spark batch jobs, which run on executors without pydantic
(ADR-0013/0014); ``ingestion.common.config`` re-exports it.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class BBox:
    """Region bounding box in degrees (``REGION_BBOX=min_lat,min_lon,max_lat,max_lon``)."""

    min_lat: float
    min_lon: float
    max_lat: float
    max_lon: float

    @classmethod
    def parse(cls, text: str) -> BBox:
        parts = [float(p) for p in text.split(",")]
        if len(parts) != 4:
            raise ValueError(f"REGION_BBOX needs 4 numbers, got {text!r}")
        box = cls(*parts)
        if not (box.min_lat < box.max_lat and box.min_lon < box.max_lon):
            raise ValueError(f"REGION_BBOX min must be < max, got {text!r}")
        return box

    def contains(self, lat: float | None, lon: float | None) -> bool:
        if lat is None or lon is None:
            return False
        return self.min_lat <= lat <= self.max_lat and self.min_lon <= lon <= self.max_lon

    def __str__(self) -> str:
        return f"{self.min_lat},{self.min_lon},{self.max_lat},{self.max_lon}"
