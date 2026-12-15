"""Configuration for the ingestion services, read from environment variables (.env).

Every variable is documented in ``.env.example``. Nothing here has a host, port or path
that cannot be overridden.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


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


@dataclass(frozen=True)
class QueryPoint:
    """One poller circle: ``lat,lon,radius_nm``."""

    lat: float
    lon: float
    radius_nm: int

    @classmethod
    def parse_many(cls, text: str) -> list[QueryPoint]:
        points = []
        for chunk in filter(None, (c.strip() for c in text.split(";"))):
            lat, lon, radius = (p.strip() for p in chunk.split(","))
            point = cls(float(lat), float(lon), int(radius))
            if not (-90 <= point.lat <= 90 and -180 <= point.lon <= 180):
                raise ValueError(f"query point out of range: {chunk!r}")
            if not 1 <= point.radius_nm <= 250:
                raise ValueError(f"radius must be 1..250 nm (API max), got {chunk!r}")
            points.append(point)
        if not points:
            raise ValueError("ADSB_QUERY_POINTS is empty")
        return points


class IngestSettings(BaseSettings):
    """Settings shared by the poller and the replayer."""

    model_config = SettingsConfigDict(env_file=None, extra="ignore", case_sensitive=False)

    source_mode: Literal["replay", "live", "receiver"] = "replay"
    region_bbox: str = "21.0,24.0,37.5,37.0"

    # Spool (read by Flume Taildir)
    spool_dir: Path = Path("/var/spool/adsb")
    spool_fsync_interval_s: float = Field(default=1.0, ge=0)
    spool_retention_h: int = Field(default=24, ge=1)

    # Observability
    log_level: str = "INFO"
    metrics_port: int = Field(default=0, ge=0, le=65535, alias="INGEST_METRICS_PORT")

    @field_validator("region_bbox")
    @classmethod
    def _check_bbox(cls, value: str) -> str:
        BBox.parse(value)
        return value

    @property
    def bbox(self) -> BBox:
        return BBox.parse(self.region_bbox)


class ReplayerSettings(IngestSettings):
    archive_dir: Path = Path("/data/archive")
    replay_data_dir: Path = Path("/data/replay")
    replay_instance: str = "prod-0"
    replay_date: str = ""
    replay_speed: float = Field(default=10.0, gt=0, le=60)
    replay_start_time: str = "00:00"
    replay_prepare_workers: int = Field(default=4, ge=1, le=32)


class PollerSettings(IngestSettings):
    adsb_api_base_url: str = "https://api.adsb.lol"
    adsb_api_key: str = ""
    adsb_daily_request_budget: int = Field(default=450, ge=1)
    adsb_poll_interval_s: float = Field(default=180.0, ge=1)
    adsb_user_agent: str = "skyline-adsb-platform/0.1"
    adsb_query_points: str = "30.05,31.24,250"
    adsb_request_timeout_s: float = Field(default=20.0, gt=0)
    adsb_budget_file: Path = Path("/var/lib/adsb-poller/budget.json")

    @field_validator("adsb_query_points")
    @classmethod
    def _check_points(cls, value: str) -> str:
        QueryPoint.parse_many(value)
        return value

    @property
    def query_points(self) -> list[QueryPoint]:
        return QueryPoint.parse_many(self.adsb_query_points)
