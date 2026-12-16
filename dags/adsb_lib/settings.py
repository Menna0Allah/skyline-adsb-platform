"""Settings of the batch DAGs, from the environment (``.env`` → compose → Airflow containers)."""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path


def _flag(name: str, default: str = "off") -> bool:
    value = os.environ.get(name, default).strip().lower()
    if value not in {"on", "off", "true", "false", "1", "0"}:
        raise ValueError(f"{name} must be on or off, got {value!r}")
    return value in {"on", "true", "1"}


# Official archive (DATA_CONTRACTS §2): ~3.2 GB per day and instance, so downloading is opt-in.
ARCHIVE_DIR = Path(os.environ.get("ARCHIVE_DIR", "/data/archive"))
ARCHIVE_DOWNLOAD = _flag("ADSB_ARCHIVE_DOWNLOAD")
# Delete a downloaded release after its ingest succeeded (folders put there by hand are always kept)
ARCHIVE_KEEP = _flag("ADSB_ARCHIVE_KEEP")
# Average download speed cap in KB/s (0 = no limit), so the connection stays usable
DOWNLOAD_MAX_KB_S = int(os.environ.get("ADSB_DOWNLOAD_MAX_KB_S", "0") or 0)
OFFICIAL_INSTANCES = [
    i.strip() for i in os.environ.get("ADSB_OFFICIAL_INSTANCES", "prod-0").split(",") if i.strip()
]
# off: scheduled (nightly/catchup) runs end at once without doing anything; backfill and manual runs
# still work. For development, where no release is downloaded every night.
NIGHTLY = _flag("ADSB_NIGHTLY", "on")
# Wait for all 24 hours of raw/live before cleaning (off while there is no live feed in dev)
REQUIRE_LIVE = _flag("ADSB_REQUIRE_LIVE")
# First data day of adsb_daily's schedule (its first run is the next morning)
DAILY_START = datetime.fromisoformat(os.environ.get("ADSB_DAILY_START", "2026-12-13")).replace(
    tzinfo=UTC
)
WEBHDFS_URL = os.environ.get("WEBHDFS_URL", "http://namenode:9870/webhdfs/v1")
DATA_ROOT_PATH = "/data"  # HDFS path of the data lake (jobs.DEFAULT_DATA_ROOT)
