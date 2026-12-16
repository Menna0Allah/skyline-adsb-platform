"""Event identity helpers of position event v1 (DATA_CONTRACTS §3.2). Standard library only.

Shared by the producers and the Spark batch jobs, which run on executors without pydantic;
``ingestion.common.event`` re-exports them.
"""

from __future__ import annotations

import hashlib

SCHEMA_VERSION = 1

# Lower bound for every epoch-ms timestamp: 2000-01-01T00:00:00Z.
MIN_EPOCH_MS = 946_684_800_000


def make_event_id(hex_: str, event_ts: int, lat: float, lon: float) -> str:
    """sha1 of ``<hex>|<event_ts>|<lat %.6f>|<lon %.6f>`` (DATA_CONTRACTS §3.2)."""
    canonical = f"{hex_}|{event_ts}|{lat:.6f}|{lon:.6f}"
    return hashlib.sha1(canonical.encode("utf-8")).hexdigest()
