"""Prometheus metrics shared by the ingestion services (scraped in Phase 7).

Metric names follow ``adsb_<component>_<what>_<unit>``. Each process serves them on
``INGEST_METRICS_PORT`` (0 = disabled, e.g. in tests).
"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, start_http_server

EVENTS_WRITTEN = Counter(
    "adsb_ingest_events_written_total", "Events appended to the spool", ["source"]
)
EVENTS_INVALID = Counter(
    "adsb_ingest_events_invalid_total",
    "Events that fail schema v1 (still written; Flink routes them to the DLQ)",
    ["source"],
)
EVENTS_DROPPED = Counter(
    "adsb_ingest_events_dropped_total", "Records not turned into events", ["source", "reason"]
)
SPOOL_FILES_ROTATED = Counter("adsb_ingest_spool_rotations_total", "Spool file rotations")
SPOOL_FILES_DELETED = Counter(
    "adsb_ingest_spool_files_deleted_total", "Old spool files removed by retention"
)

# Poller
API_REQUESTS = Counter("adsb_poller_api_requests_total", "adsb.lol API calls", ["outcome"])
API_BUDGET_REMAINING = Gauge(
    "adsb_poller_budget_remaining", "Requests left in the rolling 24 h budget"
)
API_BUDGET_LIMIT = Gauge("adsb_poller_budget_limit", "Configured daily request budget")

# Replayer
REPLAY_LAG = Gauge(
    "adsb_replayer_lag_seconds", "How far the replayer is behind its schedule (wall clock)"
)
REPLAY_PROGRESS = Gauge(
    "adsb_replayer_progress_ratio", "Fraction of the replay day already emitted"
)


def start_metrics_server(port: int) -> None:
    if port > 0:
        start_http_server(port)
