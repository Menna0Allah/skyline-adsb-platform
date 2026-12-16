"""Register partition folders with Hive: ``MSCK REPAIR TABLE … ADD PARTITIONS``.

The statement of ``make hive-partitions``.

Idempotent: known partitions stay, nothing is dropped. Runs through ``hiveserver2_default``.
"""

from __future__ import annotations

import logging

log = logging.getLogger(__name__)
HIVE_CONN_ID = "hiveserver2_default"
DATABASE = "adsb"

LIVE_TABLES = ("raw_live_positions", "raw_live_invalid")
DAILY_TABLES = (
    "raw_official_positions",
    "clean_positions",
    "flights",
    "reconcile",
    "daily_kpis",
    "dq_results",
)


def repair(tables: tuple[str, ...] | list[str]) -> dict[str, int]:
    """MSCK every table; returns the partition count per table afterwards."""
    from airflow.providers.apache.hive.hooks.hive import HiveServer2Hook

    hook = HiveServer2Hook(hiveserver2_conn_id=HIVE_CONN_ID)
    counts: dict[str, int] = {}
    for table in tables:
        hook.run(f"MSCK REPAIR TABLE {DATABASE}.{table} ADD PARTITIONS")
        counts[table] = len(hook.get_records(f"SHOW PARTITIONS {DATABASE}.{table}"))
        log.info("adsb.%s: %d partitions", table, counts[table])
    return counts
