"""DAG ``adsb_hourly_partitions``: register Flink job 2's new hour folders with Hive (task 6.4).

Every hour at minute 15: ``MSCK REPAIR TABLE … ADD PARTITIONS`` on ``raw_live_positions`` and
``raw_live_invalid`` (the statement of ``make hive-partitions``). Idempotent and catch-up free: one
run registers every folder that exists, so missed hours need no backfill.
"""

from __future__ import annotations

from datetime import timedelta

from airflow.sdk import DAG, task
from airflow.timetables.trigger import CronTriggerTimetable

from adsb_lib import alerts, hive, settings

with DAG(
    dag_id="adsb_hourly_partitions",
    description="Hourly: register new raw live partitions with Hive",
    schedule=CronTriggerTimetable("15 * * * *", timezone="UTC"),
    start_date=settings.DAILY_START,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": alerts.task_failed,
    },
    tags=["adsb", "hive"],
    doc_md=__doc__,
):

    @task(execution_timeout=timedelta(minutes=20))
    def register_live_partitions() -> dict[str, int]:
        return hive.repair(hive.LIVE_TABLES)

    register_live_partitions()
