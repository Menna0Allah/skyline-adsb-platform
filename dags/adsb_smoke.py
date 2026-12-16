"""DAG ``adsb_smoke``: proves the batch toolchain end to end (task 6.1, ADR-0013).

1. ``hive_databases``: HiveServer2 answers through the Airflow connection ``hiveserver2_default``
   and the catalog database ``adsb`` exists (the same path ``adsb_hourly_partitions`` will use).
2. ``spark_smoke``: ``batch/jobs/smoke.py`` on YARN in cluster mode, submitted and then tracked
   through the ResourceManager REST API like every Spark task (``adsb_lib.spark``); the job checks
   Python 3.12 on driver and executors and an HDFS Parquet round trip. The driver's output is in
   the YARN logs (``make spark-logs APP=…``).

Manual only (no schedule). Run it with ``make airflow CMD="dags test adsb_smoke"`` or from the UI.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.providers.apache.hive.hooks.hive import HiveServer2Hook
from airflow.sdk import DAG, task

from adsb_lib.spark import spark_job

with DAG(
    dag_id="adsb_smoke",
    description="Toolchain check: HiveServer2 connection + PySpark job on YARN",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    tags=["adsb", "smoke"],
    doc_md=__doc__,
):

    @task
    def hive_databases() -> list[str]:
        databases = [row[0] for row in HiveServer2Hook().get_records("show databases")]
        if "adsb" not in databases:
            raise RuntimeError(f"no database adsb in Hive (found {databases}): run make hive-ddl")
        return databases

    spark_smoke = spark_job(task_id="spark_smoke", job="smoke")

    hive_databases() >> spark_smoke
