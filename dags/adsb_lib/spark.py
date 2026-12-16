"""One way to run a batch job on YARN from a DAG (ADR-0013).

Every Spark task of every DAG is built here, so they all behave the same:

- connection ``spark_default``: master ``yarn``, deploy mode ``cluster`` (driver and executors in
  the nodemanager, on Python 3.12 and JDK 17), settings from
  ``infra/config/spark/spark-defaults.conf``;
- ``yarn_track_via_rm_api=True``: ``spark-submit`` exits as soon as YARN has accepted the job, and
  the task polls the ResourceManager REST API (``/ws/v1/cluster/apps/<id>``) until the job
  finishes. No ``spark-submit`` JVM stays in the scheduler container for the length of the job;
- ``durable`` (the provider's default): the YARN application id is saved before polling, so a retry
  after a scheduler restart reconnects to the running job instead of starting it a second time.

The driver's output is in the YARN logs, not in the Airflow task log: ``make spark-logs APP=…``.
"""

from __future__ import annotations

from typing import Any

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

BATCH_DIR = "/opt/adsb/batch"
SPARK_CONN_ID = "spark_default"
# The provider polls at least every 10 s in this mode; 15 s keeps the ResourceManager quiet.
STATUS_POLL_INTERVAL_S = 15


def spark_job(
    task_id: str,
    job: str,
    application_args: list[str] | None = None,
    **kwargs: Any,
) -> SparkSubmitOperator:
    """Spark task for ``batch/jobs/<job>.py``; ``kwargs`` go to ``SparkSubmitOperator``."""
    return SparkSubmitOperator(
        task_id=task_id,
        conn_id=SPARK_CONN_ID,
        application=f"{BATCH_DIR}/jobs/{job}.py",
        application_args=application_args or [],
        name=f"adsb-{job.replace('_', '-')}",
        yarn_track_via_rm_api=True,
        status_poll_interval=STATUS_POLL_INTERVAL_S,
        **kwargs,
    )
