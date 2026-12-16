"""One way to run a batch job on YARN from a DAG (ADR-0013).

Every Spark task of every DAG is built here, so they all behave the same:

- connection ``spark_default``: master ``yarn``, deploy mode ``cluster`` (driver and executors in
  the nodemanager, on Python 3.12 and JDK 17), settings from
  ``infra/config/spark/spark-defaults.conf``;
- ``yarn_track_via_rm_api=True``: ``spark-submit`` exits as soon as YARN has accepted the job, and
  the task polls the ResourceManager REST API (``/ws/v1/cluster/apps/<id>``) until the job
  finishes. No ``spark-submit`` JVM stays in the scheduler container for the length of the job;
- ``durable`` (the provider's default): the YARN application id is saved before polling, so a retry
  after a scheduler restart reconnects to the running job instead of starting it a second time;
- the code the job imports (``batch/``, parts of ``ingestion/``) is zipped just before the submit
  and shipped with ``--py-files``; ``REGION_BBOX`` is passed to the driver's environment (ADR-0014);
- ``influx=True`` (``publish_kpis``): the ``INFLUXDB_*`` settings are added to the driver's
  environment **at run time**, in ``execute()``, so the token is never part of the DAG, the
  database or the UI's rendered fields; it is also registered with Airflow's secret masker, which
  shows it as ``***`` in the logged spark-submit command.

The driver's output is in the YARN logs, not in the Airflow task log: ``make spark-logs APP=…``.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk.log import mask_secret

CODE_ROOT = "/opt/adsb"
BATCH_DIR = f"{CODE_ROOT}/batch"
SPARK_CONN_ID = "spark_default"
# The provider polls at least every 10 s in this mode; 15 s keeps the ResourceManager quiet.
STATUS_POLL_INTERVAL_S = 15
INFLUX_ENV = ("INFLUXDB_URL", "INFLUXDB_ORG", "INFLUXDB_BUCKET_DAILY", "INFLUXDB_TOKEN")


def influx_conf() -> dict[str, str]:
    """``spark.yarn.appMasterEnv.*`` for publish_kpis, from this container's environment."""
    missing = [k for k in INFLUX_ENV if not os.environ.get(k)]
    if missing:
        raise RuntimeError(f"missing environment for publish_kpis: {', '.join(missing)}")
    mask_secret(os.environ["INFLUXDB_TOKEN"])
    return {f"spark.yarn.appMasterEnv.{k}": os.environ[k] for k in INFLUX_ENV}


class AdsbSparkSubmitOperator(SparkSubmitOperator):
    """``SparkSubmitOperator`` that packs the job's code zip right before submitting it."""

    def __init__(self, *, influx: bool = False, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.influx = influx

    def execute(self, context: Any) -> None:
        if self.influx:
            self.conf = {**(self.conf or {}), **influx_conf()}
        fd, name = tempfile.mkstemp(prefix="adsb-code-", suffix=".zip")
        os.close(fd)
        zip_path = Path(name)
        try:
            subprocess.run(
                [
                    sys.executable,
                    f"{BATCH_DIR}/common/codezip.py",
                    "--root",
                    CODE_ROOT,
                    "--out",
                    str(zip_path),
                ],
                check=True,
            )
            self.py_files = str(zip_path)
            self._hook = None  # built again in execute(), now with py_files
            super().execute(context)
        finally:
            # spark-submit has uploaded it to the YARN staging folder by now
            zip_path.unlink(missing_ok=True)


def spark_job(
    task_id: str,
    job: str,
    application_args: list[str] | None = None,
    **kwargs: Any,
) -> SparkSubmitOperator:
    """Spark task for ``batch/jobs/<job>.py`` (or ``batch/<job>.py`` when ``job`` has a ``/``, e.g.
    ``quality/run_checks``); ``kwargs`` go to ``SparkSubmitOperator``."""
    conf = {"spark.yarn.appMasterEnv.REGION_BBOX": os.environ.get("REGION_BBOX", "")}
    conf.update(kwargs.pop("conf", None) or {})
    return AdsbSparkSubmitOperator(
        task_id=task_id,
        conn_id=SPARK_CONN_ID,
        application=f"{BATCH_DIR}/{job}.py" if "/" in job else f"{BATCH_DIR}/jobs/{job}.py",
        application_args=application_args or [],
        conf=conf,
        name=f"adsb-{job.rsplit('/', 1)[-1].replace('_', '-')}",
        yarn_track_via_rm_api=True,
        influx=job == "publish_kpis",
        status_poll_interval=STATUS_POLL_INTERVAL_S,
        **kwargs,
    )
