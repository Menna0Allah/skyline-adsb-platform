"""DAG ``adsb_daily``: the nightly batch pipeline for one UTC day D (ARCHITECTURE §3.7, task 6.4).

Runs at 03:00 UTC for the day before (D = run date - 1; ``dag_run.conf {"day": "YYYY-MM-DD"}`` picks
another day, e.g. ``make airflow CMD="dags test adsb_daily -c '{\\"day\\": \\"2026-12-13\\"}'"``).
One Spark job at a time (they share the 6 GB YARN pool with Flink job 2):

0. ``scheduled_run_enabled``: with ``ADSB_NIGHTLY=off`` a *scheduled* run skips everything (backfill
   and manual runs go on);
1. ``wait_for_official_release``: the release files are on disk (``ADSB_ARCHIVE_DOWNLOAD=off``, the
   default: you put days in ``data/archive/``), or GitHub has published it (``on``);
2. ``download_official``: only with ``ADSB_ARCHIVE_DOWNLOAD=on`` (~3.2 GB per day and instance);
3. ``ingest_official_<instance>`` for each of ``ADSB_OFFICIAL_INSTANCES`` (default ``prod-0``),
   then ``cleanup_archive`` deletes the tars it downloaded (not with ``ADSB_ARCHIVE_KEEP=on``, never
   folders put there by hand);
4. ``wait_for_live_partitions``: all 24 ``raw/live`` hours of D, only with ``ADSB_REQUIRE_LIVE=on``;
5. ``clean_positions`` → ``build_flights`` → ``reconcile`` → ``daily_kpis`` → ``run_checks`` (fails
   the run on an ``error`` check, DATA_CONTRACTS §12) → ``publish_kpis``;
6. D-1 again (``build_flights`` → ``daily_kpis`` → ``publish_kpis``): flights that landed after
   midnight get their real end now that D exists; skipped when D-1 has no clean data;
7. ``add_hive_partitions`` (MSCK on every table written) → ``compact_small_files`` (raw live of D).

Every job overwrites only its own day, so a re-run (or ``catchup``) gives the same result. Retries 3
with exponential backoff; a failed task, and a run not finished 8 h after it was queued, post to
Slack (not for backfill runs: a backfill queues all its days at once, see ``alerts``).
"""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, DeadlineAlert, DeadlineReference, Param, chain, task
from airflow.sdk.definitions.deadline import SyncCallback
from airflow.timetables.trigger import CronTriggerTimetable

from adsb_lib import alerts, hdfs, hive, settings
from adsb_lib.spark import spark_job

DAY = "{{ params.day or macros.ds_add(ds, -1) }}"
PREV_DAY = "{{ macros.ds_add(params.day or macros.ds_add(ds, -1), -1) }}"
RUN_ID = "{{ run_id }}"


def release_ready(day: str) -> bool:
    """Sensor: True once every configured instance of ``day`` is usable."""
    from batch.common import official_release as rel

    for instance in settings.OFFICIAL_INSTANCES:
        if settings.ARCHIVE_DOWNLOAD:
            try:
                rel.remote_assets(day, instance)
            except rel.ReleaseNotPublished:
                print(f"{rel.tag(day, instance)}: not published yet")
                return False
        elif rel.local_release(settings.ARCHIVE_DIR, day, instance) is None:
            print(f"{rel.release_folder(settings.ARCHIVE_DIR, day, instance)}: not on disk yet")
            return False
    return True


def scheduled_run_enabled(dag_run) -> bool:
    """ShortCircuit: False (skip the whole run) for a scheduled run while ADSB_NIGHTLY=off."""
    run_type = str(getattr(dag_run, "run_type", "") or "").lower()
    if run_type.endswith("scheduled") and not settings.NIGHTLY:
        print("ADSB_NIGHTLY=off: scheduled run skipped (backfill and manual runs still work)")
        return False
    return True


def live_complete(day: str) -> bool:
    """Sensor: all 24 raw/live hour folders of ``day`` (always True with ADSB_REQUIRE_LIVE=off)."""
    if not settings.REQUIRE_LIVE:
        print("ADSB_REQUIRE_LIVE=off: not waiting for live data")
        return True
    hours = {n for n in hdfs.list_names(f"{settings.DATA_ROOT_PATH}/raw/live/dt={day}")}
    missing = [f"hour={h:02d}" for h in range(24) if f"hour={h:02d}" not in hours]
    print(f"raw/live dt={day}: {24 - len(missing)}/24 hours")
    return not missing


def clean_day_exists(day: str) -> bool:
    exists = hdfs.exists(f"{settings.DATA_ROOT_PATH}/clean/positions/dt={day}")
    print(f"clean_positions dt={day}: {'present' if exists else 'missing, D-1 refresh skipped'}")
    return exists


with DAG(
    dag_id="adsb_daily",
    description="Nightly: official archive -> clean -> flights -> KPIs -> DQ -> InfluxDB",
    schedule=CronTriggerTimetable("0 3 * * *", timezone="UTC"),
    start_date=settings.DAILY_START + timedelta(days=1, hours=3),
    catchup=True,
    max_active_runs=1,
    params={
        "day": Param(None, type=["null", "string"], description="YYYY-MM-DD; default: yesterday")
    },
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=40),
        "on_failure_callback": alerts.task_failed,
    },
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=8),
        callback=SyncCallback("adsb_lib.alerts.deadline_missed"),
    ),
    tags=["adsb", "batch"],
    doc_md=__doc__,
):
    enabled = ShortCircuitOperator(
        task_id="scheduled_run_enabled", python_callable=scheduled_run_enabled
    )

    wait_release = PythonSensor(
        task_id="wait_for_official_release",
        python_callable=release_ready,
        op_kwargs={"day": DAY},
        poke_interval=30 * 60,
        timeout=12 * 3600,
        mode="reschedule",
        retries=0,
    )

    @task(retries=2)
    def download_official(day: str) -> list[str]:
        from batch.common import official_release as rel

        if not settings.ARCHIVE_DOWNLOAD:
            print("ADSB_ARCHIVE_DOWNLOAD=off: using the release already on disk")
            return []
        done = []
        for instance in settings.OFFICIAL_INSTANCES:
            parts = rel.download(
                settings.ARCHIVE_DIR,
                day,
                instance,
                max_bytes_per_s=settings.DOWNLOAD_MAX_KB_S * 1024,
            )
            done += [str(p) for p in parts]
        return done

    # One executor: ingest's Python parsers need ~1.5 GB per executor and Flink job 2 keeps running.
    ingests = [
        spark_job(
            task_id=f"ingest_official_{instance.replace('-', '_')}",
            job="ingest_official",
            application_args=["--dt", DAY, "--instance", instance],
            conf={"spark.executor.instances": "1"},
        )
        for instance in settings.OFFICIAL_INSTANCES
    ]

    @task
    def cleanup_archive(day: str) -> int:
        from batch.common import official_release as rel

        if settings.ARCHIVE_KEEP:
            print("ADSB_ARCHIVE_KEEP=on: keeping the release files")
            return 0
        freed = 0
        for instance in settings.OFFICIAL_INSTANCES:
            n = rel.cleanup(settings.ARCHIVE_DIR, day, instance)
            folder = rel.release_folder(settings.ARCHIVE_DIR, day, instance)
            what = f"deleted, {n / 1e9:.2f} GB freed" if n else "kept (not downloaded by the DAG)"
            print(f"{folder}: {what}")
            freed += n
        return freed

    wait_live = PythonSensor(
        task_id="wait_for_live_partitions",
        python_callable=live_complete,
        op_kwargs={"day": DAY},
        poke_interval=15 * 60,
        timeout=6 * 3600,
        mode="reschedule",
        retries=0,
    )

    def day_job(job: str, day: str = DAY, suffix: str = "", args: list[str] | None = None):
        name = job.rsplit("/", 1)[-1]
        return spark_job(
            task_id=f"{name}{suffix}", job=job, application_args=["--dt", day, *(args or [])]
        )

    clean = day_job("clean_positions")
    flights = day_job("build_flights")
    reconcile = day_job("reconcile")
    kpis = day_job("daily_kpis")
    quality = day_job("quality/run_checks", args=["--run-id", RUN_ID])
    publish = day_job("publish_kpis")

    prev_exists = ShortCircuitOperator(
        task_id="previous_day_exists",
        python_callable=clean_day_exists,
        op_kwargs={"day": PREV_DAY},
        ignore_downstream_trigger_rules=False,
    )
    flights_prev = day_job("build_flights", PREV_DAY, "_previous_day")
    kpis_prev = day_job("daily_kpis", PREV_DAY, "_previous_day")
    publish_prev = day_job("publish_kpis", PREV_DAY, "_previous_day")

    @task(trigger_rule="none_failed")
    def add_hive_partitions() -> dict[str, int]:
        return hive.repair(hive.DAILY_TABLES)

    compact = spark_job(
        task_id="compact_small_files",
        job="compact_small_files",
        application_args=["--dt", DAY],
    )

    chain(
        enabled,
        wait_release,
        download_official(DAY),
        *ingests,
        cleanup_archive(DAY),
        wait_live,
        clean,
        flights,
        reconcile,
        kpis,
        quality,
        publish,
        prev_exists,
        flights_prev,
        kpis_prev,
        publish_prev,
        add_hive_partitions(),
        compact,
    )
