"""DAG checks, run inside the Airflow image (``make test-dags``; no pytest there: plain asserts).

Parses ``dags/`` like the scheduler, then checks the task order of ``adsb_daily``, the templates,
the
switches and the alert fallback. Never touches the network, HDFS, Hive or YARN.
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
REPO = Path(__file__).resolve().parents[2]


def check_parse():
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(REPO / "dags"))
    assert not bag.import_errors, bag.import_errors
    assert {"adsb_daily", "adsb_hourly_partitions", "adsb_smoke"} <= set(bag.dag_ids), bag.dag_ids
    return bag


def check_daily(bag) -> None:
    dag = bag.dags["adsb_daily"]
    order = []
    task = dag.get_task("scheduled_run_enabled")
    while True:
        order.append(task.task_id)
        nxt = list(task.downstream_list)
        if not nxt:
            break
        assert len(nxt) == 1, f"{task.task_id} fans out: one Spark job at a time"
        task = nxt[0]
    assert order == [
        "scheduled_run_enabled",
        "wait_for_official_release",
        "download_official",
        "ingest_official_prod_0",
        "cleanup_archive",
        "wait_for_live_partitions",
        "clean_positions",
        "build_flights",
        "reconcile",
        "daily_kpis",
        "run_checks",
        "publish_kpis",
        "previous_day_exists",
        "build_flights_previous_day",
        "daily_kpis_previous_day",
        "publish_kpis_previous_day",
        "add_hive_partitions",
        "compact_small_files",
    ], order
    assert len(dag.tasks) == len(order)
    assert dag.catchup and dag.max_active_runs == 1
    assert dag.get_task("add_hive_partitions").trigger_rule == "none_failed"
    quality = dag.get_task("run_checks")
    assert quality.application.endswith("/batch/quality/run_checks.py")
    assert quality.application_args[-2:] == ["--run-id", "{{ run_id }}"]
    assert dag.get_task("publish_kpis").influx and not dag.get_task("daily_kpis").influx
    assert "INFLUXDB_TOKEN" not in str(dag.get_task("publish_kpis").conf)
    ingest = dag.get_task("ingest_official_prod_0")
    assert ingest.application_args[-2:] == ["--instance", "prod-0"]
    assert ingest.conf["spark.executor.instances"] == "1"
    assert dag.default_args["retries"] == 3 and dag.default_args["on_failure_callback"]
    assert dag.deadline is not None

    # the day templates: yesterday by default, dag_run.conf {"day": …} otherwise
    from airflow.sdk.execution_time.macros import ds_add
    from jinja2 import Environment

    env = Environment()
    import adsb_daily

    for params, day, prev in (
        ({"day": None}, "2026-12-13", "2026-12-12"),
        ({"day": "2026-12-01"}, "2026-12-01", "2026-11-30"),
    ):
        ctx = {
            "params": params,
            "ds": "2026-12-14",
            "macros": type("M", (), {"ds_add": staticmethod(ds_add)}),
        }
        assert env.from_string(adsb_daily.DAY).render(ctx) == day
        assert env.from_string(adsb_daily.PREV_DAY).render(ctx) == prev


def check_nightly_switch() -> None:
    import adsb_daily

    from adsb_lib import settings

    run = type("R", (), {})
    for nightly, run_type, expected in (
        (True, "scheduled", True),
        (False, "scheduled", False),
        (False, "backfill", True),
        (False, "manual", True),
    ):
        settings.NIGHTLY = nightly
        run.run_type = run_type
        assert adsb_daily.scheduled_run_enabled(run) is expected, (nightly, run_type)
    settings.NIGHTLY = True


def check_hourly(bag) -> None:
    dag = bag.dags["adsb_hourly_partitions"]
    assert [t.task_id for t in dag.tasks] == ["register_live_partitions"]
    assert not dag.catchup


def check_sensors() -> None:
    import adsb_daily

    from adsb_lib import settings

    with tempfile.TemporaryDirectory() as tmp:
        settings.ARCHIVE_DIR = Path(tmp)
        settings.ARCHIVE_DOWNLOAD = False
        assert not adsb_daily.release_ready("2026-12-13")
        folder = Path(tmp) / "2026-12-13-prod-0"
        folder.mkdir()
        (folder / "v2026.12.13-planes-readsb-prod-0.tar.aa").write_bytes(b"x")
        assert adsb_daily.release_ready("2026-12-13")
    settings.REQUIRE_LIVE = False
    assert adsb_daily.live_complete("2026-12-13")


def check_alerts() -> None:
    from adsb_lib import alerts

    alerts._webhook_configured = lambda: False  # no Slack: logs only, never raises
    assert alerts.send("test") is False
    alerts.task_failed({"exception": RuntimeError("boom")})
    alerts.deadline_missed(context={})
    sent: list[str] = []
    alerts.send = sent.append  # Airflow passes the run as a dict; backfill runs are not reported
    alerts.deadline_missed(context={"dag_run": {"run_id": "backfill__x", "run_type": "backfill"}})
    alerts.deadline_missed(context={"dag_run": {"run_id": "scheduled__y", "run_type": "scheduled"}})
    assert len(sent) == 1 and "scheduled__y" in sent[0], sent


def check_cleanup() -> None:
    import adsb_daily

    from adsb_lib import settings

    with tempfile.TemporaryDirectory() as tmp:
        settings.ARCHIVE_DIR = Path(tmp)
        settings.ARCHIVE_KEEP = False
        mine = Path(tmp) / "2026-12-12-prod-0"
        mine.mkdir()
        (mine / ".downloaded").write_text("x")
        (mine / "v2026.12.12-planes-readsb-prod-0.tar").write_bytes(b"x" * 10)
        by_hand = Path(tmp) / "2026-12-13-prod-0"
        by_hand.mkdir()
        (by_hand / "v2026.12.13-planes-readsb-prod-0.tar").write_bytes(b"x")
        from batch.common import official_release as rel

        assert rel.cleanup(Path(tmp), "2026-12-12", "prod-0") > 0 and not mine.exists()
        assert rel.cleanup(Path(tmp), "2026-12-13", "prod-0") == 0 and by_hand.exists()
        assert adsb_daily.settings.ARCHIVE_KEEP is False


def check_settings() -> None:
    from adsb_lib import settings

    os.environ["X_FLAG"] = "maybe"
    try:
        settings._flag("X_FLAG")
    except ValueError:
        pass
    else:
        raise AssertionError("bad flag accepted")


if __name__ == "__main__":
    sys.path[:0] = [str(REPO / "dags"), str(REPO)]
    bag = check_parse()
    for check in (
        lambda: check_daily(bag),
        check_cleanup,
        check_nightly_switch,
        lambda: check_hourly(bag),
        check_sensors,
        check_alerts,
        check_settings,
    ):
        check()
    print("check_dags: all checks passed")
