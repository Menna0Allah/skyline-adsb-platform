"""Failure and deadline notifications: Slack incoming webhook (``slack_default``), else the log.

``AIRFLOW_CONN_SLACK_DEFAULT`` is built from ``SLACK_WEBHOOK_URL``; an empty URL means "no Slack".
"""

from __future__ import annotations

import logging
from typing import Any

log = logging.getLogger(__name__)
SLACK_CONN_ID = "slack_default"


def _webhook_configured() -> bool:
    from airflow.sdk import BaseHook

    try:
        return bool(BaseHook.get_connection(SLACK_CONN_ID).password)
    except Exception:
        return False


def send(text: str) -> bool:
    """Post ``text`` to Slack; False (and a log line) when no webhook is set or Slack fails."""
    log.warning("adsb alert: %s", text)
    if not _webhook_configured():
        return False
    from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook

    try:
        SlackWebhookHook(slack_webhook_conn_id=SLACK_CONN_ID).send(text=text)
        return True
    except Exception:
        log.exception("Slack webhook failed")
        return False


def task_failed(context: dict[str, Any]) -> None:
    """``on_failure_callback`` of every task (after its last retry)."""
    ti = context.get("task_instance") or context.get("ti")
    dag_id = getattr(ti, "dag_id", "?")
    task_id = getattr(ti, "task_id", "?")
    run_id = getattr(ti, "run_id", "?")
    error = context.get("exception")
    send(
        f":red_circle: {dag_id}.{task_id} failed "
        f"(run {run_id}, try {getattr(ti, 'try_number', '?')}): {error}"
    )


def deadline_missed(**kwargs: Any) -> None:
    """Deadline alert callback: the nightly run is not done in time (Airflow 3 replaces SLAs)."""
    context = kwargs.get("context") or {}
    dag_run = context.get("dag_run")
    run_id = getattr(dag_run, "run_id", kwargs.get("run_id", "?"))
    send(f":hourglass: adsb_daily run {run_id} is not finished by its deadline")
