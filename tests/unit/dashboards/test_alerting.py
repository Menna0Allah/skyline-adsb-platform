"""Grafana alerting files (task 7.3): the six ARCHITECTURE §3.9 alerts, wired to Slack from env.

File checks only; Grafana itself loads them on start (`finished to provision alerting`).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[3]
ALERTING = REPO / "dashboards" / "provisioning" / "alerting"
DATASOURCES = {"prometheus-adsb", "influxdb-adsb", "__expr__"}
EXPECTED = {
    "adsb-emergency-squawk",
    "adsb-no-events",
    "adsb-consumer-lag",
    "adsb-dlq-share",
    "adsb-checkpoint-failures",
    "adsb-airflow-dag-failed",
}


def load(name: str) -> dict:
    return yaml.safe_load((ALERTING / name).read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def rules() -> list[dict]:
    return [r for g in load("rules.yaml")["groups"] for r in g["rules"]]


def test_all_architecture_alerts_exist(rules: list[dict]) -> None:
    uids = [r["uid"] for r in rules]
    assert len(uids) == len(set(uids))
    assert set(uids) == EXPECTED


def test_rule_shape(rules: list[dict]) -> None:
    for r in rules:
        refs = {d["refId"]: d for d in r["data"]}
        assert r["condition"] in refs, r["uid"]
        assert refs["C"]["model"]["expression"] == "A", r["uid"]
        assert {d["datasourceUid"] for d in r["data"]} <= DATASOURCES, r["uid"]
        assert r["labels"]["severity"] in {"critical", "warning", "info"}, r["uid"]
        assert r["annotations"]["summary"] and r["annotations"]["description"], r["uid"]
        assert r["noDataState"] in {"OK", "NoData", "Alerting"}, r["uid"]


def test_no_events_alerts_when_kafka_metrics_vanish(rules: list[dict]) -> None:
    (r,) = [r for r in rules if r["uid"] == "adsb-no-events"]
    assert r["noDataState"] == "Alerting"  # exporter down = we cannot see events either


def test_panel_links_point_at_real_panels(rules: list[dict]) -> None:
    dashboards = {}
    for path in (REPO / "dashboards" / "json").glob("*.json"):
        d = json.loads(path.read_text(encoding="utf-8"))
        dashboards[d["uid"]] = {str(p["id"]) for p in d["panels"]}
    for r in rules:
        a = r["annotations"]
        if "__panelId__" in a:
            assert a["__panelId__"] in dashboards[a["__dashboardUid__"]], r["uid"]


def test_slack_from_env_with_safe_default() -> None:
    (cp,) = load("contact-points.yaml")["contactPoints"]
    (receiver,) = cp["receivers"]
    assert receiver["type"] == "slack"
    assert receiver["settings"]["url"] == "$SLACK_WEBHOOK_URL"  # never a real URL in git
    (policy,) = load("policies.yaml")["policies"]
    assert policy["receiver"] == cp["name"]
    compose = yaml.safe_load((REPO / "infra" / "docker-compose.yml").read_text(encoding="utf-8"))
    env = compose["services"]["grafana"]["environment"]
    # An empty URL would make Grafana refuse the contact point; the default is a dead local address.
    assert env["SLACK_WEBHOOK_URL"].startswith("${SLACK_WEBHOOK_URL:-http://127.0.0.1")
