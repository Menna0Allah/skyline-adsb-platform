"""Grafana dashboards (dashboards/json): valid, provisioned the same way, honest about their data.

Plain JSON checks, no Grafana needed. Trends queries may only ask for metrics that ``daily_kpis``
really writes (read from its source, so this runs without PySpark).
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[3]
DASHBOARDS = sorted((REPO / "dashboards" / "json").glob("*.json"))
DATASOURCE_UID = "influxdb-adsb"
# Pipeline health reads Prometheus (task 7.2); the airspace dashboards read InfluxDB.
DATASOURCE_BY_DASHBOARD = {"pipeline_health.json": "prometheus-adsb"}
CREDIT = "adsb.lol</a> (ODbL 1.0)"


def load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def kpi_metrics() -> set[str]:
    """Metric names written by batch/jobs/daily_kpis.py."""
    src = (REPO / "batch" / "jobs" / "daily_kpis.py").read_text(encoding="utf-8")
    totals = re.search(r"TOTALS = \((.*?)\)", src, re.S).group(1)
    names = set(re.findall(r'"([a-z_]+)"', totals))
    names |= set(re.findall(r'_grouped\(flights, "([a-z_]+)"', src))
    names |= set(re.findall(r'F\.lit\("([a-z_]+)"\)\.alias\("metric"\)', src))
    return names


def queries(dashboard: dict) -> list[tuple[str, str]]:
    return [
        (p.get("title", ""), t["query"]) for p in dashboard["panels"] for t in p.get("targets", [])
    ]


def test_found_dashboards() -> None:
    assert {p.name for p in DASHBOARDS} >= {
        "live_airspace.json",
        "trends.json",
        "pipeline_health.json",
    }


@pytest.mark.parametrize("path", DASHBOARDS, ids=lambda p: p.name)
def test_dashboard_basics(path: Path) -> None:
    d = load(path)
    assert d["uid"] and d["title"]
    assert d["timezone"] == "Africa/Cairo"  # CLAUDE.md §6: dashboards show Cairo time
    assert d["editable"] is False  # provisioned from files (allowUiUpdates: false)
    texts = " ".join(p.get("options", {}).get("content", "") for p in d["panels"])
    assert CREDIT in texts  # CLAUDE.md §3: credit the data
    ids = [p["id"] for p in d["panels"]]
    assert len(ids) == len(set(ids))
    for p in d["panels"]:
        if p["type"] != "text":
            uid = DATASOURCE_BY_DASHBOARD.get(path.name, DATASOURCE_UID)
            assert p["datasource"]["uid"] == uid, p["title"]
            assert all(t["datasource"]["uid"] == uid for t in p["targets"]), p["title"]
            assert p.get("description"), f"{p['title']}: every panel explains itself"
            assert p["fieldConfig"]["defaults"].get("unit"), f"{p['title']}: every panel has a unit"


@pytest.mark.parametrize("path", DASHBOARDS, ids=lambda p: p.name)
def test_links_to_every_other_dashboard(path: Path) -> None:
    others = {f"/d/{load(o)['uid']}" for o in DASHBOARDS if o != path}
    assert {link["url"] for link in load(path)["links"]} == others


@pytest.mark.parametrize("path", DASHBOARDS, ids=lambda p: p.name)
def test_panels_do_not_overlap(path: Path) -> None:
    cells: dict[tuple[int, int], str] = {}
    for p in load(path)["panels"]:
        g = p["gridPos"]
        assert g["x"] + g["w"] <= 24, p["title"]
        for x in range(g["x"], g["x"] + g["w"]):
            for y in range(g["y"], g["y"] + g["h"]):
                assert (x, y) not in cells, f"{p['title']} overlaps {cells[(x, y)]}"
                cells[(x, y)] = p["title"]


def test_uids_are_unique() -> None:
    uids = [load(p)["uid"] for p in DASHBOARDS]
    assert len(uids) == len(set(uids))


def test_trends_reads_only_real_daily_kpis() -> None:
    known = kpi_metrics()
    assert {"flights_total", "departures", "top_route", "flights_by_hour"} <= known
    used: set[str] = set()
    for title, q in queries(load(REPO / "dashboards" / "json" / "trends.json")):
        assert 'from(bucket: "adsb_daily")' in q, title
        assert 'r._measurement == "daily_kpis"' in q, title
        assert "v.timeRangeStart" in q and "v.timeRangeStop" in q, title
        used |= set(re.findall(r'r\.metric == "([a-z_]+)"', q))
    assert used and used <= known, used - known
    assert used == known, f"metrics not shown on Trends: {sorted(known - used)}"


def test_pipeline_health() -> None:
    d = load(REPO / "dashboards" / "json" / "pipeline_health.json")
    exprs = [t["expr"] for p in d["panels"] for t in p.get("targets", [])]
    text = " ".join(exprs)
    # ARCHITECTURE §3.9: lag per group, events in, DLQ, checkpoints, restarts, API budget,
    # Airflow runs, HDFS capacity
    for metric in (
        "kafka_consumergroup_lag",
        "kafka_topic_partition_current_offset",
        "flink_jobmanager_job_lastCheckpointDuration",
        "flink_jobmanager_job_lastCheckpointSize",
        "flink_jobmanager_job_numRestarts",
        "adsb_poller_budget_remaining",
        "airflow_ti_finish_total",
        "airflow_dagrun_duration_seconds",
        "fs_namesystem_capacity_total",
    ):
        assert metric in text, metric
    # A regex over metric names inside rate() fails in Prometheus ("same labelset")
    assert not any("__name__=~" in e for e in exprs)


# One color per meaning across all dashboards (ARCHITECTURE §3.9 style rules, task 7.4).
COLORS = {
    "emergency": "#F2495C",
    "military": "#FF9830",
    "departures": "#73BF69",
    "arrivals": "#B877D9",
    "positions": "#4FC4CF",
    "aircraft": "#5794F2",
    "flights": "#8AB8FF",
}


def colored_series() -> list[tuple[str, str, str]]:
    """(dashboard, series or stat title, fixed color) for every fixed color."""
    out = []
    for path in DASHBOARDS:
        for p in load(path)["panels"]:
            fc = p.get("fieldConfig", {})
            color = fc.get("defaults", {}).get("color", {}).get("fixedColor")
            if color and p["type"] == "stat":
                out.append((path.name, p["title"], color))
            for o in fc.get("overrides", []):
                for prop in o["properties"]:
                    if prop["id"] == "color" and isinstance(prop.get("value"), dict):
                        out.append(
                            (path.name, str(o["matcher"]["options"]), prop["value"]["fixedColor"])
                        )
    return out


def test_one_color_per_meaning() -> None:
    for dashboard, name, color in colored_series():
        if name.startswith("adsb."):  # a Kafka topic (Pipeline health), not a flight metric
            continue
        words = set(re.findall(r"[a-z]+", name.lower()))
        # Most specific first: "Emergency flights" is an emergency color, not a flights color.
        meaning = next((m for m in COLORS if m in words), None)
        if meaning:
            expected = COLORS[meaning]
            assert color == expected, f"{dashboard}: {name} is {color}, {meaning} is {expected}"
