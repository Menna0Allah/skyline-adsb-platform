"""Prometheus wiring (task 7.1): every scrape target matches what the stack really serves.

Plain file checks, no containers: prometheus.yml targets are compose services on the right ports,
the Flink port range is the same in both files, Airflow sends statsd where the exporter listens,
the Grafana datasource points at Prometheus, and every monitoring image is pinned in VERSIONS.md.
`promtool check config` (make lint-infra) checks the syntax itself.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[3]
PROM_DIR = REPO / "infra" / "config" / "prometheus"
MONITORING = ["prometheus", "kafka-exporter", "statsd-exporter", "node-exporter", "cadvisor"]


def load_yaml(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def prom() -> dict:
    return load_yaml(PROM_DIR / "prometheus.yml")


@pytest.fixture(scope="module")
def compose() -> dict:
    return load_yaml(REPO / "infra" / "docker-compose.yml")


def targets(prom: dict, job: str) -> list[str]:
    (cfg,) = [c for c in prom["scrape_configs"] if c["job_name"] == job]
    return [t for sc in cfg["static_configs"] for t in sc["targets"]]


def flag(command: list[str], name: str) -> str:
    """Value of --name=value in a compose command list."""
    (value,) = [c.split("=", 1)[1] for c in command if c.startswith(f"--{name}=")]
    return value


def test_job_names_unique(prom: dict) -> None:
    names = [c["job_name"] for c in prom["scrape_configs"]]
    assert len(names) == len(set(names))


def test_every_target_is_a_compose_service(prom: dict, compose: dict) -> None:
    services = set(compose["services"])
    for cfg in prom["scrape_configs"]:
        for target in (t for sc in cfg["static_configs"] for t in sc["targets"]):
            host, port = target.rsplit(":", 1)
            assert port.isdigit(), target
            assert host == "localhost" or host in services, f"{cfg['job_name']}: {target}"


def test_monitoring_services_are_scraped_and_pinned(prom: dict, compose: dict) -> None:
    scraped = {
        t.rsplit(":", 1)[0]
        for c in prom["scrape_configs"]
        for sc in c["static_configs"]
        for t in sc["targets"]
    }
    versions = (REPO / "docs" / "VERSIONS.md").read_text(encoding="utf-8")
    for name in MONITORING:
        service = compose["services"][name]
        assert "monitoring" in service["profiles"], name
        assert "mem_limit" in service, f"{name}: every container has a memory cap (16 GB budget)"
        image = service["image"]
        assert re.search(r":v\d+\.\d+\.\d+$", image), f"{name}: pin an exact version, not {image}"
        assert f"`{image}`" in versions, f"{image} missing from docs/VERSIONS.md"
        if name not in {"prometheus"}:
            assert name in scraped, f"{name} runs but is not scraped"


def test_flink_port_range_matches_reporter(prom: dict) -> None:
    config = load_yaml(REPO / "infra" / "config" / "flink" / "config.yaml")
    assert config["metrics.reporter.prom.factory.class"].endswith("PrometheusReporterFactory")
    low, high = map(int, str(config["metrics.reporter.prom.port"]).split("-"))
    expected = {f"nodemanager:{p}" for p in range(low, high + 1)}
    assert set(targets(prom, "flink")) == expected
    assert high - low + 1 >= 4, "2 jobs x (JobManager + TaskManager) need 4 ports"


def test_hadoop_prometheus_endpoint_enabled(prom: dict) -> None:
    core_site = (REPO / "infra" / "config" / "hadoop" / "core-site.xml").read_text(encoding="utf-8")
    assert re.search(
        r"<name>hadoop\.prometheus\.endpoint\.enabled</name>\s*<value>true</value>", core_site
    )
    hadoop = next(c for c in prom["scrape_configs"] if c["job_name"] == "hadoop")
    assert hadoop["metrics_path"] == "/prom"
    assert {t.split(":")[0] for t in targets(prom, "hadoop")} == {
        "namenode",
        "datanode",
        "resourcemanager",
        "nodemanager",
    }


def test_zookeeper_provider_port(prom: dict, compose: dict) -> None:
    extra = compose["services"]["zookeeper"]["environment"]["ZOO_CFG_EXTRA"]
    port = re.search(r"metricsProvider\.httpPort=(\d+)", extra).group(1)
    assert targets(prom, "zookeeper") == [f"zookeeper:{port}"]


def test_airflow_statsd_reaches_the_exporter(prom: dict, compose: dict) -> None:
    exporter = compose["services"]["statsd-exporter"]
    assert "batch" in exporter["profiles"], "Airflow resolves the statsd host at start-up"
    udp_port = flag(exporter["command"], "statsd.listen-udp").lstrip(":")
    web_port = flag(exporter["command"], "web.listen-address").lstrip(":")
    for name in ("airflow-apiserver", "airflow-scheduler", "airflow-dag-processor"):
        env = compose["services"][name]["environment"]
        assert env["AIRFLOW__METRICS__STATSD_ON"] == "True"
        assert env["AIRFLOW__METRICS__STATSD_HOST"] == "statsd-exporter"
        assert env["AIRFLOW__METRICS__STATSD_PORT"] == udp_port
        assert "statsd-exporter" in compose["services"][name]["depends_on"]
    assert targets(prom, "airflow") == [f"statsd-exporter:{web_port}"]


def test_statsd_mapping_rules() -> None:
    mapping = load_yaml(PROM_DIR / "statsd-mapping.yml")
    for rule in mapping["mappings"]:
        assert rule["match"].startswith("airflow."), rule
        assert re.fullmatch(r"[a-z_]+", rule["name"]), rule
        stars = rule["match"].count("*")
        for value in rule.get("labels", {}).values():
            n = int(value.lstrip("$"))
            assert 1 <= n <= stars, f"{rule['match']}: ${n} but only {stars} wildcards"


def test_ingestion_ports_match_producers(prom: dict, compose: dict) -> None:
    for service, target in zip(("replayer", "poller"), targets(prom, "ingestion"), strict=True):
        env = compose["services"][service]["environment"]
        port = re.search(r":-(\d+)\}", env["INGEST_METRICS_PORT"]).group(1)
        assert target == f"{service}:{port}"
    makefile = (REPO / "Makefile").read_text(encoding="utf-8")
    for service in ("replayer", "poller"):
        run = re.search(rf"\$\(COMPOSE\) run [^\n]*{service} \\", makefile).group(0)
        assert "--use-aliases" in run, f"make {service}: no alias = Prometheus cannot find it"


def test_grafana_datasource(prom: dict) -> None:
    ds = load_yaml(REPO / "dashboards" / "provisioning" / "datasources" / "prometheus.yaml")
    (source,) = ds["datasources"]
    assert source["uid"] == "prometheus-adsb"
    assert source["url"] == "http://prometheus:9090"
    assert source["isDefault"] is False, "InfluxDB stays the default datasource"
    assert source["jsonData"]["timeInterval"] == prom["global"]["scrape_interval"]
