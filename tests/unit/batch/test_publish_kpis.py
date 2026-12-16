"""publish_kpis: delete-then-write of one day's KPIs, against a fake InfluxDB HTTP server."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
from batch_fixtures import DAY, T_DAY, write_table

from batch.common.schemas import DAILY_KPIS
from batch.jobs import publish_kpis as job


class FakeInflux:
    """Records every request; answers 204, or the codes queued in ``fail_with`` first."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, dict, str]] = []
        self.fail_with: list[int] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"])).decode()
                path, _, query = self.path.partition("?")
                params = dict(p.split("=", 1) for p in query.split("&"))
                params["auth"] = self.headers["Authorization"]
                outer.requests.append((path, params, body))
                code = outer.fail_with.pop(0) if outer.fail_with else 204
                self.send_response(code)
                self.end_headers()
                if code != 204:
                    self.wfile.write(b'{"message":"nope"}')

            def log_message(self, *args) -> None:
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.target = job.InfluxTarget(
            f"http://127.0.0.1:{self.server.server_port}", "adsb", "adsb_daily", "secret-token"
        )


@pytest.fixture
def influx():
    fake = FakeInflux()
    yield fake
    fake.server.shutdown()


def kpi_rows(spark, root: Path) -> None:
    rows = [
        dict(metric="flights_total", dimension="all", value=3.0),
        dict(metric="top_route", dimension="HECA-OMDB", value=2.0),
        dict(metric="flights_by_airline", dimension="A B,C=D", value=1.0),
        dict(metric="coverage_pct", dimension="live", value=None),  # left out
    ]
    write_table(spark, rows, DAILY_KPIS, f"{root.as_uri()}/curated/daily_kpis", {"dt": DAY})
    write_table(
        spark,
        [dict(metric="flights_total", dimension="all", value=9.0)],
        DAILY_KPIS,
        f"{root.as_uri()}/curated/daily_kpis",
        {"dt": "2026-12-14"},
    )


def test_line_protocol() -> None:
    assert (
        job.to_line("m", "a b,c=d", 2, 5) == r"daily_kpis,metric=m,dimension=a\ b\,c\=d value=2.0 5"
    )
    assert job.to_line("m", "", 1.5, 5).startswith("daily_kpis,metric=m,dimension=none ")
    assert job.day_range(DAY) == ("2026-12-13T00:00:00Z", "2026-12-13T23:59:59.999999999Z")
    assert "secret" not in repr(job.InfluxTarget("u", "o", "b", "secret"))


def test_deletes_the_day_then_writes_it(spark, tmp_path: Path, influx) -> None:
    kpi_rows(spark, tmp_path)
    counts = job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), target=influx.target)
    assert counts["points"] == 3

    (p1, _, b1), (p2, q2, b2) = influx.requests
    assert p1 == "/api/v2/delete" and p2 == "/api/v2/write"
    assert json.loads(b1) == {
        "start": "2026-12-13T00:00:00Z",
        "stop": "2026-12-13T23:59:59.999999999Z",
        "predicate": '_measurement="daily_kpis"',
    }
    assert (q2["org"], q2["bucket"], q2["precision"], q2["auth"]) == (
        "adsb",
        "adsb_daily",
        "ms",
        "Token secret-token",
    )
    assert b2.splitlines() == [
        rf"daily_kpis,metric=flights_by_airline,dimension=A\ B\,C\=D value=1.0 {T_DAY}",
        f"daily_kpis,metric=flights_total,dimension=all value=3.0 {T_DAY}",
        f"daily_kpis,metric=top_route,dimension=HECA-OMDB value=2.0 {T_DAY}",
    ]

    # a re-run sends exactly the same requests
    job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), target=influx.target)
    assert influx.requests[2:] == influx.requests[:2]


def test_retries_server_errors_but_not_client_errors(
    spark, tmp_path: Path, influx, monkeypatch
) -> None:
    monkeypatch.setattr(job.time, "sleep", lambda s: None)
    kpi_rows(spark, tmp_path)
    influx.fail_with = [503]  # delete fails once, then works
    assert (
        job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), target=influx.target)["points"]
        == 3
    )
    assert [r[0] for r in influx.requests] == ["/api/v2/delete"] * 2 + ["/api/v2/write"]

    influx.fail_with = [401]
    with pytest.raises(SystemExit):
        job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), target=influx.target)


def test_no_kpis_fails_and_missing_env_fails(spark, tmp_path: Path, influx, monkeypatch) -> None:
    with pytest.raises(SystemExit):
        job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), target=influx.target)
    assert influx.requests == []  # nothing deleted when there is nothing to publish
    for key in ("INFLUXDB_URL", "INFLUXDB_ORG", "INFLUXDB_BUCKET_DAILY", "INFLUXDB_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    with pytest.raises(SystemExit):
        job.InfluxTarget.from_env()
