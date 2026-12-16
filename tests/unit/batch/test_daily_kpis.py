"""daily_kpis: every metric on a tiny hand-made day."""

from __future__ import annotations

from pathlib import Path

import pytest
from batch_fixtures import DAY, MIN, T_DAY, write_table

from batch.common.schemas import CLEAN, DAILY_KPIS, FLIGHTS, RECONCILE
from batch.jobs import daily_kpis as job

UTC_NOON = T_DAY + 12 * 60 * MIN  # 14:00 in Cairo (UTC+2 in December)


def flight(
    hex_: str,
    start: int,
    minutes: int,
    orig=None,
    dest=None,
    airline=None,
    type_=None,
    military=False,
    emergency=False,
) -> dict:
    return dict(
        flight_key=f"{hex_}#{start}",
        hex=hex_,
        start_ts=start,
        end_ts=start + minutes * MIN,
        duration_s=minutes * 60,
        positions=10,
        origin_icao=orig,
        destination_icao=dest,
        airline_icao=airline,
        aircraft_type=type_,
        is_military=military,
        had_emergency=emergency,
    )


def setup_day(spark, root: Path, with_reconcile: bool = True) -> None:
    uri = root.as_uri()
    write_table(
        spark,
        [
            flight("aaaaaa", UTC_NOON, 60, "HECA", "OMDB", "MSR", "A320"),
            flight("bbbbbb", UTC_NOON + 5 * MIN, 30, "HECA", "OMDB", "MSR", "A320", military=True),
            flight("cccccc", T_DAY + 30 * MIN, 90, "HEAX", None, "UAE", "B77W", emergency=True),
        ],
        FLIGHTS,
        f"{uri}/curated/flights",
        {"dt": DAY},
    )
    write_table(
        spark,
        [
            dict(hex=h, event_ts=UTC_NOON + n, lat=30.0, lon=31.0)
            for h in ("aaaaaa", "bbbbbb", "cccccc", "dddddd")
            for n in range(2)
        ],
        CLEAN,
        f"{uri}/clean/positions",
        {"dt": DAY},
    )
    if with_reconcile:
        write_table(
            spark,
            [
                dict(source="live", coverage_pct=0.0, window_coverage_pct=None),
                dict(source="replay", coverage_pct=1.5, window_coverage_pct=99.2),
            ],
            RECONCILE,
            f"{uri}/curated/reconcile",
            {"dt": DAY},
        )


def kpis(spark, root: Path) -> dict[tuple[str, str], float]:
    df = job.build(spark, root.as_uri(), DAY)
    assert df.columns == DAILY_KPIS.fieldNames()
    rows = df.collect()
    assert len({(r.metric, r.dimension) for r in rows}) == len(rows)  # no duplicate keys
    return {(r.metric, r.dimension): r.value for r in rows}


def test_all_metrics(spark, tmp_path: Path) -> None:
    setup_day(spark, tmp_path)
    k = kpis(spark, tmp_path)
    assert k[("flights_total", "all")] == 3
    assert k[("aircraft_total", "all")] == 4 and k[("positions_total", "all")] == 8
    assert k[("avg_flight_duration_min", "all")] == pytest.approx(60.0)
    assert k[("military_flights", "all")] == 1 and k[("emergency_flights", "all")] == 1
    assert (k[("departures", "HECA")], k[("departures", "HEAX")]) == (2, 1)
    assert k[("arrivals", "OMDB")] == 2 and ("arrivals", "None") not in k
    assert k[("top_route", "HECA-OMDB")] == 2
    assert not [key for key in k if key[0] == "top_route" and key[1].startswith("HEAX")]
    assert (k[("flights_by_airline", "MSR")], k[("flights_by_aircraft_type", "B77W")]) == (2, 1)
    hours = {d: v for (m, d), v in k.items() if m == "flights_by_hour"}
    assert len(hours) == 24 and sum(hours.values()) == 3
    assert hours["14"] == 2 and hours["02"] == 1  # Cairo local time
    assert k[("coverage_pct", "replay")] == 1.5 and k[("window_coverage_pct", "replay")] == 99.2
    assert ("window_coverage_pct", "live") not in k  # NULL coverage is left out


def test_without_reconcile_and_rerun(spark, tmp_path: Path) -> None:
    setup_day(spark, tmp_path, with_reconcile=False)
    assert not [key for key in kpis(spark, tmp_path) if "coverage" in key[0]]
    first = job.run_job(spark, day=DAY, data_root=tmp_path.as_uri())
    second = job.run_job(spark, day=DAY, data_root=tmp_path.as_uri())
    assert first["rows"] == second["rows"] and first["flights_total"] == 3
    out = spark.read.parquet(f"file://{tmp_path}/curated/daily_kpis/dt={DAY}")
    assert out.count() == first["rows"]


def test_no_positions_fails(spark, tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        job.build(spark, tmp_path.as_uri(), DAY)
