"""build_flights: 20-min gap rule, midnight, origin/destination, per-flight attributes."""

from __future__ import annotations

from pathlib import Path

from batch_fixtures import DAY, HEAX, HECA, MIN, T_DAY, write_airports, write_table

from batch.common import jobs
from batch.common.schemas import CLEAN, FLIGHTS_COLUMNS
from batch.jobs import build_flights as job
from ingestion.common.ids import make_event_id

NOON = T_DAY + 12 * 60 * MIN
CRUISE = (30.6, 30.8)  # between Cairo and Alexandria, far from both airports


def pos(hex_: str, ts: int, at=CRUISE, alt: int | None = 30000, ground=False, **extra) -> dict:
    row = dict(
        hex=hex_,
        event_ts=ts,
        lat=at[0],
        lon=at[1],
        alt_baro_ft=alt,
        on_ground=ground,
        source_type="adsb_icao",
        origin="official",
        event_id=make_event_id(hex_, ts, at[0], at[1]),
    )
    row.update(extra)
    return row


def write_clean(spark, root: Path, rows: list[dict], dt: str = DAY) -> None:
    write_table(spark, rows, CLEAN, f"{root.as_uri()}/clean/positions", {"dt": dt})


def flights(spark, root: Path, day: str = DAY) -> list:
    airports_csv = write_airports(root / "reference")
    df = job.build(spark, root.as_uri(), day, airports_csv)
    assert df.columns == FLIGHTS_COLUMNS
    return sorted(df.collect(), key=lambda r: (r.hex, r.start_ts))


def test_gap_rule_edges(spark, tmp_path: Path) -> None:
    gap = job.GAP_MS
    write_clean(
        spark,
        tmp_path,
        [
            pos("aaaaaa", NOON),
            pos("aaaaaa", NOON + gap),  # exactly 20 min: same flight
            pos("aaaaaa", NOON + 2 * gap + 1),  # 20 min + 1 ms later: new flight
        ],
    )
    rows = flights(spark, tmp_path)
    assert [(r.start_ts - NOON, r.end_ts - NOON, r.positions) for r in rows] == [
        (0, gap, 2),
        (2 * gap + 1, 2 * gap + 1, 1),
    ]
    assert rows[0].flight_key == f"aaaaaa#{NOON}" and rows[0].duration_s == gap // 1000


def test_origin_destination_and_attributes(spark, tmp_path: Path) -> None:
    write_clean(
        spark,
        tmp_path,
        [
            pos("bbbbbb", NOON, at=HECA, alt=0, ground=True, flight="MSR123", db_flags=1),
            pos("bbbbbb", NOON + MIN, at=(30.13, 31.40), alt=2500, flight="MSR123"),
            pos("bbbbbb", NOON + 10 * MIN, alt=35000, flight="MSR123", squawk="7700"),
            pos("bbbbbb", NOON + 15 * MIN, alt=36000, flight="ABC1", registration="SU-GDZ"),
            pos("bbbbbb", NOON + 30 * MIN, at=(31.17, 29.95), alt=1500, aircraft_type="B738"),
            pos("bbbbbb", NOON + 31 * MIN, at=HEAX, alt=0, ground=True),
            # never low: no origin, no destination; a registration as callsign has no airline
            pos("cccccc", NOON, flight="SUGFV", emergency="none"),
            pos("cccccc", NOON + MIN, flight="SUGFV"),
            # departs HECA and leaves the region still climbing: origin only, the climb-out over
            # HECA is not its destination
            pos("dddddd", NOON, at=HECA, alt=0, ground=True),
            pos("dddddd", NOON + MIN, at=(30.13, 31.40), alt=2000),
            pos("dddddd", NOON + 8 * MIN, alt=25000),
            # first seen in cruise, descends and lands at HEAX: destination only; the low report
            # near HECA in the middle (a go-around elsewhere) is neither
            pos("eeeeee", NOON, alt=33000),
            pos("eeeeee", NOON + 5 * MIN, at=HECA, alt=2800),
            pos("eeeeee", NOON + 10 * MIN, alt=12000),
            pos("eeeeee", NOON + 30 * MIN, at=HEAX, alt=0, ground=True),
        ],
    )
    b, c, d, e = flights(spark, tmp_path)
    assert (d.origin_icao, d.destination_icao) == ("HECA", None)
    assert (e.origin_icao, e.destination_icao) == (None, "HEAX")
    assert (b.origin_icao, b.destination_icao) == ("HECA", "HEAX")  # HEAX: from gps_code
    assert (b.callsign, b.airline_icao) == ("MSR123", "MSR")  # most frequent callsign
    assert (b.registration, b.aircraft_type) == ("SU-GDZ", "B738")
    assert b.is_military and b.had_emergency and b.max_alt_ft == 36000 and b.positions == 6
    assert (b.first_lat, b.first_lon) == HECA and (b.last_lat, b.last_lon) == HEAX
    assert (c.origin_icao, c.destination_icao, c.airline_icao) == (None, None, None)
    assert not c.is_military and not c.had_emergency


def test_midnight(spark, tmp_path: Path) -> None:
    prev, nxt = "2026-12-12", "2026-12-14"
    # began 23:50 on D-1, continues after midnight: belongs to D-1, not counted on D
    write_clean(spark, tmp_path, [pos("dddddd", T_DAY - 10 * MIN)], dt=prev)
    write_clean(spark, tmp_path, [pos("dddddd", T_DAY + 5 * MIN)])
    # began 23:55 on D, lands after midnight: on D with its real end
    write_clean(spark, tmp_path, [pos("eeeeee", T_DAY + 24 * 60 * MIN - 5 * MIN)])
    write_clean(spark, tmp_path, [pos("eeeeee", T_DAY + 24 * 60 * MIN + 10 * MIN)], dt=nxt)
    rows = flights(spark, tmp_path)
    assert [(r.hex, r.positions) for r in rows] == [("eeeeee", 2)]
    assert rows[0].end_ts == T_DAY + 24 * 60 * MIN + 10 * MIN
    assert [r.hex for r in flights(spark, tmp_path, prev)] == ["dddddd"]


def test_run_job_is_idempotent_and_clears_an_emptied_day(spark, tmp_path: Path) -> None:
    write_clean(spark, tmp_path, [pos("aaaaaa", NOON), pos("bbbbbb", NOON)])
    airports_csv = write_airports(tmp_path / "reference")
    kw = dict(day=DAY, data_root=tmp_path.as_uri(), airports_csv=airports_csv)
    first = job.run_job(spark, **kw)
    second = job.run_job(spark, **kw)
    assert first["flights"] == second["flights"] == 2 and first["aircraft"] == 2
    out = tmp_path / "curated" / "flights" / f"dt={DAY}"
    assert spark.read.parquet(f"file://{out}").count() == 2

    jobs.delete_path(spark, f"file://{tmp_path}/clean/positions/dt={DAY}")
    assert job.run_job(spark, **kw)["flights"] == 0
    assert not out.exists()  # an empty result removes the old partition
