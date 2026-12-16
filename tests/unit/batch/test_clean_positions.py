"""clean_positions: inputs of a day, exact dedupe (preferred copy), ADR-0010 near-duplicate rule."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from batch_fixtures import DAY

from batch.common.schemas import CLEAN_COLUMNS, RAW_LIVE_READ, RAW_OFFICIAL_READ
from batch.jobs import clean_positions as job
from ingestion.common.ids import make_event_id

T0 = 1_797_163_200_000  # 2026-12-13T12:00:00Z
DAY_MS = 86_400_000
CAIRO = (30.05, 31.24)


def pos(hex_: str, ts: int, lat: float = CAIRO[0], lon: float = CAIRO[1], **extra: Any) -> dict:
    row = dict.fromkeys(RAW_OFFICIAL_READ.fieldNames() + RAW_LIVE_READ.fieldNames())
    row.update(
        hex=hex_,
        event_ts=ts,
        lat=lat,
        lon=lon,
        on_ground=False,
        source_type="adsb_icao",
        event_id=make_event_id(hex_, ts, lat, lon),
    )
    row.update(extra)
    return row


def write_official(spark, root: Path, rows: list[dict], dt: str = DAY, instance: str = "prod-0"):
    data = [
        tuple({**r, "dt": dt, "instance": instance}[f] for f in RAW_OFFICIAL_READ.fieldNames())
        for r in rows
    ]
    (
        spark.createDataFrame(data, RAW_OFFICIAL_READ)
        .write.mode("append")
        .partitionBy("dt", "instance")
        .parquet(f"{root.as_uri()}/raw/official")
    )


def write_live(spark, root: Path, rows: list[dict], dt: str = DAY, source: str = "live"):
    data = [
        tuple(
            {**r, "source": source, "dt": dt, "hour": "12"}[f] for f in RAW_LIVE_READ.fieldNames()
        )
        for r in rows
    ]
    (
        spark.createDataFrame(data, RAW_LIVE_READ)
        .write.mode("append")
        .partitionBy("dt", "hour")
        .parquet(f"{root.as_uri()}/raw/live")
    )


def clean(spark, root: Path) -> tuple[list[Any], dict[str, Any]]:
    df, counts = job.build(spark, root.as_uri(), DAY)
    rows = sorted(df.collect(), key=lambda r: (r.hex, r.event_ts))
    df.unpersist()
    return rows, counts


def test_near_duplicate_chain_compares_with_last_kept_row(spark, tmp_path: Path) -> None:
    # same spot at 0, 1.5 s, 3 s, 3.5 s -> 0 and 3 s kept (ADR-0010 greedy rule, like Flink)
    write_official(spark, tmp_path, [pos("aaaaaa", T0 + d) for d in (0, 1500, 3000, 3500)])
    rows, counts = clean(spark, tmp_path)
    assert [r.event_ts - T0 for r in rows] == [0, 3000]
    assert counts["dropped_near"] == 2 and counts["kept"] == 2


def test_window_edge_is_inclusive(spark, tmp_path: Path) -> None:
    write_official(
        spark, tmp_path, [pos("aaaaaa", T0), pos("aaaaaa", T0 + 2000), pos("aaaaaa", T0 + 4001)]
    )
    rows, _ = clean(spark, tmp_path)
    assert [r.event_ts - T0 for r in rows] == [0, 4001]  # 2000 ms = duplicate, 4001 ms = new


def test_moving_aircraft_and_other_aircraft_are_kept(spark, tmp_path: Path) -> None:
    write_official(
        spark,
        tmp_path,
        [
            pos("aaaaaa", T0),
            pos("aaaaaa", T0 + 500, lat=30.06),  # moved
            pos("aaaaaa", T0 + 1000),  # back at the first spot: last kept row is elsewhere
            pos("bbbbbb", T0 + 100),  # same spot, other aircraft
        ],
    )
    rows, counts = clean(spark, tmp_path)
    assert len(rows) == 4 and counts["dropped_near"] == 0


def test_exact_duplicates_keep_preferred_copy(spark, tmp_path: Path) -> None:
    write_official(spark, tmp_path, [pos("aaaaaa", T0, flight="STAGING")], instance="staging-0")
    write_official(spark, tmp_path, [pos("aaaaaa", T0, flight="PROD")], instance="prod-0")
    write_live(spark, tmp_path, [pos("aaaaaa", T0, flight="LIVE"), pos("cccccc", T0, flight="L2")])
    rows, counts = clean(spark, tmp_path)
    by_hex = {r.hex: r for r in rows}
    assert by_hex["aaaaaa"].flight == "PROD" and by_hex["aaaaaa"].origin == "official"
    assert by_hex["cccccc"].origin == "live"
    assert counts["in_official"] == 2 and counts["in_live"] == 2
    assert counts["dropped_exact"] == 2
    assert counts["kept_official"] == 1 and counts["kept_live"] == 1 and counts["aircraft"] == 2


def test_live_copy_one_ms_off_is_a_near_duplicate(spark, tmp_path: Path) -> None:
    # The live API's copies differ by ~1 ms, so their event_id differs (ADR-0010 option B)
    write_official(spark, tmp_path, [pos("aaaaaa", T0)])
    write_live(spark, tmp_path, [pos("aaaaaa", T0 + 1)])
    rows, counts = clean(spark, tmp_path)
    assert [(r.event_ts, r.origin) for r in rows] == [(T0, "official")]
    assert counts["dropped_near"] == 1


def test_inputs_of_the_day(spark, tmp_path: Path) -> None:
    write_official(spark, tmp_path, [pos("aaaaaa", T0)])
    # previous archive day, but the position is just after midnight of DAY -> included
    write_official(spark, tmp_path, [pos("bbbbbb", T0 - 12 * 3600_000 + 5)], dt="2026-12-12")
    # inside the DAY partition but on the next day -> excluded
    write_official(spark, tmp_path, [pos("dddddd", T0 + DAY_MS)])
    write_live(spark, tmp_path, [pos("eeeeee", T0)], source="replay")  # replayed: excluded
    write_live(spark, tmp_path, [pos("ffffff", T0)], source="receiver")
    write_live(spark, tmp_path, [pos("gggggg", T0 - DAY_MS)], dt="2026-12-12")  # other day
    rows, counts = clean(spark, tmp_path)
    assert {r.hex for r in rows} == {"aaaaaa", "bbbbbb", "ffffff"}
    assert counts["in_official"] == 2 and counts["in_live"] == 1


def test_missing_live_folder_is_fine(spark, tmp_path: Path) -> None:
    write_official(spark, tmp_path, [pos("aaaaaa", T0)])
    rows, counts = clean(spark, tmp_path)
    assert len(rows) == 1 and counts["in_live"] == 0


def test_run_job_overwrites_only_its_day(spark, tmp_path: Path) -> None:
    write_official(spark, tmp_path, [pos("aaaaaa", T0), pos("aaaaaa", T0 + 1000)])
    write_official(spark, tmp_path, [pos("bbbbbb", T0 - DAY_MS)], dt="2026-12-12")
    other = tmp_path / "clean" / "positions" / "dt=2026-12-12"
    first = job.run_job(spark, day=DAY, data_root=tmp_path.as_uri())
    job.run_job(spark, day="2026-12-12", data_root=tmp_path.as_uri())
    assert other.is_dir()
    second = job.run_job(spark, day=DAY, data_root=tmp_path.as_uri())
    assert {k: v for k, v in first.items() if k != "seconds"} == {
        k: v for k, v in second.items() if k != "seconds"
    }
    out = spark.read.parquet((tmp_path / "clean" / "positions").as_uri())
    assert out.where(f"dt = '{DAY}'").count() == 1
    assert other.is_dir()  # the other day's partition is untouched
    day_folder = f"file://{tmp_path}/clean/positions/dt={DAY}"  # as_uri() would escape the "="
    assert spark.read.parquet(day_folder).schema.fieldNames() == CLEAN_COLUMNS
