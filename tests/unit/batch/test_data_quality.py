"""Data-quality checks: the judging rules (pure) and a good and a broken day (Spark)."""

from __future__ import annotations

from pathlib import Path

import pytest
from batch_fixtures import DAY, MIN, REGION, T_DAY, write_table

from batch.common.schemas import CLEAN, DAILY_KPIS, FLIGHTS, RAW_OFFICIAL, RECONCILE
from batch.jobs.daily_kpis import TOTALS
from batch.quality import checks as dq
from batch.quality import run_checks as job

BBOX = REGION
# a 6-row fixture day: scale the row-count thresholds down, keep every other rule
SMALL = dq.with_thresholds(
    dq.CHECKS,
    {
        "raw_official_positions.row_count": 6,
        "clean_positions.row_count": 6,
        "clean_positions.aircraft": 2,
        "flights.row_count": 2,
    },
)
INSIDE = ((BBOX.min_lat + BBOX.max_lat) / 2, (BBOX.min_lon + BBOX.max_lon) / 2)


def test_judging_rules() -> None:
    check = dq.Check("t", "c", "<", 0.005, dq.ERROR, "")
    assert dq.judge(check, dq.Measurement(0.001)).passed
    assert not dq.judge(check, dq.Measurement(0.005)).passed
    assert not dq.judge(check, dq.Measurement(None, "no rows")).passed  # no data is not good data
    assert dq.judge(check, None).details == "not measured"
    assert dq.failed_errors([dq.judge(check, None)])[0].check is check
    warn = dq.Check("t", "w", ">=", 1, dq.WARN, "")
    assert dq.failed_errors([dq.judge(warn, dq.Measurement(0))]) == []
    with pytest.raises(ValueError, match="unknown"):
        dq.with_thresholds(dq.CHECKS, {"nope.row_count": 1})
    assert len({c.key for c in dq.CHECKS}) == len(dq.CHECKS)


def clean_row(hex_: str, ts: int, at=INSIDE, **extra) -> dict:
    row = dict(
        event_id=f"{hex_}-{ts}",
        hex=hex_,
        event_ts=ts,
        lat=at[0],
        lon=at[1],
        alt_baro_ft=30000,
        gs_kt=450.0,
        origin="official",
    )
    row.update(extra)
    return row


def write_day(spark, root: Path, clean: list[dict], flights_total: float = 2.0) -> None:
    uri = root.as_uri()
    official_schema = RAW_OFFICIAL
    write_table(
        spark, clean, official_schema, f"{uri}/raw/official", {"dt": DAY, "instance": "prod-0"}
    )
    write_table(spark, clean, CLEAN, f"{uri}/clean/positions", {"dt": DAY})
    write_table(
        spark,
        [
            dict(
                hex="aaaaaa", start_ts=T_DAY + 60 * MIN, end_ts=T_DAY + 90 * MIN, origin_icao="HECA"
            ),
            dict(hex="bbbbbb", start_ts=T_DAY + 120 * MIN, end_ts=T_DAY + 150 * MIN),
        ],
        FLIGHTS,
        f"{uri}/curated/flights",
        {"dt": DAY},
    )
    kpis = [dict(metric=t, dimension="all", value=1.0) for t in TOTALS if t != "flights_total"]
    kpis.append(dict(metric="flights_total", dimension="all", value=flights_total))
    write_table(spark, kpis, DAILY_KPIS, f"{uri}/curated/daily_kpis", {"dt": DAY})
    write_table(
        spark,
        [dict(source="live"), dict(source="replay")],
        RECONCILE,
        f"{uri}/curated/reconcile",
        {"dt": DAY},
    )


def good_rows() -> list[dict]:
    late = T_DAY + 23 * 60 * MIN + 30 * MIN  # 23:30 UTC: the day is complete
    return [clean_row(h, T_DAY + n * MIN) for h in ("aaaaaa", "bbbbbb") for n in (60, 61)] + [
        clean_row("aaaaaa", late),
        clean_row("bbbbbb", late),
    ]


def stored(spark, root: Path) -> dict[str, tuple]:
    df = spark.read.parquet(f"file://{root}/quality/results/dt={DAY}")
    return {
        f"{r.target_table}.{r.check_name}": (r.observed, r.passed, r.severity) for r in df.collect()
    }


def test_good_day_passes(spark, tmp_path: Path) -> None:
    write_day(spark, tmp_path, good_rows())
    counts = job.run_job(
        spark, day=DAY, data_root=tmp_path.as_uri(), bbox=BBOX, run_id="t1", checks=SMALL
    )
    assert counts["failed_error"] == 0
    assert counts["failed_warn"] == 1  # no live data: the warn-only check
    rows = stored(spark, tmp_path)
    assert len(rows) == len(SMALL)
    assert rows["raw_live_positions.row_count"] == (0.0, False, "warn")
    assert rows["clean_positions.freshness_hours"][0] == 23.5
    assert rows["clean_positions.duplicate_rate"][:2] == (0.0, True)
    assert rows["flights.origin_ratio"][:2] == (0.5, True)


def test_broken_day_fails_after_writing_results(spark, tmp_path: Path, capsys) -> None:
    rows = [r for r in good_rows() if r["event_ts"] < T_DAY + 20 * 60 * MIN]  # nothing after 20:00
    rows += [
        clean_row("aaaaaa", T_DAY + 60 * MIN, event_id="dup"),  # same hex + time again
        clean_row("cccccc", T_DAY + 62 * MIN, at=(0.0, 0.0)),  # outside the region
        clean_row(None, T_DAY + 63 * MIN),  # no hex
        clean_row("dddddd", T_DAY - MIN),  # belongs to the day before
    ]
    write_day(spark, tmp_path, rows, flights_total=3.0)
    with pytest.raises(SystemExit):
        job.run_job(
            spark, day=DAY, data_root=tmp_path.as_uri(), bbox=BBOX, run_id="t2", checks=SMALL
        )

    failed = {k for k, (_, ok, _) in stored(spark, tmp_path).items() if not ok}
    assert failed == {
        "clean_positions.duplicate_rate",
        "clean_positions.outside_region_ratio",
        "clean_positions.null_ratio_required",
        "clean_positions.off_day_ratio",
        "clean_positions.freshness_hours",
        "daily_kpis.flights_total_mismatch",
        "raw_live_positions.row_count",
    }
    out = capsys.readouterr().out
    assert "ERROR clean_positions.duplicate_rate" in out and "FAILED 6 error check(s)" in out


def test_empty_day_fails_every_measured_check(spark, tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        job.run_job(spark, day=DAY, data_root=tmp_path.as_uri(), bbox=BBOX, run_id="t3")
    rows = stored(spark, tmp_path)
    assert (
        not rows["clean_positions.row_count"][1]
        and not rows["clean_positions.null_ratio_required"][1]
    )
