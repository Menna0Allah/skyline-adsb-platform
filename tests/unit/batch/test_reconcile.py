"""reconcile: (hex, minute) coverage of live and replay rows against the official archive."""

from __future__ import annotations

from pathlib import Path

import pytest
from batch_fixtures import DAY, MIN, T_DAY, write_table
from pyspark.sql.types import StructType

from batch.common.schemas import RAW_LIVE_READ, RAW_OFFICIAL_READ
from batch.jobs import reconcile as job

NOON = T_DAY + 12 * 60 * MIN
REPLAYED_ON = "2026-12-16"
REPLAY_SHIFT = 3 * 24 * 60 * MIN  # a replay runs days later: event_ts is its own wall clock


def official(spark, root: Path, minutes: dict[str, range], instance="prod-0") -> None:
    rows = [
        dict(hex=h, event_ts=NOON + m * MIN + 7_000, lat=30.0, lon=31.0)
        for h, ms in minutes.items()
        for m in ms
    ]
    schema = StructType([f for f in RAW_OFFICIAL_READ.fields if f.name not in ("dt", "instance")])
    write_table(
        spark, rows, schema, f"{root.as_uri()}/raw/official", {"dt": DAY, "instance": instance}
    )


def live(spark, root: Path, rows: list[dict], dt: str) -> None:
    schema = StructType([f for f in RAW_LIVE_READ.fields if f.name not in ("dt", "hour")])
    write_table(spark, rows, schema, f"{root.as_uri()}/raw/live", {"dt": dt, "hour": "12"})


def by_source(spark, root: Path, **kw) -> dict:
    return {r.source: r for r in job.build(spark, root.as_uri(), DAY, **kw).collect()}


def test_live_and_replay_coverage(spark, tmp_path: Path) -> None:
    # official: 2 aircraft x 60 minutes = 120 pairs (two instances overlap: still 120)
    official(spark, tmp_path, {"aaaaaa": range(60), "bbbbbb": range(60)})
    official(spark, tmp_path, {"aaaaaa": range(30)}, instance="staging-0")
    # live: aaaaaa minutes 0-9, twice per minute, + 1 pair the archive does not have
    live(
        spark,
        tmp_path,
        [
            dict(hex="aaaaaa", event_ts=NOON + m * MIN + s, source="live")
            for m in range(10)
            for s in (1_000, 30_000)
        ]
        + [dict(hex="ffffff", event_ts=NOON, source="receiver")],
        dt=DAY,
    )
    # replay of the same day, run 3 days later in two sessions (minutes 20-24 and 40-44):
    # matched on source_event_ts; the gap 25-39 is not part of its window
    live(
        spark,
        tmp_path,
        [
            dict(
                hex=h,
                event_ts=NOON + m * MIN + REPLAY_SHIFT,
                source_event_ts=NOON + m * MIN + 9_000,
                source="replay",
            )
            for h in ("aaaaaa", "bbbbbb")
            for m in [*range(20, 25), *range(40, 45)]
        ],
        dt=REPLAYED_ON,
    )

    r = by_source(spark, tmp_path)
    lv, rp = r["live"], r["replay"]
    assert lv.official_hex_minutes == rp.official_hex_minutes == 120
    assert (lv.observed_hex_minutes, lv.matched_hex_minutes, lv.extra_hex_minutes) == (11, 10, 1)
    assert lv.coverage_pct == pytest.approx(100 * 10 / 120, abs=1e-3)
    # live window = minutes 0-9 -> 20 official pairs, 10 seen
    assert (lv.window_official_hex_minutes, lv.window_coverage_pct) == (20, 50.0)
    assert lv.window_start_ts == NOON and lv.window_end_ts == NOON + 9 * MIN
    assert (rp.matched_hex_minutes, rp.window_official_hex_minutes, rp.window_coverage_pct) == (
        20,
        20,
        100.0,
    )
    assert (rp.window_start_ts, rp.window_end_ts) == (NOON + 20 * MIN, NOON + 44 * MIN)

    # --live-dts limits the folders: the replay folder left out -> nothing observed
    r = by_source(spark, tmp_path, live_dts=[DAY])
    assert r["replay"].observed_hex_minutes == 0 and r["replay"].window_coverage_pct is None
    assert r["replay"].coverage_pct == 0.0


def test_no_official_rows_fails(spark, tmp_path: Path) -> None:
    live(spark, tmp_path, [dict(hex="aaaaaa", event_ts=NOON, source="live")], dt=DAY)
    with pytest.raises(SystemExit):
        job.build(spark, tmp_path.as_uri(), DAY)


def test_run_job_writes_both_sources(spark, tmp_path: Path) -> None:
    official(spark, tmp_path, {"aaaaaa": range(5)})
    counts = job.run_job(spark, day=DAY, data_root=tmp_path.as_uri())
    assert counts["official_hex_minutes"] == 5 and counts["live_matched"] == 0
    out = spark.read.parquet(f"file://{tmp_path}/curated/reconcile/dt={DAY}")
    assert sorted(r.source for r in out.collect()) == ["live", "replay"]
