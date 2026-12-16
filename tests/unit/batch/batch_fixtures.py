"""Constants and helpers of the PySpark unit tests (imported by the test modules)."""

from __future__ import annotations

import tarfile
from pathlib import Path

from ingestion.common.geo import BBox

REPO = Path(__file__).resolve().parents[3]
TRACE_DIR = REPO / "tests" / "fixtures" / "traces"
REGION = BBox.parse("21.0,24.0,37.5,37.0")  # REGION_BBOX of .env.example
DAY = "2026-12-13"  # base `timestamp` of every trace fixture


def trace_files() -> list[Path]:
    return sorted(TRACE_DIR.glob("trace_full_*.json"))


def write_release(
    archive_dir: Path, day: str, instance: str, split_bytes: int | None = None
) -> Path:
    """A small release tar of the 20 trace fixtures, laid out like data/archive.

    ``split_bytes`` cuts it into ``.tar.aa``, ``.tar.ab``, … parts like the big GitHub releases.
    """
    folder = archive_dir / f"{day}-{instance}"
    folder.mkdir(parents=True, exist_ok=True)
    tar_path = folder / f"v{day.replace('-', '.')}-planes-readsb-{instance}.tar"
    with tarfile.open(tar_path, "w") as tar:
        tar.add(TRACE_DIR, arcname="traces", recursive=False)  # a directory member, skipped
        for path in trace_files():
            hex_ = path.stem.removeprefix("trace_full_")
            tar.add(path, arcname=f"traces/{hex_[-2:]}/{path.name}")
        readme = folder / "README.txt"
        readme.write_text("not a trace\n")
        tar.add(readme, arcname="README.txt")
        readme.unlink()
    if split_bytes:
        data = tar_path.read_bytes()
        tar_path.unlink()
        for n, start in enumerate(range(0, len(data), split_bytes)):
            suffix = "a" + "abcdefghijklmnopqrstuvwxyz"[n]
            Path(f"{tar_path}.{suffix}").write_bytes(data[start : start + split_bytes])
    return folder


# --- small tables for the curated-layer tests -------------------------------------------------

T_DAY = 1_797_120_000_000  # 2026-12-13T00:00:00Z
MIN = 60_000

AIRPORTS_HEADER = (
    '"id","ident","type","name","latitude_deg","longitude_deg","elevation_ft","continent",'
    '"iso_country","iso_region","municipality","scheduled_service","icao_code","iata_code",'
    '"gps_code","local_code","home_link","wikipedia_link","keywords"'
)
# (ident, type, lat, lon, icao_code, gps_code)
AIRPORTS = [
    ("HECA", "large_airport", 30.1219, 31.4056, "HECA", "HECA"),
    ("HEAX", "medium_airport", 31.1839, 29.9489, "", "HEAX"),  # code from gps_code
    ("EG-0001", "small_airport", 30.10, 31.40, "", ""),  # small: never used
    ("OMDB", "large_airport", 25.2528, 55.3644, "OMDB", "OMDB"),
]
HECA = (30.1219, 31.4056)
HEAX = (31.1839, 29.9489)


def write_airports(folder: Path) -> str:
    """A tiny OurAirports-format CSV; returns its path."""
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "airports.csv"
    lines = [AIRPORTS_HEADER]
    for n, (ident, kind, lat, lon, icao, gps) in enumerate(AIRPORTS):
        lines.append(
            f'{n},"{ident}","{kind}","{ident} airport",{lat},{lon},100,"AF","EG","EG-C",'
            f'"Somewhere","yes","{icao}",,"{gps}",,,,'
        )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return str(path)


def write_table(spark, rows: list[dict], schema, path: str, partition: dict[str, str]) -> None:
    """Append ``rows`` (dicts; missing fields = NULL) as one partition of a Parquet table."""
    from pyspark.sql import functions as F

    data = [tuple(r.get(f) for f in schema.fieldNames()) for r in rows]
    df = spark.createDataFrame(data, schema)
    for key, value in partition.items():
        df = df.withColumn(key, F.lit(value))
    df.write.mode("append").partitionBy(*partition).parquet(path)
