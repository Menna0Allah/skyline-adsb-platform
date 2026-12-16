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
