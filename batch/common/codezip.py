"""Pack the Python code a Spark job imports into one zip for ``spark-submit --py-files`` (ADR-0014).

In cluster mode the driver and the executors run in YARN containers that have Python 3.12 but
not our repository. Spark copies the ``--py-files`` zip into every container and puts it on the
``PYTHONPATH``, so ``import batch.common…`` and ``import ingestion.replayer…`` work there.

Only standard-library modules are packed: ``batch`` and the pydantic-free parts of ``ingestion``
that the jobs use. Standard library only, so it runs in the spark-client container (Python 3.10)
and in Airflow:

    python3 batch/common/codezip.py --root /opt/adsb --out /tmp/adsb-code.zip

The zip is reproducible (fixed timestamps, sorted entries): the same code gives the same bytes.
"""

from __future__ import annotations

import argparse
import zipfile
from pathlib import Path

# Packages (folders) packed whole, and single modules, relative to the repository root.
PACKAGES = ("batch",)
MODULES = (
    "ingestion/__init__.py",
    "ingestion/common/__init__.py",
    "ingestion/common/geo.py",
    "ingestion/common/ids.py",
    "ingestion/common/mapping.py",
    "ingestion/replayer/__init__.py",
    "ingestion/replayer/archive.py",
    "ingestion/replayer/trace_mapping.py",
)
FIXED_DATE = (2026, 1, 1, 0, 0, 0)


def code_files(root: Path) -> list[str]:
    """Relative paths (``/`` separated) of every file that goes into the zip."""
    files: set[str] = set(MODULES)
    for package in PACKAGES:
        for path in (root / package).rglob("*.py"):
            if "__pycache__" not in path.parts:
                files.add(path.relative_to(root).as_posix())
    missing = [f for f in files if not (root / f).is_file()]
    if missing:
        raise FileNotFoundError(f"code zip: missing under {root}: {sorted(missing)}")
    return sorted(files)


def build(root: Path, out: Path) -> list[str]:
    """Write the zip; returns the packed paths."""
    files = code_files(root)
    out.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name in files:
            info = zipfile.ZipInfo(name, date_time=FIXED_DATE)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            zf.writestr(info, (root / name).read_bytes())
    return files


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="pack batch + ingestion code for --py-files")
    parser.add_argument("--root", type=Path, required=True, help="folder holding batch/ ingestion/")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    files = build(args.root, args.out)
    print(f"codezip: {len(files)} files -> {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
