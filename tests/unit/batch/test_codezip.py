"""codezip: the --py-files zip holds what the jobs import, without pydantic, same bytes each run."""

from __future__ import annotations

import os
import subprocess
import sys
import zipfile
from pathlib import Path

from batch_fixtures import REPO

from batch.common import codezip


def test_zip_has_the_job_code_and_is_reproducible(tmp_path: Path) -> None:
    first, second = tmp_path / "a.zip", tmp_path / "b.zip"
    files = codezip.build(REPO, first)
    codezip.build(REPO, second)
    assert first.read_bytes() == second.read_bytes()
    assert {
        "batch/jobs/ingest_official.py",
        "batch/jobs/clean_positions.py",
        "ingestion/replayer/trace_mapping.py",
        "ingestion/common/ids.py",
    } <= set(files)
    assert "ingestion/common/config.py" not in files  # needs pydantic, not on YARN


def test_jobs_import_from_the_zip_alone(tmp_path: Path) -> None:
    out = tmp_path / "code.zip"
    codezip.build(REPO, out)
    with zipfile.ZipFile(out) as zf:
        assert all(n.endswith(".py") for n in zf.namelist())
    # A fresh interpreter that sees only the zip and PySpark (not the repo) can import both jobs.
    pyspark_only = os.pathsep.join(
        p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p and p != str(REPO)
    )
    code = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "import batch.jobs.ingest_official, batch.jobs.clean_positions; print('imported'); "
        "import pydantic"
    )
    result = subprocess.run(
        [sys.executable, "-c", code, str(out)],
        capture_output=True,
        text=True,
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": pyspark_only},
    )
    assert result.stdout.strip() == "imported", result.stderr
    assert "No module named 'pydantic'" in result.stderr  # the repo was not on the path
