"""Spark session fixture of the PySpark unit tests (``make test-batch``: local mode, Python 3.12).

Helpers and constants are in ``batch_fixtures.py``. The ingestion dev image has no PySpark, so
``make test-python`` ignores this folder.
"""

from __future__ import annotations

import os
from collections.abc import Iterator

import pytest
from batch_fixtures import REPO
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    # Python workers are separate processes: they find batch/ and ingestion/ through PYTHONPATH.
    os.environ["PYTHONPATH"] = os.pathsep.join(
        p for p in (str(REPO), os.environ.get("PYTHONPATH", "")) if p
    )
    session = (
        SparkSession.builder.master("local[2]")
        .appName("adsb-batch-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
