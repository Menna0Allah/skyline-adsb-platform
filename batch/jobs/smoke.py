"""Spark environment smoke test (task 6.1, ADR-0013).

Submitted by ``make spark-smoke`` and by the Airflow DAG ``adsb_smoke``. Checks, on YARN in cluster
mode:

1. the driver runs Python >= 3.11 (PySpark 4.3 requirement) and every executor runs the same
   version;
2. Spark, Hadoop client and Java versions (printed for the progress log);
3. a DataFrame computation gives the expected result;
4. a Parquet round trip on HDFS works (write, read back, count).

Prints one ``smoke: {...}`` JSON line, then ``smoke: OK``; exits 1 on any failed check.
"""

from __future__ import annotations

import json
import platform
import sys

from pyspark.sql import SparkSession

MIN_PYTHON = (3, 11)
ROWS = 1_000_000
SMOKE_PATH = "hdfs://namenode:8020/tmp/adsb-smoke/spark-smoke.parquet"


def _python_version(_rows: object) -> list[str]:
    """Runs on an executor: report its Python version once per partition."""
    return [platform.python_version()]


def main() -> int:
    spark = SparkSession.builder.appName("adsb-smoke").getOrCreate()
    sc = spark.sparkContext
    jvm = sc._jvm  # version lookups only

    driver_python = platform.python_version()
    per_partition = sc.parallelize(range(8), 4).mapPartitions(_python_version).collect()
    executor_pythons = sorted(set(per_partition))
    total = spark.range(ROWS).selectExpr("sum(id) AS s").collect()[0]["s"]

    sample = spark.range(ROWS).selectExpr("id", "id % 7 AS bucket")
    sample.write.mode("overwrite").parquet(SMOKE_PATH)
    read_back = spark.read.parquet(SMOKE_PATH).count()

    report = {
        "spark": spark.version,
        "hadoop_client": jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
        "java": jvm.java.lang.System.getProperty("java.version"),
        "master": sc.master,
        "deploy_mode": sc.getConf().get("spark.submit.deployMode", "client"),
        "driver_python": driver_python,
        "executor_pythons": executor_pythons,
        "sum_ok": total == ROWS * (ROWS - 1) // 2,
        "parquet_rows": read_back,
    }
    print("smoke: " + json.dumps(report, sort_keys=True))

    errors = []
    if sys.version_info[:2] < MIN_PYTHON:
        errors.append(f"driver Python {driver_python} < {MIN_PYTHON}")
    if executor_pythons != [driver_python]:
        errors.append(f"executor Python {executor_pythons} != driver {driver_python}")
    if not report["sum_ok"]:
        errors.append(f"sum(id) = {total}")
    if read_back != ROWS:
        errors.append(f"Parquet round trip read {read_back} rows, expected {ROWS}")

    spark.stop()
    for error in errors:
        print(f"smoke: FAILED {error}")
    if errors:
        return 1
    print("smoke: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
