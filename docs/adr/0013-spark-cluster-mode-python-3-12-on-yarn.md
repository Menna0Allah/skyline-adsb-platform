# ADR-0013: Spark runs in YARN cluster mode on a portable Python 3.12; Airflow only submits

- Status: **Accepted**
- Date: 2026-12-16
- Deciders: project owner

## Context

Phase 6 runs the nightly PySpark jobs on YARN, started by Airflow (ARCHITECTURE §3.7). Three facts checked
on 2026-12-16 shape how:

1. **PySpark 4.3.0 needs Python ≥ 3.11** (`requires_python` on PyPI). The official Spark image
   `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu` ships **Python 3.10.12** (Ubuntu 22.04), and so does our
   Hadoop image (`apache/hadoop:3.4.3`, also Ubuntu 22.04). Python 3.10 is too old for PySpark 4.3.
2. PySpark executors (the Python worker processes) run **inside the NodeManager container**, because YARN
   containers run there. The Python they use is the NodeManager's, not the Python of whoever submitted the job.
3. Airflow's image runs **Python 3.12**. In YARN *client* mode the driver would run in Airflow (3.12) and the
   executors in the NodeManager. PySpark refuses to run when the driver and executor Python versions differ.

## Decision

1. **Python 3.12.16 in the Hadoop image** at `/opt/python-3.12`, from the portable
   `python-build-standalone` build (release `20261215`, `install_only_stripped`, 31 MB). The tarball is
   downloaded once by hand into `infra/docker/hadoop/dist/` (git-ignored) and its SHA-256 is checked in the build,
   the same way as the Flume, HBase and pgjdbc downloads. The Hadoop daemons do not use it. Only Spark does.
2. **Spark always runs in YARN `cluster` deploy mode.** Both the driver (inside the YARN ApplicationMaster) and the
   executors run in the NodeManager on `/opt/python-3.12` and `/opt/jdk-17`. `spark-submit` only uploads the job and
   waits. So the machine that submits needs Java and the Spark distribution, but no matching Python.
3. **Airflow submits only.** The `adsb/airflow:3.4.1` image = the official `apache/airflow:3.4.1-python3.12` image
   + `/opt/spark` copied from the official Spark image + JDK 17 copied from Temurin + the Spark and Hive providers
   (installed with Airflow's own constraints file). Every Spark task is a `SparkSubmitOperator` built by
   `dags/adsb_lib/spark.py` with `yarn_track_via_rm_api=True`: `spark-submit` exits as soon as YARN has
   accepted the job, and the task polls the ResourceManager REST API until the job finishes. The provider's
   `durable` mode (its default; it refuses cluster mode without RM tracking) saves the YARN application id
   first, so a retry after a scheduler restart reconnects to the running job instead of running it twice. A separate `spark-client` container (tools profile) does the same for manual runs
   (`make spark-submit`).
4. **The Spark jars are uploaded once** to `hdfs:///spark/jars/spark-4.3.0-jars.zip` (`make spark-init`) and
   referenced by `spark.yarn.archive`. Without it, every submit uploads about 300 MB of jars.
5. **Spark does not talk to the Hive metastore** for now. Spark 4.3's built-in Hive client is 2.3.10, and the
   metastore is 4.1.0. The jobs write Parquet to fixed HDFS paths. Partitions are registered through HiveServer2
   (`MSCK REPAIR`, the same statement as `make hive-partitions`) by an Airflow task. Hive stays the catalog (ADR-0012).

## Consequences

- ✅ One Python version (3.12) for the driver and the executors, with no version error between them. Batch code
  follows the project rule "Python 3.11+".
- ✅ No new large downloads: the Airflow, Spark and Temurin images are already local. The extra downloads are
  the 31 MB Python build and about 30 MB of provider wheels.
- ✅ Airflow stays thin (CLAUDE.md §6): it holds no Spark logic and no Spark memory.
- ⚠️ Rebuilding the Hadoop image recreates the four Hadoop containers, so running YARN jobs stop.
  The sequence is: stop the Flink jobs with a savepoint first, then resume them (RUNBOOK §3, Phase 6 prerequisites).
- ✅ No `spark-submit` JVM stays in the scheduler container while a job runs (RM REST polling).
- ⚠️ In cluster mode the driver's output goes to the YARN logs, not to Airflow's task log.
  `make spark-logs APP=…` (or `yarn logs`) shows it. Airflow's log still shows the application id and the final state.
- ⚠️ The Spark driver uses YARN memory: one job = driver 768 MB + 2 executors × 768 MB, plus 384 MB of overhead
  each (about 3.8 GB of the 6 GB pool). That fits next to Flink job 2, but not next to jobs 1 and 2 together (RUNBOOK §4.3).

## Alternatives considered

| Option | Why not |
|---|---|
| Client mode, driver in Airflow (3.12) | Executors run on the NodeManager's 3.10: version mismatch, and PySpark 4.3 cannot run on 3.10 at all |
| Use Python 3.10 everywhere for batch | PySpark 4.3 requires ≥ 3.11; downgrading Spark would contradict the pinned versions (VERSIONS.md) |
| Python 3.12 from the deadsnakes PPA (`apt`) | Needs network access to Launchpad during every build and is not checksum-pinned. The portable build is one verified file |
| Copy Python from `python:3.12-slim-bookworm` | Debian bookworm is built against glibc 2.36; Ubuntu 22.04 has 2.35, so the binary may not run |
| `pyspark` from PyPI in each image | 456 MB download (sdist) for each image. The Spark distribution is already in a local image |
| Spark SQL against the Hive metastore (`enableHiveSupport`) | Needs the 4.1.0 metastore jars (`spark.sql.hive.metastore.jars`) inside every job. Not needed: HiveServer2 registers partitions |
