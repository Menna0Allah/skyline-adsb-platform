# adsb spark-client image: submits Spark jobs to YARN by hand (make spark-pi / spark-smoke / spark-submit).
# Airflow submits the nightly jobs itself (adsb/airflow image); this image is for manual runs and checks.
#
#   Base     apache/spark:4.3.0-scala2.13-java17-python3-ubuntu (Spark distribution + JDK 17; VERSIONS.md)
#   + Hadoop 3.4.3 client copied from apache/hadoop:3.4.3 (same version as the cluster), for the
#            `hdfs` and `yarn` CLIs (jar upload, yarn logs). Spark itself uses its own Hadoop 3.5.0 client jars.
#
# Jobs run in YARN cluster mode (ADR-0013): driver and executors run in the nodemanager on its
# Python 3.12 and JDK 17, so this image's own Python (3.10) is never used for a job.
# Versions are pinned here and in docs/VERSIONS.md; change both together.
ARG SPARK_IMAGE=apache/spark:4.3.0-scala2.13-java17-python3-ubuntu
ARG HADOOP_IMAGE=apache/hadoop:3.4.3

FROM ${HADOOP_IMAGE} AS hadoop

FROM ${SPARK_IMAGE}

USER root
COPY --from=hadoop /opt/hadoop /opt/hadoop
# Rendered Hadoop config (infra/scripts/client-entrypoint.sh) + scratch space for the jars archive
RUN mkdir -p /opt/adsb/hadoop-conf /opt/adsb/work \
 && chown spark:spark /opt/adsb/hadoop-conf /opt/adsb/work

ENV SPARK_HOME=/opt/spark \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/adsb/hadoop-conf \
    YARN_CONF_DIR=/opt/adsb/hadoop-conf \
    PATH=/opt/spark/bin:/opt/hadoop/bin:$PATH \
    TZ=UTC

# Fail the build early if either CLI cannot start.
RUN spark-submit --version 2>&1 | grep -q 'version 4.3.0' && hadoop version | head -1

USER spark
WORKDIR /opt/adsb/work
# Compose sets the entrypoint to infra/scripts/client-entrypoint.sh (renders the Hadoop config).
ENTRYPOINT []
CMD ["bash"]
