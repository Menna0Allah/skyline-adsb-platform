# adsb flink-client image: submits and manages Flink jobs on YARN (make submit-realtime).
#
#   Base     flink:2.2.2-java17 (Flink distribution + JDK 17; docs/VERSIONS.md)
#   + Hadoop 3.4.3 client copied from apache/hadoop:3.4.3 (same version as the cluster), for the
#            YARN and HDFS client classes Flink needs (HADOOP_CLASSPATH) and the `yarn`/`hdfs` CLIs.
#
# It never runs Flink itself: the JobManager and TaskManagers run in YARN containers inside the
# nodemanager. Versions are pinned here and in docs/VERSIONS.md; change both together.
ARG FLINK_IMAGE=flink:2.2.2-java17
ARG HADOOP_IMAGE=apache/hadoop:3.4.3

FROM ${HADOOP_IMAGE} AS hadoop

FROM ${FLINK_IMAGE}

COPY --from=hadoop /opt/hadoop /opt/hadoop

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/adsb/conf/hadoop \
    FLINK_HOME=/opt/flink \
    PATH=/opt/flink/bin:/opt/hadoop/bin:$PATH \
    TZ=UTC

# Fail the build early if either CLI cannot start.
RUN flink --version && hadoop version | head -1

# Not the Flink image's entrypoint: it edits conf/config.yaml, which is mounted read-only here.
ENTRYPOINT []
CMD ["bash"]
