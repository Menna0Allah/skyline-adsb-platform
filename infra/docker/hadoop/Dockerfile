# adsb Hadoop image: one image for NameNode, DataNode, ResourceManager and NodeManager.
#
#   Base     apache/hadoop:3.4.3 (Hadoop daemons on its bundled JDK 11; Hadoop 3.4 supports 8/11 only)
#   + JDK 17 at /opt/jdk-17, for Flink and Spark YARN containers (docs/VERSIONS.md D3).
#            They select it with JAVA_HOME=/opt/jdk-17 in their container environment.
#
# Versions are pinned here and in docs/VERSIONS.md; change both together.
ARG HADOOP_IMAGE=apache/hadoop:3.4.3
ARG JDK17_IMAGE=eclipse-temurin:17.0.21.1_2-jdk

FROM ${JDK17_IMAGE} AS jdk17

FROM ${HADOOP_IMAGE}

USER root

# Second JDK, copied from the official Temurin image (no download step to verify).
COPY --from=jdk17 /opt/java/openjdk /opt/jdk-17

# Data directories owned by `hadoop`. Docker copies this ownership into new named
# volumes mounted here, so the daemons (which do not run as root) can write to them.
RUN mkdir -p /hadoop/dfs/name /hadoop/dfs/data /hadoop/yarn/local /hadoop/yarn/logs /opt/adsb/conf /opt/adsb/scripts \
 && chown -R hadoop:"$(id -gn hadoop)" /hadoop /opt/hadoop/etc/hadoop \
 && /opt/jdk-17/bin/java -version

COPY --chmod=755 entrypoint.sh /opt/adsb/entrypoint.sh

USER hadoop
ENV JAVA17_HOME=/opt/jdk-17 \
    TZ=UTC

ENTRYPOINT ["/usr/local/bin/dumb-init", "--", "/opt/adsb/entrypoint.sh"]
CMD []
