# adsb Hadoop image: one image for NameNode, DataNode, ResourceManager and NodeManager.
#
#   Base     apache/hadoop:3.4.3 (Hadoop daemons on its bundled JDK 11; Hadoop 3.4 supports 8/11 only)
#   + JDK 17 at /opt/jdk-17, for Flink and Spark YARN containers (docs/VERSIONS.md D3).
#            They select it with JAVA_HOME=/opt/jdk-17 in their container environment.
#   + Python 3.12 at /opt/python-3.12, for PySpark drivers and executors in YARN containers (ADR-0013:
#            PySpark 4.3 needs Python >= 3.11; the base image has 3.10). Portable python-build-standalone
#            build, downloaded once by hand into dist/ (git-ignored, RUNBOOK §3 Phase 6 prerequisites) and
#            checked here against the SHA-256 in the release's SHA256SUMS. Hadoop itself does not use it.
#
# Versions are pinned here and in docs/VERSIONS.md; change both together.
ARG HADOOP_IMAGE=apache/hadoop:3.4.3
ARG JDK17_IMAGE=eclipse-temurin:17.0.21.1_2-jdk
# https://github.com/astral-sh/python-build-standalone/releases/tag/20261215
ARG PYTHON_TARBALL=cpython-3.12.16+20261215-x86_64-unknown-linux-gnu-install_only_stripped.tar.gz
ARG PYTHON_SHA256=482ab7e324d42b0701f9ae88a8a86e9591b84a9a89d69e91d760796474609aad

FROM ${JDK17_IMAGE} AS jdk17

FROM ${HADOOP_IMAGE}

USER root

# Second JDK, copied from the official Temurin image (no download step to verify).
COPY --from=jdk17 /opt/java/openjdk /opt/jdk-17

# Python for PySpark (ADR-0013). The tarball unpacks to ./python; it runs from any directory.
ARG PYTHON_TARBALL
ARG PYTHON_SHA256
COPY dist/${PYTHON_TARBALL} /tmp/python.tar.gz
RUN echo "${PYTHON_SHA256}  /tmp/python.tar.gz" | sha256sum -c - \
 && tar --no-same-owner -xzf /tmp/python.tar.gz -C /opt \
 && mv /opt/python /opt/python-3.12 \
 && rm /tmp/python.tar.gz \
 && /opt/python-3.12/bin/python3 --version

# Data directories owned by `hadoop`. Docker copies this ownership into new named
# volumes mounted here, so the daemons (which do not run as root) can write to them.
RUN mkdir -p /hadoop/dfs/name /hadoop/dfs/data /hadoop/yarn/local /hadoop/yarn/logs /opt/adsb/conf /opt/adsb/scripts \
 && chown -R hadoop:"$(id -gn hadoop)" /hadoop /opt/hadoop/etc/hadoop \
 && /opt/jdk-17/bin/java -version

COPY --chmod=755 entrypoint.sh /opt/adsb/entrypoint.sh

USER hadoop
ENV JAVA17_HOME=/opt/jdk-17 \
    PYTHON312=/opt/python-3.12/bin/python3 \
    TZ=UTC

ENTRYPOINT ["/usr/local/bin/dumb-init", "--", "/opt/adsb/entrypoint.sh"]
CMD []
