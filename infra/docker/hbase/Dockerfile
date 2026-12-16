# HBase 2.6.7 (hadoop3 build): one image for the Master, the RegionServer and the REST server.
#
#   Base   eclipse-temurin 11 JRE (the same base as the Flume image, already local).
#          HBase 2.6 supports JDK 8/11/17; 11 matches the Hadoop daemons (docs/VERSIONS.md §4).
#   HBase  bundles its own Hadoop 3.4.3 client and ZooKeeper 3.8.6 client jars, the exact versions
#          of our cluster, so no Hadoop installation is needed in this image.
#
# The tarball is downloaded once by hand (RUNBOOK §4) into infra/docker/hbase/dist/ (git-ignored)
# and verified here against Apache's SHA-512. Versions are pinned here and in docs/VERSIONS.md.
FROM eclipse-temurin:11.0.33.1_1-jre-jammy

ARG HBASE_VERSION=2.6.7
# https://downloads.apache.org/hbase/2.6.7/hbase-2.6.7-hadoop3-bin.tar.gz.sha512
ARG HBASE_SHA512=2e0835a3ed8e5a9114f5d878deafb2f7a6b1c8386ba422d1a307fcc5551d452dc7da468729a43acf75dcfe0b20424cb48f72ed424dfd15f81b1b3624454ed82d

COPY dist/hbase-${HBASE_VERSION}-hadoop3-bin.tar.gz /tmp/hbase.tgz
RUN echo "${HBASE_SHA512}  /tmp/hbase.tgz" | sha512sum -c - \
 && mkdir -p /opt/hbase \
 && tar xzf /tmp/hbase.tgz -C /opt/hbase --strip-components=1 \
 # API docs (47 MB) are not needed at runtime
 && rm -rf /tmp/hbase.tgz /opt/hbase/docs \
 # OS user `hadoop` = the HDFS owner of /hbase (simple authentication uses the OS user name)
 && groupadd --gid 1000 hadoop && useradd --uid 1000 --gid hadoop --no-create-home hadoop \
 # logs/: log4j2 declares (unused) file appenders there and fails loudly if it cannot create it;
 # all real logging goes to the console (docker logs)
 && mkdir -p /opt/adsb/conf /tmp/hbase /opt/hbase/logs \
 && chown -R hadoop:hadoop /opt/hbase/conf /opt/hbase/logs /tmp/hbase

COPY --chmod=0755 entrypoint.sh /opt/adsb/entrypoint.sh

ENV HBASE_HOME=/opt/hbase \
    HBASE_CONF_DIR=/opt/hbase/conf \
    PATH=/opt/hbase/bin:${PATH} \
    # The hbase-* jars bring their own Hadoop client; never mix in another one from the PATH.
    HBASE_DISABLE_HADOOP_CLASSPATH_LOOKUP=true \
    HBASE_MANAGES_ZK=false \
    HBASE_ROOT_LOGGER=INFO,console \
    HBASE_SECURITY_LOGGER=INFO,console \
    TZ=UTC

USER hadoop
WORKDIR /opt/hbase
ENTRYPOINT ["/opt/adsb/entrypoint.sh"]
CMD []
