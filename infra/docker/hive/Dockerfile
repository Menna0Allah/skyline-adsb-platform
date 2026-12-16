# Hive 4.1.0: one image for the standalone metastore and HiveServer2 (docs/VERSIONS.md, D5).
#
#   Base     the official apache/hive:4.1.0 image (JDK 17, Hadoop 3.4.1 client, Tez 0.10.5).
#            Its /entrypoint.sh is kept: SERVICE_NAME=metastore|hiveserver2, DB_DRIVER, IS_RESUME,
#            SERVICE_OPTS (JVM flags). Our hive-site.xml + Hadoop client config are mounted straight
#            into /opt/hive/conf by compose (its HIVE_CUSTOM_CONF_DIR needs `find`, which is missing).
#   Added    the PostgreSQL JDBC driver (the metastore database is Postgres 17, Phase 1), which the
#            official image does not ship.
#
# The jar is downloaded once by hand (RUNBOOK §3, Phase 5 prerequisites) into infra/docker/hive/dist/
# (git-ignored) and checked here against the SHA-1 Maven Central publishes for it (the only checksum
# published there besides MD5).
FROM apache/hive:4.1.0

ARG PGJDBC_VERSION=42.7.15
# https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar.sha1
ARG PGJDBC_SHA1=b914f940d45e3a661e9faab38b0091f432b65c27

USER root
COPY dist/postgresql-${PGJDBC_VERSION}.jar /opt/hive/lib/postgresql-${PGJDBC_VERSION}.jar
RUN echo "${PGJDBC_SHA1}  /opt/hive/lib/postgresql-${PGJDBC_VERSION}.jar" | sha1sum -c - \
 && chmod 0644 /opt/hive/lib/postgresql-${PGJDBC_VERSION}.jar \
 # Local scratch space of HiveServer2 / Tez local mode
 && mkdir -p /tmp/hive-local /tmp/hive-resources \
 && chown hive:hive /tmp/hive-local /tmp/hive-resources

ENV TZ=UTC
USER hive
