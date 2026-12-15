# Flume 1.11.0 edge agent (ADR-0003, VERSIONS.md D1): Taildir → File channel → Kafka.
# Flume is built for Java 8 and runs on JDK 11 (VERSIONS.md §4).
#
# The tarball is downloaded once by hand (slow connection, see RUNBOOK §4) into
# infra/docker/flume/dist/ (git-ignored) and verified here against Apache's SHA-512.
FROM eclipse-temurin:11.0.33.1_1-jre-jammy

ARG FLUME_VERSION=1.11.0
# https://downloads.apache.org/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz.sha512
ARG FLUME_SHA512=a825020fa6f95332911a294fca098813d2f2ca371d2321b0ffd7297b6a4fcc11b1b819258364d84071ee8baa591cc12982c39c0e6c7793fecfaae4893d99a268

COPY dist/apache-flume-${FLUME_VERSION}-bin.tar.gz /tmp/flume.tgz
RUN echo "${FLUME_SHA512}  /tmp/flume.tgz" | sha512sum -c - \
 && mkdir -p /opt/flume \
 && tar xzf /tmp/flume.tgz -C /opt/flume --strip-components=1 \
 && rm -rf /tmp/flume.tgz /opt/flume/docs /opt/flume/conf/* \
 # uid/gid 1000 = the ingestion image's user, so both share the spool volume
 && groupadd --gid 1000 adsb && useradd --uid 1000 --gid adsb --no-create-home adsb \
 && mkdir -p /var/spool/adsb /var/lib/flume \
 && chown adsb:adsb /var/spool/adsb /var/lib/flume

COPY --chmod=0755 entrypoint.sh /usr/local/bin/flume-entrypoint.sh
COPY --chmod=0755 healthcheck.sh /usr/local/bin/flume-healthcheck.sh

ENV FLUME_HOME=/opt/flume \
    FLUME_HEAP=256m \
    FLUME_MONITORING_PORT=34545

USER adsb
WORKDIR /opt/flume
EXPOSE 34545
ENTRYPOINT ["/usr/local/bin/flume-entrypoint.sh"]
