#!/usr/bin/env bash
# Start Flume agent "a1" with the config mounted at /opt/flume/conf (ingestion/flume/).
set -euo pipefail

: "${KAFKA_BOOTSTRAP_SERVERS:?must be set}"
: "${KAFKA_TOPIC_RAW:?must be set}"

# JVM heap and the metrics port are set in conf/flume-env.sh (ingestion/flume/), which
# flume-ng sources; it ignores a JAVA_OPTS set here.
exec /opt/flume/bin/flume-ng agent \
  --name a1 \
  --conf /opt/flume/conf \
  --conf-file /opt/flume/conf/flume.conf
