#!/usr/bin/env bash
# Healthy = the monitoring endpoint answers and lists the source, channel and sink.
set -euo pipefail
exec 3<>"/dev/tcp/127.0.0.1/${FLUME_MONITORING_PORT:-34545}"
printf 'GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3
body=$(cat <&3)
for component in SOURCE.spool CHANNEL.disk SINK.kafka; do
  grep -q "\"${component}\"" <<<"$body" || { echo "missing ${component}"; exit 1; }
done
