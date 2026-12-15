#!/usr/bin/env bash
# Phase 2 acceptance helper:  make ingest-check
# Compares what the producers wrote (spool lines) with what reached Kafka (adsb.positions.raw)
# and shows Flume's own counters. Runs on the HOST (WSL); needs kafka + flume running.
#
# The spool keeps SPOOL_RETENTION_H hours of files and the topic keeps 7 days, so compare
# counts right after a replay on a fresh topic, or compare the *difference* between two runs.
# Single-quoted commands expand inside the containers, on purpose:
# shellcheck disable=SC2016
set -euo pipefail

COMPOSE=(docker compose --env-file .env -f infra/docker-compose.yml)
TOPIC=$(grep -E '^KAFKA_TOPIC_RAW=' .env | cut -d= -f2)
TOPIC=${TOPIC:-adsb.positions.raw}

on() { "${COMPOSE[@]}" exec -T "$@"; }

spool_lines=$(on flume bash -c 'shopt -s nullglob; f=(/var/spool/adsb/*.ndjson); ((${#f[@]})) && cat "${f[@]}" | wc -l || echo 0')
spool_files=$(on flume bash -c 'ls -1 /var/spool/adsb/*.ndjson 2>/dev/null | wc -l')

# Sum of the latest offsets of all partitions = messages ever written (nothing is compacted).
kafka_msgs=$(on kafka bash -c "KAFKA_HEAP_OPTS=-Xmx128m /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic '$TOPIC' --time latest" \
  | awk -F: '{ s += $3 } END { print s + 0 }')

metrics=$(on flume /usr/local/bin/flume-healthcheck.sh >/dev/null && on flume bash -c \
  'exec 3<>/dev/tcp/127.0.0.1/${FLUME_MONITORING_PORT:-34545}; printf "GET /metrics HTTP/1.0\r\n\r\n" >&3; cat <&3 | tail -1')
metric() { grep -o "\"$1\":\"[0-9]*\"" <<<"$metrics" | grep -o '[0-9]*' | head -1; }

echo "Spool:  $spool_lines lines in $spool_files file(s)"
echo "Kafka:  $kafka_msgs messages in $TOPIC"
echo "Flume:  source accepted $(metric EventAcceptedCount) · channel holds $(metric ChannelSize)" \
  "· sink sent $(metric EventDrainSuccessCount) (counters reset when Flume restarts)"

if [[ "$spool_lines" -eq 0 ]]; then
  echo "No spool lines yet: run a replay first (make replay DATE=… SPEED=10)."
  exit 1
fi
diff=$((spool_lines - kafka_msgs))
pct=$(awk -v d="$diff" -v s="$spool_lines" 'BEGIN { printf "%.3f", (d < 0 ? -d : d) * 100 / s }')
echo "Difference: $diff ($pct % of spool lines; acceptance: ≤ 1 %)"
awk -v p="$pct" 'BEGIN { exit !(p <= 1) }'
