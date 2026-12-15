#!/usr/bin/env bash
# Create the platform's Kafka topics (docs/DATA_CONTRACTS.md §4).
# Runs INSIDE the kafka container:  make topics
# Idempotent: existing topics are left alone, and their config is re-applied.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_INTERNAL:-localhost:9092}"
BIN=/opt/kafka/bin
# Keep the CLI tools' JVM small; the broker shares this container's memory limit.
export KAFKA_HEAP_OPTS="-Xmx128m"

DAY_MS=86400000

# name | partitions | retention (days)
TOPICS=(
  "${KAFKA_TOPIC_RAW:-adsb.positions.raw}|6|7"
  "${KAFKA_TOPIC_DLQ:-adsb.positions.dlq}|3|14"
  "${KAFKA_TOPIC_ALERTS:-adsb.alerts}|3|30"
)

for entry in "${TOPICS[@]}"; do
  IFS='|' read -r name partitions days <<<"$entry"
  retention_ms=$((days * DAY_MS))

  # Settings shared by all topics:
  #   replication 1 / min ISR 1   single dev broker (production: 3 / 2, ADR-0002)
  #   cleanup.policy=delete       keep everything until retention expires
  #   compression.type=producer   store batches as the producer compressed them
  configs=(
    --config "retention.ms=${retention_ms}"
    --config "cleanup.policy=delete"
    --config "min.insync.replicas=1"
    --config "compression.type=producer"
  )

  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 "${configs[@]}"

  # --if-not-exists skips existing topics, so re-apply the config to keep it in sync.
  "$BIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --alter \
    --entity-type topics --entity-name "$name" \
    --add-config "retention.ms=${retention_ms},cleanup.policy=delete,min.insync.replicas=1,compression.type=producer" \
    >/dev/null

  current=$("$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic "$name" |
    awk -F'PartitionCount: ' 'NR==1 {split($2, a, /[ \t]/); print a[1]}')
  if [[ "$current" != "$partitions" ]]; then
    echo "WARNING: $name has $current partitions, expected $partitions (Kafka cannot shrink partitions)" >&2
  fi
  echo "topic $name: partitions=$current retention=${days}d"
done
