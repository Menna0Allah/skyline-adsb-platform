#!/usr/bin/env bash
# Shared helpers for the Hive scripts (hive-ddl.sh, hive-partitions.sh). Source it; do not run it.
# Expects to be sourced from the repo root. Env: HIVE_DATA_ROOT (default /data).

COMPOSE=(docker compose --env-file .env -f infra/docker-compose.yml)
DATA_ROOT=${HIVE_DATA_ROOT:-/data}

# beeline reading SQL from stdin. The image's log4j/SLF4J start-up chatter is filtered out;
# errors ("Error: …") are kept, and beeline's exit code is kept through pipefail.
beeline() {
  "${COMPOSE[@]}" exec -T hiveserver2 beeline -u jdbc:hive2://localhost:10000/default -n hadoop \
    --silent=true --showWarnings=false --outputformat=tsv2 --showHeader=false \
    --hivevar data_root="$DATA_ROOT" -f /dev/stdin 2>&1 |
    { grep -vE '^SLF4J:|^WARNING: log4j|^[0-9T:.-]+Z main (INFO|WARN) |^Please remove the .packages.|^See https://logging.apache.org' || true; }
}

# Exit with an error, prefixed with the calling script's name ($HIVE_SCRIPT).
fail() {
  echo "${HIVE_SCRIPT:-hive}: ERROR: $*" >&2
  exit 1
}

require_hiveserver2() {
  "${COMPOSE[@]}" exec -T hiveserver2 true 2>/dev/null || fail "hiveserver2 is not running: make up PROFILE=batch"
}
