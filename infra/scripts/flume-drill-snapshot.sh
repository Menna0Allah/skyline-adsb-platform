#!/usr/bin/env bash
# Read-only Kafka drill observations. Run through WSL from PowerShell; no inline Bash arguments.
set -euo pipefail
cd "$(dirname "$0")/../.."
COMPOSE=(docker compose --env-file .env -f infra/docker-compose.yml)

case "${1:-metrics}" in
  metrics)
    "${COMPOSE[@]}" exec -T flume bash -s <<'BASH'
set -euo pipefail
exec 3<>"/dev/tcp/127.0.0.1/${FLUME_MONITORING_PORT:-34545}"
printf 'GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3
cat <&3
BASH
    ;;
  spool)
    "${COMPOSE[@]}" exec -T flume bash -s <<'BASH'
set -euo pipefail
shopt -s nullglob
files=(/var/spool/adsb/*.ndjson)
if ((${#files[@]})); then
  cat "${files[@]}" | wc -l
else
  echo 0
fi
BASH
    ;;
  files)
    "${COMPOSE[@]}" exec -T flume bash -s <<'BASH'
set -euo pipefail
shopt -s nullglob
files=(/var/spool/adsb/*.ndjson)
if ((${#files[@]})); then
  printf '%s\n' "${files[@]}"
fi
BASH
    ;;
  *)
    echo "usage: $0 [metrics|spool|files]" >&2
    exit 2
    ;;
esac
