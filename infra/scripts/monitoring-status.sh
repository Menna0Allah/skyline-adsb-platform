#!/usr/bin/env bash
# Health of every Prometheus scrape target (task 7.1):  make status-monitoring
# Runs on the HOST (WSL). A target counts as a problem only if its service is running and Prometheus
# cannot scrape it; targets of services that are not running (other profile, producer not started)
# are listed as "-". Flink processes have no fixed port (9250-9259 inside nodemanager): only counted.
# Exit 0 = no problem.
set -euo pipefail

COMPOSE=(docker compose --env-file .env -f infra/docker-compose.yml)
PROJECT=${COMPOSE_PROJECT_NAME:-adsb}

if ! "${COMPOSE[@]}" ps --status running --format '{{.Service}}' | grep -qx prometheus; then
  echo "Prometheus is not running. Start it with: make up PROFILE=monitoring" >&2
  exit 1
fi

# Running services of this project, one-off containers (make replay / make poll) included.
running=$(docker ps --filter "label=com.docker.compose.project=$PROJECT" \
  --format '{{.Label "com.docker.compose.service"}}' | sort -u)

# One line per target:  up{instance="kafka-exporter:9308", job="kafka"} => 1 @[1797...]
lines=$("${COMPOSE[@]}" exec -T prometheus promtool query instant http://localhost:9090 up)

label() { sed -nE "s/.*[{ ,]$1=\"([^\"]+)\".*/\1/p" <<<"$2"; }

problems=0
flink_up=0
printf '%-10s %-26s %s\n' JOB TARGET STATE
while IFS= read -r line; do
  [[ "$line" == up* ]] || continue
  job=$(label job "$line")
  instance=$(label instance "$line")
  value=$(sed -nE 's/.*=> ([0-9]+).*/\1/p' <<<"$line")
  host=${instance%%:*}
  if [[ "$job" == flink ]]; then
    [[ "$value" == 1 ]] && flink_up=$((flink_up + 1))
    continue
  fi
  if [[ "$host" == localhost ]] || grep -qx "$host" <<<"$running"; then
    if [[ "$value" == 1 ]]; then state=up; else state=DOWN; problems=$((problems + 1)); fi
  else
    state="- (not running)"
  fi
  printf '%-10s %-26s %s\n' "$job" "$instance" "$state"
done < <(sort <<<"$lines")

printf '%-10s %-26s %s\n' flink "nodemanager:9250-9259" "$flink_up processes (JM + TM per running job)"
echo
if [[ "$problems" -eq 0 ]]; then
  echo "all running targets are scraped  (Prometheus UI: http://localhost:9090/targets)"
else
  echo "$problems running target(s) DOWN: see http://localhost:9090/targets for the error" >&2
fi
[[ "$problems" -eq 0 ]]
