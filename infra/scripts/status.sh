#!/usr/bin/env bash
# Print the health of every running service:  make status
# Runs on the HOST (WSL). Exit code 0 only if every running service is healthy.
set -euo pipefail

COMPOSE=(docker compose --env-file .env -f infra/docker-compose.yml)

rows=$("${COMPOSE[@]}" ps --format '{{.Service}}|{{.State}}|{{.Health}}|{{.RunningFor}}')
if [[ -z "$rows" ]]; then
  echo "No services running. Start them with: make up PROFILE=core"
  exit 1
fi

total=0
healthy=0
printf '%-18s %-10s %-10s %s\n' SERVICE STATE HEALTH UP
while IFS='|' read -r service state health running; do
  total=$((total + 1))
  [[ -z "$health" ]] && health="-"
  if [[ "$state" == running && "$health" == healthy ]]; then
    healthy=$((healthy + 1))
  fi
  printf '%-18s %-10s %-10s %s\n' "$service" "$state" "$health" "$running"
done < <(sort <<<"$rows")

echo
echo "$healthy/$total services healthy"
cat <<'EOF'

Web UIs (from Windows or WSL):
  HDFS NameNode     http://localhost:9870
  YARN ResourceMgr  http://localhost:8088
  YARN NodeManager  http://localhost:8042
  InfluxDB          http://localhost:8086   (realtime/batch profiles)
  Grafana           http://localhost:3000   (realtime/batch profiles; home = Live airspace)
  HBase Master      http://localhost:16010  (realtime profile)
  HBase REST        http://localhost:8080   (realtime profile, read-only)
  HiveServer2       http://localhost:10002  (batch profile; JDBC jdbc:hive2://localhost:10000)
  Airflow           http://localhost:8081   (batch profile; user admin)
  Prometheus        http://localhost:9090   (monitoring profile; targets: make status-monitoring)
EOF

[[ "$healthy" -eq "$total" ]]
