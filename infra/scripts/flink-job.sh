#!/usr/bin/env bash
# Manage the platform's Flink jobs on YARN (application mode).
# Runs INSIDE the flink-client container (infra/docker/flink-client):
#   make submit-realtime [FROM=<savepoint/checkpoint path>]   build + submit Flink job 1
#   make stop-realtime                                       stop with a savepoint
#   make status-realtime                                     YARN state, job state, checkpoints, counters
#
#   flink-job.sh submit|stop|status realtime
#
# Settings come from the container environment (compose, from .env). The InfluxDB token is
# passed as the JobManager's environment variable: Flink hides config keys containing "token"
# in its UI and logs, but not program arguments.
set -euo pipefail

action="${1:?usage: flink-job.sh submit|stop|status <job>}"
job="${2:?usage: flink-job.sh submit|stop|status <job>}"

SAVEPOINT_DIR=hdfs://namenode:8020/flink/savepoints
REFERENCE_DATA=/opt/adsb/reference-data

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

case "$job" in
  realtime)
    APP_NAME=realtime-metrics
    JAR_DIR=/opt/adsb/jobs/realtime-job
    ;;
  *) fail "unknown job '$job' (known: realtime)" ;;
esac

# Flink finds the YARN/HDFS client classes through HADOOP_CLASSPATH.
HADOOP_CLASSPATH="$(hadoop classpath)"
export HADOOP_CLASSPATH

# Id of the job's YARN application that is still alive (submitted, accepted or running), or empty.
app_id() {
  yarn application -list -appStates NEW,NEW_SAVING,SUBMITTED,ACCEPTED,RUNNING 2>/dev/null |
    awk -F'\t' -v n="$APP_NAME" '{ gsub(/ /, "", $2) } $2 == n { gsub(/ /, "", $1); print $1; exit }'
}

# Id of the running Flink job inside YARN application $1, or empty.
flink_job_id() {
  flink list -t yarn-application -Dyarn.application.id="$1" 2>/dev/null |
    awk -F' : ' '$3 ~ /\(RUNNING\)/ { print $2; exit }'
}

# Flink REST API through the ResourceManager's web proxy (the JobManager runs on a random port).
rest() { curl -sf "http://resourcemanager:8088/proxy/$1/$2"; }

json_num() { grep -o "\"$1\":[0-9]*" | head -1 | cut -d: -f2; }
json_str() { grep -o "\"$1\":\"[^\"]*\"" | head -1 | cut -d'"' -f4; }

submit() {
  local running jar restore=()
  running=$(app_id)
  [[ -z "$running" ]] || fail "$APP_NAME is already on YARN as $running (make stop-realtime first)"

  jar=$(find "$JAR_DIR" -maxdepth 1 -name '*.jar' ! -name 'original-*' | head -1)
  [[ -n "$jar" ]] || fail "no job jar in $JAR_DIR (the Makefile builds it: make submit-realtime)"
  [[ -f "$REFERENCE_DATA/ourairports/airports.csv" ]] || fail "reference data missing: run make reference-data"
  [[ -n "${INFLUXDB_TOKEN:-}" && "$INFLUXDB_TOKEN" != change-me ]] || fail "INFLUXDB_TOKEN not set: run make influx-setup"
  if [[ -n "${FROM:-}" ]]; then
    restore=(-s "$FROM")
    echo "restoring state from $FROM"
  fi

  echo "submitting $APP_NAME ($(basename "$jar")) to YARN…"
  flink run -t yarn-application --detached \
    -Dyarn.application.name="$APP_NAME" \
    -Dyarn.ship-files="$REFERENCE_DATA" \
    -Dcontainerized.master.env.INFLUXDB_TOKEN="$INFLUXDB_TOKEN" \
    "${restore[@]}" \
    "$jar" \
    --kafka-bootstrap "$KAFKA_BOOTSTRAP_SERVERS" \
    --topic-raw "$KAFKA_TOPIC_RAW" \
    --topic-dlq "$KAFKA_TOPIC_DLQ" \
    --topic-alerts "$KAFKA_TOPIC_ALERTS" \
    --influx-url "$INFLUXDB_URL" \
    --influx-org "$INFLUXDB_ORG" \
    --influx-bucket "$INFLUXDB_BUCKET_LIVE" \
    --window-size-s "$WINDOW_SIZE_S" \
    --window-slide-s "$WINDOW_SLIDE_S" \
    --watermark-ooo-s "$WATERMARK_OUT_OF_ORDERNESS_S" \
    --hbase-bootstrap "$HBASE_BOOTSTRAP_SERVERS" \
    --hbase-table-aircraft "$HBASE_TABLE_AIRCRAFT" \
    --hbase-table-flights "$HBASE_TABLE_FLIGHTS" \
    --reference-data-dir "$(basename "$REFERENCE_DATA")" \
    2>&1 | grep -E 'Submitted application|Found Web Interface|ERROR|Exception' || true

  local id jid=""
  id=$(app_id)
  [[ -n "$id" ]] || fail "submission failed (see the output above)"
  echo "YARN application: $id"
  echo "Flink UI:         http://localhost:8088/proxy/$id/"

  # The submit returns once the JobManager is up; wait until the job itself is RUNNING.
  for _ in $(seq 1 24); do
    jid=$(flink_job_id "$id")
    [[ -n "$jid" ]] && break
    if [[ -z "$(app_id)" ]]; then
      yarn application -status "$id" 2>/dev/null | grep -E 'Diagnostics' | cut -c1-400 >&2
      fail "the application stopped during start-up; full logs: yarn logs -applicationId $id (in the resourcemanager)"
    fi
    sleep 5
  done
  [[ -n "$jid" ]] || fail "job not RUNNING after 120 s: check the Flink UI"
  echo "Flink job:        $jid RUNNING (first checkpoint after ~60 s: make status-realtime)"
}

stop() {
  local id jid out
  id=$(app_id)
  [[ -n "$id" ]] || fail "$APP_NAME is not running on YARN"
  jid=$(flink_job_id "$id")
  [[ -n "$jid" ]] || fail "no RUNNING Flink job in $id (state: see make status-realtime)"
  echo "stopping job $jid in $id with a savepoint…"
  out=$(flink stop -t yarn-application -Dyarn.application.id="$id" --savepointPath "$SAVEPOINT_DIR" "$jid" 2>&1) ||
    fail "stop failed: $out"
  grep -o 'Savepoint completed. Path: .*' <<<"$out" || echo "$out" | tail -3
  echo "resume with: make submit-realtime FROM=<the path above>"
}

status() {
  local id jid overview ckpt
  id=$(app_id)
  if [[ -z "$id" ]]; then
    echo "$APP_NAME: not running on YARN"
    yarn application -list -appStates FINISHED,FAILED,KILLED 2>/dev/null |
      awk -F'\t' -v n="$APP_NAME" '
        { for (i = 1; i <= NF; i++) gsub(/^ +| +$/, "", $i) }
        $2 == n { last = "last run: " $1 "  state " $6 "  final " $7 }
        END { if (last != "") print last }'
    return 1
  fi
  yarn application -status "$id" 2>/dev/null | grep -E '^\s*(State|Final-State|Start-Time)' | sed 's/^\s*/yarn  /'
  echo "Flink UI: http://localhost:8088/proxy/$id/"

  jid=$(flink_job_id "$id")
  if [[ -z "$jid" ]]; then
    echo "job: not RUNNING yet (starting, restarting or failed: check the Flink UI)"
    return 1
  fi
  overview=$(rest "$id" "jobs/$jid") || fail "Flink REST API not reachable through the YARN proxy"
  echo "job   $jid  state $(json_str state <<<"$overview")"

  ckpt=$(rest "$id" "jobs/$jid/checkpoints") || fail "checkpoint statistics not available"
  printf 'checkpoints  completed %s  failed %s  in progress %s\n' \
    "$(json_num completed <<<"$ckpt")" "$(json_num failed <<<"$ckpt")" "$(json_num in_progress <<<"$ckpt")"
  local latest
  latest=$(grep -o '"latest":{"completed":{[^}]*' <<<"$ckpt" || true)
  if [[ -n "$latest" ]]; then
    printf 'latest       #%s  duration %s ms  size %s B\n               %s\n' \
      "$(json_num id <<<"$latest")" "$(json_num end_to_end_duration <<<"$latest")" \
      "$(json_num checkpointed_size <<<"$latest")" "$(json_str external_path <<<"$ckpt")"
  else
    echo "latest       none yet (the first checkpoint completes ~60 s after the start)"
  fi
  counters "$id" "$jid" "$overview"
}

# Job counters since the job (re)started, summed over all subtasks: valid events, DLQ by
# reason, duplicates dropped, alerts. Ids look like "dedupe.dedupeDroppedId".
COUNTERS='eventsValid|dlq_[a-z_]+|dedupeDroppedId|dedupeDroppedNear|alertsRaised'
counters() {
  local id=$1 jid=$2 vid ids
  echo "counters (since the job started):"
  grep -o '"vertices":\[.*' <<<"$3" | grep -o '"id":"[0-9a-f]\{32\}"' | cut -d'"' -f4 | sort -u |
  while read -r vid; do
    ids=$(rest "$id" "jobs/$jid/vertices/$vid/subtasks/metrics" |
      grep -oE "\"id\":\"[a-z0-9_-]+\.($COUNTERS)\"" | cut -d'"' -f4 | paste -sd, -) || continue
    [[ -n "$ids" ]] || continue
    rest "$id" "jobs/$jid/vertices/$vid/subtasks/metrics?get=$ids&agg=sum" | tr '}' '\n' |
      sed -nE 's/.*"id":"([^"]*)".*"sum":([0-9.Ee+-]+).*/\1 \2/p' |
      awk '{ printf "  %-40s %d\n", $1, $2 }'
  done
}

case "$action" in
  submit) submit ;;
  stop) stop ;;
  status) status ;;
  *) fail "unknown action '$action' (submit|stop|status)" ;;
esac
