#!/usr/bin/env bash
# Spark on YARN, by hand (ADR-0013). Runs INSIDE the spark-client container (make spark-*):
#   spark-job.sh init               upload the Spark jars archive to HDFS once (FORCE=1 replaces it)
#   spark-job.sh pi                 SparkPi example (JVM only): YARN, HDFS staging, JDK 17
#   spark-job.sh smoke              batch/jobs/smoke.py: Python 3.12 on driver + executors, HDFS read/write
#   spark-job.sh submit <app> [args…]   any job, e.g. /opt/adsb/batch/jobs/<job>.py --dt 2026-12-13
#   spark-job.sh logs <application_id>  driver + executor stdout of a finished application
# Every submit uses infra/config/spark/spark-defaults.conf (cluster mode, memory, Python, JDK).
set -euo pipefail

SPARK_VERSION=4.3.0
JARS_ARCHIVE="hdfs://namenode:8020/spark/jars/spark-${SPARK_VERSION}-jars.zip"

fail() {
  echo "spark-job: $*" >&2
  exit 1
}

# Upload $SPARK_HOME/jars as one uncompressed zip (jars at the archive root), referenced by
# spark.yarn.archive. Idempotent: skips when the archive already exists.
init() {
  if hdfs dfs -test -e "$JARS_ARCHIVE" && [[ "${FORCE:-}" != 1 ]]; then
    echo "spark-job: $JARS_ARCHIVE already exists (FORCE=1 to replace it)"
  else
    local zip=/opt/adsb/work/spark-jars.zip
    rm -f "$zip"
    jar --create --file "$zip" --no-manifest --no-compress -C "$SPARK_HOME/jars" .
    hdfs dfs -mkdir -p "$(dirname "$JARS_ARCHIVE")"
    hdfs dfs -put -f "$zip" "$JARS_ARCHIVE"
    rm -f "$zip"
    echo "spark-job: uploaded $JARS_ARCHIVE"
  fi
  hdfs dfs -ls "$JARS_ARCHIVE"
}

# spark-submit, printing its output; remembers the YARN application id in $APP_ID.
APP_ID=""
submit() {
  hdfs dfs -test -e "$JARS_ARCHIVE" || fail "jars archive missing: run make spark-init first"
  local out rc=0
  out=$(mktemp)
  spark-submit "$@" 2>&1 | tee "$out" | grep -E --line-buffered \
    'Submitted application|final status|diagnostics|Exception|ERROR' || true
  rc=${PIPESTATUS[0]}
  APP_ID=$(grep -oE 'application_[0-9]+_[0-9]+' "$out" | head -1 || true)
  rm -f "$out"
  echo "spark-job: application ${APP_ID:-?} exit code $rc"
  return "$rc"
}

# stdout of all containers of a finished application. Log aggregation can take a few seconds after
# the application ends, so retry for up to ~60 s.
logs() {
  local app="${1:?application id required}" _
  for _ in $(seq 1 12); do
    if yarn logs -applicationId "$app" -log_files stdout 2>/dev/null | grep -v '^\s*$' >/tmp/spark-logs.txt \
       && [[ -s /tmp/spark-logs.txt ]]; then
      cat /tmp/spark-logs.txt
      return 0
    fi
    sleep 5
  done
  fail "no aggregated logs for $app yet (try again: make spark-logs APP=$app)"
}

cmd="${1:-}"
[[ $# -gt 0 ]] && shift
case "$cmd" in
  init) init ;;
  pi)
    examples=$(ls "$SPARK_HOME"/examples/jars/spark-examples_*.jar)
    rc=0
    submit --name adsb-spark-pi --class org.apache.spark.examples.SparkPi "$examples" 20 || rc=$?
    [[ -n "$APP_ID" ]] && logs "$APP_ID" | grep -E 'Pi is roughly' || true
    exit "$rc"
    ;;
  smoke)
    rc=0
    submit --name adsb-spark-smoke /opt/adsb/batch/jobs/smoke.py || rc=$?
    [[ -n "$APP_ID" ]] && logs "$APP_ID" | grep -E '^smoke:' || true
    exit "$rc"
    ;;
  submit)
    [[ $# -gt 0 ]] || fail "usage: spark-job.sh submit <app.py|app.jar> [args…]"
    submit "$@"
    ;;
  logs) logs "${1:-}" ;;
  *) fail "unknown command '${cmd}' (init|pi|smoke|submit|logs)" ;;
esac
