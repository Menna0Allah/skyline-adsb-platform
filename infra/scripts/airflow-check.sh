#!/usr/bin/env bash
# Airflow health beyond "container healthy" (task 6.1):  make airflow-check
# Runs on the HOST (WSL); every check runs inside the airflow-scheduler container (batch profile):
#   1. Airflow version and the three providers the DAGs need (spark, hive, slack)
#   2. DAG import errors (must be none) and the DAG list
#   3. HiveServer2 connection: `show databases` must list `adsb`
#   4. Spark connection: master yarn, deploy mode cluster; spark-submit 4.3.0 on the PATH
# Exit code 0 only if every check passes.
set -euo pipefail

COMPOSE=(docker compose --env-file .env -f infra/docker-compose.yml)
on_scheduler() { "${COMPOSE[@]}" exec -T airflow-scheduler "$@"; }

failures=0
check() {
  local name="$1"
  shift
  if "$@"; then
    echo "check $name OK"
  else
    echo "check $name FAILED" >&2
    failures=$((failures + 1))
  fi
}

version_and_providers() {
  on_scheduler airflow version
  on_scheduler airflow providers list -o plain 2>/dev/null |
    grep -E '^apache-airflow-providers-(apache-spark|apache-hive|slack) ' | tee /tmp/airflow-providers.txt
  [[ $(wc -l </tmp/airflow-providers.txt) -eq 3 ]]
}

no_import_errors() {
  local errors
  errors=$(on_scheduler airflow dags list-import-errors -o plain 2>/dev/null | grep -v -E '^\s*$|^bundle_name|^filepath|No data found' || true)
  on_scheduler airflow dags list -o plain 2>/dev/null | grep -v -E '^\s*$' || true
  if [[ -n "$errors" ]]; then
    echo "$errors"
    return 1
  fi
}

hiveserver2() {
  on_scheduler python - <<'EOF'
from airflow.providers.apache.hive.hooks.hive import HiveServer2Hook

databases = [row[0] for row in HiveServer2Hook().get_records("show databases")]
print("hiveserver2 databases:", databases)
raise SystemExit(0 if "adsb" in databases else 1)
EOF
}

spark_connection() {
  on_scheduler bash -c 'spark-submit --version 2>&1 | grep -m1 -o "version 4.3.0"'
  on_scheduler python - <<'EOF'
from airflow.providers.apache.spark.hooks.spark_submit import SparkSubmitHook

conn = SparkSubmitHook(conn_id="spark_default")._connection
print("spark_default:", {k: conn[k] for k in ("master", "deploy_mode", "queue", "spark_binary")})
raise SystemExit(0 if (conn["master"], conn["deploy_mode"]) == ("yarn", "cluster") else 1)
EOF
}

check "version+providers" version_and_providers
check "dag-imports" no_import_errors
check "hiveserver2" hiveserver2
check "spark-connection" spark_connection

if [[ $failures -gt 0 ]]; then
  echo "airflow-check: $failures check(s) failed" >&2
  exit 1
fi
echo "airflow-check: all checks OK"
