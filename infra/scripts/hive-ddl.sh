#!/usr/bin/env bash
# Create the Hive database and tables from batch/sql/*.sql (task 5.3), then check them.
# Runs on the host (WSL) through `make hive-ddl`; SQL goes to HiveServer2 (batch profile) via beeline.
#
# Idempotent: every statement is CREATE … IF NOT EXISTS, so existing tables are left unchanged.
# To change a table's columns: DROP TABLE adsb.<name> (EXTERNAL: the files stay), then re-run.
#
# Env: HIVE_DATA_ROOT  HDFS root of the data lake (default /data; ${hivevar:data_root} in the SQL)
set -euo pipefail

cd "$(dirname "$0")/../.."
COMPOSE=(docker compose --env-file .env -f infra/docker-compose.yml)
DATA_ROOT=${HIVE_DATA_ROOT:-/data}
SQL_DIR=batch/sql

# table → HDFS location (ARCHITECTURE §3.6); the check below compares Hive's view with this list.
declare -A EXPECTED=(
  [raw_live_positions]="$DATA_ROOT/raw/live"
  [raw_live_invalid]="$DATA_ROOT/raw/live_invalid"
  [raw_official_positions]="$DATA_ROOT/raw/official"
  [clean_positions]="$DATA_ROOT/clean/positions"
  [flights]="$DATA_ROOT/curated/flights"
  [daily_kpis]="$DATA_ROOT/curated/daily_kpis"
  [dq_results]="$DATA_ROOT/quality/results"
)

# beeline reading SQL from stdin. The image's log4j/SLF4J start-up chatter is filtered out;
# errors ("Error: …") are kept, and beeline's exit code is kept through pipefail.
beeline() {
  "${COMPOSE[@]}" exec -T hiveserver2 beeline -u jdbc:hive2://localhost:10000/default -n hadoop \
    --silent=true --showWarnings=false --outputformat=tsv2 --showHeader=false \
    --hivevar data_root="$DATA_ROOT" -f /dev/stdin 2>&1 |
    { grep -vE '^SLF4J:|^WARNING: log4j|^[0-9T:.-]+Z main (INFO|WARN) |^Please remove the .packages.|^See https://logging.apache.org' || true; }
}

fail() {
  echo "hive-ddl: ERROR: $*" >&2
  exit 1
}

"${COMPOSE[@]}" exec -T hiveserver2 true 2>/dev/null || fail "hiveserver2 is not running: make up PROFILE=batch"

files=("$SQL_DIR"/[0-9]*.sql)
echo "hive-ddl: applying ${#files[@]} files from $SQL_DIR (data root $DATA_ROOT)"
out=$(cat "${files[@]}" | beeline) || fail "beeline failed:"$'\n'"$out"
grep -q '^Error:' <<<"$out" && fail "$out"

# Check: each expected table exists, is EXTERNAL and points at its folder.
bad=0
for t in $(printf '%s\n' "${!EXPECTED[@]}" | sort); do
  info=$(echo "DESCRIBE FORMATTED adsb.$t;" | beeline)
  location=$(awk -F'\t' '$1 ~ /^Location:/ { gsub(/ /, "", $2); print $2 }' <<<"$info")
  type=$(awk -F'\t' '$1 ~ /^Table Type:/ { gsub(/ /, "", $2); print $2 }' <<<"$info")
  parts=$(awk -F'\t' '/^# Partition Information/ { p = 1; next } p && $1 ~ /^[a-z]/ { gsub(/ /, "", $1); s = s (s ? "," : "") $1 } /^# Detailed Table/ { p = 0 } END { print s }' <<<"$info")
  if [[ "$location" == *"${EXPECTED[$t]}" && "$type" == EXTERNAL_TABLE ]]; then
    printf 'check adsb.%-23s %s  partitions=%-12s OK\n' "$t" "${EXPECTED[$t]}" "$parts"
  else
    printf 'check adsb.%-23s location=%s type=%s  MISMATCH (expected %s, EXTERNAL_TABLE)\n' \
      "$t" "${location:-?}" "${type:-?}" "${EXPECTED[$t]}"
    bad=1
  fi
done
[[ $bad -eq 0 ]] || fail "table check failed"
echo "hive-ddl: ${#EXPECTED[@]} tables OK"
