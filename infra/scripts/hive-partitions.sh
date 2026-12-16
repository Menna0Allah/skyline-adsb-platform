#!/usr/bin/env bash
# Register new partition folders with Hive (task 5.4). Flink job 2 creates a new dt=…/hour=… folder
# every hour; Hive only sees it after it is registered. Runs on the host (WSL): make hive-partitions
# In Phase 6 the Airflow DAG adsb_hourly_partitions runs this same statement every hour.
#
# How: MSCK REPAIR TABLE … ADD PARTITIONS lists the table's folder on HDFS and adds every
# dt=…/hour=… folder that Hive does not know yet. Idempotent: known partitions are left alone,
# and nothing is ever dropped (SYNC=1 also drops partitions whose folder was deleted).
# A folder of the current hour may hold only hidden in-progress files: it is registered anyway
# and simply shows 0 rows until the next Flink checkpoint commits the file.
#
# Env: TABLES  tables in database adsb (default: the two tables Flink job 2 writes)
#      SYNC    1 = also drop partitions whose folder no longer exists (default 0)
set -euo pipefail

cd "$(dirname "$0")/../.."
HIVE_SCRIPT=hive-partitions
# shellcheck source=infra/scripts/hive-lib.sh
source infra/scripts/hive-lib.sh
read -r -a tables <<<"${TABLES:-raw_live_positions raw_live_invalid}"
action=ADD
[[ "${SYNC:-0}" == 1 ]] && action=SYNC

require_hiveserver2

partitions() {
  local out
  out=$(echo "SHOW PARTITIONS adsb.$1;" | beeline) || fail "SHOW PARTITIONS adsb.$1 failed:"$'\n'"$out"
  grep -q '^Error:' <<<"$out" && fail "$out"
  grep -E '^[a-z_]+=' <<<"$out" | sort || true
}

for t in "${tables[@]}"; do
  before=$(partitions "$t")
  out=$(echo "MSCK REPAIR TABLE adsb.$t $action PARTITIONS;" | beeline) ||
    fail "MSCK adsb.$t failed:"$'\n'"$out"
  grep -q '^Error:' <<<"$out" && fail "$out"
  after=$(partitions "$t")
  added=$(comm -13 <(echo "$before") <(echo "$after") | sed '/^$/d')
  dropped=$(comm -23 <(echo "$before") <(echo "$after") | sed '/^$/d')
  printf 'adsb.%-20s %3d partitions  +%d new  -%d dropped  (newest %s)\n' "$t" \
    "$(grep -c . <<<"$after" || true)" "$(grep -c . <<<"$added" || true)" \
    "$(grep -c . <<<"$dropped" || true)" "$(tail -1 <<<"$after")"
  [[ -z "$added" ]] || awk '{ print "  + " $0 }' <<<"$added"
  [[ -z "$dropped" ]] || awk '{ print "  - " $0 }' <<<"$dropped"
done
echo "hive-partitions: done ($action)"
