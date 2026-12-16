#!/usr/bin/env bash
# Create the HDFS directory tree (docs/ARCHITECTURE.md §3.6) with its permissions.
# Runs INSIDE the namenode container as user `hadoop` (the HDFS superuser):  make hdfs-init
# Idempotent: `-mkdir -p`, `-chmod` and `-chown` can run any number of times.
set -euo pipefail

OWNER="hadoop:supergroup"

# Wait for the NameNode to leave safe mode (read-only state right after start-up).
hdfs dfsadmin -safemode wait >/dev/null

# path | mode
#   775  owner and group write (jobs run as `hadoop`); everyone else can read
#   1777 world-writable with the sticky bit, like Linux /tmp
DIRS=(
  # Data lake zones, partitioned dt=YYYY-MM-DD/... by the jobs that write them
  "/data|775"
  "/data/raw|775"
  "/data/raw/live|775"          # Flink job 2 (hdfs-archiver), Parquet
  "/data/raw/live_invalid|775"  # Flink job 2: rejected records, Parquet
  "/data/raw/official|775"      # Spark ingest_official
  "/data/clean|775"
  "/data/clean/positions|775"   # deduplicated union
  "/data/curated|775"
  "/data/curated/flights|775"
  "/data/curated/daily_kpis|775"
  "/data/curated/reconcile|775"  # Spark reconcile: live/replay coverage vs the official archive
  "/data/reference|775"          # lookup files for Spark (make reference-hdfs)
  "/data/quality|775"
  "/data/quality/results|775"
  # Flink state
  "/flink|775"
  "/flink/checkpoints|775"
  "/flink/savepoints|775"
  # HBase root directory (Phase 4)
  "/hbase|755"
  # Spark jars archive (spark.yarn.archive, make spark-init; ADR-0013)
  "/spark|775"
  "/spark/jars|775"
  # System directories
  "/tmp|1777"                   # MapReduce/Flink/Spark staging
  "/app-logs|1777"              # YARN log aggregation (yarn.nodemanager.remote-app-log-dir)
  "/user|755"
  "/user/hadoop|755"            # home directory of the job user
  "/user/hive|755"              # Hive's home (owner hive, below); our tables are EXTERNAL under /data
  "/user/hive/warehouse|775"
  "/user/hive/external|775"
  "/user/hive/install|775"
  "/tmp/hive|733"               # Hive scratch root (owner hive, below); 733 = Hive's own default
)

paths=()
declare -A by_mode=()
for entry in "${DIRS[@]}"; do
  path="${entry%%|*}"
  mode="${entry##*|}"
  paths+=("$path")
  by_mode[$mode]+="$path "
done

# Each `hdfs` command starts a JVM, so pass many paths per command instead of looping.
hdfs dfs -mkdir -p "${paths[@]}"
hdfs dfs -chown "$OWNER" "${paths[@]}"
for mode in "${!by_mode[@]}"; do
  # shellcheck disable=SC2086  # word splitting of the path list is intended
  hdfs dfs -chmod "$mode" ${by_mode[$mode]}
done

# Hive runs as HDFS user `hive` (ADR-0012): it owns its home; /data stays read-only for it.
hdfs dfs -chown -R hive:supergroup /user/hive /tmp/hive

echo "init-hdfs: ${#paths[@]} directories ready"
hdfs dfs -ls -d "${paths[@]}"
