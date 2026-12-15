#!/usr/bin/env bash
# Phase 1 acceptance checks for the core profile:  make smoke-core
# Runs on the HOST (WSL) and talks to the containers with `docker compose exec`.
# Prints the evidence for each check and exits non-zero if any check fails.
set -uo pipefail

COMPOSE=(docker compose --env-file .env -f infra/docker-compose.yml)
HADOOP_VERSION=3.4.3
EXAMPLES_JAR=/opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-${HADOOP_VERSION}.jar
DSHELL_JAR=/opt/hadoop/share/hadoop/yarn/hadoop-yarn-applications-distributedshell-${HADOOP_VERSION}.jar

passed=0
failed=0
on() { "${COMPOSE[@]}" exec -T "$@"; }

# check "<name>" "<grep -E pattern the output must match>" <command...>
check() {
  local name="$1" pattern="$2" out
  shift 2
  echo "── $name"
  out=$("$@" 2>&1)
  if grep -Eq -- "$pattern" <<<"$out"; then
    grep -E -- "$pattern" <<<"$out" | head -5 | sed 's/^/   /'
    echo "   PASS"
    passed=$((passed + 1))
  else
    tail -15 <<<"$out" | sed 's/^/   /'
    echo "   FAIL (expected output matching: $pattern)"
    failed=$((failed + 1))
  fi
}

# --- HDFS -------------------------------------------------------------------
check "HDFS: 1 live DataNode" 'Live datanodes \(1\)' \
  on namenode hdfs dfsadmin -report

check "HDFS: data lake zones exist" '/data/(raw/live|raw/official|clean|curated|quality)$' \
  on namenode hdfs dfs -ls -R /data

check "HDFS: write + read a file" '^roundtrip-ok$' \
  on namenode bash -c 'echo roundtrip-ok | hdfs dfs -put -f - /tmp/smoke.txt && hdfs dfs -cat /tmp/smoke.txt && hdfs dfs -rm -skipTrash -f /tmp/smoke.txt >/dev/null'

# --- YARN -------------------------------------------------------------------
check "YARN: 1 RUNNING NodeManager" 'Total Nodes:1|RUNNING' \
  on resourcemanager yarn node -list

check "YARN: MapReduce pi job (JDK 11 containers)" 'Estimated value of Pi is' \
  on resourcemanager hadoop jar "$EXAMPLES_JAR" pi 2 10

# Open check from VERSIONS.md §7: a YARN container can run on JDK 17 while the
# daemons run on JDK 11. Flink and Spark (Phases 3, 6) rely on exactly this.
echo "── YARN: container runs on JDK 17 (JAVA_HOME=/opt/jdk-17)"
# shellcheck disable=SC2016  # $JAVA_HOME must expand inside the YARN container, not here
ds_out=$(on resourcemanager yarn jar "$DSHELL_JAR" -jar "$DSHELL_JAR" \
  -shell_command '$JAVA_HOME/bin/java -version' -shell_env JAVA_HOME=/opt/jdk-17 \
  -num_containers 1 -container_memory 256 -master_memory 256 -timeout 180000 2>&1)
app_id=$(grep -oE 'application_[0-9]+_[0-9]+' <<<"$ds_out" | head -1)
jdk_line=""
if [[ -n "$app_id" ]]; then
  # Log aggregation finishes a few seconds after the application ends.
  for _ in 1 2 3 4 5 6; do
    jdk_line=$(on resourcemanager yarn logs -applicationId "$app_id" 2>/dev/null |
      grep -E 'version "17\.' | head -1)
    [[ -n "$jdk_line" ]] && break
    sleep 5
  done
fi
if [[ -n "$jdk_line" ]]; then
  echo "   $app_id: $jdk_line"
  echo "   PASS"
  passed=$((passed + 1))
else
  tail -15 <<<"$ds_out" | sed 's/^/   /'
  echo "   FAIL (no 'version \"17.' in the container log of ${app_id:-<no app id>})"
  failed=$((failed + 1))
fi

# --- ZooKeeper --------------------------------------------------------------
check "ZooKeeper: standalone server answers" 'Mode: standalone' \
  on zookeeper bash -c 'exec 3<>/dev/tcp/127.0.0.1/2181; printf srvr >&3; cat <&3'

# --- Kafka ------------------------------------------------------------------
KTOOLS='export KAFKA_HEAP_OPTS=-Xmx128m; B=localhost:9092; K=/opt/kafka/bin'

for spec in "adsb.positions.raw:6:604800000" "adsb.positions.dlq:3:1209600000" "adsb.alerts:3:2592000000"; do
  IFS=: read -r topic parts retention <<<"$spec"
  check "Kafka: $topic has $parts partitions" "Topic: $topic.*PartitionCount: $parts" \
    on kafka bash -c "$KTOOLS; \$K/kafka-topics.sh --bootstrap-server \$B --describe --topic $topic"
  check "Kafka: $topic retention.ms=$retention" "retention.ms=$retention" \
    on kafka bash -c "$KTOOLS; \$K/kafka-configs.sh --bootstrap-server \$B --describe --entity-type topics --entity-name $topic"
done

# Round trip on a throw-away topic, so no test message ever lands in the real topics.
token="smoke-$(date +%s)-$RANDOM"
check "Kafka: produce → consume round trip" "^$token\$" \
  on kafka bash -c "$KTOOLS; T=smoke.roundtrip
    \$K/kafka-topics.sh --bootstrap-server \$B --create --if-not-exists --topic \$T --partitions 1 --replication-factor 1 >/dev/null
    echo '$token' | \$K/kafka-console-producer.sh --bootstrap-server \$B --topic \$T
    \$K/kafka-console-consumer.sh --bootstrap-server \$B --topic \$T --from-beginning --max-messages 1 --timeout-ms 20000 2>/dev/null
    \$K/kafka-topics.sh --bootstrap-server \$B --delete --topic \$T"

# --- Postgres ---------------------------------------------------------------
# shellcheck disable=SC2016  # the variables expand inside the postgres container
check "Postgres: hive user can use the metastore DB" '^metastore\|' \
  on postgres bash -c 'PGPASSWORD="$HIVE_METASTORE_PASSWORD" psql -h localhost -U "$HIVE_METASTORE_USER" -d "$HIVE_METASTORE_DB" -Atc "select current_database(), current_user"'

# shellcheck disable=SC2016  # the variables expand inside the postgres container
check "Postgres: airflow user can use the airflow DB" '^airflow\|' \
  on postgres bash -c 'PGPASSWORD="$AIRFLOW_DB_PASSWORD" psql -h localhost -U "$AIRFLOW_DB_USER" -d "$AIRFLOW_DB" -Atc "select current_database(), current_user"'

echo
echo "smoke-core: $passed passed, $failed failed"
[[ "$failed" -eq 0 ]]
