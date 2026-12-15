#!/usr/bin/env bash
# Entrypoint of the adsb Hadoop image. The first argument picks the daemon:
#   namenode | datanode | resourcemanager | nodemanager
# Anything else is run as a plain command (e.g. `bash`, `hdfs dfs -ls /`).
set -euo pipefail

# Site XML files from infra/config/hadoop (mounted read-only) override the image defaults.
# The rest of $HADOOP_CONF_DIR (log4j, capacity-scheduler, ...) keeps the image's version.
#
# ${env.NAME} placeholders are replaced with the variable's value HERE, at start-up.
# Hadoop can resolve ${env.NAME} itself, but YARN job containers (MapReduce, Flink, Spark)
# do not inherit these variables and would read the placeholder as literal text.
render_conf() {
  local src="$1" dest="$2" content name
  content=$(<"$src")
  while [[ $content =~ \$\{env\.([A-Za-z_][A-Za-z0-9_]*)\} ]]; do
    name="${BASH_REMATCH[1]}"
    if [[ -z "${!name:-}" ]]; then
      echo "entrypoint: $src needs environment variable $name, which is not set" >&2
      exit 1
    fi
    content="${content//"\${env.${name}}"/${!name}}"
  done
  printf '%s\n' "$content" >"$dest"
}

conf_dir="${HADOOP_CONF_DIR:-/opt/hadoop/etc/hadoop}"
for src in /opt/adsb/conf/*.xml; do
  [[ -e "$src" ]] || continue
  render_conf "$src" "$conf_dir/$(basename "$src")"
done

role="${1:-}"
[[ $# -gt 0 ]] && shift

case "$role" in
  namenode)
    # Format only on the very first start (empty volume). Formatting again would
    # erase the file system index, so it is never done automatically after that.
    if [[ ! -d /hadoop/dfs/name/current ]]; then
      echo "entrypoint: empty NameNode directory, formatting HDFS (cluster id: adsb-dev)"
      hdfs namenode -format -nonInteractive -clusterId adsb-dev
    fi
    exec hdfs namenode "$@"
    ;;
  datanode) exec hdfs datanode "$@" ;;
  resourcemanager) exec yarn resourcemanager "$@" ;;
  nodemanager) exec yarn nodemanager "$@" ;;
  "") exec bash ;;
  *) exec "$role" "$@" ;;
esac
