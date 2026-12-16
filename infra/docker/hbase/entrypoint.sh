#!/usr/bin/env bash
# Entrypoint of the adsb HBase image. The first argument picks the process:
#   master | regionserver | rest
# Anything else is run as a plain command (e.g. `hbase shell`, `bash`).
#
# Heap: HBASE_HEAPSIZE (e.g. 384m), set per service in docker-compose.yml from .env.
set -euo pipefail

# Config files mounted read-only by docker-compose.yml:
#   /opt/adsb/conf/hbase/*.xml    hbase-site.xml (this project)
#   /opt/adsb/conf/hadoop/*.xml   core-site.xml + hdfs-site.xml (how to reach HDFS, replication 1)
# They are copied into $HBASE_CONF_DIR, which is on HBase's classpath.
# ${env.NAME} placeholders are replaced with the variable's value (same rule as the Hadoop image).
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

conf_dir="${HBASE_CONF_DIR:-/opt/hbase/conf}"
for src in /opt/adsb/conf/hadoop/core-site.xml /opt/adsb/conf/hadoop/hdfs-site.xml /opt/adsb/conf/hbase/*.xml; do
  [[ -e "$src" ]] || continue
  render_conf "$src" "$conf_dir/$(basename "$src")"
done

role="${1:-}"
[[ $# -gt 0 ]] && shift

# `hbase <daemon> start` runs in the foreground and logs to the console (docker logs).
case "$role" in
  master) exec hbase master start "$@" ;;
  regionserver) exec hbase regionserver start "$@" ;;
  rest) exec hbase rest start "$@" ;;
  "") exec bash ;;
  *) exec "$role" "$@" ;;
esac
