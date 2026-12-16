#!/usr/bin/env bash
# Entrypoint of the Hadoop *client* containers (spark-client, Airflow; ADR-0013):
#   client-entrypoint.sh <command> [args…]
# Renders the site XML files of infra/config/hadoop (mounted at $HADOOP_CONF_SRC) into $HADOOP_CONF_DIR,
# replacing ${env.NAME} placeholders with the variable's value, then runs the command.
#
# Why: spark-submit ships the client's Hadoop config to the YARN ApplicationMaster, and YARN containers do
# not have these variables, so they would read a placeholder as literal text (same reason as in the
# Hadoop image's entrypoint, infra/docker/hadoop/entrypoint.sh).
set -euo pipefail

src_dir="${HADOOP_CONF_SRC:-/opt/adsb/conf/hadoop}"
dest_dir="${HADOOP_CONF_DIR:?HADOOP_CONF_DIR must be set}"

render_conf() {
  local src="$1" dest="$2" content name
  content=$(<"$src")
  while [[ $content =~ \$\{env\.([A-Za-z_][A-Za-z0-9_]*)\} ]]; do
    name="${BASH_REMATCH[1]}"
    if [[ -z "${!name:-}" ]]; then
      echo "client-entrypoint: $src needs environment variable $name, which is not set" >&2
      exit 1
    fi
    content="${content//"\${env.${name}}"/${!name}}"
  done
  printf '%s\n' "$content" >"$dest"
}

mkdir -p "$dest_dir"
for src in "$src_dir"/*.xml; do
  [[ -e "$src" ]] || continue
  render_conf "$src" "$dest_dir/$(basename "$src")"
done

[[ $# -gt 0 ]] || set -- bash
exec "$@"
