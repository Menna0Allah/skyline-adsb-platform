#!/usr/bin/env bash
# Entrypoint of the adsb Airflow image:
#   1. writes the UI login (user `admin`) from AIRFLOW_ADMIN_PASSWORD into the Simple auth manager's
#      passwords file, so the password comes from .env instead of a random generated one;
#   2. renders the Hadoop client config (infra/scripts/client-entrypoint.sh, mounted);
#   3. hands over to the official Airflow entrypoint (waits for the database, then runs the command).
set -euo pipefail

passwords_file="${AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE:-}"
if [[ -n "$passwords_file" && -n "${AIRFLOW_ADMIN_PASSWORD:-}" ]]; then
  umask 077
  python -c 'import json, os, sys; json.dump({"admin": os.environ["AIRFLOW_ADMIN_PASSWORD"]}, sys.stdout)' \
    >"$passwords_file"
  umask 022
fi

exec bash /opt/adsb/scripts/client-entrypoint.sh /entrypoint "$@"
