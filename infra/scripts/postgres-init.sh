#!/usr/bin/env bash
# Create the Hive metastore and Airflow databases, each with its own user.
# Mounted into /docker-entrypoint-initdb.d/ of the postgres container, so the official
# image runs it ONCE, on the first start with an empty data volume.
# To re-run it: stop the stack and delete the postgres volume (ask the owner first).
set -euo pipefail

create_db() {
  local db="$1" user="$2" password="$3"
  echo "postgres-init: creating database '$db' owned by '$user'"
  # psql variables (:'name') quote the values safely.
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
    -v db="$db" -v usr="$user" -v pwd="$password" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'usr', :'pwd') \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'db', :'usr') \gexec
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'db') \gexec
SQL
}

create_db "${HIVE_METASTORE_DB:?}" "${HIVE_METASTORE_USER:?}" "${HIVE_METASTORE_PASSWORD:?}"
create_db "${AIRFLOW_DB:?}" "${AIRFLOW_DB_USER:?}" "${AIRFLOW_DB_PASSWORD:?}"
