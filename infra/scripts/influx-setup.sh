#!/usr/bin/env bash
# Finish the InfluxDB setup after its first start:  make influx-setup
# Runs on the HOST (WSL) from the repo root, like status.sh. Idempotent: safe to re-run.
#
# The image's setup mode (first start, empty volume) already created the org, the admin user and
# token, and bucket adsb_live. This script:
#   1. keeps adsb_live at 7 days retention
#   2. creates adsb_daily (kept forever) if missing
#   3. finds or creates two scoped tokens (by description) and writes them into .env:
#        INFLUXDB_TOKEN          adsb-pipelines-write: write adsb_live + adsb_daily
#        INFLUXDB_GRAFANA_TOKEN  adsb-grafana-read:    read  adsb_live + adsb_daily
#   4. checks them: the pipeline token can write, the Grafana token can read but not write.
# Tokens are never printed, only their last 4 characters.
set -euo pipefail

ENV_FILE="${ENV_FILE:-.env}"
COMPOSE=(docker compose --env-file "$ENV_FILE" -f infra/docker-compose.yml --profile realtime)

LIVE_RETENTION=168h
PIPELINE_DESC=adsb-pipelines-write
GRAFANA_DESC=adsb-grafana-read
CHECK_MEASUREMENT=setup_check

# Value of KEY in the env file (last occurrence, CR stripped), or empty.
env_get() {
  awk -v k="$1" 'index($0, k "=") == 1 { v = substr($0, length(k) + 2) } END { sub(/\r$/, "", v); print v }' "$ENV_FILE"
}

# Set KEY=VALUE in the env file: replace the line if present, else append. Other lines untouched.
env_set() {
  local key=$1 value=$2 tmp
  tmp=$(mktemp "${ENV_FILE}.XXXXXX")
  awk -v k="$key" -v v="$value" '
    index($0, k "=") == 1 { if (!done) print k "=" v; done = 1; next }
    { print }
    END { if (!done) print k "=" v }' "$ENV_FILE" >"$tmp"
  mv "$tmp" "$ENV_FILE"
}

# </dev/null: `compose exec` forwards stdin, which would swallow the caller's input.
influx() { "${COMPOSE[@]}" exec -T influxdb influx "$@" </dev/null; }

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

tail4() { printf '…%s' "${1: -4}"; }

[[ -f "$ENV_FILE" ]] || fail "$ENV_FILE not found (cp .env.example .env)"
ORG=$(env_get INFLUXDB_ORG)
LIVE=$(env_get INFLUXDB_BUCKET_LIVE)
DAILY=$(env_get INFLUXDB_BUCKET_DAILY)
[[ -n "$ORG" && -n "$LIVE" && -n "$DAILY" ]] || fail "INFLUXDB_ORG / INFLUXDB_BUCKET_LIVE / INFLUXDB_BUCKET_DAILY must be set in $ENV_FILE"
for key in INFLUXDB_ADMIN_PASSWORD INFLUXDB_ADMIN_TOKEN; do
  value=$(env_get "$key")
  [[ -n "$value" && "$value" != change-me ]] || fail "$key is not set in $ENV_FILE (see .env.example)"
done

influx ping >/dev/null 2>&1 || fail "InfluxDB is not running or not ready. Start it with: make up PROFILE=realtime"

# --- 1 + 2: buckets ---------------------------------------------------------------------------
bucket_id() {
  influx bucket list --org "$ORG" --name "$1" --hide-headers 2>/dev/null | awk 'NR == 1 { print $1 }' || true
}

LIVE_ID=$(bucket_id "$LIVE")
[[ -n "$LIVE_ID" ]] || fail "bucket $LIVE not found: was InfluxDB first started with this .env? (RUNBOOK §3)"
influx bucket update --id "$LIVE_ID" --retention "$LIVE_RETENTION" >/dev/null
echo "bucket $LIVE: id $LIVE_ID, retention 7d"

DAILY_ID=$(bucket_id "$DAILY")
if [[ -z "$DAILY_ID" ]]; then
  influx bucket create --org "$ORG" --name "$DAILY" --retention 0 >/dev/null
  DAILY_ID=$(bucket_id "$DAILY")
  echo "bucket $DAILY: id $DAILY_ID, retention infinite (created)"
else
  echo "bucket $DAILY: id $DAILY_ID, retention infinite"
fi

# --- 3: scoped tokens -------------------------------------------------------------------------
# `influx auth list` columns are tab-separated: ID, Description, Token, User Name, User ID, Permissions
token_for() {
  influx auth list --org "$ORG" --hide-headers | awk -F'\t' -v d="$1" '$2 == d { print $3; exit }'
}

ensure_token() {
  local env_key=$1 desc=$2 token state
  shift 2
  token=$(token_for "$desc")
  if [[ -z "$token" ]]; then
    influx auth create --org "$ORG" --description "$desc" "$@" >/dev/null
    token=$(token_for "$desc")
    [[ -n "$token" ]] || fail "could not create token $desc"
    state=created
  else
    state=exists
  fi
  if [[ "$(env_get "$env_key")" == "$token" ]]; then
    echo "$env_key: $desc $state, $ENV_FILE up to date ($(tail4 "$token"))"
  else
    env_set "$env_key" "$token"
    echo "$env_key: $desc $state, written to $ENV_FILE ($(tail4 "$token"))"
  fi
}

ensure_token INFLUXDB_TOKEN "$PIPELINE_DESC" --write-bucket "$LIVE_ID" --write-bucket "$DAILY_ID"
ensure_token INFLUXDB_GRAFANA_TOKEN "$GRAFANA_DESC" --read-bucket "$LIVE_ID" --read-bucket "$DAILY_ID"

# --- 4: check the tokens do what they should --------------------------------------------------
PIPELINE_TOKEN=$(env_get INFLUXDB_TOKEN)
GRAFANA_TOKEN=$(env_get INFLUXDB_GRAFANA_TOKEN)
now_ms=$(($(date +%s) * 1000))

influx write --org "$ORG" --bucket "$LIVE" --token "$PIPELINE_TOKEN" --precision ms \
  "$CHECK_MEASUREMENT,source=influx-setup ok=1i $now_ms" ||
  fail "the pipeline token cannot write to $LIVE"

rows=$(influx query --org "$ORG" --token "$GRAFANA_TOKEN" --raw \
  "from(bucket: \"$LIVE\") |> range(start: -1m) |> filter(fn: (r) => r._measurement == \"$CHECK_MEASUREMENT\")" |
  grep -c ",ok," || true)
[[ "$rows" -ge 1 ]] || fail "the Grafana token cannot read the check point from $LIVE"

if influx write --org "$ORG" --bucket "$LIVE" --token "$GRAFANA_TOKEN" --precision ms \
  "$CHECK_MEASUREMENT,source=influx-setup ok=0i $now_ms" >/dev/null 2>&1; then
  fail "the Grafana token can WRITE to $LIVE: it must be read-only"
fi

echo "check: pipeline token writes; Grafana token reads the check point and cannot write — OK"
echo "InfluxDB UI: http://localhost:8086 (user $(env_get INFLUXDB_ADMIN_USER))"
