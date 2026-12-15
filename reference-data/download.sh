#!/usr/bin/env bash
# Download the reference data used by Flink job 1 enrichment (task 3.2). ~16 MB in total.
# Files are git-ignored; this script is the only thing committed. Idempotent: existing files are
# kept unless FORCE=1. Run from the repo root (WSL):  make reference-data
#
#   natural-earth/ne_50m_admin_0_countries.geojson  Natural Earth v5.1.2, 1:50m (public domain)   ~3.1 MB
#   ourairports/airports.csv                        OurAirports, updated nightly (public domain)  ~12.8 MB
#   openflights/airlines.dat                        OpenFlights airlines (ODbL 1.0)                ~0.4 MB
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FORCE="${FORCE:-0}"

NE_URL="https://raw.githubusercontent.com/nvkelso/natural-earth-vector/v5.1.2/geojson/ne_50m_admin_0_countries.geojson"
AIRPORTS_URL="https://davidmegginson.github.io/ourairports-data/airports.csv"
AIRLINES_URL="https://raw.githubusercontent.com/jpatokal/openflights/master/data/airlines.dat"

fetch() {
  local url="$1" dest="$2" min_bytes="$3"
  local show="reference-data/${dest#"$DIR"/}"
  if [[ -s "$dest" && "$FORCE" != "1" ]]; then
    echo "keep     $show ($(stat -c %s "$dest") bytes; FORCE=1 to refresh)"
    return
  fi
  mkdir -p "$(dirname "$dest")"
  echo "download $url"
  curl -fsSL --retry 3 --retry-delay 5 --connect-timeout 20 -o "$dest.part" "$url"
  local size
  size="$(stat -c %s "$dest.part")"
  if (( size < min_bytes )); then
    rm -f "$dest.part"
    echo "ERROR: $show is only $size bytes (expected >= $min_bytes)" >&2
    exit 1
  fi
  mv "$dest.part" "$dest"
  echo "saved    $show ($size bytes)"
}

fetch "$NE_URL"       "$DIR/natural-earth/ne_50m_admin_0_countries.geojson" 2000000
fetch "$AIRPORTS_URL" "$DIR/ourairports/airports.csv"                       5000000
fetch "$AIRLINES_URL" "$DIR/openflights/airlines.dat"                       200000

echo
echo "sha256 (record in the PROGRESS LOG when refreshed):"
(cd "$DIR" && sha256sum natural-earth/*.geojson ourairports/airports.csv openflights/airlines.dat)
