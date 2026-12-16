#!/usr/bin/env bash
# Create the HBase namespace and tables (docs/ARCHITECTURE.md §3.5, docs/DATA_CONTRACTS.md §9).
# Runs INSIDE the hbase-master container:  make hbase-tables
# Idempotent: a namespace or table that already exists is left alone (never dropped or altered),
# then every table is checked against the contract (families, regions, TTL); exit 1 on a mismatch.
set -euo pipefail

# Table names can be overridden from the environment; the defaults are the data contract.
export HBASE_NAMESPACE="${HBASE_NAMESPACE:-adsb}"
export HBASE_TABLE_AIRCRAFT="${HBASE_TABLE_AIRCRAFT:-${HBASE_NAMESPACE}:aircraft}"
export HBASE_TABLE_FLIGHTS="${HBASE_TABLE_FLIGHTS:-${HBASE_NAMESPACE}:flights}"
# Keep the shell's JVM small; it shares the master container's memory limit.
export HBASE_HEAPSIZE=128m

# The logic is a JRuby script on the HBase Java Admin API (create-hbase-tables.rb, next to this file).
set +e
hbase org.jruby.Main "$(dirname "$0")/create-hbase-tables.rb" 2>&1 | grep -v -e '^SLF4J' -e ' INFO ' -e 'NativeCodeLoader' -e 'ZKConnectionRegistry is deprecated'
status=${PIPESTATUS[0]}
set -e
exit "$status"
