# ADR-0005: InfluxDB for hot metrics, HDFS for the cold archive, HBase for key lookups

- Status: **Accepted**
- Date: 2026-12-15
- Deciders: project owner

## Context

The same events are read in three very different ways:

| Access pattern | Example | Needs |
|---|---|---|
| Time-series aggregates for dashboards | "aircraft over Egypt per altitude band, last 30 min" | fast range scans by time + tags, retention, Grafana support |
| Full history for analytics | "busiest routes in November" | cheap storage of every event forever, columnar scans, SQL |
| Point lookups by key | "where is SU-GFV now? its last 10 flights?" | millisecond reads by `hex`, frequent updates |

No single store is good at all three on one host.

## Decision

- **InfluxDB 2.7.12** (`adsb_live`, 7-day retention; `adsb_daily`, infinite) for **hot, aggregated time series**
  written by Flink job 1 and the nightly `publish_kpis` step. Grafana reads it with Flux.
- **HDFS (Parquet) + Hive 4.1.0** for the **cold, complete archive** (`/data/raw|clean|curated`), partitioned by
  `dt`/`hour`, queried by Spark and Hive SQL.
- **HBase 2.6.7** for **per-aircraft state** (`adsb:aircraft`, row = `hex`) and newest-first **flight history**
  (`adsb:flights`, row = `hex#<Long.MAX − start_ts>`).

## Consequences

- ✅ Each store is used for its strength, which is the classic lambda-style serving split.
- ✅ InfluxDB can be rebuilt from Kafka (7 d) or HDFS, so it is disposable (fault-tolerance drill, ARCHITECTURE §5).
- ⚠️ Three stores to operate and monitor. Memory is the constraint: small heaps, set in Phase 1.
- ⚠️ InfluxDB tag cardinality: `hex` is a tag in `aircraft_position`. With the regional filter, about 2 % of the
  ~60k aircraft/day worldwide reach the region (`DATA_CONTRACTS.md` §2.2), so on the order of 1,000–2,000 series
  per day, × 7-day retention. Acceptable; re-check in Phase 3.
- ⚠️ InfluxDB 2.7 is not the newest 2.x line (2.10.x exists; D4 kept 2.7 for stability).

## Alternatives considered

| Option | Why not |
|---|---|
| Only HDFS/Hive for dashboards | Minutes of latency; not interactive |
| Prometheus for business metrics | Built for system metrics; high-cardinality `hex` series and long retention fit poorly |
| Cassandra / Redis instead of HBase | Not part of the Hadoop stack the project shows; HBase reuses HDFS and ZooKeeper already present |
| TimescaleDB / ClickHouse for everything | Strong options, but they would replace several required technologies |
