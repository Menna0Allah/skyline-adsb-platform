# Skyline: ADS-B Real-Time & Batch Data Platform

> 🚧 **Work in progress.** Phase 0 (bootstrap) of 9. See [`docs/IMPLEMENTATION_PLAN.md`](docs/IMPLEMENTATION_PLAN.md).

A production-style data platform that ingests **live aircraft positions (ADS-B)** over **Egypt and the
Eastern Mediterranean**, processes them in two independent pipelines and presents the results in
Grafana dashboards.

- **Real-time pipeline:** Kafka → Flink → InfluxDB + HBase → Grafana, with seconds of latency.
- **Batch pipeline:** Kafka → Flink → HDFS (Parquet) → Hive, plus the official daily archive → Airflow + Spark → daily KPIs.

## Architecture

```
adsb.lol API / archive replayer ─► NDJSON spool ─► Flume ─► Kafka (KRaft)
                                                             │
                     ┌───────────────────────────────────────┴───────────────────┐
                     ▼                                                           ▼
          Flink job 1 (real-time)                                    Flink job 2 (archive)
  validate · dedupe · windows · alerts                               Parquet on HDFS ─► Hive
          │          │          │                                                │
      InfluxDB     HBase    Kafka alerts                     Airflow + Spark (nightly KPIs)
          └──────────────────────┬───────────────────────────────────────────────┘
                                 ▼
                 Grafana: Live Airspace · Trends · Pipeline Health
```

Full design: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## Tech stack

Kafka 4 (KRaft) · Flink 2.2 on YARN (Java 17) · Spark (PySpark) on YARN · Hadoop/HDFS 3.4 · HBase 2.6 ·
Hive · InfluxDB 2.7 · Airflow · Flume · ZooKeeper · Postgres · Grafana · Prometheus · Docker Compose.
Exact pinned versions: `docs/VERSIONS.md`.

## Quick start

Coming in Phase 1. Requirements: Docker Desktop (WSL2 backend), WSL Ubuntu with `make`, Java 17,
Maven, Python 3.11+, and 16 GB RAM for Docker. Host setup: [`docs/RUNBOOK.md`](docs/RUNBOOK.md).

```bash
cp .env.example .env
make help
```

## Documentation

| Doc | Contents |
|---|---|
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | Design, components, timing, fault tolerance |
| [IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md) | Phases, acceptance criteria, progress log |
| [RUNBOOK.md](docs/RUNBOOK.md) | Host profile, setup, operations, failure drills |
| [adr/](docs/adr/) | Architecture Decision Records |

## License and credits

Code: [MIT](LICENSE). **Data: adsb.lol (ODbL 1.0)**. See [NOTICE](NOTICE).
