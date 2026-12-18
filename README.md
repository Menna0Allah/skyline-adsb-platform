# Skyline: ADS-B Streaming & Batch Data Platform

A production-style **local data engineering platform** for aircraft activity over Egypt and the Eastern Mediterranean. Skyline turns ADS-B position events into a moving airspace map, rule-based alerts, aircraft lookups and daily historical analytics.

**Implemented:** ingestion, two Flink pipelines, HDFS/Hive storage, HBase lookups, Airflow/Spark batch processing, three Grafana dashboards, monitoring and automated tests. These screenshots use **historical replay**, including injected alert scenarios. Single-host deployment and remaining failure drills are documented limitations, not production availability claims.

![Live airspace dashboard with aircraft positions, movement counts and alerts](docs/img/live-airspace.png)

*Captured replay session: positions, one-minute counts, detected movements and rule-based alerts. Demonstration results, not a current aviation feed or verified incident report.*

## Architecture

```mermaid
flowchart TD
    API[adsb.lol API poller] --> Spool[NDJSON spool]
    Replay[Historical archive replayer] --> Spool
    Spool --> Flume[Flume: Taildir and File channel]
    Flume --> Kafka[Kafka KRaft: raw position events]
    Kafka --> RT[Flink: realtime-metrics]
    Kafka --> Archive[Flink: hdfs-archiver]
    RT --> InfluxLive[InfluxDB: adsb_live]
    RT --> HBase[HBase: aircraft state and flight sessions]
    RT --> Alerts[Kafka: alerts and DLQ]
    Archive --> HDFS[HDFS: partitioned Parquet]
    Official[Official daily archive] --> Batch[Airflow orchestrates Spark on YARN]
    HDFS --> Batch
    HDFS --> Hive[Hive external tables]
    Batch --> Curated[HDFS: clean data, flights, quality and KPIs]
    Curated --> Hive
    Batch --> Daily[InfluxDB: adsb_daily]
    InfluxLive --> Live[Grafana: Live airspace]
    Daily --> Trends[Grafana: Trends]
    Metrics[Prometheus and exporters] --> Health[Grafana: Pipeline health]
```

- **Streaming:** validate the event contract, route invalid events to a dead-letter topic, deduplicate, enrich, compute event-time windows, evaluate alerts, and update storage.
- **Archive:** independently consume Kafka and write valid/rejected events to HDFS, partitioned by UTC date and hour.
- **Batch:** ingest official releases, clean positions, reconstruct flight sessions, reconcile captured coverage, check quality, and publish daily KPIs. Replay rows are excluded from clean batch input to avoid double-counting shifted copies.

Flink and Spark run on **YARN**. Docker Compose hosts the services; Airflow orchestrates batch jobs, not the continuously running Flink jobs.

## Results from the demonstration

### Historical analytics

![Trends dashboard with daily flights, aircraft, airport activity and capture coverage](docs/img/trends.png)

The captured latest-day tiles show **2,797 inferred flight sessions**, **1,420 aircraft**, and approximately **532,000 clean positions**. Tiles describe the latest available day; airport/route rankings aggregate over the selected range. The chart contains processed days, not a full month simply because the display range is 30 days.

Flight sessions split when an aircraft has an observation gap greater than 20 minutes. Durations describe the observed segment; airport endpoints are inferred from low-altitude positions near airports. See [data contracts](docs/DATA_CONTRACTS.md) for the exact definitions.

### Stateful streaming

![Realtime Flink graph showing validation, deduplication, stateful branches and storage sinks](docs/img/flink-realtime.png)

One-minute event-time windows slide every 15 seconds. Watermarks accommodate bounded out-of-order events. Position updates are separate from windowed counts, so the map does not wait for window completion. UTC storage and Cairo dashboard time are used consistently.

### Checkpoint evidence

![Flink checkpoint view with 56 completed checkpoints and zero failed checkpoints](docs/img/flink-checkpoints.png)

The captured execution completed **56 checkpoints with zero failures**; its latest checkpoint took approximately **1.16 seconds**. This demonstrates checkpoint creation, not a recovery benchmark: the screenshot reports zero restores. See [recorded drills and recovery procedures](docs/RUNBOOK.md).

## Run locally

The validated development environment is **Windows + WSL Ubuntu + Docker Desktop**, with a **16 GB WSL/Docker budget**, Java 17, Maven 3.9 and GNU Make. Run these commands from Ubuntu in the repository root. Other hosts may require adapting bind mounts and host setup.

This is a multi-service installation, not a zero-download quick start. First follow the [runbook's host setup and image prerequisites](docs/RUNBOOK.md): several images require manually downloaded, checksum-verified distribution files. Obtain a complete archive day separately for replay/batch data; large archive downloads are off by default.

On a **fresh clone only**, create the environment file:

```bash
cp .env.example .env
```

Set the required passwords and tokens in `.env` before starting. Use `openssl rand -hex 32` for generated secrets, keep `SOURCE_MODE=replay`, and set `ADSB_NIGHTLY=off` for a manual demo. Never overwrite an existing configured `.env` or commit it. Grafana and InfluxDB admin credentials initialize on the first empty-volume start.

```bash
make up PROFILE=core
make hdfs-init
make topics

make up PROFILE=realtime
make influx-setup
make up PROFILE=realtime   # load the scoped InfluxDB token into Grafana
make reference-data
make hbase-tables

make up PROFILE=batch
make hive-ddl
make spark-init
make reference-hdfs

make up PROFILE=monitoring
make status
```

Profiles add services; they do not submit processing jobs. For an **initial start with no previous state**:

```bash
make submit-realtime
make submit-archive

# After placing the complete release in data/archive/2026-12-13-prod-0/:
make replay-prepare DATE=2026-12-13
make demo DATE=2026-12-13
```

Choose the date you actually downloaded. `make demo` checks the prepared manifest, service health and both running Flink jobs, then starts a **10-minute detached replay with demo scenarios**. It does not initialize the stack, call the live API or compute historical KPIs. Stop it early with `make replay-stop`. Options: `SPEED=10`, `DEMO_START=08:00`, `DEMO_DURATION=600`.

On an existing installation, check `make status-realtime` and `make status-archive` before submitting. Restore stopped jobs with their saved `FROM=<checkpoint/savepoint>` paths instead of starting with empty state.

| Interface | Local address |
|---|---|
| Grafana: Live airspace | [localhost:3000/d/live-airspace](http://localhost:3000/d/live-airspace) |
| Grafana: Trends | [localhost:3000/d/trends](http://localhost:3000/d/trends) |
| Grafana: Pipeline health | [localhost:3000/d/pipeline-health](http://localhost:3000/d/pipeline-health) |
| Hadoop NameNode | [localhost:9870](http://localhost:9870) |
| YARN: Flink/Spark tracking links | [localhost:8088](http://localhost:8088) |
| Airflow | [localhost:8081](http://localhost:8081) |
| InfluxDB | [localhost:8086](http://localhost:8086) |
| HBase Master | [localhost:16010](http://localhost:16010) |
| HiveServer2 | [localhost:10002](http://localhost:10002) |
| Prometheus targets | [localhost:9090/targets](http://localhost:9090/targets) |

Use credentials from your local configuration; Airflow's username is `admin`. Kafka and Flume use the [terminal procedures](docs/OPEN_THE_PLATFORM.md), rather than dedicated web consoles in this stack.

### Batch demonstration

The 6 GB YARN pool fits both Flink jobs, or the archive job alongside a normal Spark workload. **Stop realtime Flink with a savepoint before batch**, and save the printed restore command:

```bash
make replay-stop       # if a replay is running
make stop-realtime     # retain the printed savepoint path
make airflow-check
```

In Airflow, unpause `adsb_daily` with `ADSB_NIGHTLY=off`, trigger a manual run, and set `day` to the complete local archive's date, for example `2026-12-13`. Inspect the processing tasks and `run_checks` / `publish_kpis`. A successful scheduled run can contain intentionally skipped work. Open Trends with a range including the published day.

After Spark finishes, restore realtime processing with the exact saved command and start another demo. Detailed procedures, including CLI execution and shutdown, are in [Open the platform](docs/OPEN_THE_PLATFORM.md).

## Reliability and operating boundaries

- Flink uses exactly-once checkpoint mode. Transactional Kafka alerts and checkpoint-committed archive files have their own delivery guarantees. InfluxDB and HBase use **at-least-once writes with deterministic/idempotent identities**, not a global transaction across stores.
- TaskManager failures can recover within a surviving JobManager. **JobManager/whole-NodeManager recovery is manual** in this single-node, non-HA setup: restore each job from its own completed checkpoint or savepoint. New submissions allow one YARN attempt, preventing a replacement from silently running with empty state.
- Existing applications retain their submitted retry configuration. Apply the new setting and sink code during a planned savepoint stop/build/resubmit; repository changes do not modify active jobs automatically.
- Movement points now include an `aircraft_hex` tag so simultaneous aircraft cannot overwrite one another. Historical points are not repaired automatically; see the [schema transition note](docs/RUNBOOK.md#movement-point-identity-upgrade).
- Services bind to localhost. The unauthenticated development Hadoop/HBase environment is not an internet-facing deployment and has no cross-host availability guarantee.
- Some combined failure drills remain pending. Slack delivery requires a webhook. [The runbook](docs/RUNBOOK.md) distinguishes recorded evidence from proposed procedures.

## Tests and CI

[GitHub Actions](.github/workflows/ci.yml) defines fixture-only Python, Java/Flink MiniCluster, Spark, Airflow DAG and infrastructure checks for pushes and pull requests. It uses no developer credentials or live aircraft API. The hosted result becomes available after the workflow is pushed.

Local checks, after building the documented development images:

```bash
make test             # Python, PySpark, DAG and Java checks
make lint             # Ruff, Black and Spotless
make lint-infra       # ShellCheck, Compose and Prometheus config
python3 tests/operations/check_demo.py  # isolated fake-stack demo regression
```

`make test-influx` separately opts into a running InfluxDB. Normal Java verification skips those five live checks without integration credentials. Real reference-data tests also skip when enrichment downloads are absent on a fresh clone.

## Technology and documentation

Kafka 4 (KRaft), Flink 2.2, Spark/PySpark, Hadoop/HDFS/YARN, HBase, Hive, InfluxDB 2, Airflow, Flume, ZooKeeper, Postgres, Grafana, Prometheus and Docker Compose. Exact versions and compatibility decisions: [VERSIONS.md](docs/VERSIONS.md).

| Document | Purpose |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | Components, data paths and guarantees |
| [Open the platform](docs/OPEN_THE_PLATFORM.md) | Ubuntu commands, dashboards and tools |
| [Runbook](docs/RUNBOOK.md) | Setup, operations, recovery and drills |
| [Data contracts](docs/DATA_CONTRACTS.md) | Schemas, topics, tables and metric definitions |
| [Design decisions](docs/adr/) | Decisions and trade-offs |
| [Implementation log](docs/IMPLEMENTATION_PLAN.md) | Delivery history and remaining work |

## License and data credits

Code: [MIT](LICENSE). **Data: adsb.lol (ODbL 1.0)**. Screenshots contain derived visualizations of that data. Reference-data credits: [NOTICE](NOTICE) and [reference-data/README.md](reference-data/README.md).
