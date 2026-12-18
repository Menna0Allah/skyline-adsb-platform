# Open the ADS-B platform from Windows and Ubuntu

This walkthrough uses the existing project at `D:\Dev\adsb-platform`. Run Bash commands in **Ubuntu**, with Windows browser tabs for the web interfaces. It assumes the completed project's images, dependencies, credentials and data have already been set up. It does not reset the installation.

The repository contains the archive and prepared replay directories for **2026-12-13 / prod-0**. Use that date for the examples below. File presence alone does not prove that every archive file is complete.

## 1. Open Docker Desktop and Ubuntu

1. Open **Docker Desktop** from the Windows Start menu. Wait until its engine is running. Use Linux containers.
2. Under Docker Desktop **Settings → Resources → WSL integration**, enable your Ubuntu distribution if needed.
3. Open **Ubuntu** from Start, or open Windows Terminal and select its Ubuntu profile.
4. In Ubuntu:

```bash
cd /mnt/d/Dev/adsb-platform
pwd
docker version
docker compose version
make --version
java -version
mvn -version
```

`pwd` should print `/mnt/d/Dev/adsb-platform`. Docker must report a reachable **Server**, not only a Client. The Flink build commands need Java 17 and Maven in Ubuntu. The documented host allocation is 16 GB for WSL/Docker and 8 processors; use `free -h` to inspect Ubuntu memory.

If Docker cannot reach its engine, finish starting Docker Desktop and check Ubuntu integration before continuing. Do not install a separate Docker daemon in Ubuntu just to work around this.

Every new Ubuntu terminal needs the `cd` command again. Keep one terminal for commands and optionally another for following logs. Run the commands below individually so you can see any failure before continuing.

## 2. Keep the existing configuration

```bash
test -f .env && echo '.env exists'
ls data/archive
ls data/replay
```

Keep the current `.env`; do not copy `.env.example` over it. To inspect it privately:

```bash
nano .env
```

In nano, Ctrl+X exits. If you make intentional changes, Ctrl+O then Enter saves them.

Login credentials come from:

| Application | Username setting | Password setting |
|---|---|---|
| Grafana | `GRAFANA_ADMIN_USER` (currently `admin`) | `GRAFANA_ADMIN_PASSWORD` |
| InfluxDB | `INFLUXDB_ADMIN_USER` (currently `admin`) | `INFLUXDB_ADMIN_PASSWORD` |
| Airflow | `admin` | `AIRFLOW_ADMIN_PASSWORD` |

Grafana and InfluxDB initialize their admin credentials on the first empty-volume start. If someone later changed the password in the UI, use that current password; editing `.env` does not reset the existing account.

For this demo, keep `SOURCE_MODE=replay`, `ADSB_ARCHIVE_DOWNLOAD=off`, `ADSB_NIGHTLY=off` and `ADSB_REQUIRE_LIVE=off`. Downloads-off uses the local archive. Nightly-off skips scheduled daily runs while allowing manual runs. The live-partition requirement must be off when a complete historical day of live capture is unavailable.

## 3. Start the services

```bash
make up PROFILE=core
make hdfs-init
make topics

make up PROFILE=realtime
make influx-setup
make up PROFILE=realtime
make reference-data
make hbase-tables

make up PROFILE=batch
make hive-ddl
make spark-init
make reference-hdfs

make up PROFILE=monitoring
make status
make airflow-check
make status-monitoring
```

Each `up` waits for service health, with a five-minute timeout. The profile calls add services; the later calls do not stop the earlier groups. The second realtime `up` loads the scoped InfluxDB tokens written to `.env` by `influx-setup` into Grafana. These initialization targets are designed to be rerun without deleting existing data.

The first `reference-data` invocation can download missing enrichment files. If this completed installation already has them, it reuses them. Missing Docker images may also require a first build/download. Avoid `make build` during normal startup: rebuilding Hadoop can cause its containers to be recreated and stop YARN jobs.

Opening all UIs does not start the two Flink jobs, a replay producer, or a Spark batch run. Those are separate steps below.

## 4. Open the dashboards and other web interfaces

Open these links in your **Windows browser**:

| Application | Address | What to inspect |
|---|---|---|
| Grafana home | http://localhost:3000 | Sign in, then Dashboards → ADS-B |
| Live airspace | http://localhost:3000/d/live-airspace | Aircraft positions, counts, alerts and movements |
| Trends | http://localhost:3000/d/trends | Published daily batch KPIs |
| Pipeline health | http://localhost:3000/d/pipeline-health | Kafka lag, Flink checkpoints, Airflow and resource metrics |
| Hadoop NameNode | http://localhost:9870 | HDFS capacity and live DataNodes; Utilities → Browse the file system |
| Hadoop DataNode | http://localhost:9864 | DataNode information |
| YARN ResourceManager | http://localhost:8088 | Flink/Spark applications, states, resources and tracking links |
| YARN NodeManager | http://localhost:8042 | Containers and their logs |
| Airflow | http://localhost:8081 | DAG runs, task graph, task status and logs |
| InfluxDB | http://localhost:8086 | Data Explorer; `adsb_live` and `adsb_daily` buckets |
| HiveServer2 | http://localhost:10002 | Server/session/query status; use Beeline for SQL |
| HBase Master | http://localhost:16010 | Tables, regions and RegionServer status |
| HBase RegionServer | http://localhost:16030 | RegionServer information |
| Prometheus | http://localhost:9090 | Metrics queries; `/targets` for scrape health |

The table uses the checked configuration's default ports. Airflow and HBase REST ports can be overridden in `.env`. HBase REST at `http://localhost:8080/version/cluster` is an API, not a dashboard.

**Kafka:** this Compose stack has no Kafka browser UI. Use its CLI below, Grafana health panels, and Prometheus. `localhost:29092` is a Kafka protocol endpoint, not a web page.

**Flume:** this stack has no Flume web console. Use logs and its internal HTTP metrics endpoint through the terminal below.

**Flink:** one UI per running YARN application. `make status-realtime` and `make status-archive` print their current links, in the form `http://localhost:8088/proxy/application_.../`. You can also use the application's Tracking UI link in YARN. Inspect the job graph, TaskManagers, checkpoints, exceptions and backpressure. There is no fixed Flink localhost port in this deployment.

**Spark:** while a Spark job is running, use its YARN application → Tracking UI to inspect Jobs, Stages, SQL and Executors. There is no published standalone port 4040 or configured Spark History Server. After the job finishes, use YARN's application record and aggregated logs; the live Spark UI is temporary.

## 5. Start the streaming pipelines and moving map

Check first, especially if containers were already running:

```bash
make status-realtime
make status-archive
```

If a job is already RUNNING, leave it running. If it is stopped and you have a saved recovery path, resume with that path:

```bash
make submit-realtime FROM=hdfs://namenode:8020/flink/savepoints/REPLACE_WITH_REAL_PATH
make submit-archive FROM=hdfs://namenode:8020/flink/savepoints/REPLACE_WITH_REAL_PATH
```

The two paths belong to their respective jobs and will usually differ. Never paste the placeholder unchanged. If this is the initial submission with no state to restore:

```bash
make submit-realtime
make submit-archive
```

A submission without `FROM` does not explicitly restore the previous job's saved state. Prefer the saved recovery command after a planned stop.

New submissions allow only one YARN application attempt. If the JobManager or whole NodeManager
fails, restore manually using a completed checkpoint/savepoint; the platform has no Flink HA.
TaskManager-only failures can still recover while the JobManager survives. Existing applications
retain their old submission settings until a planned stop/resubmit.

Start one replay producer:

```bash
make replay DATE=2026-12-13 SPEED=10 START=08:00 SCENARIO=demo LOOP=1 DETACH=1
```

The prepared replay directory already exists. If preparation is missing or incomplete, first run `make replay-prepare DATE=2026-12-13`. Do not start a second replay while `adsb-replayer` is already running; inspect it with `docker ps --filter name=adsb-replayer`.

This sends historical aircraft movements through the real streaming pipeline using wall-clock event timestamps. The map updates now even though the source archive is from December 13. It demonstrates streaming with replayed input; it is not a current aircraft feed. The demo scenario adds emergency/descent/holding examples.

Open Live airspace, choose **Last 30 minutes**, use **All** for filters, and keep the tab visible. Its configured refresh is 10 seconds. Allow roughly one to two minutes for windowed counts and monitoring rate panels to settle. Some alerts take longer to develop. Archive Parquet files become visible after a completed checkpoint, normally every five minutes.

```bash
make status-realtime
make status-archive
make status-monitoring
docker logs --tail 30 adsb-replayer
```

Healthy containers alone do not prove that either Flink job is RUNNING. Check both job status commands.

## 6. Fill the batch dashboard and inspect Airflow/Spark

If Trends already contains the day you want, you can view it immediately without recomputing it. Use an absolute Grafana range such as **2026-12-12 00:00 to 2026-12-15 00:00** to include the sample day's daily point.

To demonstrate processing the local archive, first free YARN resources. Its configured 6 GB application pool fits both Flink jobs OR Spark alongside the archive job, but cannot fit both Flink jobs plus the normal Spark workload.

```bash
make replay-stop
make stop-realtime
```

Run these only if the corresponding producer/job is running. **Copy the full savepoint path and resume command printed by `stop-realtime` into a note.** Leave the archive Flink job running if desired. The live map will stop receiving updates while job 1 is stopped; the dashboards remain accessible.

For a normal run visible in Airflow:

1. Confirm `.env` has `ADSB_NIGHTLY=off`, `ADSB_ARCHIVE_DOWNLOAD=off`, and `ADSB_REQUIRE_LIVE=off`. If you changed these settings, run `make up PROFILE=batch` to apply them.
2. Open http://localhost:8081 and log in as `admin`.
3. Find `adsb_daily`. Enable/unpause that DAG. Its scheduled catchup runs can appear, but with nightly-off their first task skips the work.
4. Choose **Trigger DAG** / the run button. Set the `day` parameter to `2026-12-13`. If the interface presents JSON configuration, use `{"day":"2026-12-13"}`.
5. Trigger one manual run and open that run's graph/task view. Select a task and its logs to follow processing.
6. During a Spark task, open http://localhost:8088 and select its application and Tracking UI. Each Spark task submits a separate application; the application ID changes through the chain.
7. Wait for the pipeline to finish successfully, including `run_checks` and `publish_kpis`. The runbook records roughly 15 minutes for one regional day; machine load and retries can extend that.
8. Refresh Grafana Trends with a range including December 13. It reads `adsb_daily` from InfluxDB, so creating HDFS output alone does not populate it.

Tasks include release readiness, official archive ingestion, cleaning, flight building, reconciliation, KPIs, quality checks, publication, partition registration and compaction. Conditional tasks may legitimately be skipped, including the optional previous-day refresh when no previous-day clean data exists.

For a terminal-driven run instead of the normal UI-triggered route, the existing Makefile supports:

```bash
make airflow CMD="dags test adsb_daily -c '{\"day\": \"2026-12-13\"}'"
```

Choose one route; do not start both for the same demonstration. `dags test` executes the chain directly and does not demonstrate the normal scheduler-triggered UI workflow. Ctrl+C on the Docker exec session does not reliably stop the test process inside the container.

Useful observations during/after a run:

```bash
make airflow CMD="dags list"
make airflow CMD="dags list-runs adsb_daily"
make logs SERVICE=airflow-scheduler
```

Ctrl+C exits log-following. For a finished Spark application, replace the example ID with the ID displayed in YARN:

```bash
make spark-logs APP=application_REPLACE_WITH_REAL_ID
```

When the batch run is finished and no Spark jobs are still using the pool, restore streaming:

```bash
make submit-realtime FROM=hdfs://namenode:8020/flink/savepoints/REPLACE_WITH_SAVED_PATH
make replay DATE=2026-12-13 SPEED=10 START=08:00 SCENARIO=demo LOOP=1 DETACH=1
```

Now all three dashboard tabs can show results together: moving replayed aircraft, published historical KPIs, and current pipeline metrics. Pipeline health's Airflow execution panels may only gain series after a run. API budget panels can remain empty in replay mode.

## 7. Inspect the tools from Ubuntu

Define this helper once in each terminal to avoid repeating Compose arguments:

```bash
dc() { docker compose --env-file .env -f infra/docker-compose.yml "$@"; }
```

### Hadoop / YARN / Hive

```bash
dc exec namenode hdfs dfsadmin -report
dc exec namenode hdfs dfs -ls /data
dc exec namenode hdfs dfs -ls /data/raw/live
dc exec namenode hdfs dfs -ls /data/clean
dc exec resourcemanager yarn node -list
dc exec resourcemanager yarn application -list

make hive-partitions
make beeline SQL="SHOW TABLES IN adsb"
make beeline SQL="SHOW PARTITIONS adsb.raw_live_positions"
make beeline SQL="SELECT * FROM adsb.daily_kpis LIMIT 10"
```

HDFS Parquet is binary data; use Hive SQL to inspect records. `hive-partitions` registers completed raw live partitions so Hive can discover them.

### Kafka

```bash
dc exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
dc exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic adsb.positions.raw
dc exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --describe
dc exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic adsb.positions.raw --from-beginning --max-messages 3 --timeout-ms 10000
```

The sample consumer prints up to three retained JSON messages; these may be older records. The existing Flink groups are `realtime-metrics` and `hdfs-archiver`. Their lag is also visible in Pipeline health. The archive group's committed lag can rise between its five-minute checkpoints.

### Flume

```bash
dc logs --tail=60 flume
bash infra/scripts/flume-drill-snapshot.sh metrics
bash infra/scripts/flume-drill-snapshot.sh files
make ingest-check
```

Flume metrics include accepted events, channel size and events sent. `ingest-check` compares retained spool line counts with Kafka offsets; after an older installation has accumulated data or retention has removed spool files, unequal totals alone do not prove message loss. Compare changes over a bounded run as explained in the runbook.

### InfluxDB

```bash
dc exec influxdb influx bucket list
dc exec influxdb influx query 'from(bucket: "adsb_live") |> range(start: -5m) |> filter(fn: (r) => r._measurement == "aircraft_position") |> limit(n: 5)'
dc exec influxdb influx query 'from(bucket: "adsb_daily") |> range(start: 2026-12-13T00:00:00Z, stop: 2026-12-14T00:00:00Z) |> filter(fn: (r) => r._measurement == "daily_kpis") |> limit(n: 10)'
```

These commands rely on the CLI configuration created during InfluxDB initialization. Alternatively, paste the Flux query into the UI's Data Explorer script editor and select the matching time range. `adsb_live` retains seven days; `adsb_daily` has infinite retention in this project.

### HBase and overall resources

```bash
echo "status 'simple'" | make hbase-shell
echo "list_namespace_tables 'adsb'" | make hbase-shell
docker stats --no-stream
```

Take an aircraft's six-character hex identifier from the live dashboard, then run `make lookup HEX=<that-hex>` with the actual identifier. This prints the latest stored state and recent flights through HBase REST.

## 8. Common reasons a page is empty

| Symptom | Check / action |
|---|---|
| Every localhost page refuses the connection | Docker Desktop engine, `docker version`, then `make status` |
| Grafana opens but live map is empty | Job 1 RUNNING, replay running, Last 30 minutes, All filters; wait for fresh data |
| Grafana datasource reports authorization errors | `make influx-setup`, then `make up PROFILE=realtime` to load the read token; inspect Grafana logs |
| Trends is empty | Include the processed day in the range; verify `publish_kpis` succeeded |
| Pipeline health has no Prometheus data | Start monitoring profile, inspect http://localhost:9090/targets and `make status-monitoring` |
| Airflow panels are empty | Execute a DAG while monitoring is running; some metrics are only emitted on task/run events |
| Spark stays ACCEPTED / waits for executors | Check YARN available resources; stop realtime Flink with a savepoint before batch |
| Flink page is unavailable | Use the current application's printed proxy URL; an old app ID may belong to a stopped job |
| Kafka or Flume has no browser page | Expected here; use the terminal commands above |
| Airflow waits for an official release | Confirm the requested day matches a complete local archive; downloads are deliberately off |
| Hive cannot see recent raw live data | Wait for archive checkpoint, then `make hive-partitions` |

For a particular service, use `make logs SERVICE=<compose-service-name>`, for example `make logs SERVICE=grafana`. Ctrl+C leaves log-following.

The live API is an optional source, not required for this walkthrough. If you intentionally choose actual live ingestion, stop replay first, then run `make poll SOURCE_MODE=live CALLS=5`. This makes real external API requests and uses the poller's configured quota/interval; the project's configured default interval is 180 seconds. A sparse live feed can leave one-minute count windows empty between polls.

## 9. Finish without erasing data

Before stopping the platform, let batch work finish and pause `adsb_daily` in Airflow if you do not want new manual/scheduled work to start. Stop each running streaming component:

```bash
make replay-stop
make stop-realtime
make stop-archive
```

Save both printed restore commands. If a component is already stopped, skip its stop command. Then:

```bash
make down
```

This keeps Docker data volumes. Do not use `down -v`, volume pruning, or Docker Desktop's data reset for a normal shutdown. On the next session, start Docker Desktop, open Ubuntu, run the service startup steps, restore each Flink job using its saved path, and start one replay.

All links and commands above were checked against this repository's Makefile, Compose file, scripts, DAG and Grafana JSON. During guide preparation the Docker Desktop Linux engine endpoint was unavailable, so this document is a configuration-based walkthrough rather than a claim that the services were started and verified live.
