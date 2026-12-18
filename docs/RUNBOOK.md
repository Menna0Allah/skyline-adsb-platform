# Runbook

How to start, stop, check and recover the platform. Commands are run from **WSL Ubuntu** in
`/mnt/d/Dev/adsb-platform` unless marked *PowerShell*.

---

## 1. Host profile

Recorded in Phase 0 (task 0.1) on 2026-12-14. Heap and container memory limits in `.env` are
sized from this table.

| Item | Value |
|---|---|
| OS | Windows 11 Pro (build 26300) + WSL2 (WSL 3.0.5, kernel 6.18) |
| Linux distro | Ubuntu 26.04.1 LTS |
| Container runtime | Docker Desktop, Engine 29.9.3, Compose v5.7.1, WSL2 backend |
| CPU | Intel Core i7-1255U: 10 cores / 12 threads (2 performance + 8 efficiency cores) |
| RAM (host) | 23.7 GB |
| RAM available to WSL/Docker | **16 GB** via `.wslconfig` (`free -h` in Ubuntu: 15 GiB; Docker: 8 CPUs, 15.6 GiB). Verified 2026-12-15 |
| Disk | C: 41 GB free, D: 163 GB free (2026-12-15). **Docker disk image is on D:** `D:\Docker\DockerDesktopWSL` (see §2) |
| Toolchain (in Ubuntu) | GNU Make 4.4.1, OpenJDK 17.0.21, Maven 3.9.12, Python 3.14.4, Git 2.53 |
| WSL networking | `mirrored` mode (the default NAT mode had no outbound connectivity on this host) |
| adsb.lol API key | **None.** Limit 500 requests/day per IP. Development uses `SOURCE_MODE=replay` |

### Consequences for sizing
- The whole stack must fit in **16 GB** (CLAUDE.md §6). Per-service limits are in `.env` (budget in §4.3).
- With no API key, the poller's default interval is **≥ 180 s** (500 req/day ≈ one call every 173 s
  for 24 h). Live mode is only used for short smoke tests. Replay is the default.
- The i7-1255U is a mobile CPU with 2 performance cores, so builds and Spark jobs are slower than on a desktop.
  Keep Flink/Spark parallelism low (2) in dev.

---

## 2. One-time host setup (Windows)

1. **WSL memory** (*PowerShell*):
   ```powershell
   Set-Content -Path "$env:USERPROFILE\.wslconfig" -Value "[wsl2]`nnetworkingMode=mirrored`nmemory=16GB`nprocessors=8" -Encoding ascii
   wsl --shutdown
   ```
   Check in Ubuntu: `free -h` shows about 15–16 GiB total.
2. **Docker disk on D:**: Docker Desktop → Settings → Resources → Advanced → Disk image location → `D:\Docker` → Apply.
   Check (*PowerShell*): `Get-ChildItem D:\Docker -Recurse -Filter *.vhdx` lists `docker_data.vhdx`, and nothing
   is left under `$env:LOCALAPPDATA\Docker\wsl`.
3. **Docker ↔ Ubuntu**: Docker Desktop → Settings → Resources → WSL integration → Ubuntu **on**.
   Check: `docker version` works inside Ubuntu.
4. **Git**: use **Windows Git only** for this repo. Run `make` and `.sh` scripts from Ubuntu.
   `.gitattributes` forces LF line endings, so scripts work in Linux.

---

## 3. Start / stop

First time only: `cp .env.example .env`, then replace every `change-me` password in `.env`.

| Command | What it does |
|---|---|
| `make up PROFILE=core` | Builds missing images, starts the core services, **waits until all are healthy** (max 5 min). Does **not** rebuild existing images: a rebuild changes the `adsb/hadoop` image id and would recreate the Hadoop containers, killing running YARN jobs. After a Dockerfile change: `make build`, then `make up` (stop Flink jobs first) |
| `make hdfs-init` | Creates the HDFS directory tree (idempotent; run once after the first `up`) |
| `make topics` | Creates/updates the Kafka topics (idempotent; run once after the first `up`) |
| `make status` | One line per service: state + health; exit code 0 only if all are healthy |
| `make smoke-core` | Phase 1 acceptance checks (HDFS, YARN jobs incl. JDK 17, ZooKeeper, Kafka, Postgres) |
| `make logs SERVICE=kafka` | Follow one service's logs (omit `SERVICE` for all) |
| `make lint-infra` | shellcheck on all scripts + compose file validation |
| `make down` | Stops and removes **containers** of every profile. Data volumes are kept |
| `make up PROFILE=realtime` | Core + **Flume** + **InfluxDB** + **Grafana** + **HBase** (master, regionserver, read-only REST; Phase 4). Refuses while `INFLUXDB_ADMIN_PASSWORD`/`INFLUXDB_ADMIN_TOKEN`/`GRAFANA_ADMIN_PASSWORD` are `change-me`. Safe while job 1 runs (recreates only services whose settings changed) |
| `make influx-setup` | After InfluxDB is up (idempotent): keeps `adsb_live` at 7 d, creates `adsb_daily` (infinite), finds or creates the scoped tokens and **writes them into `.env`** (`INFLUXDB_TOKEN` write-only, `INFLUXDB_GRAFANA_TOKEN` read-only), then proves their permissions with a test point (`setup_check`, expires with `adsb_live`) |
| `make replay-prepare DATE=2026-12-13` | One-off per archive day (~5 min, CPU): builds `data/replay/<date>-prod-0/` from `data/archive/` (ADR-0009) |
| `make replay DATE=2026-12-13 SPEED=10` | Replays the prepared day into the spool. Options: `SCENARIO=demo` (7700, rapid descent, holding at +2/+5/+8 min), `START=08:00` (UTC time of day), `DURATION=300` (s), `LOOP=1`, `DETACH=1` (background; stop with `make replay-stop`) |
| `make poll SOURCE_MODE=live CALLS=5` | Live adsb.lol poller (refuses unless `SOURCE_MODE=live`; counts every call against the persisted daily budget). **Ask the owner first** |
| `make ingest-check` | Spool line count vs Kafka message count + Flume counters; exit 0 if they differ by ≤ 1 % |
| `make test` / `make lint` / `make format` | Python **and** Java: `test-python` (pytest + coverage in the `adsb/ingestion-dev` image) + `test-batch` (PySpark tests in Spark local mode, `adsb/spark-dev` image: Spark 4.3 + Python 3.12 from `adsb/hadoop` + pytest; ≈ 1 min) + `test-java` (`mvn -f streaming/pom.xml -B verify`: unit + MiniCluster tests, shaded jars, spotless check); `lint-*` / `format-*` likewise (ruff + black, spotless). Java uses the WSL JDK 17 + Maven 3.9 |
| `make test-influx` | Live check of the InfluxDB sink's HTTP client against the running InfluxDB (after `make influx-setup`): write + re-send overwrites, 400 → dropped, 401 / read-only token → fatal, unreachable → retried. Writes a few `it_check` points into `adsb_live` |
| `make submit-realtime` | Builds the job jar (WSL Maven) and submits **Flink job 1** to YARN in application mode from the one-off `flink-client` container (`adsb/flink-client:2.2.2`, built on first use). Ships `reference-data/` and `infra/config/flink/config.yaml`; waits until the job is RUNNING (≈ 30 s) and prints the Flink UI link. Refuses if the job is already on YARN. `FROM=<savepoint or chk-N path>` restores state |
| `make status-realtime` | YARN state, Flink job state, checkpoint counts and the latest checkpoint (duration, size, HDFS path), and the job counters since it started (`eventsValid`, `dlq_<reason>`, `dedupeDroppedId/Near`, `alertsRaised`). Exit 1 if not running |
| `make inject-fixtures` | Phase 3 acceptance: writes the 8 invalid fixtures (`tests/fixtures/events/invalid`) and one valid event 3× (hex `017ff9`, callsign `DEMODUP1`, same `event_id`) into the spool (`acceptance-*.ndjson`). Expect `dlq_schema_violation` +8 and `dedupeDroppedId` +2 in `make status-realtime`, and 1 map position for `017ff9` (`make dedupe-check`: Flux count over the last 5 min) |
| `make stop-realtime` | Stops job 1 with a **savepoint** in `/flink/savepoints/` and prints the `make submit-realtime FROM=…` line to resume. Use this (not `yarn application -kill`) for upgrades |
| `make submit-archive` | Builds and submits **Flink job 2** `hdfs-archiver` (Kafka → Parquet on HDFS, Phase 5) like job 1, with its own small containers: JobManager 768 MiB + 1 TaskManager 1 GiB, 1 slot, heap state backend (`ARCHIVE_*` in `.env`). Refuses if `/data/raw/live` or `/data/raw/live_invalid` is missing (`make hdfs-init`). First start reads the topic from the **earliest** retained record (`ARCHIVE_STARTING_OFFSETS`); afterwards from its checkpointed offsets. `FROM=<savepoint or chk-N path>` restores |
| `make status-archive` | Like `status-realtime`, plus the counters `archivedValid` / `archivedInvalid_<reason>`, the newest `dt=/hour=` partitions (files, MiB) and the number of **in-progress files older than 10 min** (should be 0: files are finished on every checkpoint, every 5 min) |
| `make archive-orphans` | Lists hidden in-progress files left behind by a crash of job 2 (§5.4): `… 1 in-progress files, 1 orphaned:` + paths, `dry run: delete them with APPLY=1`. Refuses unless job 2 is RUNNING with ≥ 1 checkpoint since its start; only hidden files last changed before the newest completed checkpoint count (a live job finishes its open files at every checkpoint). `APPLY=1` deletes them |
| `make stop-archive` | Stops job 2 with a savepoint (prints the `make submit-archive FROM=…` line). Open Parquet files are finished by the savepoint |
| `make up PROFILE=batch` | Core + Flume + InfluxDB + Grafana + **Hive** (Phase 5): `hive-metastore` (Thrift 9083, inside the network; runs `schematool -initOrUpgradeSchema` on every start: creates the schema in Postgres once, then only checks it) and `hiveserver2` (JDBC `127.0.0.1:10000`, web UI `http://localhost:10002`). Queries run inside HiveServer2 (Tez local mode, ADR-0012). Phase 6: + **Airflow** `airflow-apiserver` (UI `http://localhost:8081`, user `admin`; migrates the DB on start), `airflow-scheduler` (LocalExecutor) and `airflow-dag-processor`. Refuses while `AIRFLOW_ADMIN_PASSWORD`/`AIRFLOW_SECRET_KEY`/`AIRFLOW_JWT_SECRET` are `change-me` |
| `make hive-ddl` | Creates database `adsb` and the 8 external tables from `batch/sql/` (idempotent), then checks each: `check adsb.raw_live_positions /data/raw/live partitions=dt,hour OK` … `hive-ddl: 8 tables OK`; exit 1 on a mismatch. Never drops or alters an existing table (DATA_CONTRACTS §11) |
| `make hive-partitions` | Registers new `dt=/hour=` folders of Flink job 2 with Hive (`MSCK REPAIR TABLE … ADD PARTITIONS` on `raw_live_positions`, `raw_live_invalid`): `adsb.raw_live_positions 7 partitions +1 new -0 dropped (newest dt=…/hour=14)`. Idempotent; run it after a replay (or hourly) before querying. `TABLES="…"` picks tables, `SYNC=1` also drops partitions whose folder was deleted. ≈ 35 s. Phase 6: Airflow `adsb_hourly_partitions` does this |
| `make spark-init` | Uploads Spark's jars once as `hdfs:///spark/jars/spark-4.3.0-jars.zip` (`spark.yarn.archive`; otherwise every submit uploads ≈ 300 MB). Idempotent, `FORCE=1` replaces it. Needs `/spark/jars` (`make hdfs-init`) |
| `make spark-pi` | SparkPi on YARN in cluster mode from the one-off `spark-client` container: prints `Submitted application …`, `final status: SUCCEEDED` and `Pi is roughly 3.14…` (from the aggregated YARN logs) |
| `make spark-smoke` | `batch/jobs/smoke.py` on YARN: prints `smoke: {…}` (Spark, Hadoop client, Java, driver and executor Python, Parquet rows) and `smoke: OK`. Fails if driver/executor Python differ or are < 3.11, or the HDFS Parquet round trip fails |
| `make dq DT=2026-12-13` | Data-quality checks of one day (after `daily_kpis`): results in `adsb.dq_results`; exit ≠ 0 when an `error` check failed, the failing checks are printed (DATA_CONTRACTS §12). `ARGS="--threshold clean_positions.row_count=50000"` changes a threshold for one run |
| `make spark-submit JOB=batch/jobs/<job>.py ARGS="…"` | Any batch job by hand (same settings as Airflow: `infra/config/spark/spark-defaults.conf`; code zip via `--py-files` and `REGION_BBOX` added, ADR-0014). Ends with the job's `adsb-job <name>: {counts}` line. E.g. `JOB=batch/jobs/ingest_official.py ARGS="--dt 2026-12-13 --instance prod-0"`, `JOB=batch/jobs/clean_positions.py ARGS="--dt 2026-12-13"` (DATA_CONTRACTS §11.1), then `build_flights`, `reconcile`, `daily_kpis`, `publish_kpis` in that order (§11.2, §11.3). `compact_small_files --dt <a past day>` rewrites that day's raw live hours to ≤ 4 files; it can run while job 2 runs (in-progress hours are skipped) and refuses today; then `make hive-partitions TABLES="raw_official_positions clean_positions"` |
| `make reference-hdfs` | Streams `reference-data/ourairports/airports.csv` (after `make reference-data`) into `hdfs:///data/reference/ourairports/` for `build_flights`. Idempotent |
| `make spark-logs APP=application_…` | stdout of every container of a finished application (`yarn logs`). In cluster mode the driver's prints end up here, not in Airflow's task log |
| `make airflow CMD="…"` | Airflow CLI in the scheduler, e.g. `CMD="dags list"`, `CMD="dags test adsb_smoke"` |
| `make airflow CMD="dags test adsb_daily -c '{\"day\": \"2026-12-13\"}'"` | The whole nightly chain for one day, in the scheduler (no UI run, no catchup). Needs that day's release in `data/archive/<day>-prod-0/` (with `ADSB_ARCHIVE_DOWNLOAD=off`, the default). ~15 min for one regional day |
| `make airflow CMD="dags test adsb_hourly_partitions"` | MSCK of the two raw live tables, as every hour at :15 |
| `make test-dags` | DAG checks inside the Airflow image (parse, task order, templates, sensors, alert fallback); no DB, network or cluster |
| `make airflow-check` | Airflow version + the spark/hive/slack providers, no DAG import errors, HiveServer2 `show databases` contains `adsb`, `spark_default` = yarn/cluster: `check … OK` per line, `airflow-check: all checks OK` |
| `make beeline` | SQL on HiveServer2 as HDFS user `hadoop`: interactive, `make beeline SQL="show databases"`, or a file piped in (`make beeline < batch/sql/x.sql`) |
| `make hbase-tables` | After HBase is up (idempotent): namespace `adsb`, tables `aircraft` (8 regions) and `flights` (4 regions, TTL 365 d), then checks them: `check adsb:aircraft families=c,s regions=8 ttl=forever enabled=true OK`. Exit 1 on a mismatch. Never drops or alters an existing table (DATA_CONTRACTS §9) |
| `make hbase-shell` | HBase shell in `hbase-master` (realtime profile). Non-interactive: `echo "status 'simple'" \| make hbase-shell` |
| `make lookup HEX=<hex> [REPEAT=5]` | Demo CLI (`tools/aircraft_lookup.py`, Python stdlib only, runs on the WSL host): latest state + last 5 flights of one aircraft through HBase REST on `127.0.0.1:${HBASE_REST_HOST_PORT}`, times in Africa/Cairo, lookup time in ms; `REPEAT` prints first/warm timings. Exit 0 found, 1 unknown, 2 bad input or REST down. Also `python3 tools/aircraft_lookup.py <hex> --json` |
| `make reference-data` | Downloads the enrichment reference data (~16 MB: Natural Earth countries, OurAirports, OpenFlights airlines) into `reference-data/` (git-ignored, idempotent, `FORCE=1` to refresh). See `reference-data/README.md` |

**Profiles.** Core services (HDFS, YARN, ZooKeeper, Kafka, Postgres) have no profile, so they always start.
`PROFILE=realtime|batch|monitoring` adds that group on top (Phases 2–7).

**Data.** Everything lives in Docker named volumes (`adsb_namenode`, `adsb_datanode`, `adsb_nodemanager`,
`adsb_zookeeper-data`, `adsb_zookeeper-datalog`, `adsb_kafka-data`, `adsb_postgres-data`, and since Phase 2
`adsb_spool`, `adsb_flume-data`, `adsb_poller-state`, and since Phase 3 `adsb_influxdb-data`, `adsb_influxdb-config`, `adsb_grafana-data`, and since Phase 6 `adsb_airflow-logs`; HBase has no volume: its tables and
write-ahead logs live in HDFS under `/hbase`) inside Docker's disk
on D:. `make down` keeps them. Deleting them (`docker compose … down -v`) **erases all platform data**:
ask the owner first (CLAUDE.md §5).

**First start.** The NameNode formats HDFS automatically when its volume is empty, and Postgres runs
`infra/scripts/postgres-init.sh` once (creates the `metastore` and `airflow` databases and users). Neither happens
again on later starts. InfluxDB's setup mode runs the same way (empty volume only): it creates org
`adsb`, the admin user, the admin token and bucket `adsb_live` from `.env`. Changing those values in `.env` later
does **not** change InfluxDB; only `make influx-setup` (buckets, scoped tokens) is safe to re-run.

**Phase 2 prerequisites (once).**
- Flume tarball for the image build (87 MB; slow connection, so it is downloaded by hand, not in the build):
  `curl.exe -L -o infra\docker\flume\dist\apache-flume-1.11.0-bin.tar.gz https://dlcdn.apache.org/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz`
  (the Dockerfile checks its SHA-512).
- An archive day under `data/archive/<date>-prod-0/` (see DATA_CONTRACTS §2), then `make replay-prepare DATE=<date>`.

**Phase 3 prerequisites (once).**
- Maven dependencies: the first `make test-java` downloads ~300–400 MB into `~/.m2` (WSL); later builds can run offline (`mvn -o`).
- `make reference-data` (~16 MB). Without it the job cannot enrich; `RealReferenceDataTest` is skipped.
- `make up PROFILE=realtime` + `make topics` + `make influx-setup` + `make reference-data` before `make submit-realtime`.
- Grafana: set `GRAFANA_ADMIN_PASSWORD` in `.env` (first start only; later change it in the Grafana UI).
  The datasource uses `INFLUXDB_GRAFANA_TOKEN`, so run `make influx-setup` before the first Grafana start
  (or `docker compose … up -d --force-recreate grafana` afterwards).
- InfluxDB: set `INFLUXDB_ADMIN_PASSWORD` (≥ 8 characters) and `INFLUXDB_ADMIN_TOKEN` (`openssl rand -hex 32`) in
  `.env`, then `make up PROFILE=realtime` and `make influx-setup`. Lost the scoped tokens from `.env`? Re-run
  `make influx-setup`: it writes the same tokens back.

**Phase 4 prerequisites (once).**
- HBase tarball for the image build (368 MiB), downloaded by hand like Flume, from the repo root in PowerShell:
  `curl.exe -L -o infra\docker\hbase\dist\hbase-2.6.7-hadoop3-bin.tar.gz https://dlcdn.apache.org/hbase/2.6.7/hbase-2.6.7-hadoop3-bin.tar.gz`
  (the Dockerfile checks its SHA-512; `make build` or the first `make up PROFILE=realtime` builds `adsb/hbase:2.6.7`).
- `make hdfs-init` must have created `/hbase` (owner `hadoop`) before HBase first starts; then `make hbase-tables`.
- New `.env` variables: `HBASE_*_MEM_LIMIT`, `HBASE_*_HEAP`, `HBASE_REST_HOST_PORT` (see `.env.example`).

**Phase 5 prerequisites (once).**
- `make hdfs-init` again: it adds `/data/raw/live_invalid` (idempotent, leaves the rest alone).
- Maven: the archive job adds ~77 MB to `~/.m2` (flink-parquet, parquet-hadoop 1.15.2, hadoop-common 3.4.3 for compiling and tests).
- Optional `.env` variables `ARCHIVE_*` (see `.env.example`); compose has the same defaults.
- Hive: `apache/hive:4.1.0` (4.0 GB, already local) + the PostgreSQL JDBC driver (1.2 MB), downloaded by hand
  from the repo root in PowerShell:
  `curl.exe -L -o infra\docker\hive\dist\postgresql-42.7.15.jar https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar`
  (the Dockerfile checks Maven Central's SHA-1). Then `make hdfs-init` (adds `/user/hive/*`) and `make up PROFILE=batch`.
- Optional `.env` variables `HIVE_METASTORE_*`, `HIVESERVER2_*` (memory, JDBC host port); compose has defaults.
- Three traps of the official `apache/hive:4.1.0` image, already handled in compose / `hive-site.xml` (task 5.2):
  1. Its entrypoint links `HIVE_CUSTOM_CONF_DIR` files with `find`, which the image lacks → the config was
     silently ignored and the metastore fell back to **Derby** (`ERROR 42X01`). Our files are mounted straight
     into `/opt/hive/conf` (`HADOOP_CONF_DIR=/opt/hive/conf`). Check: the metastore log shows
     `Metastore connection URL: jdbc:postgresql://postgres:5432/metastore`.
  2. HiveServer2 retried every 60 s with `User hadoop is not allowed to perform this API call`
     (`get_current_notificationEventId`) → `metastore.event.db.notification.api.auth=false` (no Kerberos here).
  3. After `docker restart`, HiveServer2 looped on `HiveServer2 running as process 1. Stop it first.`: its pid
     file survived the restart and the new server is pid 1 again → pid file on a tmpfs (`HIVESERVER2_PID_DIR=/run/hive`).
  4. With `HADOOP_USER_NAME` set, Hive wraps HDFS calls in a proxy login and the NameNode refuses
     (`User: hadoop is not allowed to impersonate hadoop`, seen on `MSCK REPAIR`). Hive therefore runs as the
     plain OS user **`hive`**: it reads `/data` (775) and owns `/user/hive` and the scratch root `/tmp/hive`
     (`make hdfs-init`). If HiveServer2 is unhealthy with `Permission denied: user=hive … /tmp/hive/…`, run
     `make hdfs-init` again (it re-owns `/tmp/hive`); HiveServer2 recovers on its own within a minute.
- `make beeline` prints SLF4J/log4j start-up warnings before the result; they are harmless (the image turns on
  log4j's debug output; it cannot be switched off from outside). `make hive-ddl` filters them.

**Phase 6 prerequisites (once; task 6.1, ADR-0013).**
- Images: `apache/airflow:3.4.1-python3.12`, `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu` and
  `eclipse-temurin:17.0.21.1_2-jdk` are already local (no pull). Building `adsb/airflow:3.4.1` downloads Airflow's
  constraints file and ≈ 30 MB of provider wheels (spark, hive) from PyPI.
- Portable Python 3.12 for the Hadoop image (31 MB), downloaded by hand from the repo root in PowerShell:
  `curl.exe -L -o "infra\docker\hadoop\dist\cpython-3.12.16+20261215-x86_64-unknown-linux-gnu-install_only_stripped.tar.gz" "https://github.com/astral-sh/python-build-standalone/releases/download/20261215/cpython-3.12.16%2B20261215-x86_64-unknown-linux-gnu-install_only_stripped.tar.gz"`
  (create `infra\docker\hadoop\dist\` first; the Dockerfile checks the SHA-256).
- New `.env` variables: `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY`, `AIRFLOW_JWT_SECRET` (required; secrets via
  `openssl rand -hex 32`), optional `AIRFLOW_HOST_PORT`, `AIRFLOW_*_MEM_LIMIT`, `SPARK_CLIENT_MEM_LIMIT`. Compose
  refuses to start **any** profile until the three required ones exist.
- Rebuilding `adsb/hadoop` recreates the four Hadoop containers, which stops every YARN application. Order:
  `make stop-archive` (and `make stop-realtime` if job 1 runs) → `make down` → `make build` →
  `make up PROFILE=batch` → `make hdfs-init` (adds `/spark/jars`) → `make spark-init` →
  `make submit-archive FROM=<savepoint>`.
- Task 6.2a adds read-only mounts (archive into the NodeManager, `ingestion/` into Airflow and `spark-client`). The
  NodeManager must be recreated once: `make stop-archive` → `make up PROFILE=batch` → `make submit-archive FROM=<savepoint>`.
- Airflow runs on the existing Postgres database `airflow` (created in Phase 1); the api-server migrates its schema
  on every start (`_AIRFLOW_DB_MIGRATE`, idempotent). DAGs start **paused**.

## 4. Health checks

### 4.1 Web UIs (Windows browser or WSL)
| UI | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| HDFS DataNode | http://localhost:9864 |
| YARN ResourceManager (Flink/Spark apps) | http://localhost:8088 |
| YARN NodeManager | http://localhost:8042 |
| InfluxDB (UI + API; log in as `INFLUXDB_ADMIN_USER`) | http://localhost:8086 |
| **Grafana** (log in as `GRAFANA_ADMIN_USER`; home = Live airspace; kiosk view: `/d/live-airspace?kiosk`) | http://localhost:3000 |
| HBase Master (region servers, tables, regions) | http://localhost:16010 |
| HBase RegionServer | http://localhost:16030 |
| HBase REST API (read-only; `/version/cluster`) | http://localhost:8080 |
| **Airflow** (user `admin`, password `AIRFLOW_ADMIN_PASSWORD`; batch profile) | http://localhost:8081 |
| Flink UI of job 1 (via the YARN proxy; link printed by `make submit-realtime` / `status-realtime`) | http://localhost:8088/proxy/&lt;application id&gt;/ |
| **Prometheus** (monitoring profile; Status → Targets shows every scrape) | http://localhost:9090 |
| Kafka (host tools) | `localhost:29092` |
| Postgres (host tools) | `localhost:15432` |

### 4.2 Manual checks
```bash
C="docker compose --env-file .env -f infra/docker-compose.yml"
$C exec namenode hdfs dfsadmin -report            # "Live datanodes (1)"
$C exec namenode hdfs dfs -ls -R /data            # data lake zones
$C exec resourcemanager yarn node -list           # 1 node, RUNNING
$C exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
$C exec postgres psql -U postgres -l              # metastore + airflow databases
echo "status 'simple'" | $C exec -T hbase-master hbase shell -n   # "1 live servers", "0 dead servers"
curl -s -H 'Accept: application/json' http://localhost:8080/version/cluster   # {"Version":"2.6.7-hadoop3"}
$C exec influxdb influx bucket list               # adsb_live 168h, adsb_daily infinite
```

How each container decides it is "healthy" (compose healthchecks):
| Service | Healthy when |
|---|---|
| namenode | JMX answers and `Safemode` is empty (HDFS is writable) |
| datanode | JMX answers with a `ClusterId` (registered with the NameNode) |
| resourcemanager | REST `cluster/info` state is `STARTED` |
| nodemanager | REST `node/info` reports `nodeHealthy: true` |
| zookeeper | four-letter command `ruok` answers `imok` |
| kafka | `kafka-broker-api-versions.sh` connects |
| postgres | `pg_isready` |
| influxdb | `influx ping` (HTTP `/health`) |
| airflow-apiserver | `/api/v2/monitor/health` answers (DB migrated, API up) |
| airflow-scheduler | scheduler health server `:8974/health` |
| airflow-dag-processor | `airflow jobs check --job-type DagProcessorJob` finds its recent heartbeat |

### 4.2a Metrics (Prometheus, task 7.1)
`make up PROFILE=monitoring` adds Prometheus, kafka-exporter and node-exporter (statsd-exporter
already runs with the batch profile). `make status-monitoring` lists every scrape target: `up`, `DOWN` (its
service runs but cannot be scraped: a problem, exit 1) or `- (not running)` (its profile is not up).

| Job | Where the numbers come from | Typical use |
|---|---|---|
| `kafka` | kafka-exporter → `kafka_consumergroup_lag{consumergroup,topic}`, `kafka_topic_partition_current_offset` | lag of `realtime-metrics` / `hdfs-archiver`, events/s in |
| `flink` | Flink Prometheus reporter, ports 9250-9259 inside `nodemanager` (4 answer with both jobs) | checkpoints, restarts, records in/out, job counters |
| `hadoop` | built-in `/prom` of NameNode, DataNode, RM, NM | HDFS capacity, YARN memory |
| `hbase`, `zookeeper`, `influxdb`, `grafana` | built-in endpoints | service health |
| `airflow` | Airflow statsd → statsd-exporter (`statsd-mapping.yml`) | `airflow_ti_finish_total{dag_id,task_id,state}`, `airflow_dagrun_duration_seconds` |
| `ingestion` | replayer :9101 / poller :9102, only while `make replay` / `make poll` run | events written, API budget left |
| `node` | the WSL 2 VM that runs Docker | memory/CPU/disk of the whole stack. Per container: `docker stats --no-stream` (cAdvisor was tried in 7.2 and removed: on Docker Desktop it cannot reach Docker's containerd socket, so it sees no containers) |

Changing settings: `prometheus.yml` → `make up PROFILE=monitoring` recreates nothing for a file change, so
`curl -X POST http://localhost:9090/-/reload`. Flink reporter settings (`infra/config/flink/config.yaml`) only
reach a job when it is submitted: stop it with a savepoint and submit it again. `core-site.xml` changes need the
four Hadoop daemons recreated, which kills running YARN jobs: stop both Flink jobs with a savepoint first.

### 4.2b Alerts (Grafana, task 7.3)
Rules, contact point and policy are files in `dashboards/provisioning/alerting/`, loaded when Grafana starts
(after editing: `docker compose … up -d --force-recreate grafana`; log line `finished to provision alerting`).
List and state: http://localhost:3000/alerting/list (folder ADS-B). Slack: set `SLACK_WEBHOOK_URL` in `.env`;
without it the alerts still fire in Grafana and only the Slack post fails (placeholder URL).

| Alert | Severity | Fires when | First thing to check |
|---|---|---|---|
| Emergency squawk | critical | a `critical` row (squawk 7500/7600/7700) in InfluxDB `alerts`, last 2 min; one alert per aircraft | Live airspace, search the hex |
| No events for 3 min | warning | nothing written to `adsb.positions.raw` for 3 min (also if kafka-exporter vanishes) | `make status`, `make logs SERVICE=flume`; **normal while no replay runs** |
| Kafka consumer lag above 10,000 | warning | a group's lag stayed > 10,000 for 6 min (never dropped at a checkpoint) | `make status-realtime` / `status-archive` |
| DLQ share above 5 % | warning | > 5 % of events invalid, for 5 min | read a few DLQ messages (error reason) |
| Flink checkpoints failing | critical | ≥ 3 failed checkpoints of one job in 30 min | HDFS health, Flink UI checkpoints tab |
| Airflow DAG run failed | critical | a failed run of a batch DAG in the last hour | Airflow UI, red task log, RUNBOOK §7 |

### 4.3 Memory budget (16 GB)
Limits come from `.env`. "Idle" was measured with `docker stats --no-stream` on 2026-12-15, right after
`make up PROFILE=core` + `make smoke-core` (no jobs running).

| Service | Container limit | Java heap | Idle use |
|---|---|---|---|
| namenode | 1 GiB | 512 MB | 179 MiB |
| datanode | 768 MiB | 384 MB | 172 MiB |
| resourcemanager | 1 GiB | 512 MB | 245 MiB |
| nodemanager (daemon + job pool) | 6.5 GiB | 384 MB | 264 MiB |
| zookeeper | 384 MiB | 256 MB | 47 MiB |
| kafka | 1 GiB | 512 MB | 411 MiB |
| postgres | 512 MiB | – | 21 MiB |
| **core total** | **11.1 GiB max** | | **≈ 1.3 GiB idle** |
| flume (realtime + batch) | 384 MiB | 192 MB | 152 MiB after a ×10 replay |
| replayer / poller (one-off) | 256 MiB | – | small (streams hour files) |
| replay-prepare (one-off) | 3 GiB | – | ≈ 300 MiB with 6 workers (2026-12-13) |
| grafana (realtime + batch) | 512 MiB | – | 335 MiB with Live airspace open, refresh 10 s (2026-12-16); 384 MiB was too tight at start-up |
| flink-client (one-off submit) | 1 GiB | – | only while `make submit-/stop-/status-realtime` runs |
| **Flink job 1 on YARN** (inside nodemanager) | 2.5 GiB of the pool: JobManager 1 GiB + 1 TaskManager 1.5 GiB (2 slots) | JM heap 448 MiB | nodemanager 1.64 GiB in use with the job running (2026-12-16) |
| **Flink job 2 on YARN** (inside nodemanager) | 1.75 GiB of the pool: JobManager 768 MiB + 1 TaskManager 1 GiB (1 slot, no managed memory) | – | nodemanager 1.51 GiB in use with job 2 alone (job 1 stopped, 2026-12-16) |
| hive-metastore (batch) | 768 MiB | 512 MB | 260 MiB idle (2026-12-16) |
| hiveserver2 (batch) | 1.5 GiB | 1 GB (also runs the queries, Tez local) | 403 MiB idle; 1.01 GiB after counting 381 k rows over 6 partitions (2026-12-16) |
| airflow-apiserver (batch) | 768 MiB | – | 245 MiB (2026-12-16, after `airflow-check`) |
| airflow-scheduler (batch; + task subprocesses; `spark-submit` exits after submitting, ADR-0013) | 1.25 GiB | – | 446 MiB (2026-12-16) |
| airflow-dag-processor (batch) | 640 MiB | – | 290 MiB (2026-12-16) |
| spark-client (one-off `make spark-*`) | 1 GiB | – | only while a `make spark-*` command runs |
| **Spark job on YARN** (inside nodemanager) | ≈ 3.8 GiB of the pool: driver 768 MiB + 2 executors × 768 MiB, each + 384 MiB overhead (`spark-defaults.conf`) | – | SparkPi and the smoke job ran fine (2026-12-16); real jobs are measured in 6.2 |
| influxdb (realtime + batch) | 768 MiB | – (Go: `GOMEMLIMIT` 600 MiB, write cache 256 MiB) | 77 MiB empty (2026-12-15) |
| hbase-master (realtime) | 512 MiB | 320 MB | 230 MiB, no tables yet (2026-12-16) |
| hbase-regionserver (realtime) | 1 GiB | 640 MB | 280 MiB, no tables yet (2026-12-16) |
| hbase-rest (realtime) | 320 MiB | 160 MB | 185 MiB (2026-12-16) |

How to read it:
- **Daemons:** ≈ 5.1 GiB of limits. **YARN job pool:** 6 GiB (`YARN_NM_MEMORY_MB=6144`), used only while
  Flink/Spark jobs run (Flink job 1 = 2.5 GB, Flink job 2 = 1.75 GB, one Spark job ≈ 3.8 GB: Spark fits next to
  job 2 but not next to both Flink jobs, ADR-0013).
- Worst case for core with all jobs running ≈ 11 GiB, leaving ≈ 4.5 GiB of the 15.6 GiB Docker VM for the
  realtime/batch/monitoring services (InfluxDB, Grafana, Flume, HBase, Hive, Airflow, Prometheus).
  Realtime profile on top of core (Phase 4): Flume + InfluxDB + Grafana + HBase ≈ 3.5 GiB of limits,
  ≈ 1.3 GiB in use (2026-12-16). That is tight: each later phase re-checks this table, and Airflow + Hive are expected to run only for
  the nightly batch.
- Startup: `make up PROFILE=core` reaches 7/7 healthy in ≈ 30 s (warm images).

## 5. Failure drills

Phase 8.1 covers the six failures in `docs/ARCHITECTURE.md` §5. Earlier evidence is kept
below; the new procedures start at §5.6. A procedure is **pending** until the owner runs it
and records the key output. Do one drill at a time, with `SOURCE_MODE=replay`, no live API
calls, no volume deletion, and no official archive download.

### 5.1 Flume restart and kill during a replay (Phase 2, 2026-12-15)

1. `make up PROFILE=realtime`, `make topics` (empty `adsb.positions.raw`).
2. `make replay DATE=2026-12-13 SPEED=10 START=08:00 DURATION=300 SCENARIO=demo DETACH=1`.
3. After 2 min: `docker compose … restart flume`; after 3 min: `docker compose … kill -s KILL flume`, then `start flume`.
4. When the replay has finished: `make ingest-check`.

Result: `Spool: 31483 lines` · `Kafka: 31483 messages` · `Difference: 0 (0.000 %)`; consumer shows records keyed
by hex. Why it holds: Taildir resumes from its position file, the File channel keeps accepted events on disk,
and the idempotent Kafka producer avoids duplicates on retries.

### 5.2 Flink job 1: stop/resume with a savepoint, and a crash (Phase 3, 2026-12-16)

Run with job 1 on YARN after a ×10 demo replay (state: dedupe ids, per-aircraft alert state, windows).

| Drill | Commands | Result |
|---|---|---|
| Planned stop + resume | `make stop-realtime` → `make submit-realtime FROM=<savepoint path>` | `Savepoint completed. Path: hdfs://namenode:8020/flink/savepoints/savepoint-c028cf-…`; new app RUNNING, JobManager log `Restoring job … from Savepoint 13` |
| Crash (whole application killed) | `yarn application -kill <app>` (in `resourcemanager`), then `make submit-realtime FROM=hdfs://namenode:8020/flink/checkpoints/<job-id>/chk-<n>` (newest `chk-*`: `hdfs dfs -ls -t /flink/checkpoints/<job-id>`) | Checkpoint `chk-15` was **retained** after the kill (`RETAIN_ON_CANCELLATION`); new app RUNNING, `Restoring job … from Savepoint 15`, checkpoints continue at `chk-16` |
| Upgrade with a state change | Code change (`AircraftState` field replaced), `make stop-realtime`, `make submit-realtime FROM=<savepoint>` | Restored (Flink POJO schema evolution); alerts correct afterwards |

Notes:
- After a crash, restart **from the newest retained checkpoint**, not from nothing: without `FROM`, the job
  resumes from the Kafka offsets committed by its last checkpoint but with empty state (dedupe ids, alert state).
- A TaskManager failure inside a surviving JobManager uses Flink's restart strategy to restore tasks
  from the last completed checkpoint (`restart-strategy.type: exponential-delay`). A JobManager or
  whole-NodeManager failure requires manual restore: `yarn.application-attempts: 1` prevents a fresh
  YARN attempt from silently running with empty state. Restore each job with its own `FROM` path and
  verify the restored checkpoint ID, new checkpoints and outputs. This is a single-node, non-HA setup.
- The one-attempt setting applies to newly submitted applications. Existing applications retain their
  submission settings; adopt it during a planned savepoint stop/resubmit, not by rebuilding Hadoop.
- Logs of a finished application: `docker compose … exec resourcemanager yarn logs -applicationId <app>`
  (aggregated to `/app-logs`); of a running one: the Flink UI (`http://localhost:8088/proxy/<app>/`).

### 5.3 Flink job 1 → HBase: restart without duplicate flights (Phase 4, 2026-12-16)

| Step | Commands | Result |
|---|---|---|
| Resume a Phase 3 savepoint with the new operators | `make submit-realtime FROM=hdfs://namenode:8020/flink/savepoints/savepoint-a5d31f-…` | RUNNING; `aircraft-state` and `hbase` start with empty state (new uids), the rest is restored |
| Replay while HBase fills | `make replay DATE=2026-12-13 SPEED=10 SCENARIO=demo START=08:00 DETACH=1` | after ~2 min: 180 `aircraft` rows, 138 `flights` rows |
| Planned stop + resume during the replay | `make stop-realtime` → wait 60 s → `make submit-realtime FROM=<savepoint>` | 330 flight rows of 330 aircraft, **0 duplicates** (no two flights of one aircraft closer than 20 min) |

Duplicate check (one line): `echo "scan 'adsb:flights', {COLUMNS => ['f:start_ts','f:end_ts']}" | make hbase-shell`,
then compare `start_ts` of consecutive flights of each hex with the previous `end_ts` (must differ by > 20 min).
Freshness: 129 aircraft rows updated in the last 60 s, newest 7.9 s old (10 s throttle + 1 s flush).
Flights close 20 min (event time) after their last report, so on a fresh replay the first `closed` rows appear
after ~21 real minutes (ADR-0009): at +25 min, 74 of 602 flights were closed and 5 aircraft had a second flight,
still 0 duplicates.
Seen once: after resuming a Phase 3 savepoint, pending "signal lost" timers of the earlier run fire, so a few
aircraft rows hold only alert counters (`c:*`) from before the replay. Correct, and expected after a restore.

### 5.4 Flink job 2: NodeManager killed while writing (Phase 5 acceptance, 2026-12-16)

Only one NodeManager runs both containers of job 2 (JobManager + TaskManager), so killing it stops the whole job.
Without Flink HA, recovery = resume from the newest retained checkpoint (owner's decision, Phase 5).

| Step | Commands | Result |
|---|---|---|
| Load | `make replay DATE=2026-12-13 SPEED=10 START=10:00 DURATION=900 DETACH=1` (14:51 UTC) | ×10 replay into Kafka for 15 min |
| Kill | 2 min after checkpoint `chk-16` (14:56): `docker kill adsb-nodemanager-1` (14:58) | one hidden `.part-…inprogress…` file open; YARN still shows the app RUNNING (a lost node is noticed only after ~10 min) |
| Stop YARN's own retry (historical drill) | `docker compose … exec resourcemanager yarn application -kill <app>` **before** the NodeManager is back | This drill used the former two-attempt setting. New submissions now use one attempt, preventing an empty-state replacement. Kill any still-active old application before manual restore; applications submitted with the old setting can still retry. |
| Restart | `docker compose … start nodemanager` (healthy in < 1 min), then `make submit-archive FROM=hdfs://namenode:8020/flink/checkpoints/<old job id>/chk-16` (newest `chk-*`: `hdfs dfs -ls -t /flink/checkpoints/<job id>`) | new app `_0006` RUNNING, REST `checkpoints.latest.restored.id = 16`; it catches up on the records Kafka received meanwhile |
| Check | after the replay and one more checkpoint: `make hive-partitions`, then counts in beeline vs `kafka-get-offsets.sh` | **Hive 468,302 + 43 invalid = 468,345 = Kafka**; distinct `(kafka_partition, kafka_offset)` = 468,302 → no record lost, none twice |
| Clean up | `make archive-orphans`, then `make archive-orphans APPLY=1` | 1 orphan: the file opened after `chk-16` by the dead run. Its records were re-read from Kafka after the restore, so it is not needed. Afterwards `make status-archive` → `in-progress files older than 10 min: 0`. Note: ~20 min after the kill the NameNode closes the abandoned file (lease recovery) and its time changes to then; a first version of the rule ("older than the job's start") missed it for that reason |

Why no duplicates: the checkpoint holds the Kafka offsets *and* the list of files it covers, together. Restoring
from it rewinds the reading position to exactly the data in the committed files. Everything after that is read
again into new files; the half-written file of the dead run stays hidden and is never committed.

### 5.5 Laptop power loss (Phase 6, 2026-12-17)
- What happened: power lost at ~02:00 UTC while job 2 ran (backfill had finished). After boot: all 15 services
  healthy, HDFS safe mode off, YARN had forgotten job 2, Airflow ran the 03:00 schedule normally.
- **Trap:** Docker Desktop restarted the containers before the `D:` drive was shared into WSL, so every **bind
  mount came up empty** (Grafana: no dashboards, no datasource, home dashboard error 500; Hadoop/Kafka:
  empty `/opt/adsb/conf` and `/opt/adsb/scripts`; NodeManager: empty `/data/archive`). Running daemons were
  fine (their config had been copied at an earlier start), but Grafana and anything reading those folders
  later were not. Find them: `docker inspect` each container's bind mounts and `ls -A` them.
- Fix: recreate the affected containers (`docker compose … up -d --force-recreate <services>`). For the
  Hadoop containers stop job 2 with a savepoint first (`make stop-archive`), recreate, `make submit-archive
  FROM=<savepoint>`.
- Job 2 after a crash: `make submit-archive FROM=hdfs://namenode:8020/flink/checkpoints/<job-id>/chk-<newest>`
  (retained checkpoint); Flink reported `restored: chk-107`, 1 checkpoint 0 failed, `make archive-orphans` 0.

### 5.6 Phase 8.1 acceptance checklist

| Failure | Existing evidence / procedure | Phase 8.1 status |
|---|---|---|
| NodeManager killed | §5.2–5.4; both Flink jobs now share this node | Pending combined-job drill (§5.8) |
| Kafka down 5 min | §5.7 | Procedure ready; owner run pending |
| NameNode down 10 min | §5.9 | Pending; verify the real-time continuity claim |
| InfluxDB data lost | §5.10 | Pending isolated rebuild procedure |
| API request budget exhausted | §5.11 | Pending offline drill and alert gap review |
| Official release late | §5.12 | Pending isolated sensor timeout/recovery drill |

Record UTC start/end, baseline, observed failure, recovery commands, and pass/fail evidence
for each drill. Keep Phase 8.1 unchecked until all six have evidence or an explicitly agreed
change to the requirement. Phase 7 screenshots/ideas/tag remain pending separately.

### 5.7 Kafka down for five minutes (Phase 8.1; NOT YET RUN)

Goal: Flume buffers while Kafka is stopped, then delivers every new spool line; the archiver
commits every new Kafka coordinate exactly once. Existing topic/spool totals may differ
because their retention differs, so compare **deltas**, not `make ingest-check`'s lifetime
difference. Do not reset topics, consumer groups, or Flume state.

Use one PowerShell session at the repository root. No other producer may write during the
measurement. Stop an existing detached replay first (`make replay-stop`, only if running).
Do not run batch compaction on raw live data during the Hive checks. Use the already
prepared 2026-12-13 replay set; if it is missing, stop and report rather than download.

**A. Baseline.** Define helpers (the Compose wrapper checks native-command exit codes):

```powershell
Set-Location D:\Dev\adsb-platform
function dc {
    & docker compose --env-file .env -f infra/docker-compose.yml @args
    if ($LASTEXITCODE -ne 0) { throw "Compose command failed: $args" }
}
$drillTopic = (dc exec -T flume printenv KAFKA_TOPIC_RAW).Trim()
function Get-DrillOffsets {
    $rows = dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $drillTopic --time latest
    $offsets = @{}
    foreach ($row in $rows) {
        if ($row -match '^([^:]+):(\d+):(\d+)$') { $offsets[[int]$Matches[2]] = [long]$Matches[3] }
    }
    if ($offsets.Count -ne 6) { throw 'Expected six raw-topic partitions; inspect the output.' }
    return $offsets
}
function Get-FlumeDrillSnapshot {
    param([string]$Mode)
    & wsl.exe --cd /mnt/d/Dev/adsb-platform -- bash infra/scripts/flume-drill-snapshot.sh $Mode
    if ($LASTEXITCODE -ne 0) { throw "WSL Flume helper failed: $Mode" }
}
function Get-DrillSpool {
    $lines = Get-FlumeDrillSnapshot spool
    return [long]($lines | Select-Object -Last 1)
}
function Get-DrillFlume {
    $response = Get-FlumeDrillSnapshot metrics
    $json = @($response | Where-Object { $_.TrimStart().StartsWith('{') }) -join "`n"
    if (-not $json) { throw 'No JSON body from Flume /metrics.' }
    $metrics = $json | ConvertFrom-Json -ErrorAction Stop
    if ($null -eq $metrics.'SOURCE.spool'.EventAcceptedCount -or
        $null -eq $metrics.'CHANNEL.disk'.ChannelSize -or
        $null -eq $metrics.'SINK.kafka'.EventDrainSuccessCount) {
        throw 'Expected Flume counters missing; inspect /metrics before continuing.'
    }
    [pscustomobject]@{
        Accepted = [long]$metrics.'SOURCE.spool'.EventAcceptedCount
        Channel = [long]$metrics.'CHANNEL.disk'.ChannelSize
        Sent = [long]$metrics.'SINK.kafka'.EventDrainSuccessCount
    }
}
dc ps
make status-realtime
make status-archive
```

Both jobs must be RUNNING and have completed checkpoints. Paste those lines before proceeding.
`Get-FlumeDrillSnapshot` runs a checked-in Bash helper through WSL. Windows PowerShell can
strip quotes in native `bash -c` arguments and add CRLF when piping scripts to Bash; earlier
attempts returned `GET` and `ambiguous redirect`. The WSL helper avoids both paths.
Parsing failure invalidates the baseline; it does not prove the Flume channel is nonempty.
Warm up with a short replay so first-write spool retention cleanup happens **before** the baseline:

```powershell
make replay DATE=2026-12-13 SPEED=10 START=08:00 DURATION=5
if ($LASTEXITCODE -ne 0) { throw 'Warm-up replay failed.' }
Get-DrillFlume
```

With the replay finished, repeat `Get-DrillFlume` until Channel is 0 and Accepted/Sent stop
changing. Inspect metrics if any fields are missing; do not treat missing fields as zeros.
Then capture the baseline:

```powershell
$drillSpoolBefore = Get-DrillSpool
$drillFilesBefore = @(Get-FlumeDrillSnapshot files)
$drillOffsetsBefore = Get-DrillOffsets
$drillFlumeBefore = Get-DrillFlume
if ($drillFlumeBefore.Channel -ne 0) { throw 'Drain Flume before starting.' }
"Baseline spool=$drillSpoolBefore channel=$($drillFlumeBefore.Channel)"
$drillOffsetsBefore.GetEnumerator() | Sort-Object Key | Format-Table
```

**B. Failure.** Stop only Kafka, run the prepared replay for six minutes, and observe buffering.
`finally` starts Kafka even if the observation fails or the wait is interrupted. The five-minute
clock starts after Compose confirms Kafka stopped. Keep this PowerShell window open.

```powershell
try {
    dc stop kafka
    $drillOutageStart = [DateTime]::UtcNow
    "Kafka stopped UTC: $($drillOutageStart.ToString('o'))"
    make replay DATE=2026-12-13 SPEED=10 START=08:00 DURATION=360 DETACH=1
    if ($LASTEXITCODE -ne 0) { throw 'Replay failed to start.' }
    Start-Sleep -Seconds 60
    Get-DrillFlume
    dc ps kafka
    $drillSecondsLeft = [Math]::Ceiling((($drillOutageStart.AddMinutes(5)) - [DateTime]::UtcNow).TotalSeconds)
    if ($drillSecondsLeft -gt 0) { Start-Sleep -Seconds $drillSecondsLeft }
    Get-DrillFlume
} finally {
    dc start kafka
    "Kafka start requested UTC: $([DateTime]::UtcNow.ToString('o'))"
}
```

Expect Channel > 0 and Accepted increasing while Sent is stalled (an in-flight batch can
finish at the boundary). The no-events alert may fire; Slack delivery still intentionally
fails with the placeholder URL. If recovery needs manual intervention, first use `dc start kafka`.

**C. Recovery.** After the six-minute replay ends, wait for Kafka healthy, Flume Channel 0,
stable Accepted/Sent, both jobs RUNNING, and a new completed archive checkpoint **after**
catch-up. Repeat these commands as needed; Kafka being started alone is not recovery:

```powershell
dc ps kafka
docker ps --filter name=adsb-replayer --format '{{.Names}}'
Get-DrillFlume
make status-realtime
make status-archive
make status-monitoring
```

No running `adsb-replayer` means the detached replay ended (its container is auto-removed).
Do not start another producer before taking the final measurements:

```powershell
$drillSpoolAfter = Get-DrillSpool
$drillFilesAfter = @(Get-FlumeDrillSnapshot files)
if (@($drillFilesBefore | Where-Object { $_ -notin $drillFilesAfter }).Count) {
    throw 'Spool retention removed baseline files; spool delta is invalid.'
}
$drillOffsetsAfter = Get-DrillOffsets
$drillExpected = [long]0
$drillPredicates = foreach ($partition in ($drillOffsetsBefore.Keys | Sort-Object)) {
    $lo = $drillOffsetsBefore[$partition]
    $hi = $drillOffsetsAfter[$partition]
    if ($hi -lt $lo) { throw 'Kafka offsets went backwards.' }
    $drillExpected += $hi - $lo
    "(kafka_partition = $partition AND kafka_offset >= $lo AND kafka_offset < $hi)"
}
$drillSpoolDelta = $drillSpoolAfter - $drillSpoolBefore
"Spool delta=$drillSpoolDelta Kafka delta=$drillExpected"
Get-DrillFlume
if ($drillExpected -le 0 -or $drillSpoolDelta -ne $drillExpected) {
    throw 'Spool/Kafka mismatch: keep the evidence and investigate before claiming a pass.'
}
make hive-partitions
if ($LASTEXITCODE -ne 0) { throw 'Partition registration failed.' }
$drillWhere = $drillPredicates -join ' OR '
$drillSql = "WITH drill_rows AS (SELECT kafka_partition, kafka_offset FROM adsb.raw_live_positions WHERE $drillWhere UNION ALL SELECT kafka_partition, kafka_offset FROM adsb.raw_live_invalid WHERE $drillWhere) SELECT COUNT(*) AS archived_rows, COUNT(DISTINCT kafka_partition, kafka_offset) AS unique_coordinates FROM drill_rows"
dc exec -T hiveserver2 beeline -u jdbc:hive2://localhost:10000/default -n hadoop --silent=true --showWarnings=false -e $drillSql
```

Pass: positive spool delta = Kafka delta = `archived_rows` = `unique_coordinates`, Channel 0,
both jobs RUNNING with successful checkpoints after catch-up, monitoring targets up. The SQL
checks only this drill's Kafka offset ranges, including invalid records; it may scan historical
partitions. A short archive count before the next checkpoint is not a pass: wait for the
checkpoint and repeat registration/query. A larger count or persistent mismatch needs investigation.
Flume's file channel provides at-least-once delivery across failures; producer idempotence
does not by itself prove end-to-end exactly-once delivery. Keep the measured result.

Evidence pending: UTC outage duration; buffered Channel values; spool/Kafka deltas; both Hive
counts; recovered job/checkpoint and monitoring lines. Stop after a second failed recovery attempt
and discuss the cause/options. Leave services running after a successful drill.

### 5.8 NodeManager failure with both jobs (pending)

1. Start replay; record both YARN application IDs, Flink job IDs, and newest **completed**
   checkpoint paths while HDFS is healthy. Capture Kafka offset boundaries and sink baselines.
2. Kill the NodeManager; ensure **both** old YARN applications are terminal before submitting
   replacements, following §5.4. New submissions use one YARN attempt; kill any still-active old
   applications, especially those submitted with the former two-attempt setting. This node hosts
   both JobManagers as well as both TaskManagers, so TaskManager-only recovery is not expected here.
3. Start the node, wait for healthy, restore each job with its own `FROM=<checkpoint>`.
   Verify the restored checkpoint IDs in the Flink REST API, new checkpoints, and catch-up.
4. Compare archive rows/unique Kafka coordinates within the measured offset ranges (§5.7),
   and verify InfluxDB/HBase state and duplicate-flight checks (§5.3). List archive orphans;
   review them before any cleanup. Record separate evidence for both sinks/jobs.

Exact commands and baseline queries will be prepared after the Kafka drill; earlier §5.4
evidence proves job 2 recovery only, not this combined-job run.

### 5.9 NameNode unavailable for ten minutes (pending)

1. Record both jobs' checkpoint paths, current Kafka offsets, and InfluxDB newest point time.
2. During replay, stop only `namenode` for ten minutes, then start it in a `finally` recovery
   block. Observe checkpoints, Kafka lag, HBase writes, and InfluxDB freshness throughout.
3. Wait for HDFS healthy/out of safe mode; restore jobs from retained checkpoints if needed.
   Verify new checkpoints and archive completeness using the measured Kafka coordinates.
4. Record whether real-time data continued arriving. Architecture §5 expects continuity,
   but job 1 also writes HBase (whose storage is HDFS); backpressure may break that claim.
   If it does, report the evidence and propose a fix or architecture correction for approval.

Do not claim that a Grafana page still loading proves fresh data. Exact commands are pending.

### 5.10 InfluxDB data loss / rebuild (pending isolated procedure)

Use a disposable bucket with the same schema, then delete only that bucket's test data and
rebuild from retained Kafka or HDFS. Before executing, identify a supported rebuild path,
bucket routing, credentials scope, and a bounded source range. Compare measurement/series
counts, timestamps, and representative values before loss and after rebuild; verify normal
`adsb_live`/`adsb_daily` writes continue. A disposable bucket proves the rebuild mechanism;
document the additional routing steps required to recover the real bucket.

No live-bucket deletion is authorized by these instructions. There is no verified live-metrics
backfill command documented yet; implement/validate the missing path before calling this passed.

### 5.11 API budget exhausted (pending offline procedure)

Run the poller against a local fake HTTP endpoint with an isolated budget file and limit 5;
make no request to adsb.lol and keep the normal source in replay mode. Prove five attempts,
no sixth HTTP request, persisted exhaustion after restart, wait until reset, and resumed
requests after a simulated clock advance. Existing offline tests in
`tests/unit/ingestion/test_budget.py` and `test_poller.py` cover parts of this behavior.

Also inspect `adsb_poller_budget_remaining` and alert behavior. The six provisioned Grafana
rules have no dedicated quota rule; the no-events rule only detects lack of topic traffic
(and replay can mask it). Record the gap and agree the intended alert before marking passed.

### 5.12 Official release late (pending isolated procedure)

With archive downloads off, point an isolated sensor run at a missing local date. Verify
`release_ready` returns false, the sensor reschedules, and a shortened **test-only** timeout
fails with the failure callback/alert. Keep production timeout 12 h and retries 0 unchanged.
Verify DAG failure visibility separately: task failure alone is not proof of the Grafana
failed-DAG rule. Slack delivery remains unverified while the webhook is empty.

Then supply the missing fixture release and clear/re-run the failed sensor; demonstrate
downstream readiness/idempotent re-run without downloading a real archive or running an
unbounded backfill. Airflow catchup schedules missed intervals; it does not automatically
retry a failed historical DAG run when a release arrives. Test that recovery explicitly and
seek approval for any correction to Architecture §5's catchup claim. Exact commands pending.

### Dashboards (Grafana)
- Provisioned from files on every start: datasource `InfluxDB adsb` (uid `influxdb-adsb`, Flux, read-only token)
  from `dashboards/provisioning/datasources/`, dashboards from `dashboards/json/` into folder **ADS-B**.
  Edit the JSON, not the UI (UI saves are disabled); Grafana reloads changed files within 30 s.
- Check from the command line: `curl -su admin:<password> http://localhost:3000/api/datasources/uid/influxdb-adsb/health`
  → `datasource is working. 2 buckets found`.
- Empty panels in a browser tab that is in the background are normal: Grafana draws only visible panels.
- "Aircraft now", "Military now" and the altitude-band chart come from 1 min windows and lag the map by up to
  ~75 s (ADR-0008); the map, alerts and movements do not wait for windows.
- **Trends** (`/d/trends`, task 6.6): daily KPIs from `adsb_daily` / `daily_kpis`, one point per UTC day at
  00:00 UTC (shown 02:00 Cairo). Filled by `publish_kpis` in the nightly DAG; a day appears after its run. Stat
  tiles show the latest day in the range; top lists and busiest airports are sums over the range. Empty
  dashboard = no published day in the range (widen it, or `make spark-submit JOB=batch/jobs/publish_kpis.py
  ARGS="--dt …"`). `make test-dashboards` checks every JSON file (and that Trends asks only for metrics
  `daily_kpis` writes).
- Style rules (task 7.4, checked by `make test-dashboards`): every dashboard links to the other two, Cairo time,
  dark theme, ODbL footer, every panel has a unit and a description, one color per meaning everywhere —
  emergency `#F2495C` red, military `#FF9830` orange, departures `#73BF69` green, arrivals `#B877D9` purple,
  positions `#4FC4CF` teal, aircraft `#5794F2` blue, flights `#8AB8FF` light blue (Pipeline health: events blue,
  valid green, DLQ red, lag orange, job 2 purple). Screenshots for the README: `docs/img/<dashboard uid>.png`.
- **Pipeline health** (`/d/pipeline-health`, task 7.2): Prometheus datasource `Prometheus adsb` (uid
  `prometheus-adsb`), so it needs the monitoring profile. Rows: tiles (events in, lag per Flink group, DLQ share,
  Flink restarts, HDFS used) → Kafka events per topic and lag per group → job 1 valid/DLQ/duplicates/alerts and
  checkpoint duration → checkpoint size, failed checkpoints/restarts, TaskManager heap → Airflow tasks, DAG run
  duration, scheduler → Docker VM memory, HDFS capacity, API budget. Airflow panels stay empty until a DAG runs
  with the monitoring profile up; API budget only in live mode. Lag of `hdfs-archiver` rises for up to 5 min
  during a replay and drops at each checkpoint (it commits offsets on checkpoint): that is normal.

### Movement point identity upgrade

The movement sink now adds `aircraft_hex` as a tag while retaining the existing `hex` field.
This prevents two aircraft moving at one airport in the same millisecond from overwriting each
other. Grafana's existing `count` sum queries remain compatible with the new points.

Apply the change during a planned upgrade: stop the replay if running, `make stop-realtime`, save
the printed savepoint path, then `make submit-realtime FROM=<that path>` (this rebuilds the job jar).
The new submission also adopts `yarn.application-attempts: 1`. Do not rebuild or recreate Hadoop
just to apply this change. Resume the producer and check the job state and completed checkpoints.

Earlier points without the tag cannot recover movements that already overwrote one another.
Restoring an older, pre-upgrade checkpoint can re-emit a movement under its new identity alongside
the legacy point; counts across that overlap can be duplicated. Prefer the final upgrade savepoint
and use a post-upgrade time range for new demonstrations. For auditing only new-format records,
filter Flux with `exists r.aircraft_hex`. Historical repair requires a deliberate replay/rebuild of
the affected interval; this upgrade does not delete or rewrite existing InfluxDB data.

## 7. Nightly batch (Airflow, task 6.4)

DAGs start **paused** (`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION`). `adsb_daily` has `catchup=True` from
`ADSB_DAILY_START`: unpausing it schedules **one run per day since then**, each waiting up to 12 h for its release
(one run at a time). Put the days in `data/archive/` first (or set the start), then unpause.

| Setting (`.env`) | Default | Meaning |
|---|---|---|
| `ADSB_ARCHIVE_DOWNLOAD` | `off` | `off`: wait for files you put in `data/archive/<day>-<instance>/`. `on`: download from GitHub (~3.2 GB per day and instance; resumable `.part` files) — also set `ARCHIVE_MOUNT_MODE=rw` and recreate the Airflow containers |
| `ADSB_NIGHTLY` | `on` | `off`: the scheduled 03:00 runs (and catchup runs) skip everything at their first task, `scheduled_run_enabled`; backfill and manual runs work as usual |
| `ADSB_ARCHIVE_KEEP` | `off` | `off`: `cleanup_archive` deletes a release the DAG downloaded once its ingest succeeded (only folders with the `.downloaded` marker; days you put there by hand are kept). `on`: keep the tars |
| `ADSB_DOWNLOAD_MAX_KB_S` | `0` | average download speed cap in KB/s (0 = none); e.g. `150` leaves part of a ~250 KB/s line free. The download refuses to start when less than 2 GB would stay free on disk |
| `ADSB_OFFICIAL_INSTANCES` | `prod-0` | comma list (`prod-0,staging-0,mlatonly-0`); each adds an ingest task and its download |
| `ADSB_REQUIRE_LIVE` | `off` | `on`: wait (≤ 6 h) for all 24 `raw/live` hours of the day before cleaning |
| `ADSB_DAILY_START` | `2026-12-13` | first data day of the schedule |

Day: a run at 03:00 UTC processes the day before; `dag_run.conf {"day": "YYYY-MM-DD"}` picks one. Failures:
retries 3 (5 → 10 → 20 min), then Slack (`SLACK_WEBHOOK_URL`; empty = log only); a run not done 8 h after it was
queued also alerts (Airflow 3 Deadline Alert, the successor of SLAs). A red `run_checks` = a data-quality `error`
check: read why with the beeline query of DATA_CONTRACTS §12, fix, then clear the task. Ingest runs with **one**
executor in the DAG so it fits next to Flink job 2 in the 6 GB YARN pool.

**Backfill (task 6.5).** Downloads are big (~3.3 GB per day, ≈ 3.7 h at 0.25 MB/s): ask before starting one.
1. `.env`: `ADSB_ARCHIVE_DOWNLOAD=on`, `ARCHIVE_MOUNT_MODE=rw`, `ADSB_DAILY_START=<first day>`, optionally
   `ADSB_DOWNLOAD_MAX_KB_S`; then `make up PROFILE=batch` (recreates the Airflow containers).
2. `make backfill FROM=2026-12-13 TO=2026-12-15 DRY=1` lists the runs, without `DRY=1` creates them. **Queued
   runs, backfill ones included, start only while the DAG is unpaused** (Airflow 3.4.1 scheduler): unpause it
   with `make airflow CMD="dags unpause adsb_daily"`, and set `ADSB_NIGHTLY=off` first if the nightly schedule
   must not run meanwhile. Runs go one
   at a time, oldest first; each downloads its day, ingests it, deletes the tars and builds everything else.
   Follow them in the UI (http://localhost:8081, filter run type *backfill*) or with
   `make airflow CMD="dags list-runs adsb_daily"` (Airflow 3.4.1's `backfill` CLI has only `create`); one run's
   tasks: `make airflow CMD="tasks states-for-dag-run adsb_daily backfill__2026-12-14T03:00:00+00:00"`.
3. A day whose download broke resumes from its `.part` files on the task's retry. Days already in HDFS are
   recomputed (idempotent). The 8 h deadline alert is not sent for backfill runs (they are all queued at once).
4. Afterwards set `ADSB_ARCHIVE_DOWNLOAD=off` and `ARCHIVE_MOUNT_MODE=ro` again.
Free a stuck download folder by hand: delete `data/archive/<day>-prod-0/` (only if it has `.downloaded`).

**Stopping a `dags test`.** Ctrl+C stops only `docker compose exec` on your side; the test keeps running in the
scheduler and keeps submitting Spark jobs. Find and stop it:
`docker compose --env-file .env -f infra/docker-compose.yml exec -T airflow-scheduler ps -eo pid,etime,args | grep "dags test"`,
then `… exec -T airflow-scheduler kill <PID>` (a Spark app already on YARN finishes or is killed with
`yarn application -kill`). Task results of a test run: `make airflow CMD="tasks states-for-dag-run adsb_daily <run_id>"`.

**YARN AM limit.** `infra/config/hadoop/capacity-scheduler.xml` lets ApplicationMasters use 50 % of the queue
(the image default 10 % = 768 MB is filled by Flink job 2's JobManager alone, and Spark AMs then wait in
`ACCEPTED` with `Queue's AM resource limit exceeded`). After changing it:
`docker compose … restart resourcemanager nodemanager` (kills running YARN apps: stop job 2 with a savepoint
first), check `curl -s http://localhost:8088/ws/v1/cluster/scheduler | grep -o '"maxAMLimitPercentage":[0-9.]*'`
→ `50.0` for `default`.

