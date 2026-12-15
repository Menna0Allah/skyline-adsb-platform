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
| `make up PROFILE=core` | Builds the Hadoop image if needed, starts the core services, **waits until all are healthy** (max 5 min) |
| `make hdfs-init` | Creates the HDFS directory tree (idempotent; run once after the first `up`) |
| `make topics` | Creates/updates the Kafka topics (idempotent; run once after the first `up`) |
| `make status` | One line per service: state + health; exit code 0 only if all are healthy |
| `make smoke-core` | Phase 1 acceptance checks (HDFS, YARN jobs incl. JDK 17, ZooKeeper, Kafka, Postgres) |
| `make logs SERVICE=kafka` | Follow one service's logs (omit `SERVICE` for all) |
| `make lint-infra` | shellcheck on all scripts + compose file validation |
| `make down` | Stops and removes **containers** of every profile. Data volumes are kept |

**Profiles.** Core services (HDFS, YARN, ZooKeeper, Kafka, Postgres) have no profile, so they always start.
`PROFILE=realtime|batch|monitoring` adds that group on top (Phases 2–7).

**Data.** Everything lives in Docker named volumes (`adsb_namenode`, `adsb_datanode`, `adsb_nodemanager`,
`adsb_zookeeper-data`, `adsb_zookeeper-datalog`, `adsb_kafka-data`, `adsb_postgres-data`) inside Docker's disk
on D:. `make down` keeps them. Deleting them (`docker compose … down -v`) **erases all platform data**:
ask the owner first (CLAUDE.md §5).

**First start.** The NameNode formats HDFS automatically when its volume is empty, and Postgres runs
`infra/scripts/postgres-init.sh` once (creates the `metastore` and `airflow` databases and users). Neither happens
again on later starts.

## 4. Health checks

### 4.1 Web UIs (Windows browser or WSL)
| UI | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| HDFS DataNode | http://localhost:9864 |
| YARN ResourceManager (Flink/Spark apps) | http://localhost:8088 |
| YARN NodeManager | http://localhost:8042 |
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

How to read it:
- **Daemons:** ≈ 5.1 GiB of limits. **YARN job pool:** 6 GiB (`YARN_NM_MEMORY_MB=6144`), used only while
  Flink/Spark jobs run (planned: Flink job 1 ≈ 2.3 GB, Flink job 2 ≈ 1.8 GB, one Spark job ≈ 1.9 GB).
- Worst case for core with all jobs running ≈ 11 GiB, leaving ≈ 4.5 GiB of the 15.6 GiB Docker VM for the
  realtime/batch/monitoring services (InfluxDB, Grafana, Flume, HBase, Hive, Airflow, Prometheus).
  That is tight: each later phase re-checks this table, and Airflow + Hive are expected to run only for
  the nightly batch.
- Startup: `make up PROFILE=core` reaches 7/7 healthy in ≈ 30 s (warm images).

## 5. Failure drills

To be written in Phase 8 (see `docs/ARCHITECTURE.md` §5).
