# Versions and compatibility

Status: **Approved** by the owner on 2026-12-14 (decisions D1–D6 accepted as recommended) · Researched: 2026-12-14

Rules
- Every version is **pinned exactly** (no `latest`, no floating minor tags) in `infra/`, `pom.xml` and `requirements*.txt`.
- A version changes only through a PR that updates this file and cites the source.
- ⚠️ marks a deviation from `CLAUDE.md` or an open risk. Items needing a decision are listed in §6.

How versions were verified
- **Maven Central** `maven-metadata.xml` and release POMs (repo1.maven.org) for library versions and the
  dependency versions each project was *built* against.
- **PyPI JSON API** for Python packages and their `requires_python`.
- **Docker Hub API** (`/v2/namespaces/<ns>/repositories/<repo>/tags/<tag>`): every image tag below returned HTTP 200 on 2026-12-14.
- Project release pages / docs for support statements (linked per row).

---

## 1. Platform components

| Component | Version | Docker image | Notes | Source |
|---|---|---|---|---|
| Kafka (broker, KRaft) | **4.4.0** | `apache/kafka:4.4.0` | Newest line (Oct 2026). KRaft-only, as required | [Maven: kafka-clients](https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/maven-metadata.xml), [Kafka 4.4.0 notes](https://www.zeliot.in/developer-blog/apache-kafka-4-4-0-key-features-and-upgrade-guide) |
| Flink | **2.2.2** | `flink:2.2.2-java17` (base of `adsb/flink-client:2.2.2`, which adds the Hadoop 3.4.3 client from `apache/hadoop:3.4.3`; submit only, jobs run on YARN) | Latest 2.2 patch (2026-12-09). 2.3.1 exists but CLAUDE.md fixes the 2.2 line | [flink.apache.org](https://flink.apache.org/), [Maven: flink-core](https://repo1.maven.org/maven2/org/apache/flink/flink-core/maven-metadata.xml) |
| Flink Kafka connector | ⚠️ **5.1.0-2.2** | (Maven dependency) | CLAUDE.md says `4.0.x-2.0`, but that line targets **Flink 2.0** only. For Flink 2.2 the connector is 5.x. Bundles kafka-clients 4.2.0 | [Flink downloads](https://flink.apache.org/downloads/), [Flink 2.2 Kafka docs](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/datastream/kafka/), [POM](https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka-parent/5.1.0-2.2/flink-connector-kafka-parent-5.1.0-2.2.pom) |
| Hadoop (HDFS + YARN) | **3.4.3** | custom `infra/docker/hadoop` FROM `apache/hadoop:3.4.3` (Ubuntu 22.04, JDK 11.0.28) + JDK 17 copied from `eclipse-temurin:17.0.21.1_2-jdk` to `/opt/jdk-17` | Latest 3.4 (2026-02-24). 3.5.0 exists; see §6 D3 | [Hadoop releases](https://hadoop.apache.org/releases.html), [Hadoop Java versions](https://cwiki.apache.org/confluence/display/HADOOP/Hadoop+Java+Versions) |
| HBase | **2.6.7** (`-hadoop3` build) | custom `infra/docker/hbase` (no official image) FROM `eclipse-temurin:11.0.33.1_1-jre-jammy` (same base as Flume); the tarball bundles Hadoop 3.4.3 + ZooKeeper 3.8.6 client jars. Image built 2026-12-16 (SHA-512 verified) | Built against Hadoop 3.4.3 + ZooKeeper 3.8.6. Supports JDK 17 and Hadoop 3.4.0+ (from 2.6.2) | [HBase prerequisites](https://hbase.apache.org/docs/configuration/basic-prerequisites/), [Maven: hbase-client](https://repo1.maven.org/maven2/org/apache/hbase/hbase-client/2.6.7-hadoop3/hbase-client-2.6.7-hadoop3.pom) |
| ZooKeeper | **3.8.6** | `zookeeper:3.8.6` | Same version as HBase's bundled client. 3.9.7 / 3.10.0 exist, but there is no reason to run ahead of HBase | [ZooKeeper releases](https://zookeeper.apache.org/releases/) |
| Hive (standalone metastore) | ⚠️ **4.1.0** | `apache/hive:4.1.0` (JDK 17.0.12) | Not the newest: **4.2.x requires JDK 21**, and Spark 4.3's metastore client supports Hive **≤ 4.1.0**. Built against Hadoop 3.4.1 | [Hive downloads](https://hive.apache.org/general/downloads/), [Spark Hive tables](https://spark.apache.org/docs/latest/sql-data-sources-hive-tables.html) |
| Spark (PySpark) | **4.3.0** | `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu` (client) | Released 2026-10-30. Requires Java 17+. Built against Hadoop **3.5.0** client (see §3) | [Spark 4.3.0 release](https://spark.apache.org/releases/spark-release-4-3-0.html), [POM](https://repo1.maven.org/maven2/org/apache/spark/spark-parent_2.13/4.3.0/spark-parent_2.13-4.3.0.pom) |
| Airflow | **3.4.1** | `apache/airflow:3.4.1-python3.12` | Python ≥ 3.11 | [PyPI apache-airflow](https://pypi.org/project/apache-airflow/) |
| Flume | ⚠️ **1.11.0** | custom `infra/docker/flume` FROM `eclipse-temurin:11.0.33.1_1-jre-jammy` (tarball SHA-512 checked in the build) | **Project dormant since 2024-10-10**; last release Oct 2022. See §6 D1 | [flume.apache.org](https://flume.apache.org/), [POM](https://repo1.maven.org/maven2/org/apache/flume/flume-parent/1.11.0/flume-parent-1.11.0.pom) |
| InfluxDB | **2.7.12** | `influxdb:2.7.12` | Matches CLAUDE.md. Newer 2.x lines exist (2.10.3); see §6 D4 | [InfluxDB v2 release notes](https://docs.influxdata.com/influxdb/v2/reference/release-notes/influxdb/) |
| Postgres | **17.12** | `postgres:17.12` | Hive metastore DB + Airflow DB | [Docker Hub postgres](https://hub.docker.com/_/postgres) |
| Grafana | **13.4.0** | `grafana/grafana:13.4.0` | Released 2026-12-08. Verified 2026-12-16 (task 3.8): file-provisioned classic dashboard JSON (`schemaVersion` 41) and the built-in InfluxDB (Flux) datasource, geomap, stat, table, time series and bar chart panels; no plugins | [Grafana releases](https://github.com/grafana/grafana/releases) |
| Prometheus | **3.17.0** | `prom/prometheus:v3.17.0` | Released 2026-12-10 | [Prometheus releases](https://github.com/prometheus/prometheus/releases) |
| Kafka exporter | **1.12.0** | `danielqsj/kafka-exporter:v1.12.0` | Released 2026-12-03 (was 1.9.0 at planning). Its default protocol is Kafka 2.0, which Kafka 4 refuses (KIP-896 removed request versions older than 2.1): run with `--kafka.version=3.9.0` | [GitHub releases](https://github.com/danielqsj/kafka_exporter/releases) |
| statsd exporter | **0.31.0** | `prom/statsd-exporter:v0.31.0` | Released 2026-09-02. Airflow 3.4 statsd → Prometheus (mapping in `infra/config/prometheus/statsd-mapping.yml`) | [GitHub releases](https://github.com/prometheus/statsd_exporter/releases) |
| node exporter | **1.13.1** | `prom/node-exporter:v1.13.1` | Released 2026-11-19. Sees the WSL 2 VM that runs Docker | [GitHub releases](https://github.com/prometheus/node_exporter/releases) |
| ~~cAdvisor~~ | ~~0.61.1~~ (removed 2026-12-17) | — | Tried in 7.1: its Docker support needs Docker's containerd socket, which Docker Desktop (WSL 2) does not expose, so it saw only the VM, no containers. Per-container memory: `docker stats` | [GitHub releases](https://github.com/google/cadvisor/releases) |
| Built-in metrics (no exporter) | — | — | Hadoop 3.4 `/prom` (`hadoop.prometheus.endpoint.enabled`), HBase 2.6 `/prometheus`, ZooKeeper 3.8 `PrometheusMetricsProvider` (jar in the image), Flink 2.2 `flink-metrics-prometheus-2.2.2.jar` (in `plugins/metrics-prometheus`), InfluxDB and Grafana `/metrics`. Checked in the images 2026-12-17 | — |

## 2. Libraries

| Library | Version | Used by | Source |
|---|---|---|---|
| Java (build + jobs) | **17** (Temurin) | Flink jobs, sinks | CLAUDE.md §2 |
| `org.apache.flink:*` | 2.2.2 (`provided`) | streaming/* | Maven Central |
| `flink-connector-kafka` | 5.1.0-2.2 | realtime-job, archive-job | see §1 |
| `flink-parquet` | 2.2.2 | archive-job | [Maven](https://repo1.maven.org/maven2/org/apache/flink/flink-parquet/maven-metadata.xml). Brings `parquet-hadoop` **1.15.2** (bundled; the same Parquet version as Hive 4.1.0's `parquet-hadoop-bundle-1.15.2`). Its `protobuf-java` is excluded (protobuf writer not used). Rows are written through our own `WriteSupport` (no Avro). Verified 2026-12-16: the Parquet **writer** needs only `hadoop-common` (`provided`: on YARN's default classpath, incl. `snappy-java` 1.1.10.4); the **reader** also needs `hadoop-mapreduce-client-core` (tests only) |
| PostgreSQL JDBC (pgjdbc) | **42.7.15** | `adsb/hive:4.1.0` (metastore → Postgres 17.12) | [Maven](https://repo1.maven.org/maven2/org/postgresql/postgresql/maven-metadata.xml) (newest, 2026-11-23). Not in the official Hive image; downloaded by hand into `infra/docker/hive/dist/`, SHA-1 checked in the build (Maven Central publishes no SHA-256). Verified 2026-12-16 |
| `hadoop-common` | 3.4.3 (`provided`) | archive-job (compile + tests) | Same as the cluster; YARN supplies it at runtime |
| `hbase-shaded-client` | 2.6.7-hadoop3 | sinks (custom HBase sink, task 4.3) | [Maven](https://repo1.maven.org/maven2/org/apache/hbase/hbase-shaded-client/maven-metadata.xml). Shaded (protobuf/netty/guava relocated) so it cannot clash with Flink; 70 MB; job jar ≈ 100 MB. Verified 2026-12-16: writes to HBase 2.6.7 from YARN (JDK 17) through the RPC registry (ADR-0011) |
| `influxdb-client-java` | **8.0.0** | sinks (custom InfluxDB sink) | [Maven](https://repo1.maven.org/maven2/com/influxdb/influxdb-client-java/maven-metadata.xml). Phase 3 check: the only breaking change in 8.0.0 is the separate Spring module (Spring Boot 4); the core client API is unchanged ([CHANGELOG](https://github.com/influxdata/influxdb-client-java/blob/master/CHANGELOG.md)) |
| `jackson-databind` | 2.23.1 | common (event JSON parsing) | [Maven](https://repo1.maven.org/maven2/com/fasterxml/jackson/core/jackson-databind/maven-metadata.xml) |
| `json-schema-validator` (networknt) | 1.5.9 | common (validates events against the canonical schema, draft 2020-12) | [Maven](https://repo1.maven.org/maven2/com/networknt/json-schema-validator/maven-metadata.xml). 2.x/3.x exist with a new API; 1.5 is the mature line |
| `jts-core` | 1.20.0 | common (country point-in-polygon) | [Maven](https://repo1.maven.org/maven2/org/locationtech/jts/jts-core/maven-metadata.xml) |
| Python (containers) | **3.12** | poller, replayer, Airflow, PySpark | Airflow image tag; PySpark needs ≥ 3.11 |
| Python for PySpark on YARN | **3.12.16** (`python-build-standalone` release `20261215`, `x86_64-unknown-linux-gnu-install_only_stripped`, 31 MB) | `adsb/hadoop` at `/opt/python-3.12`: Spark driver (cluster mode) + executors (ADR-0013) | [Release](https://github.com/astral-sh/python-build-standalone/releases/tag/20261215). Downloaded by hand into `infra/docker/hadoop/dist/`; SHA-256 from the release's `SHA256SUMS` checked in the build. Needed because the Spark and Hadoop images ship Python **3.10.12** (Ubuntu 22.04), below PySpark 4.3's minimum. Verified 2026-12-16 |
| Python base image | `python:3.12.16-slim-bookworm` | `infra/docker/ingestion` (runtime + dev targets) | [Docker Hub](https://hub.docker.com/_/python) |
| `pydantic` / `pydantic-settings` | 2.14.4 / 2.16.4 | ingestion (event model, config) | [PyPI](https://pypi.org/project/pydantic/) |
| `prometheus-client` | 0.26.0 | ingestion metrics | [PyPI](https://pypi.org/project/prometheus-client/) |
| `requests` | 2.34.2 | poller | [PyPI](https://pypi.org/project/requests/) |
| `PyYAML` | 6.0.5 | replayer scenarios | [PyPI](https://pypi.org/project/PyYAML/) |
| `pytest` / `pytest-cov` / `jsonschema` | 9.2.0 / 7.1.0 / 4.26.0 | Python tests (dev image) | [PyPI](https://pypi.org/project/pytest/) |
| `ruff` / `black` | 0.17.7 / 26.12.0 | Python lint + format (`make lint`) | [PyPI](https://pypi.org/project/ruff/) |
| `pyspark` | 4.3.0 | batch/jobs (local tests) | [PyPI](https://pypi.org/project/pyspark/) |
| `apache-airflow-providers-apache-spark` | 6.4.0 | dags | [PyPI](https://pypi.org/project/apache-airflow-providers-apache-spark/) (needs Airflow ≥ 2.11) |
| `apache-airflow-providers-apache-hive` | 10.0.0 | dags | [PyPI](https://pypi.org/project/apache-airflow-providers-apache-hive/) |
| `apache-airflow-providers-slack` | 9.11.1 | dags (failure callbacks) | [PyPI](https://pypi.org/project/apache-airflow-providers-slack/) |
| `influxdb-client` (Python) | 1.50.0 | batch publish_kpis | [PyPI](https://pypi.org/project/influxdb-client/) |

Python pins live in `ingestion/requirements*.txt` (Phase 2). Java pins live in `streaming/pom.xml` (Phase 3).

**Java build tooling** (all from Maven Central metadata, 2026-12-15; latest stable at that date):

| Tool | Version | Note |
|---|---|---|
| JUnit Jupiter (BOM) | 5.14.5 | CLAUDE.md asks for JUnit 5 (6.x exists) |
| AssertJ | 3.27.7 | |
| `flink-test-utils` / `flink-test-utils-junit` | 2.2.2 | `MiniClusterExtension` |
| log4j (tests only) | 2.25.3 | same version as `flink:2.2.2-java17` `lib/` |
| maven-compiler / surefire / shade / enforcer / resources | 3.16.0 / 3.7.0 / 3.6.2 / 3.7.0 / 3.5.0 | |
| spotless-maven-plugin + google-java-format | 3.12.0 + 1.37.0 | AOSP style (4 spaces, matches `.editorconfig`) |
| Testcontainers | not used yet | added only if a Kafka integration test needs it |

What the Flink distribution already ships (checked inside `flink:2.2.2-java17`, `lib/flink-dist-2.2.2.jar`): `flink-connector-base` and the RocksDB state backend, so both are `provided`; the Kafka connector is **not** in `lib/` and is bundled into the job jar.
`shellcheck` **v0.11.0** (`koalaman/shellcheck:v0.11.0`, `make lint-infra`) since Phase 1.

---

## 3. Compatibility matrices

### 3.1 Flink ↔ Kafka connector ↔ Kafka ↔ Hadoop ↔ Java
| Pair | Status | Evidence |
|---|---|---|
| Flink 2.2.2 ↔ connector 5.1.0-2.2 | ✅ | Connector version suffix `-2.2`; downloads page lists 5.x for Flink 2.1/2.2 |
| Connector (kafka-clients 4.2.0) ↔ Kafka broker 4.4.0 | ✅ | Kafka clients and brokers are bidirectionally compatible across 2.1+ (KIP-896 baseline) |
| Flink 2.2.2 ↔ Hadoop/YARN 3.4.3 | ✅ | Flink is compiled against Hadoop 2.10.2 and supports all Hadoop ≥ 2.10.2 via `HADOOP_CLASSPATH` ([YARN docs](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/resource-providers/yarn/)) |
| Flink 2.2 ↔ Java 17 | ✅ | Flink 2.x builds with a Java 17 profile; official `-java17` images |
| Flink 2.2.2 on YARN 3.4.3 (application mode) | ✅ verified 2026-12-16 | Job 1 RUNNING with JobManager/TaskManagers on `/opt/jdk-17` (`containerized.*.env.JAVA_HOME`), RocksDB incremental checkpoints to `hdfs://namenode:8020/flink/checkpoints` (≈ 0.7–1.7 s each), savepoint stop/restore and restore from a retained checkpoint. Needs `yarn.classpath.include-user-jar: DISABLED`: with the default the job jar is also on the system classpath and the Kafka client classes load twice (`LinkageError: loader constraint violation`) |
| ⚠️ Hadoop 3.4.3 daemons ↔ Java 17 | ⚠️ unofficial | Hadoop ≤ 3.4 supports **Java 8/11 runtime only**; 3.5+ requires 17 ([wiki](https://cwiki.apache.org/confluence/display/HADOOP/Hadoop+Java+Versions)). **Plan:** run Hadoop daemons on JDK 11 (as the official image does) and install JDK 17 next to it. Flink and Spark YARN containers use JDK 17 via `containerized.taskmanager.env.JAVA_HOME` / `containerized.master.env.JAVA_HOME` and `spark.executorEnv.JAVA_HOME` / `spark.yarn.appMasterEnv.JAVA_HOME`. Verify in Phase 1 (task 1.2) |

### 3.2 Spark ↔ Hadoop ↔ Hive metastore
| Pair | Status | Evidence |
|---|---|---|
| Spark 4.3.0 ↔ Java 17 / Python 3.12 | ✅ | spark-parent POM `java.version=17`; pyspark `requires_python >= 3.11` |
| Spark 4.3.0 (Hadoop client 3.5.0) ↔ YARN/HDFS 3.4.3 | ✅ verified 2026-12-16 | `make spark-pi` → `final status: SUCCEEDED`, `Pi is roughly 3.1417…`; `make spark-smoke` wrote and read back 1,000,000 Parquet rows on HDFS (`hadoop_client 3.5.0`, Java 17.0.21.1) |
| Spark 4.3.0 ↔ Hive metastore 4.1.0 | ✅ (not used) | `spark.sql.hive.metastore.version` supports 4.0.0–4.1.0 with 4.1.0 jars (builtin client is 2.3.10). **ADR-0013:** Spark writes Parquet paths only; partitions are registered through HiveServer2, so no metastore jars are needed |
| Hive metastore 4.1.0 ↔ Hadoop 3.4.3 | ✅ | Built against Hadoop 3.4.1 (same minor) |
| Hive metastore 4.1.0 ↔ Postgres 17 | ✅ expected | Standard schema tool support for Postgres. Verify `schematool -initSchema` in Phase 1 (task 1.5) |
| ⚠️ PySpark driver ↔ executors | resolved by ADR-0013 | Checked 2026-12-16: `apache/spark:4.3.0-…-python3-ubuntu` and `adsb/hadoop` (NodeManager) both ship Python **3.10.12**, but PySpark 4.3.0 `requires_python >= 3.11`. Fix: Python 3.12.16 at `/opt/python-3.12` in the Hadoop image + YARN **cluster** deploy mode, so driver and executors both run there (`spark.pyspark.python`). ✅ 2026-12-16 `make spark-smoke`: `driver_python 3.12.16`, `executor_pythons [3.12.16]` |

### 3.3 HBase ↔ Hadoop ↔ ZooKeeper ↔ Java
| Pair | Status | Evidence |
|---|---|---|
| HBase 2.6.7-hadoop3 ↔ Hadoop 3.4.3 | ✅ | Built against hadoop-common 3.4.3; docs: Hadoop 3.4.0+ supported from HBase 2.6.2 |
| HBase 2.6.7 ↔ ZooKeeper 3.8.6 | ✅ | Bundled ZK client 3.8.6 |
| HBase 2.6.7 ↔ Java 17 | ✅ | Docs: HBase 2.6 supports JDK 8, 11, 17 |
| Flink sink (hbase-shaded-client 2.6.7, Java 17) ↔ HBase 2.6.7 | ✅ verified 2026-12-16 | Same version; job 1 on YARN wrote 354 aircraft / 330 flights during a ×10 replay |

### 3.4 Airflow ↔ providers ↔ Python
| Pair | Status | Evidence |
|---|---|---|
| Airflow 3.4.1 ↔ Python 3.12 | ✅ | `requires_python >=3.11, !=3.15.*`; official `-python3.12` image |
| Providers (spark 6.4.0, hive 10.0.0, slack 9.11.1) ↔ Airflow 3.4.1 | ✅ | All require `apache-airflow >= 2.11.0`; the official constraints file `constraints-3.4.1/constraints-3.12.txt` pins exactly these versions (+ `pyspark-client` 4.3.0, `PyHive` 0.7.0, `thrift` 0.25.0, `pure-sasl` 0.6.2). Slack 9.11.1 is already in the base image |
| Airflow ↔ Spark on YARN | ✅ verified 2026-12-16 | `adsb/airflow:3.4.1` = official image + `/opt/spark` from the Spark image + JDK 17 from Temurin; `spark-submit` in cluster mode (ADR-0013). Provider 6.4.0 defaults to `durable=True`, which **refuses** YARN cluster mode unless the task tracks the job through the ResourceManager REST API (`yarn_track_via_rm_api=True` + connection extra `yarn_resourcemanager_webapp_address`): all DAG Spark tasks use `dags/adsb_lib/spark.py`. `dags test adsb_smoke` → `state=success` |

### 3.5 Ingestion
| Pair | Status | Evidence |
|---|---|---|
| Flume 1.11.0 Kafka sink (kafka-clients **2.7.2**) ↔ Kafka 4.4.0 | ✅ verified 2026-12-15 | Idempotent producer, `acks=all`, lz4: 31,483 events replayed → 31,483 messages in `adsb.positions.raw`, through a graceful restart and a `kill -9` of Flume (RUNBOOK §5.1). Runs on **JDK 11.0.33**. Note: Flume 1.11 resolves env vars as `${env:VAR}`, and `bin/flume-ng` forces `-Xmx20m` unless `conf/flume-env.sh` sets `JAVA_OPTS` |

---

## 4. Java runtime map (who runs which JDK)

| Process | JDK |
|---|---|
| HDFS / YARN daemons | 11 (Hadoop 3.4 support limit) |
| HBase master, regionserver, REST | 11.0.33 (Temurin JRE, shared base with Flume; HBase could use 17, but 11 matches the HDFS daemons it talks to). Verified 2026-12-16 |
| Flink JobManager/TaskManagers (YARN containers) | **17** (via `containerized.*.env.JAVA_HOME`) |
| Spark driver/executors (YARN containers) | **17** (via `spark.*.JAVA_HOME`) |
| Hive metastore | 17 (official image) |
| Kafka broker | 25 (image default of `apache/kafka:4.4.0`: OpenJDK 25.0.4.1, Alpine). Verified 2026-12-15 |
| Flume agent | 11 |
| Build (Maven, in WSL) | 17 (OpenJDK 17.0.21 installed) |

## 5. Memory note
Exact heap sizes are set in Phase 1 in `.env` against the 16 GB budget (RUNBOOK §1).

---

## 6. Decisions (approved 2026-12-14)

All six were approved as recommended. D1 is recorded in ADR-0003.

| # | Topic | Decision | Alternative considered |
|---|---|---|---|
| **D1** | **Flume is dormant** (no maintenance since 2024-10-10, last release 2022, Java 8). CLAUDE.md requires it, and removing a technology needs approval. | **Keep Flume 1.11.0** as specified: it still works (Kafka client 2.7.2 is protocol-compatible), and its Taildir + File channel durability story is the point of the design. Record the risk in ADR-0003 and run it in an isolated JDK 11 container. | Replace with Kafka Connect (FileStream / spooldir connector), Vector or Fluent Bit. These are maintained, but they change the architecture (new ADR) |
| **D2** | Flink Kafka connector version | **5.1.0-2.2**: the CLAUDE.md value `4.0.x-2.0` targets Flink 2.0 and is outdated. Update CLAUDE.md §2. | none (4.0.x does not target 2.2) |
| **D3** | Hadoop line | **3.4.3** (CLAUDE.md), with JDK 11 daemons + JDK 17 for YARN containers. HBase 2.6.7 and Hive 4.1.0 are built against 3.4.x. | Hadoop 3.5.0 (JDK 17 native), but HBase 2.6 support for 3.5 is unconfirmed |
| **D4** | InfluxDB line | **2.7.12** (CLAUDE.md, mature, stable docs). | 2.10.3 (newer 2.x); InfluxDB 3 is a different product and out of scope |
| **D5** | Hive version | **4.1.0** (newest that runs on JDK 17 *and* that Spark 4.3 supports as a metastore client). | 4.2.1 needs JDK 21 and is unsupported by Spark 4.3's client |
| **D6** | Flink line | **2.2.2** (CLAUDE.md). | 2.3.1 is out (connector 5.1.0-2.3 exists), but it is very new |

## 7. Open checks (to verify in later phases)
- [x] Phase 1.2: Hadoop 3.4.3 image with JDK 17 side-by-side; a YARN container launched with `JAVA_HOME=/opt/jdk-17`.
  ✅ 2026-12-15: distributed-shell container printed `openjdk version "17.0.21.1"` while the daemons run on 11.0.28 (`make smoke-core`).
- [x] Phase 5 (moved from 1.5 with the owner's OK, 2026-12-15, to avoid a 1.6 GB image download before Hive is needed): Hive 4.1.0 `schematool -initSchema -dbType postgres` against Postgres 17.12. The `metastore` database and `hive` user already exist (Phase 1).
  ✅ 2026-12-16 (task 5.2): `schematool -dbType postgres -initOrUpgradeSchema` → `Initialized Hive Metastore Server schema successfully`; `VERSION.SCHEMA_VERSION` in Postgres = `4.1.0`; idempotent on restart. JDBC driver pgjdbc 42.7.15.
- [x] Phase 2: Flume 1.11.0 Kafka sink → Kafka 4.4.0 produce test (2026-12-15, see §3.5).
- [x] Phase 3: `influxdb-client-java` 7.5.0 vs 8.0.0 → **8.0.0** (2026-12-15, only the Spring module broke).
- [x] Phase 6 (task 6.1): Spark 4.3.0 (Hadoop client 3.5.0) on YARN/HDFS 3.4.3 (`make spark-pi`); Python 3.12 on driver and executors (`make spark-smoke`); Airflow → spark-submit (`adsb_smoke`). Metastore 4.1.0 jars: not needed (ADR-0013 decision 5).
  ✅ 2026-12-16: SparkPi `SUCCEEDED`; smoke `driver_python 3.12.16`, `executor_pythons [3.12.16]`, 1,000,000 Parquet rows round trip; `dags test adsb_smoke` `state=success` with RM REST tracking.
