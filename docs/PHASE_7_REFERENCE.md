# Phase 7 reference: monitoring, alerting, and Pipeline Health

**Phase 6** schedules Spark jobs through Airflow, checks historical data quality, and publishes daily KPIs to the Trends dashboard. **Phase 7** adds operational visibility across that batch pipeline and the earlier ingestion, streaming, and storage services: Prometheus collects metrics, Grafana displays Pipeline Health, and provisioned alert rules detect selected failures.

The important connecting files are **[infra/config/prometheus/prometheus.yml](../infra/config/prometheus/prometheus.yml)** (scrape targets), **[infra/config/prometheus/statsd-mapping.yml](../infra/config/prometheus/statsd-mapping.yml)** (Phase 6 Airflow metrics), **[infra/config/flink/config.yaml](../infra/config/flink/config.yaml)** (both streaming jobs' metric reporters), **[dashboards/json/pipeline_health.json](../dashboards/json/pipeline_health.json)** (health panels), and **[dashboards/provisioning/alerting/rules.yaml](../dashboards/provisioning/alerting/rules.yaml)** (six alert rules). Services and their wiring live in **[infra/docker-compose.yml](../infra/docker-compose.yml)**.

Phase 7 observes the existing pipelines rather than producing another aircraft dataset. Live Airspace and Trends continue to use InfluxDB; Pipeline Health uses Prometheus. Grafana alerting reads Prometheus for pipeline failures and Phase 3's InfluxDB alerts for emergency squawks.

This guide describes the existing implementation. The [implementation plan](IMPLEMENTATION_PLAN.md) marks tasks 7.1–7.4 complete and records successful alert-state and lag drills, but its latest entries still leave **dashboard screenshots, resolution of the carried Grafana v2 ideas, and final `phase-7-done` closure pending**. **★ marks the most important files to study first.** See the [Phase 6 reference](PHASE_6_REFERENCE.md) for batch processing.

## 1. How Phase 7 connects to previous phases

```text
Phase 2 ingestion ─────── Python Prometheus endpoint ───────────────┐
                                                                  │
Kafka ────────────────── kafka-exporter ───────────────────────────┤
                                                                  │
Phases 3–4 Flink job 1 ── Flink Prometheus reporter ────────────────┤
Phase 5 Flink job 2 ───── Flink Prometheus reporter ────────────────┤
                                                                  │
Phase 6 Airflow ── StatsD UDP ── statsd-exporter ───────────────────┤
                                                                  │
Hadoop / HBase / ZooKeeper / InfluxDB / Grafana ── metrics endpoints ┤
                                                                  │
Docker WSL VM ─────────── node-exporter ────────────────────────────┤
                                                                  ▼
                                                              Prometheus
                                                                  │
                                                    ┌─────────────┴─────────────┐
                                                    ▼                           ▼
                                             Pipeline Health             Grafana pipeline
                                               dashboard                   alert rules
                                                                                │
Phase 3 alerts ── InfluxDB adsb_live ── Grafana emergency-squawk rule ─────────────┤
                                                                                ▼
                                                                       Notification policies
                                                                                │
                                                                                ▼
                                                                       Slack contact point
```

| Earlier phase | What is observed | Connecting files |
|---|---|---|
| Phase 1 | Kafka offsets and consumer lag; HDFS/YARN, ZooKeeper, VM resource metrics | [docker-compose.yml](../infra/docker-compose.yml), [core-site.xml](../infra/config/hadoop/core-site.xml), [prometheus.yml](../infra/config/prometheus/prometheus.yml) |
| Phase 2 | Spool writes, invalid/dropped events, API budget, replay progress and lag | ★ [ingestion/common/metrics.py](../ingestion/common/metrics.py), [poll.py](../ingestion/poller/poll.py), [replay.py](../ingestion/replayer/replay.py) |
| Phase 3 | Job 1 input/validation/deduplication/alerts, checkpoints, restarts, heap; critical aircraft alerts | [config.yaml](../infra/config/flink/config.yaml), [pipeline_health.json](../dashboards/json/pipeline_health.json), [rules.yaml](../dashboards/provisioning/alerting/rules.yaml) |
| Phase 4 | HBase master and RegionServer metrics; shared job 1 health | [prometheus.yml](../infra/config/prometheus/prometheus.yml), [hbase-site.xml](../infra/config/hbase/hbase-site.xml) |
| Phase 5 | Archive consumer lag, job 2 checkpoints and restarts, HDFS capacity | [pipeline_health.json](../dashboards/json/pipeline_health.json), [ArchiveJob.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/ArchiveJob.java) |
| Phase 6 | Finished task states, DAG run duration/failure, scheduler heartbeat, DAG import errors | ★ [statsd-mapping.yml](../infra/config/prometheus/statsd-mapping.yml), [docker-compose.yml](../infra/docker-compose.yml), [adsb_daily.py](../dags/adsb_daily.py) |

Phase 6's quality gate and Phase 7's operational monitoring answer different questions. `batch/quality/` checks the contents of a historical day; Prometheus tracks service and job behavior. A quality error fails the Airflow task, which can also surface through task metrics, Phase 6 callbacks, and the Phase 7 failed-DAG alert.

## 2. Where the important files live

```text
infra/
├── docker-compose.yml                       ★ monitoring services and metrics wiring
├── config/
│   ├── prometheus/
│   │   ├── prometheus.yml                   ★ scrape targets and labels
│   │   └── statsd-mapping.yml               ★ Airflow names → Prometheus series
│   ├── flink/config.yaml                    ★ reporter configuration
│   └── hadoop/core-site.xml                   enables Hadoop /prom
└── scripts/
    └── monitoring-status.sh                 ★ running-service scrape checks

dashboards/
├── json/
│   ├── live_airspace.json                     Phase 3 view
│   ├── trends.json                            Phase 6 view
│   └── pipeline_health.json                 ★ Phase 7 view
└── provisioning/
    ├── datasources/
    │   ├── influxdb.yaml                      live and historical aircraft data
    │   └── prometheus.yaml                  ★ operational metrics datasource
    ├── dashboards/adsb.yaml                    file-based dashboard loading
    └── alerting/
        ├── rules.yaml                       ★ conditions, thresholds, and evaluation
        ├── contact-points.yaml              ★ Slack receiver
        └── policies.yaml                    ★ grouping and notification timing

ingestion/common/metrics.py                  ★ producer instrumentation
tests/unit/monitoring/test_prometheus_config.py
tests/unit/dashboards/test_alerting.py
tests/unit/dashboards/test_dashboards.py
```

## 3. Metrics collection and exporters

★ [prometheus.yml](../infra/config/prometheus/prometheus.yml) uses a **15-second scrape interval**, **10-second timeout**, and **15-second evaluation interval**, with external label `platform=adsb`. Most endpoints use `/metrics`; Hadoop and HBase use their own paths.

| Prometheus job | Target inside the Compose network | Purpose |
|---|---|---|
| `prometheus` | `localhost:9090` | Prometheus self-monitoring |
| `node` | `node-exporter:9100` | CPU, memory, and filesystem metrics from the Docker WSL VM |
| `kafka` | `kafka-exporter:9308` | ADS-B topic offsets and consumer-group lag |
| `zookeeper` | `zookeeper:7000` | Built-in ZooKeeper Prometheus provider |
| `hadoop` | `namenode:9870`, `datanode:9864`, `resourcemanager:8088`, `nodemanager:8042`, path `/prom` | HDFS/YARN metrics, with a `role` label |
| `hbase` | `hbase-master:16010`, `hbase-regionserver:16030`, path `/prometheus` | Master/RegionServer metrics, with a `role` label |
| `flink` | `nodemanager:9250` through `9259` | JobManager and TaskManager reporters for both jobs |
| `influxdb` | `influxdb:8086` | InfluxDB operational metrics |
| `grafana` | `grafana:3000` | Grafana operational metrics |
| `airflow` | `statsd-exporter:9102` | Converted Airflow StatsD metrics |
| `ingestion` | `replayer:9101`, `poller:9102` | Producer metrics, labeled by `producer` |

These addresses are container-network endpoints, not all host-published ports. The host Prometheus UI is normally [localhost:9090](http://localhost:9090).

### Flink reporters

[infra/config/flink/config.yaml](../infra/config/flink/config.yaml) enables `PrometheusReporterFactory` on port range **9250–9259**. JobManagers and TaskManagers run inside the NodeManager container and take the first free port. With two jobs and one TaskManager per job, four processes normally answer; unused port targets remain down.

Use metric labels such as `job_name` and `tm_id`, not fixed ports, to identify jobs. Current dashboard selectors use sanitized job labels `realtime_metrics` and `hdfs_archiver`, while Kafka consumer groups retain `realtime-metrics` and `hdfs-archiver`.

### Airflow StatsD bridge

Compose configures Airflow to send StatsD over **UDP 9125** to `statsd-exporter`, which exposes Prometheus metrics on **9102**. The exporter starts with both `batch` and `monitoring` profiles so Airflow can resolve its hostname at startup.

★ [statsd-mapping.yml](../infra/config/prometheus/statsd-mapping.yml) converts legacy metric names into labeled series:

| Airflow event | Prometheus metric and labels |
|---|---|
| Task finishes | `airflow_ti_finish_total{dag_id,task_id,state}` |
| DAG run duration | `airflow_dagrun_duration_seconds{dag_id,state}` summary family |
| First-task scheduling delay | `airflow_dagrun_first_task_scheduling_delay_seconds{dag_id}` |
| Scheduler heartbeat | `airflow_scheduler_heartbeat_total` |
| DAG import errors | `airflow_dag_import_errors` |

Timer inputs are milliseconds and exported durations are seconds. Duplicate untagged task/duration events are dropped. `ttl: 0s` keeps series between nightly runs while the exporter remains running; it does not make exporter memory durable across a restart. A successful scrape can still have no Airflow run series until relevant events occur.

### Ingestion and storage details

[ingestion/common/metrics.py](../ingestion/common/metrics.py) defines event-write/invalid/drop counters, spool rotation/deletion counters, API request counters, budget gauges, and replay lag/progress gauges. `start_metrics_server()` exposes them when its port is greater than zero. `make replay` and `make poll` use Compose network aliases so Prometheus can resolve the one-off producers.

HBase per-region metric names matching `regions_namespace_.*` are dropped to limit changing series names as regions split. Server/table metrics remain. Node-exporter measures the **Docker WSL VM**, not Windows host memory or individual container limits.

The current implementation has **no cAdvisor service**. It was removed after Docker Desktop's unavailable containerd socket prevented useful per-container discovery. Use `docker stats` for per-container memory. Earlier progress entries describing cAdvisor are historical.

## 4. Pipeline Health dashboard

★ [dashboards/json/pipeline_health.json](../dashboards/json/pipeline_health.json) has UID **`pipeline-health`**, refresh **30 seconds**, default range **three hours**, and timezone **Africa/Cairo**. Its datasource is [prometheus.yaml](../dashboards/provisioning/datasources/prometheus.yaml), UID **`prometheus-adsb`**, pointing to `http://prometheus:9090`.

| Panel group | What it shows |
|---|---|
| Top statistics | Raw events/s, job 1 lag, job 2 lag, DLQ share, Flink restarts, HDFS used percentage |
| Kafka flow | Events/s by topic and consumer lag by group |
| Job 1 processing | Valid reports, rejected reports, duplicate drops, and raised alerts |
| Flink recovery/resources | Last checkpoint duration and size, failed checkpoint/restart counts, TaskManager heap |
| Phase 6 batch health | Tasks finished by state, DAG run duration, scheduler heartbeat, import errors |
| Platform resources | Docker VM memory, HDFS used/total capacity |
| Live API | Poller budget remaining and limit |

There are **19 metric panels plus a credit/footer panel**. Airflow duration is calculated from the summary's cumulative `_sum / _count`: it represents the mean of observed runs, not necessarily the most recent run. API-budget panels can be empty in replay mode; Airflow run panels can be empty before a run emits metrics.

Kafka lag uses **committed offsets**. Phase 3 commits around its 60-second checkpoints; Phase 5 commits around its five-minute checkpoints. Lag can rise between checkpoints and drop after a successful checkpoint even when processing is healthy. Interpret lag together with checkpoint progress and input rate.

## 5. Six Grafana alert rules

★ [rules.yaml](../dashboards/provisioning/alerting/rules.yaml) provisions Grafana alert rules, rather than Prometheus rule files. The `airspace` group evaluates every **30 seconds**; the `pipeline` group every **one minute**.

| Rule | Condition | Pending duration | Severity |
|---|---|---|---|
| Emergency squawk | InfluxDB `adsb_live` critical alerts in the last two minutes, grouped by aircraft hex/type, count > 0 | None | Critical |
| No events for 3 min | Sum of raw Kafka offset increases over three minutes < 1 | None | Warning |
| Kafka consumer lag above 10,000 | Per-group lag stays above 10,000 throughout the sampled six-minute window | None | Warning |
| DLQ share above 5% | Five-minute DLQ offset rate / raw offset rate × 100 > 5 | Five minutes | Warning |
| Flink checkpoints failing | Increase in failed checkpoints over 30 minutes > 2.5, intended to detect about three failures | None | Critical |
| Airflow DAG run failed | Failed DAG-duration count increases over one hour | None | Critical |

The no-events rule uses `noDataState: Alerting`; the other five use `OK`. All use `execErrState: Error`. No-events can legitimately fire when the development replayer is stopped. Alert detection, evaluation cadence, and notification grouping add time beyond the nominal three-minute lookback.

The lag expression is `min_over_time(sum by (consumergroup) (...)[6m:30s]) > 10000`. This avoids treating the archive job's normal five-minute checkpoint saw-tooth as a sustained backlog. The six-minute history is built into the query; the rule has no additional pending timer.

Pipeline Health's DLQ panel clamps a zero input denominator to a small value for display. The alert query uses the raw division, so its zero-input behavior should not be inferred from the panel. Kafka offset increases/rates are estimates; do not substitute them for exact archive reconciliation counts.

The emergency rule consumes Phase 3's existing critical aircraft alerts. Phase 7 does not implement a second squawk detector. No dedicated API-quota alert or email receiver is provisioned in the current files, although API budget is visible on the dashboard.

## 6. Notifications and the connection to Phase 6 callbacks

| File | Responsibility |
|---|---|
| ★ [contact-points.yaml](../dashboards/provisioning/alerting/contact-points.yaml) | Defines Slack receiver `adsb-slack`, reading `$SLACK_WEBHOOK_URL`; sends resolved messages too |
| ★ [policies.yaml](../dashboards/provisioning/alerting/policies.yaml) | Groups by Grafana folder and alert name; default wait 30 seconds, group interval five minutes, repeat four hours |
| [policies.yaml](../dashboards/provisioning/alerting/policies.yaml), critical route | Overrides critical alerts to zero group wait, one-minute group interval, one-hour repeats |
| [dags/adsb_lib/alerts.py](../dags/adsb_lib/alerts.py) | Phase 6's separate direct task-failure and deadline callbacks |

Grafana and Airflow can use the same configured webhook, but their notification paths are separate. A failed batch run may generate an Airflow callback and a Grafana failed-DAG notification. Phase 6 callbacks can work independently of Prometheus monitoring.

Without a webhook, Compose supplies Grafana an unreachable placeholder so provisioning succeeds. Rules still change state and appear in Grafana, but Slack delivery fails. The recorded acceptance drill proved firing and recovery, **not successful Slack delivery**. Email/SMTP is not configured.

## 7. Dashboard polish across phases

The Phase 7 changes cover all three dashboard files:

- [live_airspace.json](../dashboards/json/live_airspace.json): live positions and alerts from Phase 3.
- [trends.json](../dashboards/json/trends.json): historical KPIs from Phase 6.
- [pipeline_health.json](../dashboards/json/pipeline_health.json): operational health from Phase 7.

Each links to the other two and includes units, panel descriptions, Cairo display time, and adsb.lol ODbL credit. Styling uses consistent meanings: aircraft blue, flights light blue, positions teal, departures green, arrivals purple, emergency red, and military orange. Live Airspace has country/altitude/airport variables; Trends and Pipeline Health show whole-region/whole-stack views without those filters.

Dashboard and alerting definitions are provisioned from files. Edit the source and follow the provisioning/reload instructions in [RUNBOOK.md](RUNBOOK.md), rather than treating UI edits as the repository's configuration.

## 8. Status checks, defaults, and commands

★ [monitoring-status.sh](../infra/scripts/monitoring-status.sh), invoked by `make status-monitoring`, checks Compose running services against Prometheus `up` results. Targets belonging to services that are stopped are marked `not running`, rather than counted as scrape problems. This matters for optional profiles and one-off producers.

Flink endpoints are **counted separately** because ports are dynamic. The script reports their count but does not require an expected process count before returning success. Therefore its success message is not proof that both Flink jobs are running or that the pipelines are healthy; also use the per-job status commands and dashboards.

| Setting | Default |
|---|---|
| `PROMETHEUS_RETENTION` | Seven days |
| `PROMETHEUS_RETENTION_SIZE` | 2 GB; time and size both constrain retention |
| `PROMETHEUS_MEM_LIMIT` | 512 MiB |
| Kafka / StatsD / node exporter limits | 64 MiB each |
| Prometheus storage | Named volume `prometheus-data` |
| Prometheus host endpoint | `127.0.0.1:9090` |
| Scrape / Pipeline Health refresh | 15 seconds / 30 seconds |

These are source/example defaults, not private `.env` values or current measurements. Kafka-exporter explicitly uses protocol `--kafka.version=3.9.0` for compatibility with the configured Kafka 4 broker; this flag is not the broker's actual version.

From the configured repository shell with required platform services initialized:

```bash
make up PROFILE=monitoring
make status-monitoring
make status-realtime
make status-archive
make lint-infra
```

The monitoring profile adds Prometheus/exporters; it does not itself start all live and batch components or submit Flink jobs. Existing services need the relevant metrics configuration loaded, and Flink applications need the reporter configuration at submission. Follow [RUNBOOK.md](RUNBOOK.md), section 4.2a, for the full setup and safe savepoint-based restart sequence.

Useful read-only Prometheus expressions:

```promql
up
sum by (consumergroup) (kafka_consumergroup_lag{topic="adsb.positions.raw"})
max by (job_name) (flink_jobmanager_job_lastCheckpointDuration)
sum by (state) (increase(airflow_ti_finish_total[1h]))
```

Grafana's Alerting → Alert rules page shows evaluation state. Prometheus's [Targets page](http://localhost:9090/targets) shows scrape failures. Notifications require a real configured contact point in addition to a firing rule.

## 9. Important operations, metrics, and labels

| Operation or metric | Meaning |
|---|---|
| `start_metrics_server()` in ingestion | Starts the producer HTTP metrics endpoint when enabled |
| Prometheus scrape | Periodically reads endpoint samples into the time-series database |
| StatsD mapping | Converts Airflow's dotted metric names into stable names and labels |
| `up{job,instance}` | Whether the last scrape succeeded; not a general application health verdict |
| `rate(...[2m])` / `increase(...[3m])` | Estimated per-second change / window change for counter-like series |
| `kafka_topic_partition_current_offset` | Topic end offset per partition, used as a proxy for incoming record activity |
| `kafka_consumergroup_lag` | Difference between topic end and committed group offset |
| `flink_jobmanager_job_lastCheckpointDuration` / `lastCheckpointSize` | Latest checkpoint duration / size |
| `flink_jobmanager_job_numberOfFailedCheckpoints` / `numRestarts` | Job recovery/failure counters |
| `airflow_ti_finish_total` | Finished task instances, labeled by DAG, task, and state |
| `airflow_dagrun_duration_seconds_count` | Number of observed completed runs, including final-state labels |
| `adsb_poller_budget_remaining` / `budget_limit` | Live API request-budget gauges |
| `job`, `instance`, `role`, `job_name` | Scrape category, endpoint, service role, and Flink job identity |

Prometheus global `evaluation_interval` does not set Grafana rule timing; the Grafana groups define their own intervals. Scraping, dashboard refresh, query windows, pending periods, and notification policy waits are separate clocks.

## 10. Tests, recorded acceptance, and remaining work

| Location | What it verifies |
|---|---|
| ★ [test_prometheus_config.py](../tests/unit/monitoring/test_prometheus_config.py) | Targets match Compose services and ports; Flink range, Airflow wiring, datasource, and pinned monitoring images agree |
| ★ [test_alerting.py](../tests/unit/dashboards/test_alerting.py) | Six expected alert rules, datasource/condition references, environment-driven Slack receiver, and notification policy wiring |
| ★ [test_dashboards.py](../tests/unit/dashboards/test_dashboards.py) | Units, descriptions, links, colors, layout, credit, timezone, and required dashboard metrics |
| [Makefile](../Makefile), `lint-infra` | Runs Prometheus `promtool check config` alongside infrastructure checks |

These file checks do not prove live scrapes, Grafana query execution, or notification delivery. The implementation plan separately records live queries and drills:

- All 27 Pipeline Health queries returned successful responses after query corrections.
- No-events rule fired at **06:07:10 UTC** after replay ended around **06:03:50**, then returned inactive around **06:08:30** after replay resumed.
- Slack notification was attempted but failed as expected with the placeholder webhook.
- During a replay burst, observed lag peaked at **3,045** for job 1 and **8,620** for job 2, then decreased after checkpoints.
- The latest dashboard/alerting/monitoring entry records **29 tests passing**.

These are historical progress-log results, not a new cluster verification performed for this guide.

The documented outstanding screenshot artifacts are `docs/img/live-airspace.png`, `docs/img/trends.png`, and `docs/img/pipeline-health.png`. The latest log leaves these and the carried Grafana v2 ideas unresolved before final Phase 7 closure. The guide does not claim those files exist or that the final tag has been created.

See [RUNBOOK.md](RUNBOOK.md), sections 4.2a–4.2b, for monitoring/alert operations and [ARCHITECTURE.md](ARCHITECTURE.md), section 3.9, for the intended coverage. Phase 8 adds broader failure-drill evidence; the current source does not provision an alert for every possible failure described there.

## 11. Recommended reading order

1. `infra/config/prometheus/prometheus.yml`: identify each pipeline's metric endpoint.
2. `infra/docker-compose.yml`: find monitoring services, Airflow StatsD wiring, and endpoint enablement.
3. `infra/config/prometheus/statsd-mapping.yml`: follow Phase 6 task/run events into Prometheus.
4. `infra/config/flink/config.yaml`: understand reporter ports and shared job instrumentation.
5. `dashboards/json/pipeline_health.json`: connect each displayed signal to its query.
6. `dashboards/provisioning/alerting/rules.yaml`: inspect thresholds and timing.
7. `contact-points.yaml`, `policies.yaml`, and Phase 6's `dags/adsb_lib/alerts.py`: distinguish the notification paths.
8. `infra/scripts/monitoring-status.sh` and RUNBOOK sections 4.2a–4.2b: inspect operational checks and interpretation.
