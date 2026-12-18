# Phase 6 reference: Airflow, Spark, daily KPIs, and Trends

**Phase 3** turns Kafka aircraft reports into live metrics and alerts in InfluxDB for Grafana. **Phase 4** extends that Flink job with current aircraft state and flight summaries in HBase. **Phase 5** independently archives Kafka records as Parquet in HDFS and exposes them through Hive. **Phase 6** reads that archive alongside the official daily archive, cleans and deduplicates positions, rebuilds flights, measures capture coverage, checks data quality, and publishes daily KPIs for the Grafana Trends dashboard.

The main connection files are **[dags/adsb_daily.py](../dags/adsb_daily.py)** (orchestration), **[batch/jobs/clean_positions.py](../batch/jobs/clean_positions.py)** (merges official data with Phase 5's raw positions), **[batch/jobs/reconcile.py](../batch/jobs/reconcile.py)** (compares captured traffic with official traffic), and **[batch/jobs/publish_kpis.py](../batch/jobs/publish_kpis.py)** (sends historical results to InfluxDB). **[dashboards/json/trends.json](../dashboards/json/trends.json)** displays those results. Shared schemas and HDFS paths live in **[batch/common/schemas.py](../batch/common/schemas.py)** and **[batch/common/jobs.py](../batch/common/jobs.py)**.

Phase 6 reuses earlier event mapping, deduplication rules, flight-session rules, storage, and dashboard infrastructure. Its Spark jobs read Parquet directly; they do not use InfluxDB or HBase as their historical input. Batch flights and HBase flight summaries remain separate datasets.

This guide describes the existing implementation. The [implementation plan](IMPLEMENTATION_PLAN.md) records Phase 6 complete on **2026-12-17**, with an owner-approved **three-day backfill, 2026-12-13 through 2026-12-15**, replacing the original 30-day demo scope. **★ marks the most important files to study first.** See the [Phase 5 reference](PHASE_5_REFERENCE.md) for archive production and Hive setup.

The [Phase 7 reference](PHASE_7_REFERENCE.md) follows Airflow task/run metrics into Prometheus, Pipeline Health, and Grafana alerting, alongside monitoring of the earlier streaming and storage layers.

## 1. How Phase 6 connects to earlier phases

```text
Phase 2: poller / replayer → Flume → Kafka
                                      │
                 ┌────────────────────┴────────────────────┐
                 ▼                                         ▼
       Flink job 1: live processing              Flink job 2: archive (Phase 5)
                 │                                         │
        ┌────────┴────────┐                                ▼
        ▼                 ▼                         HDFS raw/live Parquet
     InfluxDB           HBase                              │
      Phase 3           Phase 4                            │
        │                                                  │
        ▼                 Official daily archive           │
    Live Airspace                  │                       │
    dashboard                      ▼                       │
                             ingest_official               │
                                   │                       │
                                   ▼                       │
                           HDFS raw/official ────┐         │
                                                ▼         ▼
                                              clean_positions
                                                │
                                                ▼
                                             build_flights
                                                │
       raw/official + raw/live → reconcile ──────┤
                                                ▼
                                             daily_kpis
                                                │
                                                ▼
                                             run_checks
                                                │ passes
                                                ▼
                                             publish_kpis
                                                │
                                                ▼
                                      InfluxDB bucket adsb_daily
                                                │
                                                ▼
                                        Grafana Trends dashboard

Airflow orders these jobs; Spark runs them on YARN.
Hive exposes the HDFS datasets for SQL inspection.
```

| Earlier phase | What Phase 6 inherits | Connecting files |
|---|---|---|
| Phase 1 | HDFS data lake, YARN compute, Postgres database for Airflow | [docker-compose.yml](../infra/docker-compose.yml), [init-hdfs.sh](../infra/scripts/init-hdfs.sh) |
| Phase 2 | Trace reading, trace-to-event mapping, region filtering, stable event IDs | [archive.py](../ingestion/replayer/archive.py), [trace_mapping.py](../ingestion/replayer/trace_mapping.py), [geo.py](../ingestion/common/geo.py), [ids.py](../ingestion/common/ids.py) |
| Phase 3 | Exact and near-duplicate rules; InfluxDB/Grafana infrastructure | [DedupeRule.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/rules/DedupeRule.java), [clean_positions.py](../batch/jobs/clean_positions.py), [publish_kpis.py](../batch/jobs/publish_kpis.py) |
| Phase 4 | The 20-minute gap rule for observed flight sessions | [FlightSessionizer.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/rules/FlightSessionizer.java), [build_flights.py](../batch/jobs/build_flights.py) |
| Phase 5 | Raw valid positions, Hive table definitions, partition registration | [ArchivePipeline.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/ArchivePipeline.java), [batch/sql/](../batch/sql/), [hive.py](../dags/adsb_lib/hive.py) |

Shared rules do not imply identical live and batch counts. Batch adds official observations, excludes replay from historical totals, and can use neighboring days to complete flights. Phase 4 updates current state during streaming; Phase 6 computes historical datasets from stored observations.

## 2. Where the important files live

```text
dags/
├── adsb_daily.py                         ★ daily task order and schedule
├── adsb_hourly_partitions.py             ★ Phase 5 partition registration
├── adsb_smoke.py                           infrastructure check DAG
└── adsb_lib/
    ├── spark.py                         ★ Spark submission and YARN tracking
    ├── settings.py                        environment switches
    ├── hive.py                            register Hive partitions
    ├── hdfs.py                            inspect HDFS through WebHDFS
    └── alerts.py                          failure/deadline notifications

batch/
├── jobs/
│   ├── ingest_official.py               ★ official traces → regional Parquet
│   ├── clean_positions.py               ★ merge and deduplicate
│   ├── build_flights.py                 ★ reconstruct sessions
│   ├── reconcile.py                     ★ capture coverage
│   ├── daily_kpis.py                    ★ daily metrics
│   ├── publish_kpis.py                    HDFS metrics → InfluxDB
│   ├── compact_small_files.py             compact Phase 5 raw files
│   └── smoke.py                           Spark/HDFS smoke job
├── common/
│   ├── jobs.py                          ★ paths, sessions, partition writes
│   ├── schemas.py                       ★ shared Spark schemas
│   ├── airports.py                        airport lookup
│   ├── codezip.py                         package code for YARN
│   └── official_release.py                release discovery/download/cleanup
├── quality/
│   ├── checks.py                        ★ thresholds and severity
│   └── run_checks.py                    ★ measure, store results, fail on errors
└── sql/                                   Hive external table definitions

dashboards/json/trends.json              ★ historical dashboard
```

## 3. Airflow task order and scheduling

★ [adsb_daily.py](../dags/adsb_daily.py) runs at **03:00 UTC**. Its default data day D is the previous UTC date; the optional `day` parameter selects a specific date. `max_active_runs=1` and a sequential task chain keep the batch jobs from competing with each other for the shared YARN pool.

```text
scheduled_run_enabled
    → wait_for_official_release
    → download_official (uses local files when downloading is off)
    → ingest_official_<instance> (each configured instance, sequentially)
    → cleanup_archive
    → wait_for_live_partitions (optional)
    → clean_positions
    → build_flights
    → reconcile
    → daily_kpis
    → run_checks
    → publish_kpis
    → previous_day_exists
        → build_flights_previous_day
        → daily_kpis_previous_day
        → publish_kpis_previous_day
    → add_hive_partitions
    → compact_small_files
```

The previous-day branch refreshes D-1 when its clean partition exists. Otherwise that branch is skipped, and the `none_failed` trigger rule permits partition registration and compaction to continue. This refresh does not rerun D-1 cleaning, reconciliation, or quality checks.

The release sensor waits for all configured instances, checking every 30 minutes with a 12-hour timeout. The optional live sensor checks for all 24 hour folders every 15 minutes with a six-hour timeout. Folder presence is a readiness condition, not proof that each hour contains a complete set of committed records.

Default task retries are three, with exponential backoff from five minutes up to 40 minutes; individual tasks override this where appropriate. An eight-hour deadline from run queue time and task-failure callbacks use [alerts.py](../dags/adsb_lib/alerts.py). Notifications use the configured Slack webhook, with logging when unavailable. Deadline handling excludes backfill runs because their days can wait in a queue.

[adsb_hourly_partitions.py](../dags/adsb_hourly_partitions.py) is a separate DAG at **minute 15 of every UTC hour**. It registers Phase 5's `raw_live_positions` and `raw_live_invalid` partitions through [hive.py](../dags/adsb_lib/hive.py). It uses `catchup=False`, since one repair discovers all missing folders. The daily DAG uses `catchup=True`, subject to the scheduled-run switch.

## 4. The seven batch jobs

### 4.1 Official ingest

★ [ingest_official.py](../batch/jobs/ingest_official.py) reads a local official release tar, including multipart releases, and writes regional positions under `raw/official/dt=D/instance=...`. It reuses Phase 2's trace mapping rather than maintaining another event conversion.

The default four shards each stream the tar but only decompress and parse traces assigned by `crc32(hex) % shards`. No tar extraction is needed. Region filtering uses `REGION_BBOX`. A release with fewer than 1,000 trace files fails before writing. Raw official timestamps retain their original observation time.

[official_release.py](../batch/common/official_release.py) handles local release discovery and optional remote downloads. Successful DAG ingestion is followed by cleanup of releases downloaded by the DAG, unless retention is enabled. Hand-provided release folders are preserved. Local archive storage such as repository `data/archive/`, mounted at `/data/archive`, is separate from HDFS `/data/raw/official`.

### 4.2 Clean positions

★ [clean_positions.py](../batch/jobs/clean_positions.py) combines official partitions D-1, D, and D+1, filtered to observation day D, with Phase 5 raw rows for D whose source is `live` or `receiver`.

**Replay rows never enter clean positions, flights, or historical KPI totals.** Their shifted `event_ts` would count official traffic again on the replay day. Replay remains available in the raw archive for coverage analysis.

Deduplication follows the earlier real-time rules:

1. Keep one row per `(hex, event_id)`, preferring official data over live and official instances `prod-0`, then `staging-0`, then `mlatonly-0`.
2. Drop a row at exactly the same latitude/longitude within 2,000 ms of the last kept row for that aircraft. For timestamps 0, 1.5, and 3 seconds at one location, keep 0 and 3 seconds.

The output adds `origin=official|live` and replaces `clean/positions/dt=D`.

### 4.3 Build flights

★ [build_flights.py](../batch/jobs/build_flights.py) reads clean positions from D-1, D, and D+1. A gap **greater than 20 minutes** starts a new session, matching the Phase 4 direct gap rule. Flights belong to the UTC date of their first position.

Origin comes only from the first position and destination only from the last position, each when on the ground or at most 3,000 ft. [airports.py](../batch/common/airports.py) finds the nearest large/medium airport within 15 km. Callsign, registration, and type use their most frequent values with deterministic ties; the output also flags military and emergency observations.

The key is `hex#start_ts`, unlike HBase's reversed-time key. Batch does not overwrite HBase rows. Ground-only sessions remain included by the owner's recorded decision, so some same-airport routes represent taxi/ground movements.

A flight starting on D and ending after midnight can acquire a later end when D+1 is available. That is why the daily DAG refreshes the previous day's flights, KPIs, and publication. The neighboring-day read is finite; it is not an unrestricted whole-history session reconstruction.

### 4.4 Reconcile capture coverage

★ [reconcile.py](../batch/jobs/reconcile.py) compares distinct **`(hex, UTC minute)` pairs**, rather than raw event counts. It writes one `live` row and one `replay` row for each day.

| Source | Observation timestamp used |
|---|---|
| Official baseline | `event_ts` |
| Live/receiver capture | `event_ts` |
| Replay capture | `source_event_ts`, the original archive observation time |

`coverage_pct` measures matched pairs against the entire official day. `window_coverage_pct` measures against official pairs in minutes where the compared source observed at least one aircraft. Gaps between separate replay sessions do not count as active minutes.

Replay may reside in later raw partitions, so the default reads all `raw/live` partitions. `--live-dts` restricts the folders when appropriate. No official baseline is an error. No observations produce zero day coverage and no active-window coverage value.

### 4.5 Daily KPIs

★ [daily_kpis.py](../batch/jobs/daily_kpis.py) reads flights, clean positions, and reconciliation results for D. It writes long-format rows keyed by metric and dimension, with a numeric value and computation timestamp.

| Metric group | Dimensions |
|---|---|
| Flights, aircraft, positions, average flight duration, military flights, emergency flights | `all` |
| Departures and arrivals | Airport ICAO |
| Top routes, airlines, and aircraft types | Top 20 per metric |
| Flights by start hour | All 24 **Africa/Cairo** hours, including zeros |
| Day and active-window coverage | `live`, `replay` |

Storage days remain UTC; Cairo is used for the hour-of-day metric. Null coverage values are omitted from the KPI output.

### 4.6 Publish KPIs

[publish_kpis.py](../batch/jobs/publish_kpis.py) reads the small daily KPI dataset into the Spark driver and calls the InfluxDB HTTP API. It writes measurement **`daily_kpis`** into bucket **`adsb_daily`**, with tags `metric` and `dimension`, field `value`, and timestamp D at 00:00 UTC.

The publisher deletes that day's existing measurement points before writing replacements. This removes stale dimensions that dropped out of a top-20 result. It is repeatable, but delete-then-write is not an atomic transaction: a failure between operations can leave the dashboard incomplete until a successful rerun.

### 4.7 Compact raw files

[compact_small_files.py](../batch/jobs/compact_small_files.py) maintains Phase 5's `raw/live` and `raw/live_invalid` hours. For an eligible hour with more than four files, it rewrites the same rows into one to four files, targeting roughly 128 MiB each and sorting by Kafka partition/offset.

It stages files under `raw/_compaction`, verifies row counts, writes a manifest, moves only the listed originals, and swaps in replacements. A rerun finishes a committed manifest or discards an incomplete stage. Files committed by Flink after the original list are retained. Today/future days, hours with in-progress files, and hours already at four files or fewer are skipped or refused as appropriate. Hive partition paths stay unchanged.

## 5. Quality gate: `batch/quality/`

★ [checks.py](../batch/quality/checks.py) defines thresholds, comparison rules, and severity. ★ [run_checks.py](../batch/quality/run_checks.py) measures the datasets, writes `quality/results/dt=D`, and then fails the Spark job if any error-level check fails. Publication for D runs only after this task succeeds.

| Check | Default requirement | Severity |
|---|---|---|
| Official rows / clean rows | At least 100,000 each | Error |
| Distinct clean aircraft | At least 200 | Error |
| Required-field null ratio | Zero | Error |
| Official clean rows outside region / clean rows outside D | Zero | Error |
| Duplicate `(hex, event_ts)` rate | Less than 0.5% | Error |
| Newest clean observation | At least 23 hours after D 00:00 UTC | Error |
| Flights / negative duration / wrong start day | At least 100 / zero / zero | Error |
| KPI totals | Six required totals present; flight total equals flight rows | Error |
| Reconciliation rows | Exactly two | Error |
| Missing altitude, altitude/speed range exceptions, airport-origin ratio, absent raw live data | Defined tolerances in `checks.py` | Warning |

Missing measurements fail their checks. Freshness here means reaching the end of the historical day, not being close to the current clock. Threshold overrides are available through `--threshold table.check=value`. Quality records include the run ID, observed value, threshold, comparator, pass/fail, severity, details, and computation time.

## 6. Shared code, infrastructure, and dashboard files

| Location | Important files | Responsibility |
|---|---|---|
| `batch/common/` | ★ [jobs.py](../batch/common/jobs.py) | `--dt`, data-root paths, UTC Spark session, partition writes, Hadoop FS operations, structured count reports |
| `batch/common/` | ★ [schemas.py](../batch/common/schemas.py) | Explicit Spark schemas matching the Hive DDL |
| `batch/common/` | [codezip.py](../batch/common/codezip.py) | Packages batch code and required stdlib-only ingestion helpers for `--py-files` |
| `dags/adsb_lib/` | ★ [spark.py](../dags/adsb_lib/spark.py) | Builds Spark operators, packages code at execution, tracks YARN through the ResourceManager REST API |
| `dags/adsb_lib/` | [settings.py](../dags/adsb_lib/settings.py), [hdfs.py](../dags/adsb_lib/hdfs.py), [hive.py](../dags/adsb_lib/hive.py), [alerts.py](../dags/adsb_lib/alerts.py) | Runtime switches, sensors, catalog registration, notifications |
| `infra/docker/` | [spark-client/Dockerfile](../infra/docker/spark-client/Dockerfile), [airflow/Dockerfile](../infra/docker/airflow/Dockerfile), [airflow/entrypoint.sh](../infra/docker/airflow/entrypoint.sh) | Submission and Airflow runtime images/configuration |
| `infra/config/spark/` | ★ [spark-defaults.conf](../infra/config/spark/spark-defaults.conf) | YARN cluster mode, runtime resources, Python settings, and Spark defaults |
| `infra/scripts/` | ★ [spark-job.sh](../infra/scripts/spark-job.sh), [airflow-check.sh](../infra/scripts/airflow-check.sh) | Manual submission, jar initialization, application logs, and Airflow connectivity checks |
| `infra/` | [docker-compose.yml](../infra/docker-compose.yml) | Spark client, Airflow API server, LocalExecutor scheduler, DAG processor, mounts, and environment |
| `dashboards/json/` | ★ [trends.json](../dashboards/json/trends.json) | Daily tiles, trends, airports, routes, airlines, aircraft types, coverage, and Cairo peak-hour heatmap |
| `dashboards/provisioning/` | [datasources/influxdb.yaml](../dashboards/provisioning/datasources/influxdb.yaml), [dashboards/adsb.yaml](../dashboards/provisioning/dashboards/adsb.yaml) | Shared Grafana datasource and file-based dashboard provisioning |
| Project root | [Makefile](../Makefile), [.env.example](../.env.example) | Commands and documented settings |

Spark drivers and executors run on YARN in cluster mode, using the configured Python 3.12 and Java 17 runtime. Airflow schedules jobs; it does not run the Flink streaming applications. The Spark operator polls YARN after submission and can reconnect to a recorded running application on retry. Only `publish_kpis` receives the Influx environment through the operator helper; the token is registered with Airflow's secret masker.

## 7. Data locations and repeatability

These are HDFS locations under the default root `hdfs://namenode:8020/data`, not workspace directories.

| Dataset | HDFS path | Hive table |
|---|---|---|
| Phase 5 captured positions | `raw/live/dt=D/hour=HH` | `adsb.raw_live_positions` |
| Official regional positions | `raw/official/dt=D/instance=...` | `adsb.raw_official_positions` |
| Clean positions | `clean/positions/dt=D` | `adsb.clean_positions` |
| Batch flight summaries | `curated/flights/dt=D` | `adsb.flights` |
| Capture comparison | `curated/reconcile/dt=D` | `adsb.reconcile` |
| Daily metrics | `curated/daily_kpis/dt=D` | `adsb.daily_kpis` |
| Quality results | `quality/results/dt=D` | `adsb.dq_results` |
| Airport reference input | `reference/ourairports/airports.csv` | Read directly by Spark |

Hive definitions live in [batch/sql/](../batch/sql/), particularly files `12`, `20`, `30`, `31`, `32`, and `40`. Spark reads the Parquet paths directly, so data processing does not wait for Hive partition registration; registration makes outputs available to SQL users afterward.

`jobs.write_partition()` replaces only the requested partition and emits one sorted file. An empty result removes an old partition rather than leaving stale data. Official ingest partitions additionally include the instance. Reruns with the same inputs preserve business results and row counts; computation timestamps and run metadata can change. New neighboring-day input can legitimately refine flight results.

## 8. Important functions and variables

| Function | Location | Purpose |
|---|---|---|
| `spark_job()` / `AdsbSparkSubmitOperator.execute()` | `dags/adsb_lib/spark.py` | Build a task, package code, and submit/track its YARN application |
| `release_ready()` / `live_complete()` | `dags/adsb_daily.py` | Readiness sensors for official releases and optional live hour folders |
| `scan_shard()` / `run_job()` | `ingest_official.py` | Parse a shard and write regional official data |
| `dedupe_exact()` / `dedupe_near()` | `clean_positions.py` | Apply shared deduplication rules |
| `sessionize()` / `flight_rows()` | `build_flights.py` | Identify sessions and aggregate summaries |
| `source_pairs()` / `compare()` | `reconcile.py` | Match aircraft-minute observations and compute coverage |
| `kpis()` | `daily_kpis.py` | Build long-format metrics |
| `measure()` / `evaluate()` / `run_job()` | `quality/run_checks.py` | Measure, judge, save, and enforce checks |
| `delete_day()` / `write_lines()` | `publish_kpis.py` | Replace the day's InfluxDB measurement points |
| `HourCompactor` | `compact_small_files.py` | Stage, validate, and recover raw-file compaction |
| `write_partition()` / `neighbour_days()` | `batch/common/jobs.py` | Controlled partition replacement and D-1/D/D+1 lookup |

| Variable | Meaning |
|---|---|
| `DAY`, `PREV_DAY`, `--dt` | Requested UTC data day D and the previous day |
| `hex`, `event_id`, `event_ts` | Aircraft identity, event identity, and position time |
| `source_event_ts` | Original historical time used to reconcile replay |
| `origin` in clean positions | Data provenance: `official` or `live` |
| `origin_icao`, `destination_icao` | Estimated flight endpoint airports; distinct from data provenance |
| `flight_key`, `start_ts`, `end_ts` | Batch session identity and observed endpoints |
| `metric`, `dimension`, `value` | KPI name, grouping key, and numeric result |
| `computed_at`, `run_id` | Processing/audit metadata |
| `data_root` | HDFS dataset root, separate from local archive storage |

## 9. Switches and commands

| Setting | Source/example behavior |
|---|---|
| `ADSB_ARCHIVE_DOWNLOAD=off` | Use releases already on disk; downloads are opt-in |
| `ARCHIVE_MOUNT_MODE=ro` | Read-only archive mount; enabled downloads require a writable mount |
| `ADSB_ARCHIVE_KEEP=off` | Clean up releases downloaded by the DAG after successful ingest |
| `ADSB_OFFICIAL_INSTANCES=prod-0` | Comma-separated official release instances |
| `ADSB_REQUIRE_LIVE=off` | Skip the 24-hour raw-folder readiness requirement |
| `ADSB_NIGHTLY` | `on` in source/example defaults; `off` skips scheduled runs while manual/backfill runs remain available |
| `ADSB_DAILY_START=2026-12-13` | First configured data day; first scheduled processing is the following morning |
| `ADSB_DOWNLOAD_MAX_KB_S=0` | Download speed cap; zero means unlimited |
| `INFLUXDB_BUCKET_DAILY` | Daily KPI bucket, normally `adsb_daily` |

The completion log records the owner's local `ADSB_NIGHTLY=off`, download-off, read-only-mount configuration for laptop use. This guide does not read the private `.env` or assert that services are currently running.

From the configured repository shell, after building images and initializing core/HDFS/Hive:

```bash
make up PROFILE=batch
make spark-init
make reference-hdfs
make airflow-check
make airflow CMD="dags list"
```

Example individual job and inspection commands:

```bash
make spark-submit JOB=batch/jobs/clean_positions.py ARGS="--dt 2026-12-13"
make dq DT=2026-12-13
make spark-logs APP=<application-id>
make beeline SQL="select * from adsb.daily_kpis where dt='2026-12-13'"
```

`clean_positions` requires its official input first; the daily DAG supplies the full order. A failed quality job writes its results before exiting, but newly created Hive partitions may need `make hive-partitions TABLES=dq_results` for SQL inspection when the downstream daily registration task did not run.

To preview a backfill without executing it:

```bash
make backfill FROM=2026-12-13 TO=2026-12-15 DRY=1
```

The Make target accepts **data dates** and shifts them to the following day's 03:00 UTC run dates. Running without `DRY=1` executes the pipeline and can download releases when downloading is enabled. No downloads or backfill runs are performed while preparing this reference. Full operational commands and recovery steps are in [RUNBOOK.md](RUNBOOK.md).

## 10. Tests and recorded completion

| Location | Coverage |
|---|---|
| ★ [tests/unit/batch/](../tests/unit/batch/) | Official ingest, both deduplication rules, midnight flight sessions and airport endpoints, coverage, KPI metrics, publishing retries/idempotency, compaction recovery, quality failures, and release handling |
| ★ [tests/dags/check_dags.py](../tests/dags/check_dags.py) | DAG imports, task order, templates, switches, and alert fallback without network or services |
| [tests/unit/dashboards/test_dashboards.py](../tests/unit/dashboards/test_dashboards.py) | Provisioned dashboard structure, descriptions, datasource, credit, timezone, layout, and KPI metric coverage |
| [infra/docker/spark-dev/Dockerfile](../infra/docker/spark-dev/Dockerfile) | Local-mode Spark test runtime |

Relevant commands are `make test-batch`, `make test-dags`, `make test-dashboards`, and `make lint-python`. This documentation change does not rerun pipeline tests or the cluster acceptance demo.

The implementation plan's completion and acceptance entries record:

- Three successful backfill runs for 2026-12-13..15, with Trends displaying three days and flight totals 3,288 / 2,875 / 2,797.
- Repeatable day processing and coverage output, with the owner viewing the Trends dashboard.
- A compaction example changing one hour from seven files to one while preserving the day's Hive count of 535,351 rows; all hours in the checked day had at most four files.
- Ground-only flight sessions retained by explicit owner decision.

These are historical results from the progress log, not newly measured values. The original acceptance bullets still say 30 days; the task notes and final completion entries record the approved three-day scope.

For deeper context, read [DATA_CONTRACTS.md](DATA_CONTRACTS.md), sections 11–12; [ARCHITECTURE.md](ARCHITECTURE.md), section 3.7; [ADR-0013](adr/0013-spark-cluster-mode-python-3-12-on-yarn.md); and [ADR-0014](adr/0014-batch-inputs-replay-excluded-sharded-tar-read.md). ADR-0014 records the original local-input decision; current switches and optional download behavior are defined by `settings.py` and `adsb_daily.py`.

## 11. Recommended reading order

1. `dags/adsb_daily.py`: understand the schedule and complete task chain.
2. `batch/jobs/clean_positions.py`: identify where Phase 5 data joins official observations.
3. `batch/jobs/ingest_official.py`: follow the reused trace mapping and regional ingest.
4. `batch/jobs/build_flights.py`: compare the session rule with Phase 4 and inspect midnight handling.
5. `batch/jobs/reconcile.py`: distinguish day coverage, active-minute coverage, and replay timestamps.
6. `batch/jobs/daily_kpis.py` and `batch/quality/`: inspect metrics and the publication gate.
7. `batch/jobs/publish_kpis.py` and `dashboards/json/trends.json`: follow the results into Grafana.
8. `dags/adsb_lib/spark.py`, `batch/common/jobs.py`, and `infra/scripts/spark-job.sh`: inspect submission, shared paths, and partition replacement.
