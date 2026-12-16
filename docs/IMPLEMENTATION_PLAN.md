# Implementation Plan — ADS-B Real-Time & Batch Data Platform

How to use this file (for Claude Code):
- Work **top to bottom**. Each phase has a goal, tasks, deliverables, and **acceptance criteria** (the commands that prove it works).
- A phase is done only when **all** its acceptance criteria pass. Tick boxes `[x]` as you go.
- Append to the **PROGRESS LOG** at the bottom after every task (newest first).
- Milestones marked ★ are demo points. Stop and show me the result before continuing.

Legend: `[ ]` todo · `[~]` in progress · `[x]` done · `[!]` blocked (explain in log)

---

## Phase 0 — Bootstrap, discovery and decisions
**Goal:** a clean repo skeleton, pinned versions, a verified understanding of the data, and written decisions. No services yet.

Tasks
- [x] 0.1 Ask me: OS (Windows/WSL2, macOS, Linux), RAM, CPU cores, free disk, whether I have an adsb.lol API key (and which tier). Record in `docs/RUNBOOK.md` → "Host profile".
- [x] 0.2 Create the repo layout from `CLAUDE.md §4`, `.gitignore`, `.editorconfig`, `.env.example`, empty `Makefile` targets, `README.md` stub, `LICENSE` (MIT for code) and a `NOTICE` crediting adsb.lol data (ODbL 1.0).
- [x] 0.3 Build `docs/VERSIONS.md`: exact versions + Docker image tags for every component and a compatibility matrix (Flink ↔ Kafka connector ↔ Hadoop ↔ Java; Spark ↔ Hadoop ↔ Hive metastore; HBase ↔ Hadoop ↔ Java; Airflow ↔ providers). Cite the source page for each line. Flag anything uncertain.
- [x] 0.4 Read the adsb.lol OpenAPI spec (`https://api.adsb.lol/docs`) and document in `docs/DATA_CONTRACTS.md`: endpoints we use, max radius, response fields, rate-limit behavior. Make **at most 3** live calls and save them as fixtures in `tests/fixtures/api/`.
- [x] 0.5 Download **one** day of one instance from `adsblol/globe_history_2026` (ask me first if > 2 GB), inspect the trace file format, and save 20 small trace files (inside the region) to `tests/fixtures/traces/`. Document the trace array layout in `DATA_CONTRACTS.md`.
- [x] 0.6 Write the **event schema v1** (JSON Schema) and the field mapping tables: API → event, trace → event.
- [x] 0.7 Write ADR-0001 … ADR-0008 (list in `ARCHITECTURE.md §6`), each ≤ 1 page: context, decision, consequences, alternatives.

Acceptance
- `tree -L 2` matches the layout; `docs/VERSIONS.md`, `docs/DATA_CONTRACTS.md`, 8 ADRs exist.
- Fixtures exist and are < 5 MB in total.
- I have approved the versions table.

---

## Phase 1 — Core platform infrastructure
**Goal:** HDFS, YARN, ZooKeeper, Kafka (KRaft), Postgres running healthy in Docker Compose on my machine.

Tasks
- [x] 1.1 `infra/docker-compose.yml` with profiles (`core`, `realtime`, `batch`, `monitoring`), a shared network, named volumes, healthchecks, memory limits from `.env`.
- [x] 1.2 Custom Hadoop image (`infra/docker/hadoop/`): NameNode, DataNode, ResourceManager, NodeManager (single node, replication 1). Configs in `infra/config/hadoop/`. NodeManager memory sized to run 2 Flink jobs + 1 Spark job.
- [x] 1.3 ZooKeeper (single node) — used by HBase (Phase 4). Document how HDFS/YARN HA *would* use it (not enabled in dev; ADR note).
- [x] 1.4 Kafka 4.x KRaft single broker; `infra/scripts/create-topics.sh` creates the 3 topics with the configs in `CLAUDE.md §7`.
- [x] 1.5 Postgres (Hive metastore DB + Airflow DB, separate databases and users).
- [x] 1.6 `infra/scripts/init-hdfs.sh` creates the directory tree from `ARCHITECTURE.md §3.6` with correct permissions.
- [x] 1.7 `make up PROFILE=core`, `make down`, `make topics`, `make status` (prints health of every service).

Acceptance
- `make up PROFILE=core && make status` → all healthy.
- `hdfs dfsadmin -report` shows 1 live DataNode; `hdfs dfs -ls -R /data | head` shows the zones.
- `yarn node -list` shows 1 RUNNING NodeManager; a sample `hadoop jar … pi 2 10` job succeeds on YARN.
- `kafka-topics.sh --describe` shows the 3 topics with correct partitions/retention; a console produce/consume round-trip works.
- Total memory of the `core` profile documented in RUNBOOK.

---

## Phase 2 — Ingestion layer
**Goal:** events flow from the replayer (and poller) through Flume into `adsb.positions.raw`.

Tasks
- [x] 2.1 `ingestion/common`: pydantic event model v1, JSON Schema export, spool writer (append, fsync policy, hourly rotation), config loader, structured logging, Prometheus metrics endpoint.
- [x] 2.2 **Replayer**: reads traces for `--date`, filters region bbox, emits time-ordered events at `--speed` (×1..×60), `--loop`; **scenario injection** (`--scenario demo`) adds a 7700 squawk, a rapid descent and a holding pattern at known times.
- [x] 2.3 **Poller**: rotating query points from config, daily budget tracker (persists across restarts), `Retry-After` + backoff, quota metrics, computes `event_ts` from `now − seen_pos`.
- [x] 2.4 Flume agent image + `ingestion/flume/flume.conf` (Taildir → File channel → Kafka sink, key = `hex` via interceptor or header).
- [x] 2.5 Unit tests: mapping API→event and trace→event, budget logic, scenario injection (use fixtures, no network).
- [x] 2.6 `make replay DATE=… SPEED=…` and `make poll` targets.

Acceptance
- `make test` passes (ingestion tests ≥ 90% line coverage for mapping + budget modules).
- With the replayer at ×10 for 5 min: `kafka-console-consumer` shows valid JSON events keyed by hex; message count ≈ spool line count (± 1%).
- Kill and restart Flume during replay → no lost lines (compare counts).
- One supervised poller run with my key: ≤ 5 API calls, events appear in Kafka. ✅ 2026-12-15 (no key: 5 calls, +226 messages)

---

## Phase 3 — Pipeline 1: real-time end to end ★
**Goal:** live metrics in InfluxDB and a first working Grafana Live Airspace dashboard.

Tasks
- [x] 3.1 Maven multi-module `streaming/` (common, sinks, realtime-job, archive-job), Java 17, shaded jars, spotless.
- [x] 3.2 `streaming/common`: event POJO, JSON deserializer, schema validator, enrichment utilities (country polygon index, airport KD-tree or grid index, airline lookup, alt band, phase) with unit tests. Reference data loaded from `reference-data/` (download script, not committed).
- [x] 3.3 Realtime job operators: validate → DLQ side output, watermarks (60 s), dedupe (keyed state + TTL), enrich, sliding windows (1 min / 15 s), latest-position emitter, alert rules (§3.3 of ARCHITECTURE).
- [x] 3.4 Custom **InfluxDB sink** (batching, retries, metrics) in `streaming/sinks`.
- [x] 3.5 Kafka sink for `adsb.alerts` (exactly-once) and DLQ sink.
- [x] 3.6 Checkpointing: RocksDB, 60 s, exactly-once, HDFS path, retained on cancel. `make submit-realtime` builds and runs the job on YARN (application mode) from a `flink-client` container.
- [x] 3.7 InfluxDB 2.7 container + `influx-setup.sh` (org, buckets with retention, tokens into `.env`).
- [x] 3.8 Grafana container with provisioned InfluxDB datasource and **Live Airspace v1**: stat tiles, geomap, aircraft by altitude band, alerts table.
- [x] 3.9 Tests: MiniCluster test that feeds fixture events (incl. duplicates, late and invalid ones) and asserts window outputs, DLQ count and alerts.

Acceptance ★ (demo to me) — ✅ passed 2026-12-16 (see PROGRESS LOG)
- `make up PROFILE=realtime && make submit-realtime && make replay DATE=<fixture day> SPEED=10 SCENARIO=demo`
- YARN UI shows the Flink app RUNNING; Flink UI shows checkpoints completing < 10 s.
- Grafana Live Airspace shows aircraft on the map within 30 s and the injected 7700 alert in the table and as an annotation.
- DLQ topic receives the deliberately invalid fixture events with `error_reason`.
- Duplicate fixture events do **not** double-count (verified by test + a Flux query).

---

## Phase 4 — Per-aircraft state in HBase
**Goal:** millisecond lookups of any aircraft's current state and flight history.

Tasks
- [x] 4.1 HBase 2.6 image (master + regionserver, ZooKeeper from Phase 1, root dir on HDFS).
- [x] 4.2 `create-hbase-tables.sh`: `adsb` namespace, `aircraft` (pre-split 8), `flights` (TTL 365 d).
- [x] 4.3 Custom **HBase sink** (BufferedMutator, flush on checkpoint, idempotent puts) + flight-session logic in the realtime job (session gap 20 min → row in `flights`).
- [x] 4.4 Small CLI `tools/aircraft_lookup.py <hex>` that prints state + last 5 flights (via HBase REST/Thrift or Java shell wrapper) — for the demo.

Acceptance
- `hbase shell` → `status` healthy; `get 'adsb:aircraft','<hex>'` returns current state while replay runs.
- Lookup CLI returns in < 100 ms for a warm key.
- Restarting the Flink job does not create duplicate flight rows (row key determinism test).

---

## Phase 5 — Pipeline 2: archive to HDFS + Hive
**Goal:** every raw event stored as partitioned Parquet and queryable with SQL.

Tasks
- [x] 5.1 Archive job: KafkaSource (group `hdfs-archiver`), validation, Parquet `FileSink`, bucket assigner on event_ts `dt=/hour=`, roll on checkpoint. `make submit-archive`.
- [x] 5.2 Hive metastore + HiveServer2 containers (Postgres backend).
- [x] 5.3 `batch/sql/` DDL: `raw_live_positions`, `raw_official_positions`, `clean_positions`, `flights`, `daily_kpis`, `dq_results` (external, partitioned, Parquet).
- [x] 5.4 Hourly Airflow DAG or script to register partitions (Airflow container arrives in Phase 6; use a script now, move into DAG then).

Acceptance
- After 15 min of replay: `hdfs dfs -ls /data/raw/live/dt=*/hour=*/` shows Parquet files; no `.inprogress` files older than 10 min.
- `beeline -e "select count(*) from raw_live_positions where dt='…'"` ≈ Kafka message count for that period.
- Kill a NodeManager during writing → job recovers, counts still match (no duplicates).

---

## Phase 6 — Batch: Airflow + Spark nightly ★
**Goal:** the nightly DAG from `ARCHITECTURE.md §3.7` runs green and fills the Trends dashboard.

Tasks
- [x] 6.1 Airflow container(s) (LocalExecutor, Postgres DB), `spark-client` image able to `spark-submit --master yarn`, Slack webhook from env.
- [ ] 6.2 Spark jobs in `batch/jobs/` with `--dt` and local-mode tests: `ingest_official`, `clean_positions`, `build_flights`, `daily_kpis`, `reconcile`, `compact_small_files`, `publish_kpis`.
- [ ] 6.3 `batch/quality/`: checks (row count > threshold, null ratio, ranges, duplicate rate < 0.5%, freshness) writing to `dq_results`; DAG fails on breach.
- [ ] 6.4 DAG `adsb_daily` + DAG `adsb_hourly_partitions`; retries, SLA, failure callback.
- [ ] 6.5 Backfill the last 30 days (ask me before downloading; filter to region immediately and delete staging tars).
- [ ] 6.6 Grafana **Trends** dashboard on `adsb_daily`.

Acceptance ★
- `airflow dags test adsb_daily <date>` succeeds; UI shows all tasks green for 30 backfilled days.
- Re-running the same date produces identical row counts (idempotency).
- `reconcile` writes a coverage % per day; Trends dashboard shows 30 days of KPIs.
- Raw live partitions for compacted days have ≤ 4 files per hour.

---

## Phase 7 — Monitoring, alerting, pipeline health
**Goal:** I can see the health of every pipeline and get alerted when something breaks.

Tasks
- [ ] 7.1 Prometheus + exporters: Kafka (consumer lag), Flink metrics reporter (Prometheus), Airflow (statsd exporter), node/container metrics, poller/replayer metrics.
- [ ] 7.2 Grafana **Pipeline Health** dashboard (panels in ARCHITECTURE §3.9).
- [ ] 7.3 Grafana alert rules + contact points (Slack webhook, email optional) from ARCHITECTURE §3.9; all provisioned as files.
- [ ] 7.4 Polish all dashboards: variables, units, color map, thresholds, descriptions on every panel, dark theme, footer credit, links between dashboards.

Acceptance
- Stopping the replayer triggers "no events for 3 min" alert in Slack (or the alert list).
- Pipeline Health shows non-zero lag during a burst and recovery afterwards.
- Every panel has a unit and a description; screenshot of each dashboard saved to `docs/img/`.

---

## Phase 8 — Hardening, documentation and demo ★
**Goal:** a repo a hiring manager can clone, run and understand in 10 minutes.

Tasks
- [ ] 8.1 Run every failure drill in ARCHITECTURE §5; record steps and evidence in `docs/RUNBOOK.md`.
- [ ] 8.2 Integration test script `tests/integration/e2e.sh`: up → submit → replay 3 min → assert counts in Kafka, InfluxDB, HDFS, HBase → down.
- [ ] 8.3 `make demo`: one command that starts everything needed and replays a day with scenarios.
- [ ] 8.4 README: pitch, architecture diagram (Mermaid or PNG), screenshots/GIF, quick start, tech table, design decisions (link ADRs), data credits (ODbL), limitations and "how this scales in production".
- [ ] 8.5 Final review: remove dead code, check `.env.example`, versions, licenses, secrets scan (`gitleaks`).
- [ ] 8.6 Optional: switch to `SOURCE_MODE=live` for a 24 h run; compare coverage % with the official archive the next day.

Acceptance ★
- Fresh clone on a clean machine → `cp .env.example .env` → `make demo` → dashboards alive in ≤ 15 min.
- `tests/integration/e2e.sh` passes.
- README renders correctly on GitHub with images.

---

## PROGRESS LOG
<!-- Newest first. Format:
### YYYY-MM-DD — <phase.task> <short title>
- Done: …
- Evidence: key command output lines
- Issues / decisions: …
- Next: …
-->

### 2026-12-16 — 6.3 data-quality checks ✅
- Done: `batch/quality/checks.py` (19 checks as data: table, name, comparator, threshold, severity; pure `judge`; an unmeasurable value fails; `--threshold` overrides), `batch/quality/run_checks.py` (Spark job `data_quality`: one aggregation per table, results written to `dq_results/dt=D` first, then exit 1 on a failed `error` check), `make dq DT=…`, `daily_kpis.TOTALS`. DATA_CONTRACTS §12 (check table generated from `CHECKS`), RUNBOOK, CLAUDE.md §8.
- Evidence (mine): `make test-batch` → **41 passed** (+4: judging rules; a good day passes with only the live warn failing; a broken day (duplicate hex+time, a point at 0,0, a NULL hex, a row of D-1, nothing after 20:00, flights_total ≠ flights) fails exactly those 6 error checks + the warn, results still written, exit 1; an empty day fails). `make test-python` 116 passed; `lint-python`, `lint-infra` clean.
- Evidence (owner's cluster): `make dq DT=2026-12-13` → application_1797438273397_0022 SUCCEEDED, exit 0, `{"checks": 19, "passed": 18, "failed_error": 0, "failed_warn": 1}` in 18.7 s; the one warn = `raw_live_positions.row_count` 0 (no live data that day). `hive-partitions TABLES=dq_results` +1; beeline shows all 19 rows. Real values vs thresholds: duplicate_rate 0.044 % (< 0.5 %), freshness 24.0 h, gs out of range 0.011 %, alt NULL 0.025 %, alt out of range 0, outside region 0, origin share 26.1 %, flights_total = 3,288 flights: the defaults fit, none changed.
- Next: 6.4 DAGs `adsb_daily` + `adsb_hourly_partitions`.

### 2026-12-16 — 6.2c `publish_kpis` + `compact_small_files` ✅
- Done: `batch/jobs/publish_kpis.py` (delete the day's `daily_kpis` points, then write them; stdlib HTTP, retries, token never printed), `batch/jobs/compact_small_files.py` (≤ 4 files per hour of `raw/live` + `raw/live_invalid`, staged write → count check → manifest → move only the listed originals; roll-forward / undo after a crash; skips small hours, in-progress hours and today), `jobs.HadoopFs` (exists/list/rename/delete via Hadoop FS). InfluxDB settings: compose `spark-client` + Airflow env; `spark-job.sh` adds them to the driver for `publish_kpis` only; `AdsbSparkSubmitOperator(influx=True)` adds them in `execute()` and registers the token with Airflow's masker (checked: the provider's own spark-submit masking does **not** hide `…INFLUXDB_TOKEN=…`, `mask_secret` does). DATA_CONTRACTS §10 + §11.3, RUNBOOK.
- Evidence (mine): `make test-batch` → **37 passed** (+8: line protocol + escaping, delete-then-write with exact bodies, identical re-run, 503 retried / 401 not, no KPIs → no delete; 12 + 5 files → 1 each with the same rows, 3-file and in-progress hours untouched, re-run does nothing, today refused, crash after 3 moves finished by the next run, half-written stage undone). `make test-python` 116 passed; `lint-python`, `lint-infra` clean; Airflow image: only `publish_kpis` gets `influx=True`, the token is not in the DAG's `conf`.
- Evidence (owner's cluster): `publish_kpis --dt 2026-12-13` twice, application_1797438273397_0018 and _0019 SUCCEEDED, `{"points": 116, "seconds": 5.2}` / 5.4; Flux count of `daily_kpis` in `adsb_daily` for that day = **116** after the second run (not 232: delete-then-write is idempotent).
- `compact_small_files --dt 2026-12-15` twice (_0020, _0021 SUCCEEDED): the day has one hour (`hour=15`, 1 file, 2.7 MB) → `hours_small: 1`, nothing rewritten, 0.1 s; Hive `raw_live_positions` dt=2026-12-15 = 31,709 rows. The rewrite-and-swap path ran only in the unit tests (local Hadoop FS): no archived hour has > 4 files yet (replays so far were short). **Open for Phase 6 acceptance:** after a replay of ≥ 30 min wall time (≈ 6+ files in one hour), run the job on that day and check files ≤ 4 + equal Hive count.
- Next: 6.3 data-quality checks.

### 2026-12-16 — 6.2b `build_flights`, `reconcile`, `daily_kpis` ✅
- Done: `batch/common/airports.py` (OurAirports large/medium, nearest within 15 km: broadcast box join + haversine), `jobs.write_partition` (one sorted file per partition; an empty result deletes the old partition, now also used by `ingest_official` and `clean_positions`), `jobs.read_parquet`/`delete_path`/`day_start_ms`, schemas `FLIGHTS`/`RECONCILE`/`DAILY_KPIS`. Jobs `build_flights` (20-min gap, D-1..D+1 input, origin/destination from first/last low position, `mode()` for callsign/registration/type), `reconcile` (live vs `source_event_ts` replay, day + window coverage), `daily_kpis` (14 metrics, Cairo-hour peak, coverage from reconcile). New table `adsb.reconcile` (`batch/sql/32_reconcile.sql`, `hive-ddl` expects 8 tables), HDFS `/data/curated/reconcile` + `/data/reference`, `make reference-hdfs`. Docs: DATA_CONTRACTS §11 + §11.2, ARCHITECTURE §3.7 (order: reconcile before daily_kpis; build_flights also rebuilds D-1), RUNBOOK, CLAUDE.md §8. Owner-approved defaults: 6.2c split (publish_kpis, compact_small_files), Cairo peak hours, own reconcile table, replay reconcile scans all raw/live.
- Evidence (mine): `make test-batch` → **29 passed** (+10: gap = 20 min same flight / +1 ms new; origin HECA, destination HEAX via gps_code, small airports ignored; most-frequent callsign → airline MSR, registration callsign → no airline; military/emergency flags; flight from D-1 over midnight not on D, D flight landing on D+1 keeps its end; re-run identical, emptied day removes the partition; reconcile 120 official pairs, live 10 matched + 1 extra, window 50 %, replay matched on `source_event_ts` from another `dt` → window 100 %, `--live-dts`; no official → fail; every KPI incl. 24 Cairo hours, NULL coverage left out, re-run identical). `make test-python` 116 passed; `make lint-python` + `lint-infra` clean.
- Evidence (owner's cluster, dt=2026-12-13, job 2 stopped meanwhile and resumed from `savepoint-332d4a-990cf12ab10d` → application_1797438273397_0015 RUNNING, checkpoints OK): `build_flights` application_…_0011 SUCCEEDED 60.6 s `{"flights": 3288, "aircraft": 1525, "positions": 615631, "with_origin": 858, "with_destination": 1201, "military": 68, "emergency": 2}` (positions = clean `kept`, every aircraft has ≥ 1 flight). `reconcile` _0012 SUCCEEDED 31.2 s: official 92,568 hex-minutes; live 0 % (no live data yet, window NULL); replay matched 29,081 = 31.416 % of the day, 58.341 % of [first, last] minute: the replays ran as separate sessions (hours 08/14/15), so the gaps counted as missed. Owner-approved fix: `window_coverage_pct` now uses only the *active* minutes (≥ 1 aircraft seen); test with a two-session replay (20/20 pairs → 100 %, the old rule would give 47.6 %). `daily_kpis` _0013 SUCCEEDED 40.4 s, 116 rows, avg flight 32.3 min. `hive-partitions` +1 each; beeline totals equal the job lines; top departures LLBG 292, OJAI 176, LTAI 154, LCLK 94, LCEN 66 (Egypt has few low-altitude receivers, so Cairo departures are rarely seen below 3,000 ft).
- Next: 6.2c (`publish_kpis` → InfluxDB `adsb_daily`, `compact_small_files`).

### 2026-12-16 — 6.2a Spark `ingest_official` + `clean_positions` ✅
- Done: ADR-0014 (replayed rows left out of clean/KPIs, `reconcile` on `source_event_ts`; sharded tar read; one trace mapping for replayer and Spark; backfill = days on disk). `ingestion/common/geo.py` (`BBox`) and `ids.py` (`make_event_id`, `SCHEMA_VERSION`): stdlib only, re-exported from `config`/`event` (explicit `__all__`). `batch/common/` (`jobs.py` args/paths/report, `schemas.py` = Hive DDL types, `codezip.py` = `--py-files` zip of `batch/` + the pydantic-free ingestion modules). `batch/jobs/ingest_official.py` (`--dt --instance [--shards 4 --min-traces 1000]`; N tasks each stream the tar, parse only `crc32(hex) % N`; fails on < 1,000 traces; dynamic overwrite of `dt`/`instance`; executors 512m heap + 1024m overhead for the Python parsers, ≈ 4.3 GiB of the YARN pool), `batch/jobs/clean_positions.py` (official D-1..D+1 + live `live|receiver`; rule 1 exact with prod-0 > staging-0 > mlatonly-0 > live; rule 2 ADR-0010 greedy near-duplicate in Spark SQL `aggregate`, no UDF; prints counts per rule). `spark-job.sh submit` adds the code zip + `REGION_BBOX` and prints the `adsb-job` line; `adsb_lib.spark` = `AdsbSparkSubmitOperator` (zip built per task). Compose: archive → NodeManager `/data/archive:ro`, `ingestion/` → Airflow + spark-client, `REGION_BBOX` env. `infra/docker/spark-dev/` + `make test-batch`; `make test` runs it; `test-python` ignores `tests/unit/batch`. Ingestion Dockerfile: `base` stage so the dev image no longer re-runs pip after code changes. Docs: DATA_CONTRACTS §2.5 + §11.1, RUNBOOK, CLAUDE.md §8.
- Evidence (mine): `make test-batch` → **19 passed** (shards together = one pass; rows and `event_id` = replayer mapping; narrow bbox drops rows; split `.tar.aa/.ab` read as one; re-run replaces the partition; < 1,000 traces → exit 1 and nothing written; missing release / bad instance → exit 2; chain 0/1.5/3/3.5 s → 0 and 3 s kept; 2,000 ms edge inclusive; moving aircraft kept; prod-0 copy wins over staging-0 and live; 1 ms-off live copy dropped by rule 2; neighbour-day and replay/other-day inputs; other `dt` untouched; code zip reproducible and importable without the repo). `make test-python` → 116 passed (95 % coverage); `make lint-python` clean; `make lint-infra` → compose valid; Airflow builds `AdsbSparkSubmitOperator`, no DAG import errors.
- Issue: `ruff --fix` deleted the re-exported imports in `event.py`/`config.py` (seen as unused) → 6 test modules failed to import; fixed with explicit `__all__`.
- Evidence (owner's run on YARN, after recreating the NodeManager; job 2 stopped with `savepoint-3885bc-616476b64328`): `ingest_official --dt 2026-12-13 --instance prod-0` → `application_1797438273397_0005` SUCCEEDED, `{"traces": 57059, "aircraft_in_region": 1525, "rows": 615664, "parts": 2, "archive_bytes": 3239184384, "seconds": 200.0}`: **exactly the `replay-prepare` manifest** (57,059 traces, 1,525 aircraft, 615,664 rows; 200 s vs 274 s). `--dt 2026-12-10 --instance staging-0` → `_0006` FAILED, `release 2026-12-10 staging-0 has 0 trace files (< 1000): incomplete release, nothing written`. `clean_positions --dt 2026-12-13` twice (`_0007`, `_0008`) → identical `{"in_official": 615664, "in_live": 0, "dropped_exact": 0, "dropped_near": 33, "kept": 615631, "aircraft": 1525}` (56 s / 58 s). `make hive-partitions TABLES="raw_official_positions clean_positions"` → +1 partition each; beeline: raw official `615664 | 1525`, clean `official | 615631`.
- Issue found in the run: the failed staging-0 submit printed `spark-job: … exit code 0` (with `pipefail`, the `|| true` after the output filter replaced spark-submit's exit code; also affected 6.1's `spark-pi`/`spark-smoke`). Fixed: the exit code goes through a temp file. The FAILED line was printed twice (cluster mode sends the Python driver's stdout and stderr to the same log): now printed once.
- Next: 6.2b `build_flights`, `daily_kpis`, `reconcile`, `compact_small_files`, `publish_kpis`.

### 2026-12-16 — 6.1 Airflow + Spark client ✅
- Done: ADR-0013 (Spark always in YARN **cluster** mode; Python 3.12.16 portable build at `/opt/python-3.12` in `adsb/hadoop`; Airflow only submits; jars archive on HDFS; Spark does not use the Hive metastore). `infra/docker/hadoop/Dockerfile` (+ Python, SHA-256 checked), `infra/docker/spark-client/` (`adsb/spark-client:4.3.0` = Spark image + Hadoop 3.4.3 CLI), `infra/docker/airflow/` (`adsb/airflow:3.4.1` = official image + `/opt/spark` + JDK 17 + providers apache-spark 6.4.0 / apache-hive 10.0.0 via the 3.4.1 constraints; entrypoint writes the `admin` login from `.env`), `infra/config/spark/spark-defaults.conf`, `infra/scripts/client-entrypoint.sh` (renders `${env.*}` in the Hadoop client config), `spark-job.sh` (`init|pi|smoke|submit|logs`), `airflow-check.sh`; compose: `airflow-apiserver` (migrates the DB on start, UI 8081), `airflow-scheduler` (LocalExecutor), `airflow-dag-processor` (profile batch), `spark-client` (tools); connections `spark_default`, `hiveserver2_default`, `slack_default` from env. `batch/jobs/smoke.py`, DAG `adsb_smoke`. `init-hdfs.sh` `/spark/jars`. Make: `spark-init/-pi/-smoke/-submit/-logs`, `airflow`, `airflow-check`; `env-check` refuses `change-me` Airflow secrets for the batch profile; `lint-python` now covers `batch/` and `dags/`. Docs: VERSIONS (Python row, §3.2, §3.4, open check), RUNBOOK (Phase 6 prerequisites, commands, UIs, healthchecks, memory), CLAUDE.md §8, `.env.example`.
- Evidence (owner's run): found Spark image + NodeManager Python **3.10.12** vs PySpark 4.3.0 `requires_python >=3.11` (→ ADR-0013). Job 2 stopped with savepoint `savepoint-a67cef-35cae9f4d26e`; `make build` (Python SHA-256 OK), `make up PROFILE=batch` → **15/15 healthy** (api-server migrated the DB on first start). `make spark-init` → 483 MB jars zip on HDFS. `make spark-pi` → `application_1797438273397_0001` `SUCCEEDED`, `Pi is roughly 3.1417875708937855`. `make spark-smoke` → `driver_python 3.12.16`, `executor_pythons [3.12.16]`, `hadoop_client 3.5.0`, `java 17.0.21.1`, `parquet_rows 1000000`, `smoke: OK`. `make airflow-check` → 4/4 OK (providers hive 10.0.0 / spark 6.4.0 / slack 9.11.1, `adsb_smoke` imported, HiveServer2 `['adsb', 'default']`, `spark_default` yarn/cluster). Memory: api-server 245 MiB, scheduler 446 MiB, dag-processor 290 MiB.
- Issue: first `dags test adsb_smoke` → `spark_smoke` failed before submitting: `YARN cluster mode with durable=True requires yarn_track_via_rm_api=True` (provider 6.4.0). Fix: `dags/adsb_lib/spark.py` builds every Spark task with `yarn_track_via_rm_api=True` (spark-submit exits after submit, the task polls the RM REST API; a retry reconnects to the same YARN app), connection extra `yarn_resourcemanager_webapp_address`; ADR-0013 updated.
- Evidence after the fix: `make airflow CMD="dags test adsb_smoke"` → `hive_databases` returned `['adsb', 'default']`; `spark_smoke`: `spark-submit … --conf spark.yarn.submit.waitAppCompletion=false … --deploy-mode cluster`, `YARN application submitted: application_1797438273397_0003`, RM polling ACCEPTED → RUNNING → FINISHED, **`DagRun Finished … state=success`** (61 s). Jars archive reused (`Not copying …spark-4.3.0-jars.zip`). Job 2 resumed from `savepoint-a67cef-35cae9f4d26e` → `application_1797438273397_0004` RUNNING, 0 in-progress files older than 10 min.
- Next: 6.2a Spark `ingest_official` + `clean_positions` (ADR-0010 near-duplicate rule) with local-mode tests; ADR-0014 (replayed rows and backfill scope).

### 2026-12-16 — Phase 5 acceptance ✅ (orphan cleanup run by the owner)
- Run: job 2 on YARN (`_0005`), ×10 replay of 2026-12-13 for 15 min (14:51–15:06 UTC) with a **NodeManager kill** in the middle (owner's choice: resume from the retained checkpoint, no Flink HA). Steps in RUNBOOK §5.4.
- Added: `make archive-orphans [APPLY=1]` (`flink-job.sh orphans archive`): lists hidden in-progress files last changed before the newest completed checkpoint (first version used the job's start and missed the orphan: NameNode lease recovery at 15:18 reset its time), only once that job has ≥ 1 checkpoint (so a restore has already committed whatever it needed); `APPLY=1` deletes them. Docs: RUNBOOK §3 row + §5.4 drill, CLAUDE.md §8.
- Acceptance (IMPLEMENTATION_PLAN Phase 5):
  1. Parquet files: `dt=2026-12-16/hour=14` and `hour=15` written by both runs, Hive sees 8 partitions of `raw_live_positions` after `make hive-partitions` ✅. In-progress files older than 10 min: 1 → the orphan of the killed run (dry run of `make archive-orphans` lists exactly that file) → 0 after `APPLY=1` ✅
  2. Count: Hive `raw_live_positions` 468,302 + `raw_live_invalid` 43 = **468,345 = Kafka end offsets** of `adsb.positions.raw` ✅
  3. NodeManager killed at 14:58:27, 2 min after `chk-16`; YARN app killed before it could retry without state; NodeManager restarted; `make submit-archive FROM=…/chk-16` → `_0006` RUNNING, REST `restored.id = 16`; after catch-up the counts above match and distinct `(kafka_partition, kafka_offset)` = 468,302 = rows → **no duplicates, nothing lost** ✅
- Learned: (1) with one NodeManager, a NodeManager loss is a whole-application loss; the ResourceManager still reports RUNNING for ~10 min. (2) `yarn.application-attempts: 2` without HA restarts from Kafka's committed offsets with empty state: for job 2 that would orphan the pending files of the last checkpoint, so kill the app and resume from the checkpoint. (3) A crash always leaves one hidden in-progress file per open bucket; harmless for Hive, removed by `make archive-orphans`.
- Next: tag `phase-5-done`, then Phase 6 (Airflow + Spark nightly: ingest_official, clean incl. the near-duplicate rule of ADR-0010, build_flights, daily_kpis, quality; DAG `adsb_hourly_partitions` takes over `make hive-partitions`).

### 2026-12-16 — 5.4 Hive partition registration ✅
- Done: `infra/scripts/hive-partitions.sh` + `make hive-partitions [TABLES="…" SYNC=1]`: per table `SHOW PARTITIONS` → `MSCK REPAIR TABLE adsb.<t> ADD PARTITIONS` (or `SYNC`) → `SHOW PARTITIONS`, prints the count, the added/dropped partitions and the newest one; fails on any `Error:`. Default tables: `raw_live_positions`, `raw_live_invalid` (the ones Flink job 2 writes; Phase 6 Spark jobs register their own). Shared `infra/scripts/hive-lib.sh` (compose command, filtered `beeline()`, `fail`, `require_hiveserver2`), now also used by `hive-ddl.sh`. Docs: RUNBOOK §3, DATA_CONTRACTS §11, CLAUDE.md §8. The Airflow DAG `adsb_hourly_partitions` (Phase 6) will run the same statement.
- Evidence: first run on the 5.3 state → `+0 new` (idempotent, ≈ 37 s). ×10 replay of 2026-12-13 for 180 s (8,889 events) → `make hive-partitions` → `raw_live_positions 7 partitions +1 new (newest dt=2026-12-16/hour=14)`; at that moment the hour held one committed file (166 rows, readable) and one hidden `.inprogress` file (ignored by Hive). After the next checkpoint: rerun `+0 new`; **Hive 390,290 valid + 41 invalid = 390,331 = Kafka end offsets**, distinct `(kafka_partition, kafka_offset)` = 390,290. `SYNC=1` exit 0 with nothing dropped; unknown table → `Table not found`, exit 2. `make lint-infra` clean; `make hive-ddl` still `7 tables OK` after the refactor.
- Next: Phase 5 acceptance (ARCHITECTURE Phase 5): 15-min replay → Parquet present, no `.inprogress` older than 10 min, beeline count ≈ Kafka; then the NodeManager-kill drill (needs the owner's choice: restart from the retained checkpoint vs Flink ZooKeeper HA).

### 2026-12-16 — 5.3 Hive DDL: database `adsb` + 7 external tables ✅
- Done: `batch/sql/00_database.sql` … `40_dq_results.sql`: `raw_live_positions`, `raw_live_invalid` (addition: rejected records), `raw_official_positions` (`dt`, `instance`), `clean_positions`, `flights`, `daily_kpis` (long format = InfluxDB `adsb_daily`), `dq_results`; all EXTERNAL Parquet/Snappy, purge off, locations from `${hivevar:data_root}`, column comments. `infra/scripts/hive-ddl.sh` + `make hive-ddl` (pipes the files to beeline, filters the image's log4j chatter, keeps beeline's exit code, then checks type/location/partition columns of each table). `make beeline` documented. Hive runs as HDFS user **`hive`** (compose comment, `init-hdfs.sh`: owner of `/user/hive/*` and scratch root `/tmp/hive` 733). Docs: DATA_CONTRACTS §11, RUNBOOK §3 (command, trap 4), ADR-0012 decision 4, CLAUDE.md §8.
- Evidence: `make hive-ddl` → 7 × `check adsb.<table> <location> partitions=… OK`, `hive-ddl: 7 tables OK`; second and third runs identical, exit 0; a failing query exits 2 with the `Error:` line. One-off `MSCK REPAIR` (5.4 automates it) → 6 partitions `2026-12-15/15` … `2026-12-16/08`. **Hive `raw_live_positions` 381,401 + `raw_live_invalid` 41 = 381,442 = Kafka end offsets**; distinct `(kafka_partition, kafka_offset)` = 381,401 (no archiver duplicates); distinct `event_id` 381,397 (4 events reached Kafka twice, e.g. the `DEMODUP1` copies of 3.x: kept in raw by design). Tez local query over all partitions ≈ 30 s; HiveServer2 1.01 GiB / 1.5 GiB afterwards.
- Issues / decisions: (1) `MSCK REPAIR` failed `User: hadoop is not allowed to impersonate hadoop`: with `HADOOP_USER_NAME` set, Hive builds a proxy login for every HDFS call. Fixed by running Hive as plain user `hive` (read-only on `/data`) instead of adding a proxy-user rule to the NameNode (would need an HDFS config reload while both Flink jobs depend on it). (2) Then HiveServer2 could not use `/tmp/hive/_resultscache_` left by the old identity (700, owner `hadoop`) → `init-hdfs.sh` owns `/tmp/hive` for `hive`; HiveServer2 recovered by itself. (3) The image's log4j debug output cannot be turned off from outside; filtered in the script.
- Next: 5.4 partition registration script (`make hive-partitions`: hourly, only existing folders, idempotent), then Phase 5 acceptance (15-min replay, count ≈ Kafka, NodeManager kill).

### 2026-12-16 — 5.2 Hive metastore + HiveServer2 ✅
- Done: `infra/docker/hive` (`adsb/hive:4.1.0` = official `apache/hive:4.1.0` + pgjdbc **42.7.15**, downloaded by hand into `dist/` (git-ignored), SHA-1 checked in the build). `infra/config/hive/hive-site.xml` (metastore DB from `${env.HIVE_METASTORE_*}`, no password in the file; warehouse `/user/hive/warehouse`, external `/user/hive/external`; doAs off; Tez **local mode** in HiveServer2; `hive.compute.query.using.stats=false`; scratch `/tmp/hive` on HDFS). Compose `x-hive` + `hive-metastore` (Thrift 9083, `schematool -initOrUpgradeSchema` on every start, health = port open) + `hiveserver2` (JDBC `127.0.0.1:10000`, UI `10002`, health = UI), profile `batch`, no volumes, user `hadoop` for HDFS. `make beeline [SQL=…]`; `init-hdfs.sh` `/user/hive/{,warehouse,external}`; `status.sh` lists the UI; `.env.example` `HIVE_METASTORE_*`/`HIVESERVER2_*` (compose defaults). ADR-0012 (Hive = catalog + ad-hoc SQL, Tez local mode), accepted by the owner. Docs: RUNBOOK §3 (commands, prerequisites, the image's three traps), §4.3; VERSIONS (pgjdbc row, open check closed).
- Evidence: build `sha1sum … OK`; both services healthy; `make beeline SQL="show databases"` → `default` (≈ 4 s); metastore log `Metastore connection URL: jdbc:postgresql://postgres:5432/metastore`, `Initialized Hive Metastore Server schema successfully`; Postgres `metastore."VERSION"` = `4.1.0`. HiveServer2 survives `docker restart` (healthy, restarts 0). Memory idle: metastore 260 MiB / 768, HiveServer2 403 MiB / 1.5 GiB; nodemanager 1.51 GiB with job 2 running. `make lint-infra` clean.
- Issues / decisions (fixed in a side session, re-checked here): (1) the image's entrypoint links `HIVE_CUSTOM_CONF_DIR` with `find`, which the image lacks → config ignored, metastore fell back to Derby (`ERROR 42X01`); files are now mounted straight into `/opt/hive/conf`; Postgres was not touched by the failed attempt. (2) HiveServer2 refused by the metastore on `get_current_notificationEventId` ("User hadoop is not allowed") → `metastore.event.db.notification.api.auth=false`. (3) Restart loop on a stale pid file (new server is pid 1 again) → `HIVESERVER2_PID_DIR` on a tmpfs. Not yet exercised: a Tez query over HDFS data (comes with the DDL in 5.3).
- Next: 5.3 Hive DDL in `batch/sql/` (database `adsb`, external Parquet tables incl. `raw_live_invalid`), then a `count(*)` vs Kafka.

### 2026-12-16 — 5.1 Archive job (Flink job 2 `hdfs-archiver`) → Parquet on HDFS ✅
- Done: `streaming/archive-job`: `ArchiveJob` (KafkaSource group `hdfs-archiver`, committed offsets else **earliest**, exactly-once checkpoints every 300 s), `RawRecordDeserializer` (keeps partition/offset/timestamp), `ArchiveParseFunction` (same parser + schema as job 1; time-window rule against the **Kafka timestamp** so re-reads give the same verdict; metrics `archivedValid`, `archivedInvalid_<reason>`), `HourBucketAssigner` (`dt=YYYY-MM-DD/hour=HH`, UTC of `event_ts`; invalid rows by Kafka time), `ArchivePipeline` (two `FileSink`s, Parquet bulk format, `OnCheckpointRollingPolicy`, `part-*.parquet`), `parquet/` (own `WriteSupport`, no Avro, Snappy; schemas `raw_live_position_v1` = event v1 + `kafka_partition/offset/ts`, `raw_live_invalid_v1`). Shared `common/config/JobArgs` (job 1's `JobConfig` now delegates to it). Deps: `flink-parquet` 2.2.2 (parquet-hadoop 1.15.2, protobuf excluded), `hadoop-common` 3.4.3 provided, `hadoop-mapreduce-client-core` test-only. `flink-job.sh` + `make submit-/stop-/status-archive` (JM 768 MiB, TM 1 GiB, 1 slot, heap backend; status shows newest partitions and stale in-progress files). `init-hdfs.sh`: `/data/raw/live_invalid`. Compose/`.env.example`: `ARCHIVE_*`. Docs: DATA_CONTRACTS §10, RUNBOOK §3/§4.3, VERSIONS, CLAUDE.md §8.
- Evidence: `mvn verify` BUILD SUCCESS, 176 tests (archive-job 15: config, buckets at hour/midnight edges, Kafka-time window, invalid rows, Parquet round trip of every column + NULLs + Snappy, MiniCluster: folders, no hidden files left, every `(partition, offset)` once, second run writes identical rows); job jar 34 MB. Live on YARN `application_…_0005`: first start read the whole retained topic (back to `dt=2026-12-15/hour=15`) + ×10 replay; checkpoint #1 1.2 s / 8 KB; **Kafka 381,442 messages = 381,401 valid + 41 invalid (schema_violation)**; 6 Parquet files in `/data/raw/live` (31 MB) + 5 in `/data/raw/live_invalid`; in-progress files older than 10 min: 0. Nodemanager 1.51 GiB with job 2 alone.
- Issues / decisions: (1) Parquet's reader (tests) needs `hadoop-mapreduce-client-core`, the writer does not; YARN's default classpath has no MapReduce jars, so it stays test-scope. (2) Raw zone keeps duplicates on purpose (Spark `clean` dedupes, ADR-0010). (3) No Flink HA: a JobManager restart by YARN starts without the checkpoint; relevant for the NodeManager-kill acceptance drill (decide at Phase 5 acceptance: restart from the retained checkpoint as in RUNBOOK §5.2, or Flink ZooKeeper HA, which would need the owner's OK).
- Next: 5.2 Hive metastore + HiveServer2 (Postgres JDBC driver, `schematool -initSchema`).

### 2026-12-16 — 4.4 Lookup CLI + Phase 4 acceptance ✅ (Phase 4 done)
- Done: `tools/aircraft_lookup.py` (stdlib only; HBase REST: `GET /adsb:aircraft/<hex>` + scan `[hex#, hex$)` limit 5 → state, today's counters, last 5 flights newest first; Africa/Cairo times, falls back to UTC without tz data; plain-ASCII output for Windows consoles; `--json`, `--repeat N`, `--flights N`; exit 0/1/2), `make lookup HEX=… [REPEAT=…]` (reads `HBASE_REST_HOST_PORT`, uses `127.0.0.1`). 19 unit tests (`tests/unit/tools/`, fake GET, recorded REST fixtures `tests/fixtures/hbase_rest/`). `tools` added to ruff/black/coverage. RUNBOOK commands, DATA_CONTRACTS §9.1 REST lookups.
- Acceptance (ARCHITECTURE Phase 4), ×10 demo replay of 2026-12-13 with job 1 on YARN:
  1. `status 'simple'` → `active master: hbase-master:16000`, `1 live servers`, `0 dead servers`; `get 'adsb:aircraft','40021b'` → `s:callsign VPCDJ`, `s:alt_ft 42975`, `c:positions_today 84` while the replay ran ✅
  2. `make lookup HEX=40021b REPEAT=10` → `first 170 ms, warm median 34 ms, warm max 50 ms` (< 100 ms warm ✅; the first call includes the new TCP connection and Python start-up path through WSL → Windows port forwarding) ✅
  3. Restart without duplicates: MiniCluster "second run writes exactly the same rows" + live stop-with-savepoint/resume (4.3); at +25 min 602 flights, 74 closed, 5 aircraft with a 2nd flight (e.g. `06a08d`: QTR50P closed 09:33, QTR60B from 09:54 Cairo), **0 duplicates** ✅
- Tests: `make test-python` 116 passed (tools 90 % coverage); `make lint-python` clean.
- Next: tag `phase-4-done`, then Phase 5 (archive job → Parquet on HDFS + Hive). Open items unchanged: ADR-0008 latency (Phase 8), Spark clean near-duplicate rule (Phase 5/6), Grafana v2 ideas (Phase 7), resume Windows Update on 2026-12-20.

### 2026-12-16 — 4.3 HBase sink + aircraft state + flight sessions ✅
- Done: `streaming/sinks` `hbase/`: `HBaseRow` (POJO: table, key, event-time timestamp, `family:qualifier` → text), `HBaseSinkConfig` (RPC registry `hbase-master:16000`, 2 MiB buffer, flush 1 s, op timeout 60 s, RPC 10 s, 5 retries), `HBaseSink` (Sink V2; flush + wait on every checkpoint; metrics `hbaseRowsWritten`/`hbaseFlushes`/`hbaseLastFlushMs`), `BufferedHBaseClient` (one `BufferedMutator` per table, background errors fail the task), `Puts`. Dependency `hbase-shaded-client` 2.6.7-hadoop3 (job jar 30 → 100 MB). `realtime-job`: `RowKeys`, `FlightSessionizer` (gap 20 min, origin/destination = airport at first/last report ≤ 3,000 ft), `HBaseStateRules` (state row ≤ 1/10 s, flight row ≤ 1/60 s + start + closed, daily counters as absolute values), `AircraftStateFunction` (keyed 2-input: reports + alerts; event-time gap timer; state TTL 26 h), `HBaseRows`; wired as operator `aircraft-state` → sink `hbase`. Job args + `flink-client` env `HBASE_BOOTSTRAP_SERVERS`, `HBASE_TABLE_*`. ADR-0011. Docs: DATA_CONTRACTS §8 (args, metrics), §9.1 (columns); RUNBOOK §5.3; VERSIONS.
- Evidence: `mvn verify` BUILD SUCCESS: sinks 32 tests (7 new: Put conversion, config, writer flush/failure, MiniCluster), realtime-job 54 (11 new `HBaseStateRulesTest`; `PipelineMiniClusterTest` +3: latest state + counters (A: 13 state rows, `positions_today` 25, `squawk_7700=1`; B: `rapid_descent=1`, `signal_lost=2`), one flight per aircraft closed at the end (C: origin HECA, max 1,500 ft, 7 positions), and the **second run of the job writes exactly the same rows**). Live on YARN (`application_…_0003/0004`), restored from a Phase 3 savepoint, ×10 demo replay: HBase 180 aircraft / 138 flights after ~2 min; `stop-realtime` → resume from savepoint `savepoint-a22034-…` during the replay → 330 flights of 330 aircraft, 0 duplicates; checkpoints `completed 2 failed 0`; 129 aircraft rows updated in the last 60 s, newest 7.9 s old; REST `GET /adsb:aircraft/<hex>` 17–33 ms via `127.0.0.1` (via `localhost` ≈ 250 ms: Windows tries IPv6 `::1` first).
- Issues / decisions: (1) Determinism bug caught before the first run: alert rows were stamped with "the highest event time seen", which depends on how the two inputs interleave → state cells now use the report's time, alert counters the alert's time. (2) Counters per UTC day (`alerts_today`) instead of ARCHITECTURE's `alerts_total` (a total would silently restart when the 26 h state expires); confirmed by the owner 2026-12-16; ARCHITECTURE §3.5 updated (also notes the 4-region split of `flights`). (3) `mvn compile` fetched only compile-scope jars; `jakarta.activation-api` (44 kB, runtime) came with the first `verify`. (4) No closed flight live yet at the time of the check: replay timestamps are wall-clock (ADR-0009), so the 20 min gap is 20 real minutes (closing is covered by the MiniCluster test).
- Next: 4.4 lookup CLI (`tools/aircraft_lookup.py` over REST on `127.0.0.1`), then Phase 4 acceptance.

### 2026-12-16 — 4.2 HBase namespace + tables ✅
- Done: `infra/scripts/create-hbase-tables.sh` (wrapper, runs in `hbase-master`) + `create-hbase-tables.rb` (JRuby on the Java Admin API, run with `hbase org.jruby.Main`), `make hbase-tables`. Namespace `adsb`; `adsb:aircraft` families `s` (in-memory, FAST_DIFF) + `c`, pre-split 8 on `2 4 6 8 a c e`; `adsb:flights` family `f`, TTL 365 d, pre-split 4 on `4 8 c` (addition: ARCHITECTURE asks only for `aircraft`). All families: 1 version, row bloom filter, Snappy. Idempotent (never drops/alters), then checks families/regions/TTL/enabled, exit 1 on a mismatch. Docs: DATA_CONTRACTS §9 (+ table of contents fixed), RUNBOOK §3.
- Evidence: run 1 → `created`, runs 2 and 3 → `exists (left unchanged)` + `check adsb:aircraft families=c,s regions=8 ttl=forever enabled=true OK`, `check adsb:flights families=f regions=4 ttl=365d enabled=true OK`, exit 0. Create path re-tested on a throwaway namespace `adsbtest` (created, checked OK, `describe` shows SNAPPY / FAST_DIFF / IN_MEMORY / `TTL => '31536000 SECONDS (365 DAYS)'`, then dropped). `list_regions 'adsb:aircraft'` → 8 ranges; put/get of `4b1814` works, `locate_region` puts `~2a0001` in region `e..`; test rows deleted (`count` 0). Snappy: `CompressionTest … snappy` → SUCCESS. shellcheck clean.
- Issues / decisions: (1) Piping commands into `hbase shell` echoes every line (IRB), and `list_namespace` returns nil → plain JRuby script via `hbase org.jruby.Main` on the Admin API: quiet, and its checks can fail the run. (2) The client warns `ZKConnectionRegistry is deprecated` (HBase 2.5+ prefers the RPC registry via `hbase.client.bootstrap.servers`); the ZooKeeper registry still works in 2.6. Decide for the Flink sink in 4.3.
- Next: 4.3 HBase sink + flight sessions (plan first: columns, write rate, ADR-0011).

### 2026-12-16 — 4.1 HBase 2.6.7 image + master / regionserver / REST ✅
- Done: `infra/docker/hbase` (`adsb/hbase:2.6.7`, FROM `eclipse-temurin:11.0.33.1_1-jre-jammy`; tarball downloaded by hand into `dist/` (git-ignored), SHA-512 checked in the build; docs removed; user `hadoop`, uid 1000). `entrypoint.sh` roles `master | regionserver | rest`, copies `core-site.xml` + `hdfs-site.xml` + `infra/config/hbase/hbase-site.xml` into `$HBASE_CONF_DIR` (`${env.X}` rendering like the Hadoop image). `hbase-site.xml`: distributed, rootdir `hdfs://namenode:8020/hbase`, ZooKeeper `zookeeper:2181` (`/hbase` znode), WAL provider `filesystem`, 10 handlers, REST on 8080 **read-only**. Compose services `hbase-master` (UI 16010), `hbase-regionserver` (UI 16030), `hbase-rest` (8080), profile `realtime`, no volumes (all data in HDFS), health checks: active master / RegionServer in the master's *live* list / REST `/version/cluster`. `.env.example`: `HBASE_*_MEM_LIMIT`/`HEAP`, `HBASE_REST_HOST_PORT`. `make hbase-shell`; `make status` lists the HBase UIs; `lint-infra` covers the new entrypoint. Docs: RUNBOOK §3 (prerequisites, commands, volumes), §4.1, §4.2, §4.3; VERSIONS (HBase row, JDK map).
- Evidence: image built 1.95 GB on disk / 860 MB content (download 368 MiB, SHA-512 `2e0835a3…454ed82d` matches Apache). `status 'simple'` → `1 live servers` `hbase-regionserver:16020`, `0 dead servers`, `regions: 2` (hbase:meta + namespace). Master JMX `tag.liveRegionServers: hbase-regionserver,16020,…`, `deadRegionServers: ""`. REST `{"Version":"2.6.7-hadoop3"}`; a PUT → HTTP 403 (read-only). HDFS `/hbase` has `MasterData`, `WALs`, `data`, `hbase.id`. 0 `ERROR`/`Exception` lines in the three logs. RegionServer restart → healthy again in ≈ 20 s, still 0 dead servers. Memory: master 230 MiB / 512, regionserver 280 MiB / 1 GiB, REST 185 MiB / 320. `make status` 13/13 healthy; shellcheck clean; compose valid.
- Issues / decisions: (1) First health checks never matched: HBase JMX prints `"key": "value"` (no space before the colon) → patterns use ` ?: ?`. (2) The RegionServer first registered as `adsb-hbase-regionserver-1.adsb-net` (the Master's reverse DNS); `hbase.unsafe.regionserver.hostname.disable.master.reversedns=true` makes it register as `hbase-regionserver`, the stable name clients connect to. (3) log4j2 declares file appenders under `/opt/hbase/logs` even with console logging → the directory exists and is writable; real logs go to `docker logs`. (4) Base is Temurin 11 JRE, not `adsb/hadoop`: the HBase tarball brings its own Hadoop 3.4.3 client, and an `adsb/hadoop` rebuild (new image id) would otherwise force an HBase rebuild.
- Next: 4.2 `create-hbase-tables.sh` (`adsb` namespace, `aircraft` pre-split 8, `flights` TTL 365 d).

### 2026-12-16 — Phase 3 acceptance demo ✅ (Phase 3 complete)
- Done: owner ran `make up PROFILE=realtime && make submit-realtime && make replay DATE=2026-12-13 SPEED=10 SCENARIO=demo DETACH=1`, then `make inject-fixtures` (new: 8 invalid fixtures + 1 event ×3 with the same `event_id`, hex `017ff9`, written to the spool as producer `acceptance`). New helpers: `make dedupe-check` (Flux) and job counters in `make status-realtime` (valid, DLQ by reason, dedupe drops, alerts); unit test `test_inject.py` (Python 94/94).
- Evidence (all 5 criteria pass):
  1. YARN `application_…_0002` `State : RUNNING`; Flink job RUNNING; checkpoints `completed 15  failed 0`, end-to-end p50 864 ms, max 1,340 ms (< 10 s).
  2. Map shows aircraft within seconds of the replay (69 aircraft in the last 2 min); `squawk_7700` DEMO7700 in the alerts table and as a red annotation (owner); InfluxDB `alerts` last hour: squawk_7700 1, rapid_descent 1, signal_lost 10.
  3. `adsb.positions.dlq`: all 8 fixture events with `"error_reason":"schema_violation"` and their `error_detail` (bad hex, lat, altitude, speed, squawk, source, missing `event_ts`, unknown field); counter `dlq_schema_violation` 10 = 8 fixtures + 2 real archive records with `gs_kt` > 800.
  4. Duplicates: `dedupeDroppedId` 2 (3 copies → 1), `make dedupe-check` → `_value 1`; plus the MiniCluster test (3.9).
- Issues / decisions: (1) In the rehearsal one checkpoint was counted as failed: it was triggered while tasks were still deploying (no history entry); the demo run had 0 failed. (2) The holding scenario (+8 min) was not part of the check. (3) Still open: ADR-0008 window-latency measurement (Phase 8 tuning), Spark `clean` must apply the near-duplicate rule (Phase 5/6).
- Next: owner tags `phase-3-done`; then Phase 4 (HBase per-aircraft state) — plan first.

### 2026-12-16 — 3.8 Grafana + Live airspace v1 ✅
- Done: compose service `grafana` (`grafana/grafana:13.4.0`, profiles realtime + batch, `127.0.0.1:3000`, 512 MiB, dark theme, Africa/Cairo, no calls home, volume `grafana-data`). Provisioning: datasource `InfluxDB adsb` (uid `influxdb-adsb`, Flux, read-only `INFLUXDB_GRAFANA_TOKEN`), file provider for `dashboards/json/` (folder ADS-B, UI saves off). `dashboards/json/live_airspace.json` (home dashboard, refresh 10 s, last 30 min): 6 stat tiles with sparklines (aircraft now, departures and arrivals in the last hour, alerts 15 min, emergency squawks 30 min with red background, military now), geomap of the latest position per aircraft in the last 2 min (plane icon rotated by track, colour by altitude band, details on click), alerts table (severity colours, readable alert names), aircraft by altitude band (stacked), arrivals/departures per airport (top 10), annotations for emergency squawks (red) and rapid descents (orange), variables country / altitude / airport, footer "Data: adsb.lol (ODbL 1.0)". One fixed colour per metric. `make up` refuses `GRAFANA_ADMIN_PASSWORD=change-me`. Docs: RUNBOOK §3, §4.1, §4.3, Dashboards; DATA_CONTRACTS §4, §7; VERSIONS.
- Evidence: Grafana healthy; datasource health `datasource is working. 2 buckets found`; dashboard provisioned in folder ADS-B and opens as home. Job 1 restored from savepoint + ×10 demo replay: every panel query run through `/api/ds/query` returns data (aircraft now 128, 161 aircraft on the map, 5 alert bands, movements LLBG 17/9 …, alerts table incl. `squawk_7700` DEMO7700, annotations: 7700 + rapid descents; variables: 12 countries, 4 airports). Browser check at 1600×1000: map, tiles, alerts table and charts render; the 7700 alert is red in the table and the tile, and shows as an annotation. Map points appear within seconds of the replay (no window). Memory: Grafana 335 MiB / 512 MiB. `make lint-infra` clean; 10/10 services healthy.
- Issues / decisions: (1) **`make up` killed running YARN jobs**: `--build` rebuilt `adsb/hadoop`, which gets a new image id on every build even without changes, so Compose recreated namenode/datanode/resourcemanager/nodemanager (seen twice: application ids changed). `make up` no longer passes `--build` (missing images are still built; `make build` after Dockerfile changes); verified that a second `make up` touches nothing. (2) Grafana needed more than 384 MiB at start-up → 512 MiB. (3) Kept for v2 (Phase 7 polish): altitude × time heatmap, airport names instead of ICAO codes, unified alerting rules.
- Next: Phase 3 acceptance demo with the owner, then tag `phase-3-done`.

### 2026-12-16 — 3.6 Job 1 on YARN: flink-client, checkpoints, submit/stop/status ✅
- Done: `infra/docker/flink-client` (`flink:2.2.2-java17` + Hadoop 3.4.3 client; compose service `flink-client`, profile `tools`, user `flink` acting as HDFS/YARN user `hadoop`). `infra/config/flink/config.yaml`: RocksDB incremental, checkpoints `hdfs://namenode:8020/flink/checkpoints` (2 kept, **retained on cancel**), savepoints `/flink/savepoints`, JM 1 GiB + TM 1.5 GiB with 2 slots (parallelism 2), RocksDB 25 % managed memory, `exponential-delay` restarts, 2 application attempts, JDK 17 in the containers. Interval 60 s + exactly-once stay in the job code. `infra/scripts/flink-job.sh` + `make submit-realtime [FROM=…]` / `stop-realtime` (savepoint) / `status-realtime` (YARN + job state + checkpoint stats over the RM proxy). Reference data shipped with `yarn.ship-files` (lands as `reference-data/` in each container's working dir). Job settings as program args; the InfluxDB token only as `containerized.master.env.INFLUXDB_TOKEN` (Flink masks it). Fix: rapid-descent alerts now have a 10 min cooldown per aircraft (+1 test, `AlertRulesTest` 13). Docs: RUNBOOK §3, §4.3, §5.2; VERSIONS §3.1; DATA_CONTRACTS §3.8 rule row; `.env.example` `FLINK_CLIENT_MEM_LIMIT`.
- Evidence (real stack): `make submit-realtime` → `application_…_0002`, job RUNNING in ≈ 30 s; TaskManager log `Reference data loaded from …/container_…/reference-data`; no token in any container log. Checkpoints: 11 completed, 0 failed, 0.6–1.7 s each, 2.5 MB at `…/chk-11`. ×10 demo replay (420 s, 42,671 events, 5 invalid): Kafka group `realtime-metrics` lag **0** on all 6 partitions; InfluxDB (last 20 min) 296 aircraft / 6,487 map points, `airspace` windows every 15 s (136 aircraft in the latest), 19 arrivals + 28 departures, `ingestion` events_in 42,666 + dlq 5; DLQ topic 5 messages; `adsb.alerts` (read_committed) carries `squawk_7700` DEMO7700, `rapid_descent` DEMODSC1, `holding` ×3, `signal_lost` over water ×7. Drills (RUNBOOK §5.2): stop with savepoint → resume (`Restoring job … from Savepoint 13`); YARN kill → resume from retained `chk-15` → continues at `chk-16`; upgrade with a state-class change restored from a savepoint. Nodemanager 1.64 GiB used with the job running. Offline `mvn verify` → BUILD SUCCESS, realtime-job **40/40**.
- Issues / decisions: (1) First submit failed with `LinkageError: loader constraint violation` (`OffsetResetStrategy`): YARN put the user jar on the system classpath as well → `yarn.classpath.include-user-jar: DISABLED`. (2) Real tracks with jumpy altitudes (74358d CHLE1B, 743592 CHLE1C) fired 34 `rapid_descent` alerts in 7 min because the rule re-armed after every normal report; with the 10 min cooldown the same replay gives 3 (DATA_CONTRACTS §3.8). (3) 743592 also reports `gs_kt` > 800 (5 events → DLQ): bad source data, handled as designed. (4) The ADR-0008 window-latency measurement is still open (with the 3.8 dashboard).
- Next: 3.8 Grafana provisioning (InfluxDB datasource with the read-only token) + Live Airspace dashboard v1, then the Phase 3 acceptance demo.

### 2026-12-15 — 3.7 InfluxDB container + `influx-setup.sh` ✅
- Done: compose service `influxdb` (`influxdb:2.7.12`, profiles realtime + batch, `127.0.0.1:8086`, 768 MiB limit, `GOMEMLIMIT` 600 MiB, write cache 256 MiB, usage reporting off, volumes `influxdb-data` + `influxdb-config`); first start creates org `adsb`, admin user/token and `adsb_live` (7 d) from `.env`. `infra/scripts/influx-setup.sh` + `make influx-setup` (idempotent): `adsb_live` 7 d, creates `adsb_daily` (infinite), finds or creates scoped tokens `adsb-pipelines-write` → `INFLUXDB_TOKEN` (write both) and `adsb-grafana-read` → `INFLUXDB_GRAFANA_TOKEN` (read both), writes them into `.env`, then proves the permissions with a `setup_check` point. `make up` refuses realtime/batch while the InfluxDB admin password/token are `change-me`. `HttpInfluxWriteClientLiveTest` + `make test-influx` (skipped unless `INFLUX_IT_URL` is set). Docs: RUNBOOK §3/§4, DATA_CONTRACTS §7 (buckets, tokens), `.env.example` (`INFLUXDB_ADMIN_TOKEN`, `INFLUXDB_GRAFANA_TOKEN`, memory).
- Evidence (compose project `adsbtest`, scratch env file, removed afterwards; the `adsb` stack untouched): shellcheck clean, compose valid, `influxdb` healthy; run 1 → `adsb_daily … (created)`, both tokens created, `check: … OK`; run 2 → both `exists, … up to date`; Grafana token blanked in the env file → `exists, written` (same token restored). `influx auth list`: pipeline token `[write:…/buckets/<live> write:…/buckets/<daily>]`, Grafana token `[read:… read:…]`. Memory 77 MiB / 768 MiB. Live client test **5/5**. Offline `mvn verify` → BUILD SUCCESS: common 75, sinks 25 (5 live tests skipped), realtime-job 39.
- Issues / decisions: (1) `docker compose exec` forwards stdin and swallowed the caller's input; the script's `influx` wrapper now reads `</dev/null`. (2) influxdb-client's query API needs a newer commons-io than Flink's test classpath; the sink only writes, so the live test reads back over plain HTTP instead. (3) The admin token is used only for setup (CLI config inside the container); jobs and Grafana get scoped tokens.
- Owner run on the real stack (2026-12-16): `make up PROFILE=realtime` → volumes `adsb_influxdb-data/-config` created, `adsb-influxdb-1 Healthy`; `make influx-setup` → `bucket adsb_live … retention 7d`, `bucket adsb_daily … (created)`, both tokens `created, written to .env`, `check: … OK`; `make test-influx` → **Tests run: 5, Failures: 0**; `make status` → **9/9 services healthy**; `make lint-infra` → shellcheck clean, `compose file: valid`. Owner also downloaded the full archive day `2026-12-13-prod-0` (`.tar.aa` 2,000,000,000 B sha256 af73f2a8…822e, `.tar.ab` 1,239,184,384 B sha256 b2c39f26…933b; 57,059 `trace_full` files) and removed the old `-head` sample.
- Next: 3.6 flink-client image + `make submit-realtime` (YARN application mode, RocksDB, 60 s exactly-once checkpoints on HDFS retained on cancel, reference data shipped with the job).

### 2026-12-15 — 3.9 MiniCluster job test ✅
- Done: `PipelineMiniClusterTest` runs the whole `Pipeline` on a Flink MiniCluster (parallelism 2, **Kryo disabled** → every record and state type is a Flink POJO). Input, 30 min old: aircraft A over Egypt (36,000 ft, squawk 7700 from +60 s) with a 1 ms near-duplicate, an exact duplicate and a late 7500 report; B over the sea at −6,000 fpm, then silent, first 3 lines sent twice; C taking off from HECA; 10 invalid records (8 invalid fixtures, a non-JSON line, an event 3 h old). Reference data = the hand-made test files (no download needed). `Pipeline` javadoc now states the input-order requirement.
- Evidence: `mvn -o -f streaming/pom.xml -B verify` → **BUILD SUCCESS**; `common` 75/75, `sinks` 20/20, `realtime-job` **39/39**. Job test asserts: DLQ = 10 (`schema_violation` 8, `parse_error` 1, `out_of_time_window` 1, stage `flink-realtime`); after dedupe A 26 (25 + late), B 13, C 7 events, all `event_id`s unique; airspace windows end exactly at T+15 … T+180 s for A and T+15 … T+120 s for B, each with `aircraft_count` 1, and window T+60 s sums to 3 aircraft; map points A 25 / B 13 / C 7 (late report skipped); 1 departure HECA at T+10 s; alerts exactly `squawk_7700` A +60 s, `rapid_descent` B +5 s, `signal_lost` B +360 s, no `squawk_7500`; Influx lines: 45 `aircraft_position`, 1 `airport_movements`, 3 `alerts`.
- Issues / decisions: (1) First run failed 5/8: the test source (1 task) fed the parser (2 tasks) round-robin, which reordered one aircraft's reports. The job is not affected (Kafka key = hex, source chained to the parser); the test now routes lines by hex like Kafka partitions. (2) The job must run inside a test method: `MiniClusterExtension` attaches the shared cluster per test, and `getExecutionEnvironment(conf)` starts a private cluster (it shut down before all results were read; warning "some data might be lost"). (3) `ingestion` (processing-time windows) is not asserted exactly: a short bounded job may end before a 15 s window fires.
- Next: 3.7 InfluxDB container + `influx-setup.sh` (org, buckets, tokens into `.env`), then 3.6 submit to YARN.

### 2026-12-15 — 3.3 + 3.5 Realtime job operators and Kafka sinks ✅ (runs on YARN from 3.6)
- Done: `streaming/realtime-job`: `Pipeline` (operator graph, no sources/sinks → testable) and `RealtimeJob` (Kafka source group `realtime-metrics`, committed offsets else latest; checkpoints 60 s exactly-once). Operators: `ParseFunction` (parser from 3.2 → DLQ side output + ingest ticks), watermarks 60 s / idleness 30 s, `DedupeFunction` (ADR-0010), `EnrichFunction`, airspace windows (sliding 1 min / 15 s → latest position per aircraft → count per country × band), `AircraftEventsFunction` (alerts, map positions ≤ 1 per 5 s, airport movements, signal-lost event-time timer), ingestion counts (15 s processing time). Pure, unit-tested rules: `AlertRules`, `DedupeRule`, `MovementDetector`, `PositionThrottle`. Outputs: `InfluxPoints` (5 measurements → one `InfluxSink`), `KafkaSinks` (alerts exactly-once with transactions, DLQ at-least-once), `AlertJson`, `JobConfig` (args → env → defaults, token hidden). ADR-0010 written; DATA_CONTRACTS §3.8 (alert record) and §8 (job settings and outputs); `.env.example` `REFERENCE_DATA_DIR`.
- Evidence: `mvn -o -f streaming/pom.xml -B verify` → **BUILD SUCCESS**; `common` 75/75, `sinks` 20/20, `realtime-job` **31/31** (`AlertRulesTest` 12: 7700/7600/7500 once per episode, rapid descent 2 reports / not at exactly −5,000 / not on one spike, the demo racetrack → exactly 1 `holding` after ~4 min, weaving / band change / 2 min gap → none, signal lost only over water above 10,000 ft; `SmallRulesTest` 6: 1 ms near-duplicate dropped, moved or > 2 s kept, departure/arrival incl. previous airport; `OutputFormatsTest` 7: exact line-protocol strings, alert JSON + Kafka key/timestamp, null DLQ key, airspace aggregate; `JobConfigTest` 5).
- Issues / decisions: (1) ARCHITECTURE §3.3 step 6 is implemented with simpler mechanics (DATA_CONTRACTS §8): movements are events summed in Grafana, `military` is a field of `airspace`, map points are throttled per aircraft (5 s) instead of a 15 s window. (2) `OffsetResetStrategy` is deprecated in kafka-clients 4.x but still required by connector 5.1.0-2.2 (warning suppressed). (3) Spark `clean` (Phase 6) must apply the same near-duplicate rule (ADR-0010). (4) The whole graph runs end to end only in the 3.9 MiniCluster test and on YARN (3.6).
- Next: 3.9 MiniCluster job test (fixture events incl. duplicates, late and invalid ones → windows, DLQ, alerts), then 3.7 InfluxDB container.

### 2026-12-15 — 3.4 Custom InfluxDB sink ✅ (real InfluxDB check comes with 3.7)
- Done: `streaming/sinks` `influx/`: `InfluxSink<T>` (Sink V2, `PointConverter<T>`, 1 s processing-time flush timer, gauges), `BatchWriter` (Flink-free engine: batch 5,000 / 1 s, 1 batch in flight with backpressure, retries for 0/429/5xx with capped exponential backoff, drop + count 400/413/422, fail on 401/403/404, `flush` waits = at-least-once), `LineProtocol` builder, `InfluxSinkConfig` (token hidden in `toString`), `HttpInfluxWriteClient` (influxdb-client-java 8.0.0 blocking write API, precision ms). DATA_CONTRACTS §7. `download.sh` now prints repo-relative paths.
- Reference data downloaded by the owner (2026-12-15) — sha256 below; `RealReferenceDataTest` 2/2 passed (Cairo → EGY, Troodos → CYP, near Ben Gurion → ISR, Mediterranean / Red Sea → water, HECA, LCLK, MSR → Egyptair); loading all three files takes ~2–7 s.
  - `ne_50m_admin_0_countries.geojson` 3e458fc036ad0a66411f2c1e6cac49c5d7bfb81cb1123bc513b22511a2b7fdeb (3,083,490 B)
  - `airports.csv` e6939b1ccde0e11bd577429408457b33a5cb874c51a09d78efebf0b3c6530fed (12,782,154 B)
  - `airlines.dat` 39be1a432e8b04ebc12860c29281c974a9cb52169c82b2456a835d66ab1548a1 (396,896 B)
- Evidence: `mvn -f streaming/pom.xml -B verify` → **BUILD SUCCESS**; `common` 75/75 (0 skipped), `sinks` **20/20** (`BatchWriterTest` 9: size batching, timer send, 3 retries with sleeps 0.5/1/2 s, retries exhausted → fail, 400 dropped, 401 fails next call, runtime error, in-flight backpressure; `LineProtocolTest` 5; `InfluxSinkConfigTest` 5; `InfluxSinkMiniClusterTest`: 23 elements, parallelism 2, batch 5 → 21 points written once, 2 skipped by the converter), `realtime-job` 1/1.
- Issues / decisions: (1) Bad data is dropped (not retried, not fatal) so a few malformed points cannot stop the dashboards; it shows in `influxPointsDropped`. (2) Exactly-once is not needed: same series + timestamp overwrites. (3) `HttpInfluxWriteClient` is only exercised against a real server in 3.7.
- Next: 3.3 realtime job operators (+ ADR-0010 dedupe option B), using the parser, enricher and this sink.

### 2026-12-15 — 3.2 `streaming/common`: event model, parser, validator, enrichment ✅
- Done: `PositionEvent` + `EnrichedEvent` (Flink POJOs); `EventParser` (JSON → canonical schema v1 via networknt → `event_ts` window [now − 2 h, now + 5 min]; errors `parse_error` / `schema_violation` / `out_of_time_window` with the readable `hex` for the DLQ key); `EventIds` (same sha1 string as Python); `DlqRecord` (DATA_CONTRACTS §3.7); enrichment `CountryIndex` (Natural Earth GeoJSON, JTS STRtree + prepared geometry, holes and MultiPolygons), `AirportIndex` (OurAirports large/medium, 0.5° grid, 15 km), `AirlineLookup` (OpenFlights, active row wins), `AltBand`, `FlightPhase`, `Enricher`, `ReferenceData.load(dir)`. `reference-data/download.sh` + README + `make reference-data` (~16 MB; Natural Earth pinned to v5.1.2, 1:50m). DATA_CONTRACTS §6 (enrichment rules and tag values), RUNBOOK §3 (commands + Phase 3 prerequisites), NOTICE (OpenFlights ODbL).
- Evidence: `mvn -f streaming/pom.xml -B verify` → **BUILD SUCCESS**; `common` **75 tests, 0 failures, 2 skipped** (`RealReferenceDataTest`, waits for `make reference-data`); the 4 valid fixtures parse and their `event_id`s equal the Python ones; all 8 invalid fixtures → `schema_violation` naming the right field; shellcheck clean on `download.sh`.
- Issues / decisions: (1) The invalid event fixtures keep the `event_id` of the valid event they were edited from, so id parity is checked on valid fixtures only. (2) Tag values avoid `<`/`>` (`lt_10k`, `gt_35k`). (3) Open for 3.6: how the reference files reach the YARN containers (ship with `yarn.ship-files` or bundle into the jar).
- Next: owner runs `make reference-data` and the Java tests (real-data test); then 3.4 InfluxDB sink.

### 2026-12-15 — 3.1 Maven multi-module `streaming/` ✅
- Done: parent `streaming/pom.xml` (groupId `skyline.adsb`, Java 17 `release`, every version pinned once, Jackson BOM, enforcer JDK 17 + Maven ≥ 3.9, spotless = google-java-format 1.37.0 AOSP checked at `verify`, shade config) + modules `common` (copies the canonical schema from `ingestion/common/schemas/` into the jar; `EventSchema`), `sinks` (empty package), `realtime-job` (skeleton `RealtimeJob`, MiniCluster smoke test), `archive-job` (skeleton, Phase 5). Make targets `test-java`, `lint-java`, `format-java`; `test`/`lint`/`format` now cover Python and Java. VERSIONS.md: Java pins + tooling table; `influxdb-client-java` check closed → 8.0.0.
- Decision: owner chose **option B** for the 1 ms `event_id` issue (Flink dedupe also drops same hex + same lat/lon within 2 s); DATA_CONTRACTS §1.5 updated, ADR-0010 comes with task 3.3.
- Evidence: `mvn -f streaming/pom.xml -B verify` → Reactor 5/5 SUCCESS, **BUILD SUCCESS**; `EventSchemaTest` 1/1, `MiniClusterSmokeTest` 1/1 (MiniCluster on JDK 17 in ~16 s). Checked inside `flink:2.2.2-java17`: `flink-dist` already contains `flink-connector-base` and the RocksDB backend → `provided`. Shaded `realtime-job` jar 34 MB contains the schema, `KafkaSource`, `KafkaProducer` (kafka-clients 4.2.0), `InfluxDBClient`; no Flink core classes.
- Issues: the first jar mixed jackson-core 2.22.4 (via the Kafka connector) with jackson-databind 2.23.1 → fixed by importing `jackson-bom` 2.23.1. The remaining shade "1 overlapping resource" warning is `META-INF/MANIFEST.MF` (expected).
- Next: 3.2 `streaming/common` (event POJO, parser, validator, enrichment) + `reference-data/download.sh`.

### 2026-12-15 — ADR-0009 approved
- Done: owner approved ADR-0009 (replay from a prepared regional set; replayed `event_ts` follows the wall clock). Status set to Accepted in the ADR and the index.
- Open: the 1 ms `event_id` issue for live mode (DATA_CONTRACTS §1.5) is still undecided; it does not block Phase 3.
- Next: Phase 3 (real-time pipeline) in a fresh session.

### 2026-12-15 — Phase 2 acceptance: supervised poller run ✅ (Phase 2 complete)
- Done: with the owner's OK, `poller --max-calls 5 --interval-s 60` (no key, `SOURCE_MODE=live`), rotating the 3 circles of `ADSB_QUERY_POINTS`.
- Evidence: 5 attempts, **5 × HTTP 200**, 0 rate-limited, 0 errors; events per call 37 / 73 / 0 / 37 / 79 → **226 written, 0 invalid**; `live-20261215-15.ndjson` = 226 lines; `adsb.positions.raw` 31,483 → **31,709 (+226)**; records keyed by hex with `"source":"live"`; budget file holds 5 attempts (445 of 450 left), persisted on volume `adsb_poller-state`.
- Issues / decisions: (1) The Upper Egypt circle (25.5, 32.5, 250 nm) returned 0 aircraft at 15:41 UTC (sparse receiver coverage there); keep it for now, re-check in Phase 8's 24 h live run. (2) Still open for the owner: ADR-0009 (Proposed) and the 1 ms `event_id` issue (DATA_CONTRACTS §1.5); neither blocks Phase 3.
- Next: owner commits this log entry and pushes; Phase 3 (real-time pipeline) in a fresh session. Phase 3 needs `flink:2.2.2-java17`, `influxdb:2.7.12`, `grafana/grafana:13.4.0`.

### 2026-12-15 — Phase 2 ingestion (tasks 2.1–2.6) — acceptance 3/4 ✅ (poller run: see entry above)
- Done: `ingestion/common` (pydantic model v1 = canonical JSON Schema, `event_id`, spool writer with hourly per-producer files + fsync policy + retention, env config, JSON logs, Prometheus metrics); **replayer** `prepare` (streams the split tar once, regional filter, hourly sorted sets, ADR-0009) and `run` (×1–×60, `--start`, `--loop`, `--duration-s`, demo scenarios merged in time order); **poller** (rotating circles, persisted rolling 24 h budget, `Retry-After`, backoff 1 s → 5 min, `User-Agent`, refuses unless `SOURCE_MODE=live`); **Flume** image (Temurin 11.0.33, SHA-512-checked tarball) + `flume.conf` (Taildir → File channel → Kafka, key = hex via `regex_extractor`); compose services `flume` (realtime + batch profiles), `replayer`, `replay-prepare`, `poller` (profile `tools`), volumes `spool`, `flume-data`, `poller-state`; Make targets `replay-prepare`, `replay`, `replay-stop`, `poll`, `ingest-check`, `test`, `lint`, `format`; 92 unit tests; docs (DATA_CONTRACTS §3.4 fix, §1.5 open issue, §5 spool/Flume; RUNBOOK §3, §4.3, §5.1; VERSIONS pins + Flume check; ADR-0009 proposed).
- Evidence: `make test` → **92 passed**, coverage 97 % total, **100 %** for `api_mapping`, `trace_mapping`, `common/mapping`, `budget`; `make lint` + `make lint-infra` clean. Mapping reproduces the Phase 0 numbers (32,420 trace events, 1 violation; API 31/82/0 events, all valid) and the 4 valid example events byte for byte. `make replay-prepare` equivalent: 57,059 traces / 87.7 M rows → 1,525 aircraft / 615,664 rows in 274 s. `make up PROFILE=realtime` → **8/8 healthy**. Replay ×10, 5 min, `SCENARIO=demo`, Flume restarted + `kill -9` mid-run → `make ingest-check`: **Spool 31483 = Kafka 31483, difference 0**; records keyed by hex, 31,483 unique `event_id`s, 0 invalid, max replay lag 0.87 s.
- Issues / decisions: (1) DATA_CONTRACTS §3.4's replay shift was only correct at ×1 (events would land in the future at ×10 and be DLQ'd) → `event_ts` follows the wall clock (ADR-0009, **needs owner approval**). (2) Live API: the same position via two circles gets `event_ts` 1 ms apart → different `event_id`s; open decision (DATA_CONTRACTS §1.5). (3) Flume 1.11: env vars are `${env:VAR}`; `flume-ng` forces `-Xmx20m` unless `conf/flume-env.sh` sets `JAVA_OPTS`. (4) Producers write invalid events too (counted); the DLQ is Flink's job. (5) The owner has no API key, so the poller acceptance item becomes "≤ 5 calls with no key", run only with the owner's OK.
- Next: owner OK → `make poll SOURCE_MODE=live CALLS=5` (≤ 5 calls) and check Kafka; decide ADR-0009 and the 1 ms `event_id` issue; commit Phase 2; then Phase 3.

### 2026-12-15 — Phase 1 core infrastructure ✅ (tasks 1.1–1.7)
- Done: `infra/docker-compose.yml` (core services without a profile, so they always start; `realtime`/`batch`/`monitoring` profiles reserved), custom Hadoop image `adsb/hadoop:3.4.3` (JDK 11 daemons + JDK 17 at `/opt/jdk-17`, one image for 4 roles), configs in `infra/config/hadoop/`, ZooKeeper 3.8.6, Kafka 4.4.0 KRaft, Postgres 17.12 with `metastore` + `airflow` DBs/users, scripts `create-topics.sh`, `init-hdfs.sh`, `postgres-init.sh`, `status.sh`, `smoke-core.sh`; Make targets `up`, `down`, `status`, `topics`, `hdfs-init`, `smoke-core`, `logs`, `lint-infra`. Docs: RUNBOOK §1–4 (host profile, start/stop, health checks, memory budget), DATA_CONTRACTS §4 (Kafka topics), ADR-0002 note on HDFS/YARN HA with ZooKeeper, VERSIONS checks.
- Host prep (verified, done before this phase): WSL 16 GB / 8 CPUs, Docker disk on `D:\Docker\DockerDesktopWSL`.
- Evidence (after a full `make down` → `make up PROFILE=core`): 7/7 healthy in ≈ 30 s; `make smoke-core` → **16 passed, 0 failed**: `Live datanodes (1)`; `/data` zones present; HDFS write/read; `Total Nodes:1 … RUNNING`; `Estimated value of Pi is 3.8` (MapReduce on YARN); YARN container on `openjdk version "17.0.21.1"`; ZooKeeper `Mode: standalone`; topics raw 6 / dlq 3 / alerts 3 partitions with retention 604800000 / 1209600000 / 2592000000 ms; Kafka produce→consume round trip; `metastore|hive` and `airflow|airflow` logins. Topic IDs and HDFS directories unchanged across the restart (data survives `make down`). Idle memory ≈ 1.3 GiB (RUNBOOK §4.3). `make lint-infra`: shellcheck v0.11.0 clean, compose valid.
- Issues / decisions: (1) `${env.NAME}` in `yarn-site.xml` worked for daemons but **YARN job containers don't inherit those variables** (MRAppMaster: `NumberFormatException: "${env.YARN_MAX_ALLOCATION_MB}"`) → the entrypoint now renders the placeholders into plain values at start-up. (2) Restart deadlock: NameNode "healthy = out of safe mode" vs DataNode waiting for a healthy NameNode → NameNode health = active; DataNode health = registered + HDFS out of safe mode; YARN waits for the DataNode. (3) Hive `schematool` check moved to Phase 5 (owner OK). (4) Slow connection (~0.25 MB/s) made the 5 base images take ~2 h; later-phase images (~4.6 GB) not downloaded yet, owner to decide. (5) Windows Update paused until 2026-12-20 to free bandwidth: **resume it after this phase**.
- Next: owner commits Phase 1, pre-flight check, PR `phase-1/core-infra` → `main`; then Phase 2 (ingestion) in a fresh session.

### 2026-12-15 — 0.7 ADRs + Phase 0 acceptance ✅
- Done: ADR-0001 … ADR-0008 in `docs/adr/` (titles as in ARCHITECTURE §6, each 40–49 lines: context, decision, consequences, alternatives) + `docs/adr/README.md` index. Each ADR cites Phase 0 evidence (VERSIONS D1–D6, API quota, archive findings). Window settings added to `.env.example` (`WINDOW_SIZE_S`, `WINDOW_SLIDE_S`, `WATERMARK_OUT_OF_ORDERNESS_S`).
- **Phase 0 acceptance:** layout matches CLAUDE.md §4 (24/24 folders, all top-level files) ✅ · VERSIONS.md, DATA_CONTRACTS.md and 8 ADRs exist ✅ · fixtures 1.2 MB < 5 MB ✅ · versions approved 2026-12-14 ✅.
- Issues: ADR-0008 found that 15 s slide + 60 s out-of-orderness can delay window counts up to ~75 s, over Goal 1 (≤ 1 min). The map is unaffected. Measure in Phase 3 and propose a smaller out-of-orderness (needs owner approval).
- Next: merge PR #2 (phase-0/bootstrap → main), then Phase 1 host prep (WSL 16 GB, Docker disk on D:) and core infrastructure.

### 2026-12-15 — 0.6 Event schema v1 + mappings
- Done: canonical JSON Schema `ingestion/common/schemas/position_event.v1.schema.json` (draft 2020-12, strict), `DATA_CONTRACTS.md` §3 (field table, `event_id` canonical string, API → event and trace → event mappings, replay time shift, DLQ envelope), example events in `tests/fixtures/events/` (4 valid, 8 invalid).
- Evidence: a prototype mapper ran on every fixture record and validated each event with jsonschema 4.19.2: API 113 events → 0 violations; traces 32,420 events → 1 violation (gs 807.9 kt, a one-sample spike = correct DLQ case); 0 duplicate event_ids; callsign known on 99.9 % of trace rows thanks to carry-forward. Each invalid example fails for its stated reason.
- Issues / decisions: two optional fields beyond CLAUDE.md §7, **approved by the owner 2026-12-15**: `db_flags` (needed for the military count) and `source_event_ts` (original archive time of replayed events). The `event_ts` time-window check stays a runtime rule in Flink (clock-dependent).
- Next: 0.7 ADR-0001 … ADR-0008.

### 2026-12-15 — 0.5 Archive trace format
- Done: `docs/DATA_CONTRACTS.md` §2 (releases, tar layout, trace document, 14-column row format, replayer/Spark rules). 20 region traces in `tests/fixtures/traces/` (1.08 MB; fixtures total 1.2 MB < 5 MB).
- Evidence: a full prod-0 day is 3.2–3.8 GB (> 2 GB), so instead of downloading a whole day I walked the tar headers with HTTP Range requests and downloaded only 150 MB starting at the first trace (byte 767,173,632 of `v2026.12.13-…-prod-0.tar.aa`): 3,576 traces, 5.5 M rows, all rows length 14, all files gzip.
- Issues / decisions: (1) `v2026.12.10-…-staging-0` (302 MB, downloaded first) had **no trace files**, so the batch sensor must validate content, not just existence. (2) Instances are `prod-0`, `staging-0`, `mlatonly-0` (no `prod-1`); CLAUDE.md §3 corrected. (3) Heatmaps (~730 MB) come before traces in the tar. (4) Callsign/squawk appear only in sparse `details` objects, so the replayer must carry them forward. (5) No emergency squawks in the sample, so alert tests will use synthetic scenarios.
- Next: 0.6 event schema v1 + field mappings.

### 2026-12-14 — 0.4 adsb.lol API contract
- Done: `docs/DATA_CONTRACTS.md` §1 (endpoints, quota windows, 429 behavior, response + aircraft fields, parser edge cases, coverage analysis) from the OpenAPI 3.1 spec at `/api/openapi.json` (v0.0.2). 3 fixtures in `tests/fixtures/api/` (77 KB).
- Evidence: 3 live calls, all HTTP 200: Cairo 250 nm → 31 aircraft, East Med 250 nm → 82 aircraft, squawk 7700 → 0. Spec: max radius 250 nm; unkeyed windows 30 s / 1 min / 1 h / 1 day; 429 + `Retry-After`.
- Issues / decisions: (1) successful responses carry **no quota headers**, so the poller must count its own requests (persisted). (2) Overlapping circles returned the same 31 aircraft twice, which confirms dedupe by `event_id` is needed. (3) `alt_baro` can be the string `"ground"`; `track`/`baro_rate` are missing on the ground. (4) With no key, ~3 circles × 480 calls/day = a ~9 min refresh, so the live API is for smoke tests only and replay stays the default.
- Next: 0.5 archive traces (one day, one instance; ask the owner first if > 2 GB).

### 2026-12-14 — 0.3 VERSIONS.md approved
- Done: owner approved D1–D6 as recommended (keep Flume 1.11.0; connector 5.1.0-2.2; Hadoop 3.4.3 with JDK 11 + 17; InfluxDB 2.7.12; Hive 4.1.0; Flink 2.2.2). VERSIONS.md status set to Approved; CLAUDE.md §2 connector version corrected.
- Next: 0.4 adsb.lol API contract + ≤ 3 live calls as fixtures.

### 2026-12-14 — 0.3 VERSIONS.md (draft)
- Done: `docs/VERSIONS.md` with pinned versions, image tags, 5 compatibility matrices, JDK runtime map, decisions D1–D6, and open checks per phase.
- Evidence: versions read from Maven Central metadata and release POMs, PyPI JSON and the Docker Hub tags API (all 21 image tags → HTTP 200). Key pins: Kafka 4.4.0, Flink 2.2.2 + Kafka connector 5.1.0-2.2, Hadoop 3.4.3, HBase 2.6.7-hadoop3, ZK 3.8.6, Hive 4.1.0, Spark 4.3.0, Airflow 3.4.1, InfluxDB 2.7.12.
- Issues / decisions: (1) Flume dormant since 2024-10-10 → D1. (2) CLAUDE.md connector `4.0.x-2.0` is outdated for Flink 2.2 → 5.1.0-2.2. (3) Hadoop 3.4 daemons support JDK 8/11 only → JDK 11 daemons + JDK 17 for Flink/Spark YARN containers. (4) Hive 4.2 needs JDK 21 and Spark 4.3 supports a metastore ≤ 4.1.0 → Hive 4.1.0.
- Next: owner approves D1–D6; then 0.4 (adsb.lol API contract).

### 2026-12-14 — 0.2 Repo skeleton
- Done: full layout from CLAUDE.md §4 (empty dirs hold `.gitkeep`), `.editorconfig`, `.env.example` (all known variables, no-key API defaults: budget 450/day, poll 180 s), `Makefile` with every target from CLAUDE.md §8 as a stub that names its phase, `README.md` stub, `LICENSE` (MIT), `NOTICE` (adsb.lol ODbL 1.0 credit).
- Evidence: `make help` lists 11 targets from WSL; `make up` → "not implemented yet (added in Phase 1)", exit 1; `git check-ignore` confirms `.env.example` is committed (allowed by `!.env.example`).
- Issues / decisions: CLAUDE.md is intentionally git-ignored (owner's global ignore). Work happens on branch `phase-0/bootstrap`, merged to `main` by PR at the end of the phase.
- Next: 0.3 VERSIONS.md.

### 2026-12-14 — 0.1 Host profile
- Done: host profile recorded in `docs/RUNBOOK.md` §1 plus one-time host setup in §2.
- Evidence: 23.7 GB RAM, i7-1255U 10C/12T, C: 21 GB free, D: 181 GB free; Docker 29.9.3 on WSL2; Ubuntu has make 4.4.1, OpenJDK 17.0.21, Maven 3.9.12, Python 3.14.4.
- Issues / decisions: **no adsb.lol API key** (500 req/day) → replay is the default, live only for smoke tests. WSL NAT networking had no outbound access → switched to `networkingMode=mirrored`. Still open on host: WSL memory 11 → 16 GB and Docker disk C: → D: (needed before Phase 1).
- Next: 0.2 repo skeleton.

### 2026-12-14 — Plan created
- Done: CLAUDE.md, docs/ARCHITECTURE.md, docs/IMPLEMENTATION_PLAN.md written.
- Next: Phase 0, task 0.1 (ask host profile and API key tier).
