# Architecture — ADS-B Real-Time & Batch Data Platform

Status: **Approved design** · Owner: project author · Change process: propose an ADR in `docs/adr/` and get approval first.

---

## 1. Goals and non-goals

**Goals**
1. Show live airspace activity over Egypt + Eastern Mediterranean within **≤ 1 minute** of the aircraft reporting it.
2. Keep **every raw event forever** in a data lake and produce **daily KPIs and reports**.
3. Demonstrate senior practices: exactly-once streaming, event time and watermarks, DLQ, schema validation, partitioned Parquet, compaction, data-quality checks, idempotent batch, monitoring, failure recovery.
4. A **client-grade Grafana** experience (dark theme, consistent colors, correct units, alerts, annotations).

**Non-goals**
- Not a flight-safety system; no guarantees for operational aviation use.
- No public exposure of Kafka, HDFS, HBase or any internal service.
- No multi-node production cluster; one host via Docker Compose (designed so it *could* scale out).

---

## 2. End-to-end flow

```
 SOURCES (choose with SOURCE_MODE)
 ┌────────────────────┐  ┌─────────────────────┐  ┌────────────────────┐
 │ adsb.lol live API  │  │ Archive replayer    │  │ Own receiver (opt.)│
 │ poll every 12–90 s │  │ past day at ×1–×10  │  │ RTL-SDR + readsb   │
 └─────────┬──────────┘  └──────────┬──────────┘  └─────────┬──────────┘
           └─────────────── NDJSON spool file ───────────────┘
                                   │
                    Flume agent: Taildir → File channel → Kafka sink
                                   │
                 ┌─────────────────▼──────────────────┐
                 │ Kafka 4.x (KRaft)                  │
                 │ adsb.positions.raw (6p, key=hex)   │
                 │ adsb.positions.dlq · adsb.alerts   │
                 └───────┬───────────────────┬────────┘
     group: realtime-metrics                 group: hdfs-archiver
                         │                   │
 PIPELINE 1 (speed)      ▼                   ▼      PIPELINE 2 (batch / archive)
 ┌──────────────────────────────┐   ┌─────────────────────────────┐
 │ Flink job 1 (YARN, 24/7)     │   │ Flink job 2 (YARN, 24/7)    │
 │ validate → DLQ               │   │ Parquet, roll every 5 min   │
 │ dedupe (keyed state + TTL)   │   └──────────────┬──────────────┘
 │ event time + watermarks      │                  ▼
 │ enrich (country/airport/…)   │   HDFS /data/raw/live/dt=/hour=
 │ sliding windows 1m / 15s     │                  │   + /data/raw/official/ ◄── Airflow ingest
 │ alert rules (7500/7600/7700…)│                  ▼      (adsb.lol daily GitHub release)
 │ checkpoints → HDFS (1 min)   │   Airflow DAG (nightly) → spark-submit on YARN
 └───┬───────────┬──────────┬───┘     clean → build_flights → daily_kpis → DQ
     ▼           ▼          ▼         → reconcile (live vs official) → compaction
 InfluxDB     HBase      Kafka                     │
 adsb_live    aircraft,  adsb.alerts               ▼
              flights    → Slack          Hive tables (clean, curated)
     │                                     InfluxDB adsb_daily
     └──────────────────────┬──────────────────────┘
                            ▼
      Grafana: Live Airspace · Trends · Pipeline Health   (+ Prometheus)

 PLATFORM: HDFS · YARN · ZooKeeper · Postgres (Hive metastore, Airflow DB) · Prometheus · Docker Compose
```

---

## 3. Components

### 3.1 Ingestion
| Component | Responsibility | Key details |
|---|---|---|
| **Poller** | Calls the adsb.lol area endpoint for one or more configured points (rotating), converts each aircraft to a v1 event, appends to the spool file | daily budget, `Retry-After`, exponential backoff, `x-api-key`, quota metrics exported to Prometheus |
| **Replayer** | Reads archive trace files for a date and region, rewrites timestamps to "now", emits events in time order at ×N speed | can inject **scenario events** (emergency squawk, rapid descent, holding) for demos |
| **Receiver (optional)** | readsb on local hardware; adapter reads `aircraft.json` every second | earns an adsb.lol feeder key (7,200 req/day) |
| **Flume** | Ships spool lines to Kafka reliably | Taildir position file + File channel survive restarts and Kafka outages |

Spool file: `/var/spool/adsb/positions.ndjson`, rotated hourly. One JSON event per line.

### 3.2 Kafka
- KRaft single broker (dev), replication factor 1 (documented as 3 in production).
- Producer (Flume Kafka sink): `acks=all`, idempotence enabled where supported, compression `lz4`.
- Key = `hex` → per-aircraft ordering inside a partition.

### 3.3 Flink job 1 — realtime-metrics
Operator chain:
1. **KafkaSource** (group `realtime-metrics`, committed offsets in checkpoints).
2. **Parse + validate** against JSON Schema v1; side output → `adsb.positions.dlq` with `error_reason`.
   Rules: `hex` 6 hex chars; `-90 ≤ lat ≤ 90`; `-180 ≤ lon ≤ 180`; altitude −1,500..60,000 ft; gs 0..800 kt; event_ts within [now − 2 h, now + 5 min].
3. **Watermarks:** bounded out-of-orderness **60 s**, idle-source timeout 30 s.
4. **Dedupe:** `keyBy(hex)`; ValueState of last `event_ts` (and a small set of recent `event_id`s); drop if seen; state TTL 30 min.
5. **Enrich:** country (point-in-polygon with Natural Earth admin-0, loaded as broadcast/in-memory index), nearest airport within 15 km (OurAirports, large+medium), airline from the first 3 letters of the callsign (ICAO), altitude band (`ground, <10k, 10–25k, 25–35k, >35k`), flight phase from `baro_rate` (`climb > +500`, `descent < −500`, else `level`).
6. **Windows** — sliding 1 min, slide 15 s, event time:
   - `airspace` per country × alt_band: aircraft_count (distinct hex), avg_gs, climbing, descending
   - `airport_movements` per airport: arrivals/departures (on_ground transitions or low-altitude phase near the airport)
   - `military` count (category / military flag from API where available)
   - `latest_position` per hex (for the Grafana map, every 15 s)
7. **Alert rules** (keyed process functions):
   - squawk `7500` (hijack), `7600` (radio failure), `7700` (emergency) → severity critical
   - rapid descent: `baro_rate < −5,000 fpm` sustained for 2 consecutive reports → warning
   - holding pattern: cumulative track change ≥ 360° within 6 min at constant altitude band → info
   - signal lost over sea: no update for 5 min while last altitude > 10,000 ft and last position over water → info
8. **Sinks:** custom InfluxDB sink (batch 5,000 points or 1 s), custom HBase sink (`BufferedMutator`, flush on checkpoint), Kafka sink for `adsb.alerts` (exactly-once, transactional).
9. **Checkpointing:** every 60 s, exactly-once mode, RocksDB state backend, checkpoints on HDFS, retained on cancellation.

### 3.4 Flink job 2 — hdfs-archiver
KafkaSource (group `hdfs-archiver`) → validate independently of job 1 (the two jobs share no state; invalid rows go to `/data/raw/live_invalid/` so the archive stays complete and auditable) → `FileSink` Parquet with bucket assigner `dt=YYYY-MM-DD/hour=HH` based on **event_ts**, rolling policy on checkpoint (every 5 min) → exactly-once files.

### 3.5 HBase
| Table | Row key | Column families | Purpose |
|---|---|---|---|
| `adsb:aircraft` | `hex` (already uniformly distributed) | `s` (state: last lat/lon/alt/gs/track/callsign/ts), `c` (counters per UTC day: positions_today, alerts_today, last_alert_type/ts; ADR-0011) | current state of any aircraft in ms |
| `adsb:flights` | `hex#<Long.MAX_VALUE − start_ts>` | `f` (start/end ts, origin/destination airport guess, max alt, callsign) | newest-first flight history per aircraft |

Pre-split `adsb:aircraft` into 8 regions and `adsb:flights` into 4 on hex ranges `0..f`. TTL on `adsb:flights` = 365 days.
Columns, write rules and cell timestamps: DATA_CONTRACTS §9, ADR-0011.

### 3.6 HDFS layout
```
/data/raw/live/dt=YYYY-MM-DD/hour=HH/*.parquet         ← Flink job 2
/data/raw/official/dt=YYYY-MM-DD/instance=<name>/*.parquet ← Spark ingest_official
/data/clean/positions/dt=YYYY-MM-DD/*.parquet          ← deduped union (official preferred)
/data/curated/flights/dt=YYYY-MM-DD/
/data/curated/daily_kpis/dt=YYYY-MM-DD/
/data/quality/results/dt=YYYY-MM-DD/
/flink/checkpoints/<job>/  ·  /flink/savepoints/
/hbase/  (HBase root dir)
```

### 3.7 Batch (Airflow + Spark)
DAG `adsb_daily` (schedule `0 3 * * *` UTC, `catchup=True`, `max_active_runs=1`):
1. `wait_for_official_release` — HttpSensor/PythonSensor on the GitHub release for `{{ ds }}` (poke 30 min, timeout 12 h)
2. `download_official` — download release parts, concatenate split tars, checksum, extract to a staging dir
3. `ingest_official` (Spark) — parse traces, filter region bounding box, write `/data/raw/official/`
4. `wait_for_live_partitions` — all 24 hour partitions exist in `/data/raw/live/` for `ds`
5. `clean_positions` (Spark) — union + dedupe (3 instances + live), standardize, write `/data/clean/`
6. `build_flights` (Spark) — sessionize per hex (gap > 20 min = new flight), takeoff/landing detection near airports
7. `daily_kpis` (Spark) — flights per airport, top routes, airlines, aircraft types, peak hours, military activity, emergencies
8. `data_quality` — row counts, null ratios, value ranges, duplicate rate, freshness; fail DAG on breach
9. `reconcile_live_vs_official` — coverage % = live distinct (hex, minute) ÷ official distinct (hex, minute)
10. `publish_kpis` — write `adsb_daily` bucket in InfluxDB
11. `add_hive_partitions` — `MSCK REPAIR` / `ALTER TABLE ADD PARTITION`
12. `compact_small_files` — rewrite yesterday's `/data/raw/live/` hours into ≤ 4 files per hour

Order as built (task 6.2b, DATA_CONTRACTS §11.2): `reconcile` (9) runs **before** `daily_kpis` (7), which copies its
coverage %, and `build_flights` also rebuilds D-1 (flights that landed after midnight). Reconcile results live in their
own table `adsb.reconcile`.

As built (task 6.4, `dags/adsb_daily.py`, RUNBOOK §7): steps 1–2 only download with `ADSB_ARCHIVE_DOWNLOAD=on`
(~3.2 GB per day and instance); by default the sensor waits for the release on disk. Step 4 waits only with
`ADSB_REQUIRE_LIVE=on`. Spark jobs run one at a time; after `publish_kpis` the D-1 flights/KPIs are rebuilt.

Hourly DAG `adsb_hourly_partitions`: register the new live partition in Hive.
Failure callback → Slack webhook. Retries 3 with exponential backoff.

### 3.8 InfluxDB measurements
| Bucket | Measurement | Tags | Fields |
|---|---|---|---|
| adsb_live | `airspace` | country, alt_band | aircraft_count, avg_gs_kt, climbing, descending |
| adsb_live | `aircraft_position` | hex, alt_band | lat, lon, alt_ft, gs_kt, track_deg, callsign |
| adsb_live | `airport_movements` | airport_icao, direction | count |
| adsb_live | `alerts` | type, severity, hex | value, lat, lon, callsign |
| adsb_live | `ingestion` | source | events_in, dlq_count, api_calls, api_quota_left |
| adsb_daily | `daily_kpis` | metric, dimension | value |

Cardinality note: `hex` as a tag is acceptable because of the regional filter and 7-day retention; document the estimate.

### 3.9 Grafana dashboards (provisioned from `dashboards/json/`)
1. **Live Airspace** (refresh 10 s, last 30 min): stat tiles (aircraft now, departures/hour, arrivals/hour, active alerts, military) with sparklines and thresholds; **Geomap** of live aircraft colored by altitude band with heading arrows; aircraft by altitude band (stacked time series); arrivals/departures per airport (bar); altitude×time heatmap; active alerts table; alert annotations. Variables: country, airport, alt_band.
2. **Trends** (adsb_daily): daily flights, busiest airports and routes, top airlines and aircraft types, peak hours heatmap (hour × weekday), emergencies over weeks, live-capture coverage %.
3. **Pipeline Health** (Prometheus + InfluxDB `ingestion`): Kafka consumer lag per group, events/s in, DLQ rate, Flink checkpoint duration and size, Flink restarts, API calls used vs budget, Airflow last run status/duration, HDFS capacity.

Style rules: dark theme, one fixed color per metric across all dashboards, correct units (kt, ft, fpm, %, events/s), titles in sentence case, footer text "Data: adsb.lol (ODbL 1.0)".

Alerts (Grafana unified alerting → Slack/email): emergency squawk (immediate), consumer lag > 10,000 for 5 min, no events for 3 min, DLQ rate > 5% for 5 min, checkpoint failures ≥ 3, Airflow DAG failure.

---

## 4. Timing

| Step | Cadence |
|---|---|
| Poller | every 12 s (feeder key) · 90 s (ad-hoc key) · configurable |
| Flume → Kafka | ~1 s |
| Flink windows | 1 min sliding every 15 s |
| Grafana refresh | 10 s |
| Flink checkpoint | 60 s |
| Parquet file roll | 5 min (on checkpoint) |
| Hive partition registration | hourly |
| Spark batch | nightly 03:00 UTC (after the official archive is published) |

End-to-end visibility: replay/receiver mode ≈ 15–30 s; live API mode ≈ poll interval + 30 s.

---

## 5. Fault tolerance (and the drill that proves it)

| Failure | Expected behavior | Drill (documented in RUNBOOK.md) |
|---|---|---|
| Flink TaskManager process fails while the JobManager survives | Flink's restart strategy restores task state from the latest completed checkpoint; external sinks retain their documented guarantees | Isolate a TaskManager process failure and verify restored state and sink outputs |
| NodeManager or JobManager fails | Whole-application recovery is manual on this single-node, non-HA deployment; YARN is limited to one attempt to prevent an empty-state restart | Restore each affected job with `FROM=<completed checkpoint/savepoint>`; verify the restored checkpoint ID and outputs (RUNBOOK §5.4, §5.8) |
| Kafka down | Flume buffers in File channel; catches up when Kafka returns | stop Kafka 5 min, verify no gap in `raw/live` |
| HDFS down | real-time dashboards continue (InfluxDB); archiver resumes from Kafka offsets | stop NameNode 10 min |
| InfluxDB lost | rebuild live metrics by replaying Kafka (≤ 7 d) or from HDFS | delete bucket, run backfill job |
| API quota exhausted | poller sleeps until window reset; alert fires; replay mode available | set budget to 5 |
| Official release late | sensor waits up to 12 h, then DAG fails with alert; re-runs on next day via catchup | point sensor at a missing date |

---

## 6. Architecture Decision Records (to be written in Phase 0)
- ADR-0001 Flink for streaming, Spark for batch
- ADR-0002 Kafka 4 KRaft (no ZooKeeper for Kafka); ZooKeeper kept for HBase / HA
- ADR-0003 Flume only at the edge; Flink writes Parquet to HDFS
- ADR-0004 Docker Compose instead of VMs
- ADR-0005 InfluxDB for hot metrics, HDFS for cold archive, HBase for key lookups
- ADR-0006 adsb.lol as source; poller + replayer behind one event contract
- ADR-0007 Flink 2.2 with custom HBase and InfluxDB sinks (no official 2.x connectors)
- ADR-0008 1-minute sliding windows (bounded by API poll interval)
