# Phase 4 reference: HBase state, flight sessions, and the connection to Phase 3

**Phase 3** processes aircraft reports from Kafka with Flink and sends live metrics, positions, and alerts to InfluxDB for Grafana. **Phase 4** extends that same running Flink job with HBase storage for each aircraft's latest state, daily counters, and flight summaries. Both phases share validation, event time, deduplication, enrichment, and recovery checkpoints.

The connection starts in **[Pipeline.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/Pipeline.java)**: its `enriched` reports and Phase 3 `alerts` stream feed Phase 4's `AircraftStateFunction`. **[RealtimeJob.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/RealtimeJob.java)** attaches both the InfluxDB and HBase sinks. Phase 4 is another branch of job 1, `realtime-metrics`; it does not read results back from InfluxDB or start a second Kafka consumer.

This guide describes the existing implementation. The plan records Phase 4 acceptance as passed on 2026-12-16. **★ marks the most important files to study first.** See the [Phase 3 reference](PHASE_3_REFERENCE.md) for the shared processing stages.

The [Phase 5 reference](PHASE_5_REFERENCE.md) covers the independent archive job that reads the same Kafka topic and stores full report records in HDFS for Hive, alongside this phase's HBase state and flight summaries.

The [Phase 6 reference](PHASE_6_REFERENCE.md) explains how Spark reuses the flight-session rule to build separate historical flight datasets and daily KPIs from archived observations.

The [Phase 7 reference](PHASE_7_REFERENCE.md) maps HBase and the shared Flink job into operational monitoring, dashboards, and alerts.

## 1. Where the phases connect

```text
Kafka: adsb.positions.raw
        │
        ▼
Parse + validate → event time + watermarks → dedupe → enrich
        │                                            │
        │                     ┌──────────────────────┼───────────────────┐
        │                     ▼                      ▼                   ▼
        │              Airspace windows     AircraftEventsFunction      │
        │                     │              │       │                   │
        │                     │     positions,       alerts              │
        │                     │     movements        │                   │
        │                     ▼              ▼       ├──→ Kafka alerts   │
        │                  InfluxDB ←────────────────┤                   │
        │                     │                      │                   │
        │                     ▼                      ▼                   ▼
        │                  Grafana              AircraftStateFunction
        │                  Phase 3              keyed by aircraft hex
        │                                            │
        │                                            ▼
        │                                  HBaseStateRules / FlightSessionizer
        │                                            │
        │                                            ▼
        │                                       HBaseRows
        │                                            │
        │                                            ▼
        │                              HBaseSink → BufferedHBaseClient
        │                                            │
        │                                            ▼
        │                                adsb:aircraft + adsb:flights
        │                                            │
        │                                            ▼
        │                               read-only REST → aircraft_lookup.py
        │                                            Phase 4
        └── Invalid reports → Kafka DLQ
```

| Connection file | What connects the phases |
|---|---|
| ★ [Pipeline.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/Pipeline.java) | `build()` creates `enriched` and `alerts`, then uses `keyBy(hex).connect(...)` to feed both into `AircraftStateFunction`; exposes `hbaseRows` in `Outputs` |
| ★ [RealtimeJob.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/RealtimeJob.java) | Calls `Pipeline.build()`, attaches `out.influxLines()` to InfluxDB and `out.hbaseRows()` to HBase, and starts one job |
| [AircraftEventsFunction.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/functions/AircraftEventsFunction.java) | Phase 3 alert producer; those same alerts update Phase 4 daily alert counters |
| [EnrichedEvent.java](../streaming/common/src/main/java/skyline/adsb/common/model/EnrichedEvent.java) | Shared report containing the original event plus country, airport, airline, altitude band, and flight phase |
| [JobConfig.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/JobConfig.java) | Resolves both phases' connection settings and processing intervals |
| [PipelineMiniClusterTest.java](../streaming/realtime-job/src/test/java/skyline/adsb/realtime/PipelineMiniClusterTest.java) | Exercises the shared graph and checks Phase 3 outputs alongside Phase 4 state, counters, flights, and repeat-run determinism |

Phase 4 receives the enriched reports before Phase 3's map-position throttle. Its position counter therefore counts accepted reports, rather than only the positions displayed on the map. Phase 4 applies its own write intervals.

## 2. Main code: `streaming/realtime-job/`

All paths below are under `streaming/realtime-job/src/main/java/skyline/adsb/realtime/`.

```text
realtime/
├── RealtimeJob.java                         ★ source and sink wiring
├── Pipeline.java                            ★ shared processing graph
├── JobConfig.java
├── functions/
│   └── AircraftStateFunction.java            ★ Flink state and timers
├── rules/
│   ├── HBaseStateRules.java                  ★ decides which rows to emit
│   ├── FlightSessionizer.java                ★ builds flight sessions
│   └── RowKeys.java                          ★ deterministic row keys
├── output/
│   └── HBaseRows.java                        ★ column names and row formatting
└── model/
    ├── HBaseAircraftState.java
    └── FlightSession.java
```

| File | Responsibility |
|---|---|
| [AircraftStateFunction.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/functions/AircraftStateFunction.java) | Two-input keyed operator: stores one `HBaseAircraftState` per aircraft, handles positions and alerts, schedules flight closure |
| [HBaseStateRules.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/rules/HBaseStateRules.java) | Ignores reports with timestamps at or before the latest accepted report; updates counters and sessions; controls row emission |
| [FlightSessionizer.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/rules/FlightSessionizer.java) | Starts and updates sessions; tracks endpoints, maximum altitude, callsign, and number of reports |
| [RowKeys.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/rules/RowKeys.java) | Computes aircraft keys and newest-first flight keys |
| [HBaseRows.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/output/HBaseRows.java) | Converts state and sessions into table rows with column families, qualifiers, text values, and event-time timestamps |
| [HBaseAircraftState.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/model/HBaseAircraftState.java) | Flink working state: latest timestamp, write throttle, daily counters, open flight, and gap timer |
| [FlightSession.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/model/FlightSession.java) | Mutable summary of one observed flight session |

`model/AircraftState.java` supports the Phase 3 aircraft rules. `model/HBaseAircraftState.java` supports Phase 4 persistence. The similar names refer to separate operator state objects.

## 3. Flight-session lifecycle

1. The first accepted report starts a session and emits aircraft state plus an `active` flight row.
2. Further reports update its latest position, callsign, maximum altitude, and position count. State writes normally occur every 10 seconds of event time; flight updates every 60 seconds.
3. Each report replaces the pending event-time timer with `lastTs + gapMs`.
4. When the watermark reaches that timer, the operator emits a `closed` flight row and clears the open session. A later report starts another session.
5. If a new report reveals a gap longer than 20 minutes before the timer fires, the rules close the previous flight and start a new one immediately.

The direct gap check uses **strictly greater than** 20 minutes. Timer closure depends on watermark progress; it is not a wall-clock inactivity scheduler. With no event-time progress, closure can be delayed.

Origin is the nearby airport on the first report if that report is on the ground or at most 3,000 ft. Destination is taken from the low-altitude airport candidate when the session closes; a known airborne altitude above that threshold clears the candidate. Airport enrichment uses a default 15 km radius. These are estimates from observed positions: a session first seen in cruise can have no origin.

The flight table holds summaries, including first and last coordinates. Full position traces are handled by the Phase 5 archive pipeline.

## 4. HBase tables and row keys

The authoritative column mapping is [HBaseRows.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/output/HBaseRows.java); the storage contract is [DATA_CONTRACTS.md](DATA_CONTRACTS.md), section 9.

| Table | Row key | Families | Initial regions | Retention |
|---|---|---|---|---|
| `adsb:aircraft` | `hex`, such as `40021b` | `s` latest state; `c` daily counters | 8, split at `2,4,6,8,a,c,e` | No table TTL |
| `adsb:flights` | `hex#` plus a 19-digit zero-padded `Long.MAX_VALUE - startTs` | `f` flight summary | 4, split at `4,8,c` | 365 days |

Both tables keep one cell version. The families use Snappy compression and row Bloom filters; state family `s` has in-memory cache priority.

| Family | Important qualifiers |
|---|---|
| `s` | `lat`, `lon`, `alt_ft`, `alt_band`, `gs_kt`, `track_deg`, `baro_rate_fpm`, `on_ground`, `callsign`, `squawk`, `registration`, `aircraft_type`, `airline`, `country`, `phase`, `source`, `last_ts`, `flight_start_ts` |
| `c` | `day`, `positions_today`, `alert_day`, `alerts_today`, `last_alert_type`, `last_alert_ts` |
| `f` | `hex`, `status`, `start_ts`, `end_ts`, `duration_s`, `callsign`, `origin`, `destination`, `max_alt_ft`, `positions`, `first_lat`, `first_lon`, `last_lat`, `last_lon` |

Reversing the start timestamp sorts newer flights before older flights within the same aircraft prefix. The CLI scans `[hex#, hex$)` and limits the result to five rows by default. Active sessions can appear in that result.

Counter days are **UTC**. The CLI displays timestamps in **Africa/Cairo** by default. Position and alert counters have separate day markers because their inputs arrive separately.

## 5. Database writer: `streaming/sinks/`

Paths here are under `streaming/sinks/src/main/java/skyline/adsb/sinks/hbase/`.

| File | Responsibility |
|---|---|
| ★ [HBaseSink.java](../streaming/sinks/src/main/java/skyline/adsb/sinks/hbase/HBaseSink.java) | Flink Sink V2 lifecycle; converts rows to Puts, records metrics, flushes and waits before checkpoints |
| ★ [BufferedHBaseClient.java](../streaming/sinks/src/main/java/skyline/adsb/sinks/hbase/BufferedHBaseClient.java) | One HBase connection and one `BufferedMutator` per table; buffers writes and propagates background failures |
| [Puts.java](../streaming/sinks/src/main/java/skyline/adsb/sinks/hbase/Puts.java) | Builds HBase `Put` mutations using the row's explicit timestamp |
| [HBaseRow.java](../streaming/sinks/src/main/java/skyline/adsb/sinks/hbase/HBaseRow.java) | Transport object: table, row key, cell timestamp, and `family:qualifier` values |
| [HBaseSinkConfig.java](../streaming/sinks/src/main/java/skyline/adsb/sinks/hbase/HBaseSinkConfig.java) | Bootstrap address, buffer, flush interval, timeouts, and retry configuration |
| [HBaseClient.java](../streaming/sinks/src/main/java/skyline/adsb/sinks/hbase/HBaseClient.java) | Client interface and factory used by the production writer and test doubles |

The sink delivers **at least once**. Deterministic row keys, absolute counters, and event-time cell timestamps make replayed writes idempotent. State cells use report time; alert cells use alert time; closing flight cells use `lastTs + 1 ms` so the closed version sorts after the active version. No HBase `Increment` is used.

Checkpoint completion waits for buffered HBase writes. A background error is remembered and thrown on a subsequent mutation or flush, causing task failure and recovery. The HBase branch shares the job's checkpoint lifecycle with Phase 3, so an HBase outage can affect the whole real-time job.

Restore from a checkpoint or savepoint to preserve session starts and counters. A fresh submission without restored state can create another flight key for an aircraft already in flight. See [ADR-0011](adr/0011-hbase-idempotent-writes-and-flight-sessions.md) for the recovery decision.

Null values are omitted rather than deleted. A missing field in a later report can leave an older HBase cell visible; check `s:last_ts` when assessing row freshness.

## 6. Infrastructure and supporting files

| Location | Files | Purpose |
|---|---|---|
| `infra/` | ★ [docker-compose.yml](../infra/docker-compose.yml) | `hbase-master`, `hbase-regionserver`, and `hbase-rest` in the `realtime` profile; service addresses, resources, and health checks |
| `infra/docker/hbase/` | [Dockerfile](../infra/docker/hbase/Dockerfile), [entrypoint.sh](../infra/docker/hbase/entrypoint.sh) | HBase image and startup roles; loads Hadoop and HBase configuration |
| `infra/config/hbase/` | ★ [hbase-site.xml](../infra/config/hbase/hbase-site.xml) | Distributed mode, HDFS root, ZooKeeper coordination, RegionServer hostname, read-only REST |
| `infra/config/hadoop/` | [core-site.xml](../infra/config/hadoop/core-site.xml), [hdfs-site.xml](../infra/config/hadoop/hdfs-site.xml) | Shared HDFS access |
| `infra/scripts/` | ★ [create-hbase-tables.sh](../infra/scripts/create-hbase-tables.sh), [create-hbase-tables.rb](../infra/scripts/create-hbase-tables.rb) | Wrapper plus JRuby Admin API script to create and validate namespace, families, region counts, and TTL |
| `infra/scripts/` | [init-hdfs.sh](../infra/scripts/init-hdfs.sh) | Creates the HBase storage directory along with other platform paths |
| `infra/scripts/` | [flink-job.sh](../infra/scripts/flink-job.sh) | Submits and stops the shared Flink job; supports savepoint restoration |
| Project root | [Makefile](../Makefile), [.env.example](../.env.example) | User commands and documented configuration |
| `tools/` | ★ [aircraft_lookup.py](../tools/aircraft_lookup.py) | Reads aircraft state and latest flight summaries through REST |

HBase data and write-ahead logs live at `hdfs://namenode:8020/hbase`. ZooKeeper from Phase 1 coordinates HBase servers. The Flink writer locates HBase through the **RPC registry** at `hbase-master:16000`, then contacts the relevant RegionServer. The CLI instead uses the read-only REST service, normally `http://127.0.0.1:8080` on the host.

The table creation script leaves existing tables unchanged and fails validation on a contract mismatch. It does not automatically migrate existing table definitions.

## 7. Important functions and Flink operations

| Function or operation | Location | Meaning |
|---|---|---|
| `build()` | `Pipeline` | Connects reports and alerts to Phase 4 |
| `keyBy(...).connect(...)` | `Pipeline` | Routes both inputs by the same aircraft identifier |
| `open()` | `AircraftStateFunction` | Creates keyed `ValueState`, enables TTL, and registers counters |
| `processElement1()` | `AircraftStateFunction` | Processes one report, emits rows, and replaces the gap timer |
| `processElement2()` | `AircraftStateFunction` | Processes one Phase 3 alert and emits absolute alert counters |
| `onTimer()` | `AircraftStateFunction` | Closes the current flight when its event-time gap timer fires |
| `onPosition()`, `onAlert()`, `onGap()` | `HBaseStateRules` | Apply business rules without Flink runtime dependencies |
| `start()`, `update()`, `gapExceeded()`, `destination()` | `FlightSessionizer` | Maintain one observed flight session |
| `aircraft()`, `flight()`, `flightStartTs()` | `RowKeys` | Construct keys and decode a flight start |
| `aircraftState()`, `alertCounters()`, `flight()` | `HBaseRows` | Map business objects into storage columns |
| `write()`, `flush()`, `close()` | `HBaseSink.Writer` | Buffer mutations, wait for acknowledgement, release clients |
| `lookup()`, `decode_rows()`, `render()` | `aircraft_lookup.py` | Fetch two REST results, decode Base64 cells, and display them |

## 8. Important variables and defaults

| Variable | Meaning |
|---|---|
| `hex` | Aircraft identifier; Flink key and aircraft row key |
| `eventTs` | Report event time; drives state ordering, counters, sessions, and cell timestamps |
| `lastTs` | Latest accepted report timestamp |
| `lastStateWriteTs` | Last emitted aircraft-state timestamp, used for throttling |
| `day`, `positionsToday` | UTC position-counter day and absolute count |
| `alertDay`, `alertsToday` | UTC alert-counter day and absolute count |
| `flight`, `startTs` | Open session and its immutable first report timestamp |
| `lastWriteTs` | Last emitted flight-update timestamp |
| `gapTimer` | Registered event-time deadline for session closure |
| `lastLowAirport` | Destination candidate maintained from low-altitude observations |
| `asyncError` | First background HBase write failure, propagated to Flink |

| Setting | Default | Defined in |
|---|---|---|
| `hbase-bootstrap` / `HBASE_BOOTSTRAP_SERVERS` | `hbase-master:16000` | `JobConfig.java` |
| `hbase-table-aircraft` / `HBASE_TABLE_AIRCRAFT` | `adsb:aircraft` | `JobConfig.java` |
| `hbase-table-flights` / `HBASE_TABLE_FLIGHTS` | `adsb:flights` | `JobConfig.java` |
| `hbase-state-interval-s` | 10 seconds of event time | `JobConfig.java` |
| `flight-update-interval-s` | 60 seconds of event time | `JobConfig.java` |
| `flight-gap-min` | 20 minutes | `JobConfig.java` |
| `hbase-state-ttl-h` | 26 hours since last Flink state update, in processing time | `JobConfig.java`, `AircraftStateFunction.java` |
| `hbase-flush-interval-ms` | 1,000 ms | `JobConfig.java` |
| Write buffer / operation timeout / RPC timeout / retries | 2 MiB / 60 seconds / 10 seconds / 5 | `HBaseSinkConfig.java` |
| `HBASE_REST_URL` | `http://127.0.0.1:<HBASE_REST_HOST_PORT or 8080>` | `aircraft_lookup.py` |
| `DISPLAY_TZ` | `Africa/Cairo`, UTC fallback without zone data | `aircraft_lookup.py` |

The 26-hour TTL removes inactive **Flink working state**; it is separate from HBase's 365-day flight-cell TTL. These defaults come from source, not the private `.env` file. Only the job options with environment mappings shown above have those mappings in `JobConfig`.

## 9. Lookup and inspection commands

With the platform initialized and the real-time job running, use a hex present in your replay:

```bash
make hbase-tables
make hbase-shell
# Inside the HBase shell:
status 'simple'
get 'adsb:aircraft', '40021b'
```

From the repository root:

```bash
make lookup HEX=40021b REPEAT=10
python tools/aircraft_lookup.py 40021b --flights 5 --json
```

The CLI uses only the Python standard library. It makes two sequential REST reads: one aircraft row, then a limited flight scan. It reports state, flight, and total elapsed times. Exit codes are `0` found, `1` unknown aircraft, and `2` invalid input or REST failure. Repeated calls report warm median and maximum timings, excluding the first call.

Use `127.0.0.1` for the default host URL: the project's recorded Windows run found an IPv6 fallback delay when using `localhost`. Startup and recovery instructions are in [RUNBOOK.md](RUNBOOK.md), including section 5.3 for HBase recovery.

## 10. Tests and recorded acceptance

| File or folder | What it verifies |
|---|---|
| ★ [HBaseStateRulesTest.java](../streaming/realtime-job/src/test/java/skyline/adsb/realtime/rules/HBaseStateRulesTest.java) | Key ordering, airport estimates, session updates, throttling, late reports, UTC counter rollover, deterministic rows |
| ★ [PipelineMiniClusterTest.java](../streaming/realtime-job/src/test/java/skyline/adsb/realtime/PipelineMiniClusterTest.java) | Whole-graph state and counters, flight closure, and identical rows on a second run |
| ★ [HBaseSinkTest.java](../streaming/sinks/src/test/java/skyline/adsb/sinks/hbase/HBaseSinkTest.java) | Put timestamps, invalid rows, RPC configuration, flush behavior, failure propagation, and sink execution in a MiniCluster |
| [test_aircraft_lookup.py](../tests/unit/tools/test_aircraft_lookup.py) | REST URLs, decoding, lookup output, timing, arguments, and error handling with fake HTTP responses |
| [tests/fixtures/hbase_rest/](../tests/fixtures/hbase_rest/) | Recorded aircraft and flight REST JSON fixtures |

The [implementation plan](IMPLEMENTATION_PLAN.md), progress entry **4.4**, records a healthy master and RegionServer, state changing during replay, and warm CLI lookup median **34 ms**, maximum **50 ms**. Entries **4.3–4.4** also record savepoint restoration with zero duplicate flight rows. These are historical acceptance results, not a new cluster test performed for this guide.

For the design rationale, read [ADR-0011](adr/0011-hbase-idempotent-writes-and-flight-sessions.md), [ADR-0007](adr/0007-flink-2-2-custom-hbase-influxdb-sinks.md), and [DATA_CONTRACTS.md](DATA_CONTRACTS.md), sections 8–9.

## 11. Recommended reading order

1. `Pipeline.java`: find the shared `enriched` stream and the report/alert connection.
2. `RealtimeJob.java`: find the two database sinks and shared checkpoint configuration.
3. `AircraftStateFunction.java`: follow report input, alert input, state updates, and timer closure.
4. `HBaseStateRules.java` and `FlightSessionizer.java`: follow the storage and flight decisions.
5. `RowKeys.java` and `HBaseRows.java`: inspect exactly what is stored and how replay overwrites it.
6. `HBaseSink.java` and `BufferedHBaseClient.java`: follow buffering, checkpoint flushes, and failures.
7. `create-hbase-tables.rb` and `hbase-site.xml`: inspect the tables and their infrastructure.
8. `tools/aircraft_lookup.py`: follow the read path from HBase back to the terminal.
