# Phase 3 reference: files, functions, operations, and variables

Phase 3 builds the real-time application: **Kafka messages → Flink processing → InfluxDB results → Grafana dashboard**.

Phase 4 extends the same Flink job with per-aircraft state and flight summaries in HBase. The shared connection points are `Pipeline.java` (enriched reports and alerts feed the HBase state operator) and `RealtimeJob.java` (attaches both database sinks). See the [Phase 4 reference](PHASE_4_REFERENCE.md) for the connecting files, processing flow, and HBase implementation.

Phase 5 reads the same raw Kafka topic through an independent Flink archive job, preserving records as Parquet in HDFS for Hive SQL queries. See the [Phase 5 reference](PHASE_5_REFERENCE.md) for the shared files and the archive path.

The [Phase 6 reference](PHASE_6_REFERENCE.md) covers historical processing of those files, including the shared deduplication rules and publication of daily metrics to the Grafana Trends dashboard.

The [Phase 7 reference](PHASE_7_REFERENCE.md) covers job metrics, Pipeline Health, and Grafana alerting, including the rule that reads this phase's emergency alerts from InfluxDB.

This guide covers the Phase 3 implementation and the shared files it depends on. **★ marks the most important files to study first.** Infrastructure and ingestion from earlier phases are included as dependencies. HBase functionality belongs to Phase 4, and the archive job belongs to Phase 5.

The inventory omits generated build output and Python package initializer files. Some shared helpers were introduced by later refactoring; this guide describes how the current project supports Phase 3.

## 1. Processing order

```text
Kafka: adsb.positions.raw
        │
        ▼
Parse JSON + validate schema and timestamp
        ├── Invalid → Kafka: adsb.positions.dlq
        │
        ▼
Assign event time + watermarks
        │
        ▼
Group by aircraft + remove duplicates
        │
        ▼
Enrich: country, airport, airline, altitude band, flight phase
        │
        ├── Sliding windows → aircraft counts and averages
        ├── Aircraft rules → positions, movements, alerts
        └── Ingestion counters → processing statistics
                    │
                    ├── Alerts → Kafka: adsb.alerts
                    │
                    ▼
Convert results to InfluxDB points
                    │
                    ▼
Batch and write to InfluxDB
                    │
                    ▼
Grafana queries and displays the results
```

Meanwhile, **YARN runs Flink**, **RocksDB holds its working state**, and **HDFS stores recovery checkpoints**.

| Tool | Responsibility |
|---|---|
| Python poller/replayer | Produces aircraft reports; inherited from Phase 2 |
| Flume | Ships reports from spool files into Kafka |
| Kafka | Stores reports and lets independent consumers read them |
| Flink | Continuously validates, enriches, aggregates, and evaluates reports |
| RocksDB | Stores Flink's local working state |
| YARN | Allocates resources and launches Flink processes |
| HDFS | Stores checkpoints and savepoints |
| InfluxDB | Stores timestamped results for dashboard queries |
| Grafana | Displays maps, charts, tables, and annotations |
| Maven | Builds and tests the Java application |
| Docker Compose | Starts services and connects their containers |

## 2. Shared code: `streaming/common/`

Java source starts at `streaming/common/src/main/java/skyline/adsb/common/`.

```text
streaming/common/
├── pom.xml
└── src/main/java/skyline/adsb/common/
    ├── EventSchema.java
    ├── config/
    │   └── JobArgs.java
    ├── model/
    │   ├── PositionEvent.java                 ★
    │   └── EnrichedEvent.java                 ★
    ├── parse/
    │   ├── EventParser.java                   ★
    │   ├── EventIds.java
    │   ├── ParseResult.java
    │   ├── ErrorReason.java
    │   └── DlqRecord.java
    └── enrich/
        ├── Enricher.java                      ★
        ├── ReferenceData.java                 ★
        ├── CountryIndex.java
        ├── Country.java
        ├── AirportIndex.java
        ├── Airport.java
        ├── AirlineLookup.java
        ├── Airline.java
        ├── AltBand.java
        ├── FlightPhase.java
        ├── Geo.java
        └── Csv.java
```

| File | Responsibility |
|---|---|
| **[PositionEvent.java](../streaming/common/src/main/java/skyline/adsb/common/model/PositionEvent.java)** | Represents one aircraft report in Java |
| **[EnrichedEvent.java](../streaming/common/src/main/java/skyline/adsb/common/model/EnrichedEvent.java)** | Wraps a report with derived information |
| **[EventParser.java](../streaming/common/src/main/java/skyline/adsb/common/parse/EventParser.java)** | Parses JSON, validates the schema, and checks timestamps |
| `EventSchema.java` | Opens the canonical event schema packaged inside the JAR |
| `EventIds.java` | Calculates consistent event IDs |
| `ParseResult.java` | Holds either a valid event or an error |
| `ErrorReason.java` | Defines rejection categories |
| `DlqRecord.java` | Creates a rejected record's JSON envelope |
| **[Enricher.java](../streaming/common/src/main/java/skyline/adsb/common/enrich/Enricher.java)** | Adds country, airport, airline, altitude band, and flight phase |
| **`ReferenceData.java`** | Loads the three reference datasets |
| `CountryIndex.java` | Finds which country contains a position |
| `AirportIndex.java` | Finds a nearby airport |
| `AirlineLookup.java` | Finds an airline from the callsign prefix |
| `AltBand.java` | Classifies altitude into a band |
| `FlightPhase.java` | Classifies ground/climb/descent/level |
| `Geo.java`, `Csv.java` | Geographic and CSV utilities |
| `Country.java`, `Airport.java`, `Airline.java` | Objects representing reference information |
| `JobArgs.java` | Shared configuration argument resolver used by the current code |
| `pom.xml` | Defines dependencies and packages the canonical schema |

## 3. Main application: `streaming/realtime-job/`

Java source starts at `streaming/realtime-job/src/main/java/skyline/adsb/realtime/`.

```text
streaming/realtime-job/
├── pom.xml
└── src/main/java/skyline/adsb/realtime/
    ├── RealtimeJob.java                       ★
    ├── Pipeline.java                          ★
    ├── JobConfig.java                         ★
    ├── functions/
    │   ├── ParseFunction.java                 ★
    │   ├── DedupeFunction.java                ★
    │   ├── EnrichFunction.java
    │   ├── LatestEvent.java
    │   ├── AirspaceAggregate.java             ★
    │   ├── AirspaceWindowEnd.java
    │   ├── AircraftEventsFunction.java        ★
    │   └── IngestCount.java
    ├── rules/
    │   ├── DedupeRule.java
    │   ├── AlertRules.java                    ★
    │   ├── MovementDetector.java
    │   └── PositionThrottle.java
    ├── output/
    │   ├── InfluxPoints.java                  ★
    │   ├── KafkaSinks.java                    ★
    │   └── AlertJson.java
    └── model/
        ├── AircraftState.java                 ★
        ├── LastPosition.java
        ├── AirspaceStat.java
        ├── Alert.java
        ├── AlertType.java
        ├── Movement.java
        ├── DlqMessage.java
        ├── IngestTick.java
        └── IngestStat.java
```

| File or folder | Responsibility |
|---|---|
| **[RealtimeJob.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/RealtimeJob.java)** | Entry point: connects the Kafka source, pipeline, and output destinations |
| **[Pipeline.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/Pipeline.java)** | Defines the processing order and branches |
| **[JobConfig.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/JobConfig.java)** | Resolves addresses, topics, intervals, and defaults |
| `functions/` | Flink operators managing state, windows, timers, and side outputs |
| `rules/` | Business decisions, such as duplicate detection and alert conditions |
| `output/` | Converts results into Kafka and InfluxDB formats |
| `model/` | Objects passed between operations or saved in state |

For example:

```text
AircraftEventsFunction → manages Flink state and timers
          ↓
AlertRules            → decides whether to raise an alert
          ↓
Alert                 → represents the incident
          ↓
AlertJson / InfluxPoints → formats it for storage
```

**Phase 4 additions in this same module:** `AircraftStateFunction.java`, `HBaseStateRules.java`, `FlightSessionizer.java`, `RowKeys.java`, `HBaseRows.java`, `HBaseAircraftState.java`, and `FlightSession.java`. They appear in the current pipeline but are outside the original Phase 3 scope.

## 4. Database writer: `streaming/sinks/`

```text
streaming/sinks/
├── pom.xml
└── src/main/java/skyline/adsb/sinks/
    ├── package-info.java
    └── influx/
        ├── InfluxSink.java                    ★
        ├── BatchWriter.java                   ★
        ├── HttpInfluxWriteClient.java         ★
        ├── InfluxSinkConfig.java
        ├── InfluxWriteClient.java
        ├── InfluxWriteException.java
        └── LineProtocol.java
```

| File | Responsibility |
|---|---|
| **`InfluxSink.java`** | Connects Flink's sink lifecycle to the writer |
| **[BatchWriter.java](../streaming/sinks/src/main/java/skyline/adsb/sinks/influx/BatchWriter.java)** | Buffers points, sends batches, retries, and waits during checkpoints |
| **`HttpInfluxWriteClient.java`** | Performs the actual HTTP database writes |
| `InfluxSinkConfig.java` | Contains connection, batching, timing, and retry settings |
| `InfluxWriteClient.java` | Interface allowing real or fake clients |
| `InfluxWriteException.java` | Classifies write errors |
| `LineProtocol.java` | Builds InfluxDB's text point format |

```text
InfluxPoints → InfluxSink → BatchWriter → HttpInfluxWriteClient → InfluxDB
```

The sibling `hbase/` package belongs to Phase 4.

## 5. Infrastructure, dashboards, reference data, and documentation

| Folder | Relevant files | Purpose |
|---|---|---|
| Project root | **[Makefile](../Makefile)**, **[.env.example](../.env.example)**, local `.env` | Commands and settings |
| `streaming/` | **[pom.xml](../streaming/pom.xml)** | Parent Maven build and dependency versions |
| `infra/` | **[docker-compose.yml](../infra/docker-compose.yml)** | Services, networks, volumes, and memory limits |
| `infra/docker/flink-client/` | `Dockerfile` | Builds the submission client |
| `infra/config/flink/` | **[config.yaml](../infra/config/flink/config.yaml)** | Flink resources, state backend, checkpoints, and recovery |
| `infra/config/hadoop/` | `core-site.xml`, `hdfs-site.xml`, `yarn-site.xml`, `mapred-site.xml` | Shared HDFS/YARN configuration |
| `infra/docker/hadoop/` | `Dockerfile`, `entrypoint.sh` | Runs the underlying Hadoop services |
| `infra/scripts/` | **[flink-job.sh](../infra/scripts/flink-job.sh)** | Submits, stops, and inspects Flink jobs |
| `infra/scripts/` | **[influx-setup.sh](../infra/scripts/influx-setup.sh)** | Creates buckets and scoped access tokens |
| `infra/scripts/` | `init-hdfs.sh`, `create-topics.sh`, `status.sh` | Initializes storage/topics and checks services |
| `dashboards/json/` | **[live_airspace.json](../dashboards/json/live_airspace.json)** | Panels, Flux queries, map, variables, and annotations |
| `dashboards/provisioning/datasources/` | **[influxdb.yaml](../dashboards/provisioning/datasources/influxdb.yaml)** | Connects Grafana to InfluxDB |
| `dashboards/provisioning/dashboards/` | `adsb.yaml` | Tells Grafana where dashboard JSON files live |
| `reference-data/` | `download.sh`, `README.md` | Obtains and documents lookup datasets |
| `reference-data/natural-earth/` | `ne_50m_admin_0_countries.geojson` | Country boundaries |
| `reference-data/ourairports/` | `airports.csv` | Airport locations |
| `reference-data/openflights/` | `airlines.dat` | Airline lookup |

Reference datasets are downloaded inputs rather than application source code.

Important documentation:

```text
docs/
├── ARCHITECTURE.md
├── DATA_CONTRACTS.md
├── IMPLEMENTATION_PLAN.md
├── RUNBOOK.md
├── VERSIONS.md
└── adr/
    ├── 0007-flink-2-2-custom-hbase-influxdb-sinks.md
    ├── 0008-one-minute-sliding-windows.md
    └── 0010-dedupe-event-id-plus-near-duplicate-rule.md
```

Earlier ADRs explain platform choices. These three are especially relevant to Phase 3 implementation.

## 6. Ingestion dependencies inherited from Phase 2

| Folder | Main files involved |
|---|---|
| `ingestion/common/` | `config.py`, `event.py`, `mapping.py`, `spool.py`, `metrics.py`, `logs.py` |
| `ingestion/common/schemas/` | **[position_event.v1.schema.json](../ingestion/common/schemas/position_event.v1.schema.json)** |
| `ingestion/poller/` | `poll.py`, `api_mapping.py`, `budget.py`, `__main__.py` |
| `ingestion/replayer/` | `archive.py`, `prepare.py`, `trace_mapping.py`, `replay.py`, `scenarios.py`, `inject.py`, `__main__.py` |
| `ingestion/replayer/scenarios/` | **`demo.yaml`** |
| `ingestion/flume/` | **`flume.conf`**, `flume-env.sh`, `log4j2.xml` |
| `infra/docker/ingestion/` | `Dockerfile`, `Dockerfile.dockerignore` |
| `infra/docker/flume/` | `Dockerfile`, `entrypoint.sh`, `healthcheck.sh` |

For Phase 3, focus on the schema, Flume's Kafka key configuration, the synthetic demo incidents, and fixture injection.

## 7. Tests and fixtures

```text
streaming/common/src/test/java/skyline/adsb/common/
├── EventSchemaTest.java
├── Fixtures.java
├── parse/
│   ├── EventParserTest.java
│   ├── EventIdsTest.java
│   └── DlqRecordTest.java
└── enrich/
    ├── EnricherTest.java
    ├── ReferenceIndexesTest.java
    ├── BandsAndGeoTest.java
    └── RealReferenceDataTest.java

streaming/realtime-job/src/test/java/skyline/adsb/realtime/
├── PipelineMiniClusterTest.java                ★
├── MiniClusterSmokeTest.java
├── JobConfigTest.java
├── TestEvents.java
├── rules/
│   ├── AlertRulesTest.java                     ★
│   └── SmallRulesTest.java
└── output/
    └── OutputFormatsTest.java

streaming/sinks/src/test/java/skyline/adsb/sinks/influx/
├── BatchWriterTest.java                        ★
├── InfluxSinkMiniClusterTest.java
├── HttpInfluxWriteClientLiveTest.java
├── InfluxSinkConfigTest.java
└── LineProtocolTest.java
```

The real-time and sink test modules also contain `src/test/resources/log4j2-test.properties`.

Small reference datasets live under:

```text
streaming/common/src/test/resources/reference/
├── natural-earth/ne_50m_admin_0_countries.geojson
├── ourairports/airports.csv
└── openflights/airlines.dat
```

Event fixtures:

```text
tests/fixtures/events/
├── valid/
│   ├── api_airborne.json
│   ├── api_on_ground.json
│   ├── replay_airborne.json
│   └── replay_on_ground.json
└── invalid/
    ├── altitude_too_high.json
    ├── bad_hex.json
    ├── bad_source.json
    ├── bad_squawk.json
    ├── lat_out_of_range.json
    ├── missing_event_ts.json
    ├── speed_too_high.json
    └── unknown_field.json
```

**[PipelineMiniClusterTest.java](../streaming/realtime-job/src/test/java/skyline/adsb/realtime/PipelineMiniClusterTest.java) is the most important overall test.** It feeds reports through the actual Flink processing graph and checks the outputs. This guide describes the tests; it does not report a new test run.

## 8. Most important functions

| Function | Class | What it does |
|---|---|---|
| **`main()`** | `RealtimeJob` | Loads settings, connects source and sinks, starts execution |
| **`build()`** | `Pipeline` | Constructs the processing graph |
| `from()` | `JobConfig` | Resolves configuration |
| **`parse()`** | `EventParser` | Converts JSON into a valid report or an error |
| `processElement()` | `ParseFunction` | Routes valid and rejected records |
| **`processElement()`** | `DedupeFunction` | Drops exact and near duplicates |
| `isNearDuplicate()` | `DedupeRule` | Compares coordinates and timestamp distance |
| `open()` | `EnrichFunction` | Loads reference data once per operator instance |
| **`enrich()`** | `Enricher` | Adds reference and derived information |
| `reduce()` | `LatestEvent` | Keeps the newest report per aircraft per window |
| **`add()` / `getResult()`** | `AirspaceAggregate` | Counts aircraft and calculates statistics |
| `process()` | `AirspaceWindowEnd` | Adds the window-end timestamp |
| **`processElement()`** | `AircraftEventsFunction` | Processes positions, movements, and alerts |
| **`onTimer()`** | `AircraftEventsFunction` | Checks the signal-lost condition |
| **`onEvent()`** | `AlertRules` | Checks squawk, descent, and holding rules |
| `holding()` / `signalLost()` | `AlertRules` | Implements those specific conditions |
| `onEvent()` | `MovementDetector` | Detects ground/air transitions near airports |
| `shouldEmit()` | `PositionThrottle` | Limits map-position frequency |
| `add()` | `IngestCount` | Counts validated and rejected input |
| **`influxLines()`** | `Pipeline.Outputs` | Combines formatted measurement streams |
| `position()`, `airspace()`, `alert()`, `movement()`, `ingestion()` | `InfluxPoints` | Formats results for InfluxDB |
| `alerts()` / `dlq()` | `KafkaSinks` | Builds Kafka output connectors |
| **`add()` / `sendBuffer()` / `flush()`** | `BatchWriter` | Buffers, sends, and waits for writes |
| **`writeWithRetries()`** | `BatchWriter` | Handles temporary write failures |
| `write()` | `HttpInfluxWriteClient` | Performs the HTTP database write |

`processElement()` appears in several classes. It means "handle one incoming record," but each class performs a different operation.

## 9. Most important Flink operations

| Operation | Meaning in this project |
|---|---|
| `fromSource()` | Read Kafka records |
| `process()` | Apply logic using state, timers, or side outputs |
| `assignTimestampsAndWatermarks()` | Use report timestamps and track event-time progress |
| **`keyBy()`** | Group by aircraft or country/altitude, with separate keyed state |
| `map()` | Convert one object into another |
| `window()` | Group records within a time interval |
| `reduce()` | Combine records; here, keep the newest report |
| `aggregate()` | Maintain counters and sums for a window |
| `getSideOutput()` | Retrieve an additional output branch |
| `union()` | Combine compatible streams |
| `sinkTo()` | Send results to Kafka or InfluxDB |
| `enableCheckpointing()` | Enable coordinated recovery snapshots |
| `uid()` | Give an operator a stable identity for state restoration |
| `execute()` | Start the job |

For example, grouping by `en.event.hex` before `AircraftEventsFunction` means each aircraft gets its own remembered state and rule evaluation.

## 10. Most important variables

### Report fields

| Variable | Meaning |
|---|---|
| **`hex`** | Aircraft identifier and main grouping key |
| **`eventId`** | Report identifier used for deduplication |
| **`eventTs`** | Position event time; drives windows and event-time rules |
| `ingestTs` | Producer ingestion time |
| `sourceEventTs` | Original archive timestamp retained during replay |
| **`lat`, `lon`** | Position |
| `flight` | Callsign, such as `MSR123` |
| **`altBaroFt`** | Altitude in feet |
| `gsKt` | Ground speed in knots |
| `trackDeg` | Direction of travel |
| **`baroRateFpm`** | Vertical speed in feet per minute |
| **`onGround`** | Ground status, used for movement detection |
| **`squawk`** | Transponder code, used for emergency alerts |
| `dbFlags` | Flags including military classification |
| `source` | `live`, `replay`, or `receiver` |

JSON uses names such as `event_ts`; the Java object uses `eventTs`.

### Enrichment fields

| Variable | Meaning |
|---|---|
| **`countryCode`** | Country identifier, such as `EGY` |
| `countryName` | Readable country name |
| **`overWater`** | No country polygon matched the position |
| **`airportCode`** | Nearby airport identifier |
| `airportDistanceKm` | Distance to the airport |
| `airlineIcao`, `airlineName` | Airline prefix and lookup result |
| **`altBand`** | Altitude group |
| **`phase`** | Ground, climb, descent, or level |

### Processing state

| Variable | What it remembers |
|---|---|
| **`seenIds`** | Previously encountered event IDs |
| **`lastKept`** | Last position retained by deduplication |
| **`state` / `s`** | Remembered information for the current aircraft |
| **`lastTs`** | Latest aircraft timestamp already processed |
| `activeSquawk` | Emergency squawk already alerted |
| `rapidReports` | Number of qualifying descent reports |
| `rapidCooldownUntil` | Earliest time another descent alert is allowed |
| `holdTs`, `holdDelta` | Turning history for holding detection |
| **`lostTimer`** | Pending signal-lost timer |
| `lastPositionEmitTs` | Last map-position emission time |
| **`buffer`** | InfluxDB points waiting to be sent |
| `inFlight` | Submitted database batches |
| `failure` | Remembered asynchronous write failure |

### Main stream variables

```text
raw        = incoming JSON strings
parsed     = valid PositionEvent objects
timed      = events with timestamps and watermarks
enriched   = deduplicated reports with added information
airspace   = window statistics
alerts     = detected incidents
ingestion  = input-processing statistics
out        = the collection of output streams
```

## 11. Settings controlling Phase 3

These are defaults from the code or example configuration, not values read from the private `.env` file.

| Setting | Default/example | Effect |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka connection |
| `KAFKA_TOPIC_RAW` | `adsb.positions.raw` | Input topic |
| `KAFKA_TOPIC_DLQ` | `adsb.positions.dlq` | Rejected records |
| `KAFKA_TOPIC_ALERTS` | `adsb.alerts` | Alert output |
| `group-id` | `realtime-metrics` | Consumer group |
| **`WINDOW_SIZE_S`** | **60 seconds** | Airspace window length |
| **`WINDOW_SLIDE_S`** | **15 seconds** | Distance between successive window starts |
| **`WATERMARK_OUT_OF_ORDERNESS_S`** | **60 seconds** | Event-time lateness allowance |
| `idleness-s` | 30 seconds | When an inactive input can be marked idle |
| **`checkpoint-interval-s`** | **60 seconds** | Recovery snapshot interval |
| `dedupe-ttl-min` | 30 minutes | Deduplication state expiry |
| `near-duplicate-ms` | 2,000 ms | Near-duplicate comparison interval |
| **`position-interval-s`** | **5 seconds** | Minimum interval between map points per aircraft |
| `airport-radius-km` | 15 km | Airport search radius |
| `ingest-window-s` | 15 seconds | Input-counter window |
| `REFERENCE_DATA_DIR` | `reference-data` | Lookup dataset location |
| `INFLUXDB_URL` | `http://influxdb:8086` | Database connection |
| `INFLUXDB_BUCKET_LIVE` | `adsb_live` | Live results bucket |
| `INFLUXDB_TOKEN` | Configured secret | Pipeline write access |
| `INFLUXDB_GRAFANA_TOKEN` | Configured secret | Grafana read access |
| `DISPLAY_TZ` | `Africa/Cairo` | Dashboard display timezone |

Some settings are environment variables; others are job arguments/defaults. `JobConfig.java` defines the supported mappings. Resolution is program argument → mapped environment variable → default.

### Important thresholds and intervals

| Rule | Value |
|---|---|
| Report age limit | 2 hours in the past |
| Future timestamp limit | 5 minutes ahead |
| Rapid descent | Below −5,000 ft/min while airborne |
| Rapid-descent confirmation | 2 qualifying reports |
| Rapid-descent cooldown | 10 minutes |
| Holding | At least 360° net turning within 6 minutes, subject to the other rule conditions |
| Signal lost | 5 minutes of event time, checked when the watermark passes the timer |
| Signal-lost altitude condition | Above 10,000 ft over water |
| InfluxDB batch size | 5,000 points |
| InfluxDB periodic send | 1 second |
| InfluxDB retries | 5 |
| Grafana refresh | 10 seconds |
| Live bucket retention | 7 days |

The window slide, watermark allowance, position interval, sink send interval, checkpoint interval, and dashboard refresh are separate settings. They control different stages and should not be treated as one end-to-end latency value.

## 12. Eight files to study first

1. [RealtimeJob.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/RealtimeJob.java): how the application connects and starts.
2. [Pipeline.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/Pipeline.java): the processing graph.
3. [EventParser.java](../streaming/common/src/main/java/skyline/adsb/common/parse/EventParser.java): validation.
4. [DedupeFunction.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/functions/DedupeFunction.java): duplicate handling.
5. [Enricher.java](../streaming/common/src/main/java/skyline/adsb/common/enrich/Enricher.java): reference information.
6. [AircraftEventsFunction.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/functions/AircraftEventsFunction.java): per-aircraft state and timers.
7. [AlertRules.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/rules/AlertRules.java): incident decisions.
8. [BatchWriter.java](../streaming/sinks/src/main/java/skyline/adsb/sinks/influx/BatchWriter.java): database delivery.
