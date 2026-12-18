# Phase 5 reference: archive to HDFS, Parquet, and Hive

**Phase 3** processes aircraft reports in Flink and writes live metrics, positions, and alerts to InfluxDB for Grafana. **Phase 4** extends that same job with aircraft state and flight summaries in HBase. **Phase 5** adds an independent Flink job that reads the same Kafka reports, stores them as partitioned Parquet files in HDFS, and makes them queryable through Hive.

The connection is **Kafka topic `adsb.positions.raw`**, the shared event model and validator in **`streaming/common/`**, and the shared HDFS/YARN infrastructure. The live entry point is **[RealtimeJob.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/RealtimeJob.java)**; the archive entry point is **[ArchiveJob.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/ArchiveJob.java)**. **[ArchivePipeline.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/ArchivePipeline.java)** writes the files, while **[batch/sql/](../batch/sql/)** defines how Hive reads them.

Phase 5 reads directly from Kafka, independently of InfluxDB and HBase. Its raw archive preserves repeated events; phases 3 and 4 deduplicate reports for metrics and state. Phase 6 later cleans and deduplicates archived data for historical analysis.

This guide describes the existing implementation. The [implementation plan](IMPLEMENTATION_PLAN.md) records Phase 5 acceptance as passed on 2026-12-16. **★ marks the most important files to study first.** See the [Phase 3 reference](PHASE_3_REFERENCE.md) and [Phase 4 reference](PHASE_4_REFERENCE.md) for the live branch.

The [Phase 6 reference](PHASE_6_REFERENCE.md) follows this archive into Airflow-managed Spark cleaning, flight reconstruction, coverage checks, daily KPIs, and the Trends dashboard, with the connecting files and their locations.

The [Phase 7 reference](PHASE_7_REFERENCE.md) explains monitoring of archive consumer lag, Flink checkpoints, HDFS capacity, and downstream Airflow processing.

## 1. How phases 3, 4, and 5 connect

```text
Poller / replayer → Flume → Kafka: adsb.positions.raw
                                  │
                  ┌───────────────┴────────────────────┐
                  ▼                                    ▼
       Job 1: realtime-metrics                Job 2: hdfs-archiver
       consumer group realtime-metrics        consumer group hdfs-archiver
                  │                                    │
       validate → dedupe → enrich             validate each Kafka record
                  │                                    │
          ┌───────┴──────────┐                  ┌───────┴──────────┐
          ▼                  ▼                  ▼                  ▼
     metrics + alerts   aircraft state        valid              rejected
          │             + flights               │                  │
          ▼                  ▼                  ▼                  ▼
       InfluxDB            HBase          HDFS /raw/live    HDFS /raw/live_invalid
          │               Phase 4          Parquet dt=/hour=   Parquet dt=/hour=
          ▼                                    │                  │
       Grafana                                 └────────┬─────────┘
       Phase 3                                          ▼
                                              Hive external tables
                                                        │
                                                        ▼
                                              SQL through HiveServer2
                                                     Phase 5
                                                        │
                                                        ▼
                                              Spark + Airflow (Phase 6)
```

Both jobs run on YARN and store recovery state in HDFS, but have separate consumer groups, checkpoints, and lifecycles. An archive pause does not advance the live job's offsets. Catch-up is limited by how much input Kafka still retains.

| Connecting file or location | Role |
|---|---|
| ★ [RealtimeJob.java](../streaming/realtime-job/src/main/java/skyline/adsb/realtime/RealtimeJob.java) | Job 1 source and sinks for phases 3–4 |
| ★ [ArchiveJob.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/ArchiveJob.java) | Job 2 source and checkpoint setup for Phase 5 |
| [PositionEvent.java](../streaming/common/src/main/java/skyline/adsb/common/model/PositionEvent.java) | Shared event fields used by both jobs |
| ★ [EventParser.java](../streaming/common/src/main/java/skyline/adsb/common/parse/EventParser.java) | Shared JSON parsing and validation logic |
| [JobArgs.java](../streaming/common/src/main/java/skyline/adsb/common/config/JobArgs.java) | Shared argument/environment/default resolution |
| [flink-job.sh](../infra/scripts/flink-job.sh) | Submits, stops, restores, and inspects either job |
| [docker-compose.yml](../infra/docker-compose.yml) | Shared Kafka, HDFS, YARN, submission client, and Hive services |

## 2. Main code: `streaming/archive-job/`

The production Java files live under `streaming/archive-job/src/main/java/skyline/adsb/archive/`.

```text
archive/
├── ArchiveJob.java                   ★ Kafka source and job entry point
├── ArchiveConfig.java
├── ArchivePipeline.java              ★ validation and file sinks
├── ArchiveParseFunction.java         ★ valid/rejected routing
├── RawRecordDeserializer.java
├── HourBucketAssigner.java           ★ UTC date/hour folders
├── model/
│   ├── RawRecord.java
│   ├── ArchivedPosition.java
│   └── InvalidRecord.java
└── parquet/
    ├── PositionRowFormat.java        ★ valid-row schema
    ├── InvalidRowFormat.java         ★ rejected-row schema
    ├── ParquetRows.java              ★ Snappy Parquet writer factory
    ├── RowFormat.java
    └── RowWriter.java
```

| File | Responsibility |
|---|---|
| [ArchiveJob.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/ArchiveJob.java) | Creates the Kafka source, enables exactly-once checkpoints, builds the archive graph, and starts `hdfs-archiver` |
| [ArchiveConfig.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/ArchiveConfig.java) | Resolves input topic, consumer group, output paths, checkpoint interval, and initial offset policy |
| [RawRecordDeserializer.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/RawRecordDeserializer.java) | Decodes the Kafka value as UTF-8 while retaining partition, offset, and Kafka timestamp |
| [ArchiveParseFunction.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/ArchiveParseFunction.java) | Uses the shared parser; emits accepted positions and a rejected-record side output |
| [ArchivePipeline.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/ArchivePipeline.java) | Attaches two bulk `FileSink`s, each with hourly folders and checkpoint-based file rolling |
| [HourBucketAssigner.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/HourBucketAssigner.java) | Converts a row timestamp into `dt=YYYY-MM-DD/hour=HH` in UTC |
| [model/](../streaming/archive-job/src/main/java/skyline/adsb/archive/model/) | Input record, validated event plus Kafka metadata, and rejected record plus reason |

The archiver has no enrichment, alert rules, aircraft sessions, or event deduplication. Each Kafka record belongs in one of its two outputs.

## 3. Validation and time handling

The archive uses the same `EventParser` as job 1, with an important difference: it checks the allowed timestamp window against the **Kafka record timestamp**, rather than the archiver's current clock. A backlog read tomorrow therefore receives the same validation result as when Kafka first stored the record. If Kafka supplies no timestamp (`kafkaTs < 0`), validation falls back to current time.

Accepted records retain the position-event fields plus Kafka metadata. Rejected records retain the decoded original value, available aircraft hex, error reason, error detail, and Kafka metadata. This rejected archive is separate from job 1's Kafka DLQ; job 2 classifies the raw topic itself.

| Output | Folder timestamp | Why |
|---|---|---|
| Valid positions | `event_ts` | Historical queries group observations by position time |
| Rejected records | `kafka_ts` | Invalid input may have no usable position timestamp |

`HourBucketAssigner` uses a field of each row, rather than the time of writing. A delayed record therefore goes into its original UTC hour. The job uses no event-time windows or watermarks to decide which rows to archive.

For replayed reports, `event_ts` is the replay timeline and `source_event_ts` preserves the original observation time. The folder follows `event_ts`; later reconciliation can use `source_event_ts`.

## 4. HDFS layout and Parquet storage

```text
/data/
└── raw/
    ├── live/
    │   └── dt=2026-12-16/
    │       └── hour=14/
    │           └── part-….parquet
    └── live_invalid/
        └── dt=2026-12-16/
            └── hour=14/
                └── part-….parquet
```

These are HDFS paths, not repository folders. The default filesystem endpoint is `hdfs://namenode:8020`.

| File | What it defines |
|---|---|
| ★ [PositionRowFormat.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/parquet/PositionRowFormat.java) | `raw_live_position_v1`: event v1 fields plus `kafka_partition`, `kafka_offset`, `kafka_ts` |
| ★ [InvalidRowFormat.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/parquet/InvalidRowFormat.java) | `raw_live_invalid_v1`: Kafka coordinates, `error_reason`, `error_detail`, `hex`, and `raw` |
| [ParquetRows.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/parquet/ParquetRows.java) | Builds Snappy-compressed Parquet writers directly through Parquet `WriteSupport` |
| [RowFormat.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/parquet/RowFormat.java) | Schema and row-writing interface |
| [RowWriter.java](../streaming/archive-job/src/main/java/skyline/adsb/archive/parquet/RowWriter.java) | Writes typed values by column name; omitted optional values read as NULL |

Timestamps are epoch milliseconds stored as `BIGINT`/Parquet `int64`. Partition columns `dt` and `hour` come from folder names and are not repeated inside the Parquet file. Valid output is a structured event archive; the rejected output also retains the original decoded payload for investigation.

## 5. Checkpoints, duplicates, and recovery

`ArchivePipeline` uses Flink's bulk `FileSink` with `OnCheckpointRollingPolicy`. During writing, files are hidden and in progress. Checkpoint completion coordinates Kafka source offsets with file commits so downstream readers see completed Parquet files. The default checkpoint interval is **300 seconds**, so newly received data may wait for the next completed checkpoint before becoming queryable.

There are two different meanings of duplicates here:

| Situation | Expected behavior |
|---|---|
| Same event appears at two Kafka offsets | Both records remain in raw storage; Phase 6 deduplicates events |
| A failure reprocesses an offset after restoring a checkpoint | FileSink recovery prevents an extra committed copy of that Kafka record |

Within this fixed-topic archive, `(kafka_partition, kafka_offset)` identifies a source record. `event_id` identifies an event and can legitimately repeat in raw storage. Counts from the raw archive can therefore differ from Phase 3's deduplicated results and Phase 4's throttled state writes.

Recovery requires restoring the job's saved state, including FileSink state. In this single-NodeManager development setup without Flink HA, the recorded failure drill explicitly stopped the failed application and submitted from a retained checkpoint. Starting from Kafka committed offsets alone does not restore pending file state. See [RUNBOOK.md](RUNBOOK.md), section 5.4, before repeating that drill.

Crashes can leave hidden in-progress files that Hive ignores. `make archive-orphans` lists candidates only when the archive job is running and has completed a checkpoint; it compares file modification times with the newest completed checkpoint's trigger time. `APPLY=1` deletes the listed candidates. The inspection and cleanup logic lives in [flink-job.sh](../infra/scripts/flink-job.sh).

## 6. Hive: turning files into SQL tables

Hive supplies table and partition metadata plus a SQL interface over the Parquet files. The Metastore stores metadata in Postgres; the aircraft rows stay in HDFS. HiveServer2 accepts queries over JDBC and runs them through Tez in local mode inside its container. Large transformations belong to Phase 6 Spark jobs.

| Location | Files | Responsibility |
|---|---|---|
| `infra/docker/hive/` | [Dockerfile](../infra/docker/hive/Dockerfile) | Hive image with the Postgres JDBC driver |
| `infra/config/hive/` | ★ [hive-site.xml](../infra/config/hive/hive-site.xml) | Metastore database, HDFS warehouse paths, HiveServer2 ports, UTC timezone, local Tez, and query settings |
| `infra/` | [docker-compose.yml](../infra/docker-compose.yml) | `hive-metastore` and `hiveserver2` in the `batch` profile |
| `infra/scripts/` | ★ [hive-ddl.sh](../infra/scripts/hive-ddl.sh) | Applies numbered SQL files and checks external-table types and HDFS locations |
| `infra/scripts/` | [hive-lib.sh](../infra/scripts/hive-lib.sh) | Shared Compose, Beeline, configuration, and error-handling helpers |
| `infra/scripts/` | ★ [hive-partitions.sh](../infra/scripts/hive-partitions.sh) | Registers partition folders through `MSCK REPAIR TABLE` |
| `batch/sql/` | [00_database.sql](../batch/sql/00_database.sql) | Creates the `adsb` Hive database |

`hive.compute.query.using.stats=false` makes counts read the data rather than stale stored statistics while Flink continues adding files. Current DDL uses external tables with `external.table.purge=false`, so dropping their metadata preserves the files.

### Table definitions in `batch/sql/`

| SQL file | Hive table | HDFS location | Partition columns |
|---|---|---|---|
| ★ [10_raw_live_positions.sql](../batch/sql/10_raw_live_positions.sql) | `adsb.raw_live_positions` | `/data/raw/live` | `dt`, `hour` |
| ★ [11_raw_live_invalid.sql](../batch/sql/11_raw_live_invalid.sql) | `adsb.raw_live_invalid` | `/data/raw/live_invalid` | `dt`, `hour` |
| [12_raw_official_positions.sql](../batch/sql/12_raw_official_positions.sql) | `adsb.raw_official_positions` | `/data/raw/official` | `dt`, `instance` |
| [20_clean_positions.sql](../batch/sql/20_clean_positions.sql) | `adsb.clean_positions` | `/data/clean/positions` | `dt` |
| [30_flights.sql](../batch/sql/30_flights.sql) | `adsb.flights` | `/data/curated/flights` | `dt` |
| [31_daily_kpis.sql](../batch/sql/31_daily_kpis.sql) | `adsb.daily_kpis` | `/data/curated/daily_kpis` | `dt` |
| [32_reconcile.sql](../batch/sql/32_reconcile.sql) | `adsb.reconcile` | `/data/curated/reconcile` | `dt` |
| [40_dq_results.sql](../batch/sql/40_dq_results.sql) | `adsb.dq_results` | `/data/quality/results` | `dt` |

The archive job writes only the first two tables' directories. The other tables provide the catalog for Phase 6 jobs. `adsb.flights` in Hive is a batch-produced dataset, separate from Phase 4's `adsb:flights` HBase table.

Phase 5 originally introduced seven tables; `reconcile` was added in Phase 6. The current `hive-ddl.sh` checks eight. Its `CREATE ... IF NOT EXISTS` statements leave existing tables unchanged; rerunning them does not migrate column definitions.

## 7. Partition registration and the Phase 6 connection

Creating a folder on HDFS does not automatically register it with Hive. Two things must happen before rows appear in a query: Flink commits the Parquet files, and Hive knows the partition.

```text
Flink writes dt=/hour= folders
          │
          ▼
MSCK REPAIR TABLE adsb.raw_live_positions ADD PARTITIONS
          │
          ▼
Metastore knows the folders → Hive reads committed Parquet files
```

[hive-partitions.sh](../infra/scripts/hive-partitions.sh) defaults to `raw_live_positions` and `raw_live_invalid`. It adds missing partitions and leaves known ones alone. A partition containing only hidden in-progress files may be registered but show zero rows until a checkpoint commits data. `SYNC=1` also removes metadata for folders that no longer exist.

The current checkout also contains Phase 6's [dags/adsb_hourly_partitions.py](../dags/adsb_hourly_partitions.py) and [dags/adsb_lib/hive.py](../dags/adsb_lib/hive.py). They automate the same ADD-partitions statement at minute 15 of every UTC hour through `hiveserver2_default`. One run discovers all missing folders, so the DAG uses `catchup=False`. These are later automation of Phase 5's registration step; the manual script remains available. Their presence in the checkout does not establish that the DAG is deployed or accepted.

## 8. Important functions, operations, and variables

| Function or operation | Class | Meaning |
|---|---|---|
| `main()` | `ArchiveJob` | Creates the source, checkpoints, sinks, and running job |
| `from()` | `ArchiveConfig` | Resolves program arguments, mapped environment variables, then defaults |
| `deserialize()` / `toRaw()` | `RawRecordDeserializer` | Preserves Kafka coordinates alongside the decoded message |
| `processElement()` / `parse()` | `ArchiveParseFunction` | Validates one record and routes accepted/rejected output |
| `getSideOutput(INVALID)` | `ArchivePipeline` | Retrieves rejected records from the validation operator |
| `positionsSink()` / `invalidSink()` | `ArchivePipeline` | Selects each schema and partition timestamp |
| `bucketOf()` / `getBucketId()` | `HourBucketAssigner` | Computes UTC date/hour folders |
| `factory()` / `writer()` | `ParquetRows` | Creates Snappy bulk writers |
| `schema()` / `write()` | Row format classes | Defines columns and encodes row values |
| `MSCK REPAIR TABLE ... ADD PARTITIONS` | Partition script / DAG | Registers missing folders in the catalog |

| Variable | Meaning |
|---|---|
| `raw`, `RawRecord.value` | Incoming Kafka record stream and decoded payload |
| `kafkaPartition`, `kafkaOffset` | Source-record identity within the input topic |
| `kafkaTs` | Kafka timestamp; validation reference and rejected-row partition time |
| `eventTs` | Position time; accepted-row partition time |
| `sourceEventTs` | Original historical timestamp retained during replay |
| `positions`, `invalid` | Accepted and rejected archive streams |
| `dt`, `hour` | UTC partition values derived from folder names |
| `archivedValid` | Operator counter of accepted records |
| `archivedInvalid_<reason>` | Operator counters grouped by rejection reason |

## 9. Defaults and commands

| Setting | Default |
|---|---|
| Job name / `group-id` | `hdfs-archiver` |
| `kafka-bootstrap` / `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` |
| `topic-raw` / `KAFKA_TOPIC_RAW` | `adsb.positions.raw` |
| `output-path` / `ARCHIVE_OUTPUT_PATH` | `hdfs://namenode:8020/data/raw/live` |
| `invalid-path` / `ARCHIVE_INVALID_PATH` | `hdfs://namenode:8020/data/raw/live_invalid` |
| `checkpoint-interval-s` / `ARCHIVE_CHECKPOINT_INTERVAL_S` | 300 seconds; minimum accepted value 10 |
| `starting-offsets` / `ARCHIVE_STARTING_OFFSETS` | `earliest`, used when no committed offsets exist |
| Hive JDBC / web UI ports | `10000` / `10002` |

These are source defaults, not values read from private `.env`. The submission script gives the archive job one slot, parallelism 1, and the heap state backend to reduce resource use and produce fewer files. Job 1 has separate resource settings.

From a configured repository environment, with required images built and core/HDFS initialized:

```bash
make up PROFILE=batch
make hive-ddl
make submit-archive
make status-archive
make hive-partitions
make beeline SQL="select dt, hour, count(*) from adsb.raw_live_positions group by dt, hour"
make beeline SQL="select error_reason, count(*) from adsb.raw_live_invalid group by error_reason"
```

For a planned stop and state-preserving restart:

```bash
make stop-archive
# Substitute the savepoint path printed by stop-archive:
make submit-archive FROM=<savepoint-path>
```

`make archive-orphans` is the dry-run inspection command after recovery. Full startup prerequisites, HDFS inspection commands, and the NodeManager failure drill are in [RUNBOOK.md](RUNBOOK.md).

## 10. Tests and recorded acceptance

Tests live under `streaming/archive-job/src/test/java/skyline/adsb/archive/`.

| File | What it verifies |
|---|---|
| ★ [ArchiveMiniClusterTest.java](../streaming/archive-job/src/test/java/skyline/adsb/archive/ArchiveMiniClusterTest.java) | Actual archive graph writes expected folders and valid/rejected rows; every Kafka coordinate occurs once; bounded runs leave no hidden files; separate runs into separate directories produce identical rows |
| [ArchiveRulesTest.java](../streaming/archive-job/src/test/java/skyline/adsb/archive/ArchiveRulesTest.java) | Configuration, deserialization, UTC bucket edges, validation reference time, and rejected records |
| [ParquetRowsTest.java](../streaming/archive-job/src/test/java/skyline/adsb/archive/ParquetRowsTest.java) | Parquet round trips, field types, nulls, metadata, and Snappy compression |
| [TestRecords.java](../streaming/archive-job/src/test/java/skyline/adsb/archive/TestRecords.java), [ParquetFiles.java](../streaming/archive-job/src/test/java/skyline/adsb/archive/ParquetFiles.java) | Fixture preparation and file-reading helpers |

The repeat-run test compares output in separate directories. It does not mean that submitting a fresh job against the same output path automatically deduplicates existing files.

The [implementation plan](IMPLEMENTATION_PLAN.md), Phase 5 acceptance entry, records:

- A 15-minute replay with a NodeManager failure and explicit restore from checkpoint 16.
- Hive counts of **468,302 valid + 43 rejected = 468,345 Kafka records**.
- Distinct `(kafka_partition, kafka_offset)` count equal to valid rows after recovery.
- One orphan in-progress file identified and removed, leaving none older than ten minutes.

These are historical acceptance results, not a new cluster run for this guide. The earlier 5.1 entry records 15 archive-module tests passing. See [DATA_CONTRACTS.md](DATA_CONTRACTS.md), section 10, for schemas and [ADR-0012](adr/0012-hive-catalog-tez-local-hiveserver2.md) for the Hive execution decision.

## 11. Recommended reading order

1. `ArchiveJob.java`: compare its Kafka group and checkpoints with `RealtimeJob.java`.
2. `ArchivePipeline.java`: follow the valid/rejected split and two file sinks.
3. `ArchiveParseFunction.java`: understand why archive validation uses Kafka time.
4. `HourBucketAssigner.java`: follow the UTC partition calculation.
5. `PositionRowFormat.java`, `InvalidRowFormat.java`, and `ParquetRows.java`: inspect file schemas and encoding.
6. `batch/sql/10_raw_live_positions.sql` and `11_raw_live_invalid.sql`: match Hive columns to Parquet.
7. `hive-partitions.sh` and `hive-site.xml`: follow partition discovery and SQL access.
8. `flink-job.sh` and RUNBOOK section 5.4: understand checkpoint restoration and orphan inspection.
