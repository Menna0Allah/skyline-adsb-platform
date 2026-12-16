-- Valid live/replayed position events archived by Flink job 2 hdfs-archiver (task 5.1).
-- Columns = Parquet schema raw_live_position_v1 (DATA_CONTRACTS §10.1): event v1 + Kafka coordinates.
-- One row per Kafka record: NOT deduplicated (Spark clean_positions does that, ADR-0010).
-- Partitions dt/hour = UTC hour of event_ts; registered by make hive-partitions (task 5.4).
CREATE EXTERNAL TABLE IF NOT EXISTS adsb.raw_live_positions (
  schema_version  INT     COMMENT 'event schema version (1)',
  event_id        STRING  COMMENT 'sha1(hex|event_ts|lat|lon), DATA_CONTRACTS §3.2',
  hex             STRING  COMMENT 'ICAO 24-bit address, lowercase',
  flight          STRING  COMMENT 'callsign',
  registration    STRING,
  aircraft_type   STRING  COMMENT 'ICAO type designator',
  category        STRING  COMMENT 'emitter category, e.g. A3',
  db_flags        INT     COMMENT 'bit 1 = military',
  lat             DOUBLE,
  lon             DOUBLE,
  alt_baro_ft     INT,
  on_ground       BOOLEAN,
  gs_kt           DOUBLE,
  track_deg       DOUBLE,
  baro_rate_fpm   INT,
  squawk          STRING,
  emergency       STRING,
  source_type     STRING  COMMENT 'adsb_icao, mlat, …',
  event_ts        BIGINT  COMMENT 'position time, epoch ms UTC',
  ingest_ts       BIGINT  COMMENT 'producer time, epoch ms UTC',
  source          STRING  COMMENT 'live | replay | receiver',
  source_event_ts BIGINT  COMMENT 'replay only: original archive time, epoch ms',
  kafka_partition INT     COMMENT 'adsb.positions.raw partition',
  kafka_offset    BIGINT  COMMENT '(kafka_partition, kafka_offset) is unique: duplicate check',
  kafka_ts        BIGINT  COMMENT 'Kafka record timestamp, epoch ms'
)
COMMENT 'Raw live positions from Kafka adsb.positions.raw (Flink job 2), one row per Kafka record'
PARTITIONED BY (dt STRING COMMENT 'UTC date of event_ts, YYYY-MM-DD',
                hour STRING COMMENT 'UTC hour of event_ts, HH')
STORED AS PARQUET
LOCATION '${hivevar:data_root}/raw/live'
TBLPROPERTIES ('external.table.purge' = 'false', 'parquet.compression' = 'SNAPPY');
