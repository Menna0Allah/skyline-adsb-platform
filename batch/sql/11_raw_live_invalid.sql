-- Records rejected by Flink job 2 (task 5.1), kept so the archive is complete and auditable.
-- Columns = Parquet schema raw_live_invalid_v1 (DATA_CONTRACTS §10.2).
-- Partitions dt/hour = UTC hour of the Kafka timestamp.
CREATE EXTERNAL TABLE IF NOT EXISTS adsb.raw_live_invalid (
  kafka_partition INT,
  kafka_offset    BIGINT,
  kafka_ts        BIGINT  COMMENT 'Kafka record timestamp, epoch ms',
  error_reason    STRING  COMMENT 'parse_error | schema_violation | out_of_time_window | no_position',
  error_detail    STRING,
  hex             STRING  COMMENT 'when readable',
  raw             STRING  COMMENT 'record value exactly as in Kafka'
)
COMMENT 'Records of adsb.positions.raw rejected by the archiver, with the reason'
PARTITIONED BY (dt STRING COMMENT 'UTC date of kafka_ts', hour STRING COMMENT 'UTC hour of kafka_ts, HH')
STORED AS PARQUET
LOCATION '${hivevar:data_root}/raw/live_invalid'
TBLPROPERTIES ('external.table.purge' = 'false', 'parquet.compression' = 'SNAPPY');
