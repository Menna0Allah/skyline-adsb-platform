-- Data-quality results (batch/quality, Phase 6): one row per check per run; the DAG fails when a
-- check with severity 'error' has passed = false.
CREATE EXTERNAL TABLE IF NOT EXISTS adsb.dq_results (
  run_id          STRING  COMMENT 'Airflow run id (or manual-<ts>)',
  check_name      STRING  COMMENT 'e.g. row_count_min, null_ratio_hex, duplicate_rate, freshness',
  target_table    STRING,
  observed        DOUBLE,
  threshold       DOUBLE,
  comparator      STRING  COMMENT '>=, <=, ==',
  passed          BOOLEAN,
  severity        STRING  COMMENT 'error | warn',
  details         STRING,
  checked_at      BIGINT  COMMENT 'epoch ms UTC'
)
COMMENT 'Data-quality check results per day (batch/quality)'
PARTITIONED BY (dt STRING COMMENT 'the day that was checked')
STORED AS PARQUET
LOCATION '${hivevar:data_root}/quality/results'
TBLPROPERTIES ('external.table.purge' = 'false', 'parquet.compression' = 'SNAPPY');
